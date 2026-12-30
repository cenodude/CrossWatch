# cw_platform/event_archive/recorder.py
# CrossWatch - Runtime event recording
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
import time
from collections.abc import Iterable, Mapping
from contextvars import ContextVar
from typing import Any

from cw_platform.provider_instances import normalize_instance_id
from cw_platform.matching_details import match_details
from cw_platform.reason_catalog import rewatch_window_reason
from cw_platform.reason_labels import reason_hint, reason_message
from cw_platform.history_events import history_sync_key

from .db import get_conn
from .run_scope import pair_id_from_scope, record_pair_last_runs, record_run_pairs, scope_key as _scope_key

_LOG = logging.getLogger("crosswatch.event_archive")
DETAIL_TITLE_BUDGET = 3800
ARCHIVE_ITEM_EVENTS = frozenset({"history:skipped", "watchlist:skipped", "ignored:skipped", "archive:item_resolutions"})
LOG_ITEM_TITLES = 3


def _log_title(entry: Any) -> str:
    item = entry.get("item") if isinstance(entry, Mapping) and isinstance(entry.get("item"), Mapping) else entry
    if not isinstance(item, Mapping):
        return ""
    show = str(item.get("series_title") or "").strip()
    season, episode = item.get("season"), item.get("episode")
    if show and isinstance(season, int) and isinstance(episode, int):
        return f"{show} S{season:02d}E{episode:02d}"
    return str(item.get("title") or show or (entry.get("key") if isinstance(entry, Mapping) else "") or "").strip()


def log_fields(event: str, fields: Mapping[str, Any]) -> dict[str, Any]:
    items = fields.get("items")
    if event not in ARCHIVE_ITEM_EVENTS or not isinstance(items, list):
        return dict(fields)
    titles = [title for title in (_log_title(entry) for entry in items[:LOG_ITEM_TITLES]) if title]
    out = {key: value for key, value in fields.items() if key != "items"}
    out.update(items=len(items), titles=titles)
    return out


FIELDS = (
    "event_hash", "domain", "created_at", "run_id", "event_type", "severity",
    "feature", "operation", "pair_key", "direction",
    "source_provider", "source_instance",
    "destination_provider", "destination_instance",
    "origin_provider", "origin_instance", "origin_confidence",
    "item_key", "title", "year", "media_type", "season", "episode",
    "old_value", "new_value", "value_type",
    "reason_code", "reason", "match_basis",
    "source_kind", "session_key", "source_file", "source_mtime", "detail",
)

_HASH_FIELDS = (
    "source_file", "source_mtime", "event_type", "item_key",
    "source_provider", "destination_provider", "origin_provider",
    "source_instance", "destination_instance", "origin_instance",
    "feature", "pair_key", "operation", "reason_code",
    "old_value", "new_value", "run_id",
)


def _as_map(v: Any) -> Mapping[str, Any]:
    return v if isinstance(v, Mapping) else {}


def _as_list(v: Any) -> list[Any]:
    return v if isinstance(v, list) else []


def _s(v: Any) -> str:
    if v is None:
        return ""
    return str(v)


def compute_event_hash(row: Mapping[str, Any], *, extra: Any = None) -> str:
    parts = [_s(row.get(k)) for k in _HASH_FIELDS]
    if extra is not None:
        parts.append(_s(extra))
    return hashlib.sha256("\x1f".join(parts).encode("utf-8", "replace")).hexdigest()


def make_event(*, hash_extra: Any = None, **kwargs: Any) -> dict[str, Any]:
    row: dict[str, Any] = {k: None for k in FIELDS}
    for k, v in kwargs.items():
        if k in row:
            row[k] = v
    if not row.get("created_at"):
        row["created_at"] = int(time.time())
    if not row.get("domain"):
        row["domain"] = "sync"
    if not row.get("severity"):
        row["severity"] = "info"
    detail = row.get("detail")
    if detail is not None and not isinstance(detail, str):
        try:
            row["detail"] = json.dumps(detail, ensure_ascii=False, sort_keys=True)
        except Exception:
            row["detail"] = None
    if not row.get("event_hash"):
        row["event_hash"] = compute_event_hash(row, extra=hash_extra)
    return row


def record_events(rows: Iterable[Mapping[str, Any]], *, conn: sqlite3.Connection | None = None) -> int:
    try:
        materialized = [dict(r) for r in (rows or [])]
    except Exception:
        return 0
    if not materialized:
        return 0
    c = conn or get_conn()
    if c is None:
        return 0
    prepared: list[tuple[Any, ...]] = []
    for r in materialized:
        if not r.get("event_hash"):
            r = make_event(**r)
        prepared.append(tuple(r.get(k) for k in FIELDS))
    placeholders = ",".join("?" for _ in FIELDS)
    sql = f"INSERT OR IGNORE INTO events ({','.join(FIELDS)}) VALUES ({placeholders})"
    try:
        with c:
            cur = c.executemany(sql, prepared)
            return int(cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else len(prepared))
    except Exception as exc:
        _LOG.warning("event archive write failed: %s", exc)
        return 0


run_trigger: ContextVar[Mapping[str, Any] | None] = ContextVar("cw_run_trigger", default=None)


def record_run_started(
    run_id: str,
    *,
    started_at: int | None = None,
    mode: str | None = None,
    dry_run: bool = False,
    trigger: Mapping[str, Any] | None = None,
    conn: sqlite3.Connection | None = None,
) -> None:
    c = conn or get_conn()
    if c is None:
        return
    kind = str((trigger or {}).get("kind") or "").strip() or None
    detail = {k: v for k, v in (trigger or {}).items() if k != "kind" and v not in (None, "")}
    try:
        with c:
            c.execute(
                "INSERT INTO sync_runs (run_id, started_at, mode, dry_run, status, trigger, trigger_detail) VALUES (?,?,?,?,?,?,?) "
                "ON CONFLICT(run_id) DO UPDATE SET started_at=excluded.started_at, mode=excluded.mode, "
                "dry_run=excluded.dry_run, status=excluded.status, "
                "trigger=COALESCE(excluded.trigger, sync_runs.trigger), "
                "trigger_detail=COALESCE(excluded.trigger_detail, sync_runs.trigger_detail)",
                (str(run_id), int(started_at or time.time()), mode, 1 if dry_run else 0, "running", kind,
                 json.dumps(detail, ensure_ascii=False, separators=(",", ":")) if kind and detail else None),
            )
    except Exception as exc:
        _LOG.warning("event archive run start failed: %s", exc)


def record_run_finished(
    run_id: str,
    *,
    finished_at: int | None = None,
    status: str = "done",
    pairs: int = 0,
    summary: Mapping[str, Any] | None = None,
    conn: sqlite3.Connection | None = None,
) -> None:
    c = conn or get_conn()
    if c is None:
        return
    s = dict(summary or {})
    try:
        with c:
            c.execute(
                "INSERT INTO sync_runs (run_id, finished_at, status, pairs, added, removed, updated, unresolved, blocked, errors, summary) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(run_id) DO UPDATE SET finished_at=excluded.finished_at, status=excluded.status, "
                "pairs=excluded.pairs, added=excluded.added, removed=excluded.removed, updated=excluded.updated, "
                "unresolved=excluded.unresolved, blocked=excluded.blocked, errors=excluded.errors, summary=excluded.summary",
                (
                    str(run_id), int(finished_at or time.time()), status, int(pairs),
                    int(s.get("added") or 0), int(s.get("removed") or 0), int(s.get("updated") or 0),
                    int(s.get("unresolved") or 0), int(s.get("blocked") or 0), int(s.get("errors") or 0),
                    json.dumps(s, ensure_ascii=False, sort_keys=True)[:4000] if s else None,
                ),
            )
    except Exception as exc:
        _LOG.warning("event archive run finish failed: %s", exc)


def _norm_prov(v: Any) -> str:
    return str(v or "").strip().upper()


def _pair_key(a: str, b: str) -> str:
    return "-".join(sorted([_norm_prov(a), _norm_prov(b)]))


def _norm_pair_key(v: Any, fallback: Any = None) -> str | None:
    raw = str(v or fallback or "").strip()
    if not raw:
        return None
    parts = [p for p in (_norm_prov(x) for x in raw.split("-")) if p]
    if len(parts) == 2:
        return "-".join(sorted(parts))
    return raw.upper()


class RunRecorder:

    def __init__(self, inner_emit, *, run_id: str, conn: sqlite3.Connection | None = None):
        self._inner = inner_emit
        self._run_id = str(run_id)
        self._conn = conn
        self._buf: list[dict[str, Any]] = []
        self._src = ""
        self._dst = ""
        self._si = ""
        self._di = ""
        self._feature = ""
        self._pair = ""
        self._a = ""
        self._b = ""
        self._two = False
        self._started = False
        self._pair_id = ""
        self._scope = ""
        self._sync_user = ""
        self._pair_stats: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._hub_changes: set[tuple[str, str]] = set()
        self._guards: dict[str, dict[str, Any]] = {}
        self._config_pair_id = ""
        self._config_scope = ""
        self._ran: list[tuple[str, str, str]] = []
        self._pair_runs: dict[str, dict[str, int]] = {}
        self._unfinished: dict[tuple[str, str], int] = {}
        self._skipped_pairs: set[str] = set()
        self._feature_key: tuple[str, str, str] = ("", "", "")
        self._feature_failed = False

    def emit(self, event: str, **fields: Any):
        try:
            return self._inner(event, **log_fields(str(event or ""), fields))
        finally:
            try:
                self._observe(str(event or ""), fields)
            except Exception:
                pass

    def _flush(self, force: bool = False) -> None:
        if not self._buf:
            return
        if not force and len(self._buf) < 100:
            return
        batch, self._buf = self._buf, []
        record_events(batch, conn=self._conn)

    def _ctx_providers(self) -> tuple[str, str]:
        if self._two:
            return self._a, self._b
        return self._src, self._dst

    def _destination_route(self, provider: Any, instance: Any = None) -> tuple[str, str, str, str]:
        src, dst = self._ctx_providers()
        destination = _norm_prov(provider) or dst
        reverse = self._two and destination == src and (
            src != dst or instance is not None and normalize_instance_id(instance) == normalize_instance_id(self._si)
        )
        if reverse:
            return dst, self._di, destination, self._si
        return src, self._si, destination, self._di

    def _add(self, **kw: Any) -> None:
        kw.setdefault("run_id", self._run_id)
        kw.setdefault("feature", self._feature or None)
        kw.setdefault("pair_key", self._pair or None)
        kw.setdefault("source_kind", "runtime")
        if self._sync_user:
            detail = kw.get("detail")
            if detail is None or isinstance(detail, Mapping):
                kw["detail"] = {**(detail or {}), "sync_user": self._sync_user}
        self._buf.append(make_event(hash_extra=len(self._buf), **kw))

    def _capture_pair_scope(self) -> None:
        self._pair_id = pair_id_from_scope(os.environ.get("CW_PAIR_KEY"))
        src, dst = self._ctx_providers()
        self._scope = _scope_key(src, self._si or "default", dst, self._di or "default")

    def _bump_pair_stats(self, *, src: str, dst: str, added: int = 0, removed: int = 0, updated: int = 0, errors: int = 0) -> None:
        if not (added or removed or updated or errors):
            return
        scope = self._scope or _scope_key(src, self._si or "default", dst, self._di or "default")
        key = (self._pair_id, scope, self._feature or "")
        entry = self._pair_stats.get(key)
        if entry is None:
            entry = self._pair_stats[key] = {
                "pair_id": self._pair_id,
                "scope_key": scope,
                "feature": self._feature or "",
                "pair_key": self._pair or "",
                "src_provider": src or "",
                "src_instance": (self._si or "default").lower(),
                "dst_provider": dst or "",
                "dst_instance": (self._di or "default").lower(),
                "added": 0, "removed": 0, "updated": 0, "errors": 0,
            }
        last = self._pair_runs.get(self._config_pair_id)
        if last is not None:
            for name, value in (("added", added), ("removed", removed), ("updated", updated), ("errors", errors)):
                last[name] += int(value)
        entry["added"] += int(added)
        entry["removed"] += int(removed)
        entry["updated"] += int(updated)
        entry["errors"] += int(errors)

    def _seen_blackbox_item(self, *, feature: Any, pair_key: Any, dst: Any, src_instance: Any, dst_instance: Any, item_key: Any) -> bool:
        key = tuple(str(v or "") for v in (feature, pair_key, dst, src_instance, dst_instance, item_key))
        for row in self._buf:
            if row.get("event_type") != "blackbox_blocked" or row.get("operation") != "add":
                continue
            row_key = tuple(str(row.get(k) or "") for k in (
                "feature", "pair_key", "destination_provider", "source_instance", "destination_instance", "item_key"
            ))
            if row_key == key:
                return True
        c = self._conn or get_conn()
        if c is None:
            return False
        try:
            return c.execute(
                "SELECT 1 FROM events WHERE event_type='blackbox_blocked' AND operation='add' "
                "AND COALESCE(feature,'')=? AND COALESCE(pair_key,'')=? "
                "AND COALESCE(destination_provider,'')=? AND COALESCE(source_instance,'')=? "
                "AND COALESCE(destination_instance,'')=? AND COALESCE(item_key,'')=? LIMIT 1",
                key,
            ).fetchone() is not None
        except Exception:
            return False

    def _observe(self, event: str, f: Mapping[str, Any]) -> None:
        if event == "run:start":
            self._started = True
            record_run_started(
                self._run_id,
                mode=f.get("mode"),
                dry_run=bool(f.get("dry_run")),
                trigger=run_trigger.get(),
                conn=self._conn,
            )
            self._add(event_type="sync_run_started", operation="run", detail=dict(f))
            return

        if event == "run:pair":
            self._sync_user = str(f.get("sync_user") or "").strip()
            self._config_pair_id = str(f.get("pair_id") or "")
            self._config_scope = _scope_key(_norm_prov(f.get("src")), normalize_instance_id(f.get("src_instance")),
                                            _norm_prov(f.get("dst")), normalize_instance_id(f.get("dst_instance")))
            if self._config_pair_id:
                self._pair_runs.setdefault(self._config_pair_id, {"added": 0, "removed": 0, "updated": 0, "errors": 0})
            return

        if event in ("feature:error", "pair:skip"):
            failed_pair = str(f.get("pair_id") or self._config_pair_id) if event == "pair:skip" else self._config_pair_id
            if failed_pair in self._pair_runs:
                self._pair_runs[failed_pair]["errors"] += 1
                if event == "pair:skip":
                    self._skipped_pairs.add(failed_pair)

        if event == "run:feature":
            self._feature_key = (self._config_pair_id, self._config_scope, str(f.get("feature") or ""))
            self._feature_failed = False
            begun = (self._config_pair_id, str(f.get("feature") or ""))
            self._unfinished[begun] = self._unfinished.get(begun, 0) + 1
            return

        if event == "feature:unsupported":
            self._feature_failed = True

        if event == "feature:completed":
            begun = (self._feature_key[0], self._feature_key[2])
            if not self._feature_failed and begun in self._unfinished:
                self._unfinished[begun] -= 1
            if self._config_pair_id and not self._feature_failed and self._feature_key not in self._ran:
                self._ran.append(self._feature_key)
            return

        if event in ("run:done", "run:failed"):
            self._sync_user = ""
            if event == "run:failed":
                self._skipped_pairs.add(self._config_pair_id)
                totals = {key: sum(row.get(key, 0) for row in self._pair_runs.values())
                          for key in ("added", "removed", "updated", "errors")}
                totals["errors"] = max(1, totals["errors"])
                f = {**f, **totals, "pairs": len(self._pair_runs)}
            self._write_guards()
            self._add(event_type="sync_run_finished", operation="run", detail=dict(f))
            self._flush(force=True)
            if self._pair_stats:
                record_run_pairs(self._run_id, list(self._pair_stats.values()), conn=self._conn)
                self._pair_stats = {}
            if self._pair_runs:
                if f.get("cancelled") and self._config_pair_id in self._pair_runs:
                    self._pair_runs[self._config_pair_id]["cancelled"] = 1
                done: dict[str, list[str]] = {}
                for (pair_id, feature), left in self._unfinished.items():
                    if not left and pair_id not in self._skipped_pairs:
                        done.setdefault(pair_id, []).append(feature)
                record_pair_last_runs(self._run_id, self._pair_runs, done, conn=self._conn)
                self._pair_runs = {}
            self._unfinished, self._skipped_pairs = {}, set()
            record_run_finished(
                self._run_id,
                status="failed" if event == "run:failed" else "cancelled" if f.get("cancelled") else "done",
                pairs=int(f.get("pairs") or 0),
                summary={k: f.get(k) for k in ("added", "removed", "updated", "unresolved", "blocked", "errors", "guarded")},
                conn=self._conn,
            )
            from services.hub_changes import mark_changed

            for provider, instance in self._hub_changes:
                mark_changed(provider, instance)
            self._hub_changes.clear()
            return

        if event in ("health", "provider_health"):
            self._add(
                event_type="provider_health",
                source_provider=_norm_prov(f.get("provider")),
                source_instance=f.get("instance"),
                severity="warn" if str(f.get("status")) not in ("ok", "up") else "info",
                reason_code=str(f.get("status") or ""),
                detail={k: f.get(k) for k in ("status", "ok", "latency_ms", "features")},
            )
            self._flush()
            return

        if event == "feature:start":
            self._two = False
            self._src = _norm_prov(f.get("src"))
            self._dst = _norm_prov(f.get("dst"))
            self._si = os.environ.get("CW_PAIR_SRC_INSTANCE") or ""
            self._di = os.environ.get("CW_PAIR_DST_INSTANCE") or ""
            self._feature = str(f.get("feature") or "")
            self._pair = _pair_key(self._src, self._dst)
            self._capture_pair_scope()
            return

        if event == "two:start":
            self._two = True
            self._a = _norm_prov(f.get("a"))
            self._b = _norm_prov(f.get("b"))
            self._si = os.environ.get("CW_PAIR_SRC_INSTANCE") or ""
            self._di = os.environ.get("CW_PAIR_DST_INSTANCE") or ""
            self._feature = str(f.get("feature") or "")
            self._pair = _pair_key(self._a, self._b)
            self._capture_pair_scope()
            return

        if event == "one:plan":
            src, dst = self._ctx_providers()
            self._add(
                event_type="plan_created",
                operation="plan",
                source_provider=src or None,
                destination_provider=dst or None,
                source_instance=self._si or None,
                destination_instance=self._di or None,
                detail={k: f.get(k) for k in ("adds", "removes", "updates", "src_count", "dst_count")},
            )
            self._flush()
            return

        if event == "two:plan":
            a, b = self._ctx_providers()
            for src, si, dst, di, side in ((a, self._si, b, self._di, "B"), (b, self._di, a, self._si, "A")):
                self._add(
                    event_type="plan_created",
                    operation="plan",
                    source_provider=src or None,
                    destination_provider=dst or None,
                    source_instance=si or None,
                    destination_instance=di or None,
                    detail={"adds": f.get(f"add_to_{side}"), "removes": f.get(f"rem_from_{side}"),
                            "updates": f.get(f"upd_to_{side}")},
                )
            self._flush()
            return

        if event == "guard:triggered":
            if f.get("id"):
                self._guards[str(f["id"])] = {**f, "_sync_user": self._sync_user}
            return

        if event in ("history:skipped", "watchlist:skipped", "ignored:skipped"):
            src, si, dst, di = self._destination_route(f.get("provider"), f.get("destination_instance"))
            reason = str(f.get("reason") or "")
            hours = f.get("rewatch_window_hours")
            message = rewatch_window_reason(hours) if isinstance(hours, int) and not isinstance(hours, bool) else reason_message(reason) or reason
            for item in f.get("items") or []:
                if not isinstance(item, Mapping):
                    continue
                self._add(event_type="write_skipped", operation=str(f.get("op") or "add"),
                          source_provider=src or None, destination_provider=dst or None,
                          source_instance=si or None, destination_instance=di or None,
                          item_key=history_sync_key(item, event_mode=True), reason_code=reason,
                          reason=message, **_item_fields(item))
            self._flush()
            return

        if event == "status_mapping:skipped":
            item = _as_map(f.get("item"))
            src, dst = _norm_prov(f.get("src")), _norm_prov(f.get("dst"))
            reason = str(f.get("reason") or "")
            self._add(event_type="write_skipped", operation="update", severity="info", feature="history",
                      pair_key=_pair_key(src, dst) if src and dst else None,
                      source_provider=src or None, destination_provider=dst or None,
                      source_instance=str(f.get("src_instance") or "default"), destination_instance=str(f.get("dst_instance") or "default"),
                      item_key=history_sync_key(item) or None, reason=reason,
                      detail={"pair_id": str(f.get("pair_id") or ""), "status_mapping": True}, **_item_fields(item))
            self._flush()
            return

        if event == "apply:unresolved":
            src, si, dst, di = self._destination_route(f.get("provider"), f.get("destination_instance"))
            for it in (f.get("items") or []):
                if not isinstance(it, Mapping):
                    continue
                self._add(
                    event_type="unresolved_recorded",
                    operation="add",
                    severity="warn",
                    source_provider=src or None,
                    destination_provider=dst or None,
                    source_instance=si or None,
                    destination_instance=di or None,
                    reason_code=str(it.get("reason") or ""),
                    reason=str(it.get("reason") or ""),
                    **_item_fields(it),
                )
            self._flush()
            return

        if event == "history:cloud_read:done":
            self._add(
                event_type="cloud_history_read",
                source_instance=f.get("instance") or "default",
                operation="read",
                source_provider="PLEX",
                feature="history",
                detail={"cloud_history_entries": int(f.get("cloud_history_entries") or 0),
                        "history_entries": int(f.get("count") or 0)},
            )
            self._flush()
            return

        if event == "ui:spotlight":
            return

        if event.endswith("apply:add:done") or event.endswith("apply:remove:done") or event.endswith("apply:update:done"):
            op = "add" if "add" in event else ("remove" if "remove" in event else "update")
            src, si, dst, di = self._destination_route(f.get("dst"), f.get("destination_instance"))
            pair_src, pair_dst = self._ctx_providers()
            attempted = int(f.get("attempted") or 0)
            errors = int(f.get("errors") or 0)
            if not f.get("dry_run") and (f.get("count") or f.get("added") or f.get("removed") or f.get("updated") or (attempted > errors and not f.get("skipped"))):
                self._hub_changes.add((dst, di))
                if self._feature in {"progress", "history"}:
                    from services.playback_progress import get_service

                    get_service().mark_stale(dst, di)
                else:
                    from services.hub_changes import mark_changed

                    mark_changed(dst, di)
            self._bump_pair_stats(
                src=pair_src or "",
                dst=pair_dst or "",
                added=int(f.get("added") or 0),
                removed=int(f.get("removed") or 0),
                updated=int(f.get("updated") or 0),
                errors=errors,
            )
            detail = {k: f.get(k) for k in ("attempted", "count", "added", "removed", "updated", "skipped", "unresolved", "errors") if k in f}
            cloud_rows = [row for row in _as_list(f.get("cloud_results")) if isinstance(row, Mapping)]
            if cloud_rows:
                counts: dict[str, int] = {}
                for item in cloud_rows:
                    outcome = str(item.get("outcome") or "unknown")
                    counts[outcome] = counts.get(outcome, 0) + 1
                visible_rows = cloud_rows[:20]
                omitted = len(cloud_rows) - len(visible_rows)
                detail.update(cloud_outcome_counts=counts, cloud_results=visible_rows, cloud_results_omitted=omitted)
                while visible_rows and len(json.dumps(detail, ensure_ascii=False)) > 3800:
                    visible_rows.pop()
                    omitted += 1
                    detail["cloud_results_omitted"] = omitted
            self._add(
                event_type="write_attempted",
                operation=op,
                severity="warn" if errors else "info",
                source_provider=src or None,
                destination_provider=dst or None,
                source_instance=si or None,
                destination_instance=di or None,
                reason_code="errors" if errors else None,
                detail=detail,
            )
            if errors and attempted:
                self._add(
                    event_type="write_failed",
                    operation=op,
                    severity="error",
                    source_provider=src or None,
                    destination_provider=dst or None,
                    source_instance=si or None,
                    destination_instance=di or None,
                    reason_code="errors",
                )
            self._flush()
            return

        if event == "dropped:tagged":
            src, si, dst, di = self._destination_route(f.get("dst"), f.get("destination_instance"))
            failed = int(f.get("errors") or 0)
            not_found = int(f.get("not_found") or 0)
            route = dict(
                operation="tag_dropped", source_provider=src or None, destination_provider=dst or None,
                source_instance=si or None, destination_instance=di or None,
            )
            titles = [str(row.get("title") or "") for row in _as_list(f.get("shows")) if isinstance(row, Mapping)]
            self._add(
                event_type="write_attempted", severity="warn" if failed or not_found else "info",
                reason_code="errors" if failed else None, **route,
                detail=_fit_titles({"attempted": int(f.get("attempted") or 0), "tagged": int(f.get("confirmed") or 0),
                                    "skipped": int(f.get("skipped") or 0), "not_found": not_found, "failed": failed},
                                   [title for title in titles if title]),
            )
            if failed:
                self._add(event_type="write_failed", severity="error", reason_code="tag_dropped_failed",
                          reason=str(f.get("error") or "tag_dropped_failed"), **route)
            self._flush()
            return

        if event == "continue_watching:hidden":
            src, si, dst, di = self._destination_route(f.get("dst"), f.get("destination_instance"))
            failed = int(f.get("errors") or 0)
            route = dict(
                operation="hide_continue_watching", source_provider=src or None, destination_provider=dst or None,
                source_instance=si or None, destination_instance=di or None,
            )
            titles = [str(title) for title in _as_list(f.get("items")) if str(title or "").strip()]
            self._add(
                event_type="write_attempted", severity="warn" if failed else "info",
                reason_code="errors" if failed else None, **route,
                detail=_fit_titles({"attempted": int(f.get("attempted") or 0), "hidden": int(f.get("confirmed") or 0),
                                    "failed": failed}, titles),
            )
            if failed:
                self._add(event_type="write_failed", severity="error", reason_code="hide_continue_watching_failed",
                          reason=str(f.get("error") or "hide_continue_watching_failed"), **route)
            self._flush()
            return

        if event == "history:rewatch_reset":
            src, si, dst, di = self._destination_route(f.get("dst"), f.get("destination_instance"))
            failed = int(f.get("errors") or 0)
            not_found = int(f.get("not_found") or 0)
            route = dict(
                operation="rewatch_reset", source_provider=src or None, destination_provider=dst or None,
                source_instance=si or None, destination_instance=di or None,
            )
            titles = [str(title) for title in _as_list(f.get("items")) if str(title or "").strip()]
            self._add(
                event_type="write_attempted", severity="warn" if failed or not_found else "info",
                reason_code="errors" if failed else None, **route,
                detail=_fit_titles({"attempted": int(f.get("attempted") or 0), "unwatched": int(f.get("confirmed") or 0),
                                    "not_found": not_found, "failed": failed}, titles),
            )
            if failed:
                self._add(event_type="write_failed", severity="error", reason_code="rewatch_reset_failed",
                          reason=str(f.get("error") or "rewatch_reset_failed"), **route)
            self._flush()
            return

        if event == "archive:item_failures":
            src, si, dst, di = self._destination_route(f.get("provider"), f.get("destination_instance"))
            op = str(f.get("op") or "add")
            for row in (f.get("items") or []):
                if not isinstance(row, Mapping):
                    continue
                k = str(row.get("key") or "")
                if not k:
                    continue
                raw_it = row.get("item")
                it: Mapping[str, Any] = raw_it if isinstance(raw_it, Mapping) else {}
                reason = str(row.get("reason") or "apply:add:failed")
                diagnostics: dict[str, Any] = {}
                hint = reason_hint(row.get("hint"), reason)
                if hint:
                    diagnostics["hint"] = hint
                matches = match_details(row.get("match_details"))
                if matches:
                    diagnostics["match_details"] = matches
                ids = compact_ids(it)
                if ids:
                    diagnostics["ids"] = ids
                base = dict(
                    source_provider=src or None, destination_provider=dst or None,
                    source_instance=si or None, destination_instance=di or None,
                    item_key=k, **_item_fields(it),
                )
                self._add(event_type="write_failed", operation=op, severity="error",
                          reason_code=reason, reason=reason, detail=diagnostics or None, **base)
                self._add(event_type="unresolved_recorded", operation=op, severity="warn",
                          reason_code=reason, reason=reason, detail=diagnostics or None, **base)
                if row.get("promoted"):
                    self._add(event_type="blackbox_promoted", operation="quarantine", severity="warn",
                              reason_code="flapper", reason="flapper", **base)
            self._flush()
            return

        if event == "archive:item_successes":
            src, si, dst, di = self._destination_route(f.get("dst"), f.get("destination_instance"))
            rows = [row for row in (f.get("items") or []) if isinstance(row, Mapping) and row.get("key")]
            if rows and dst:
                self._flush(force=True)
                try:
                    from .titles import record_successes

                    record_successes(
                        self._conn, run_id=self._run_id, feature=str(f.get("feature") or self._feature or ""),
                        op=str(f.get("op") or "add"), source=(src, si), destination=(dst, di),
                        items=[{**dict(row), **_item_fields(row), "ids": compact_ids(row)} for row in rows],
                    )
                except Exception as exc:
                    _LOG.warning("event title success record failed: %s", exc)
            return

        if event == "archive:item_resolutions":
            src, si, dst, di = self._destination_route(f.get("provider"), f.get("destination_instance"))
            op = str(f.get("op") or "add")
            for row in (f.get("items") or []):
                if not isinstance(row, Mapping):
                    continue
                k = str(row.get("key") or "")
                if not k:
                    continue
                raw_it = row.get("item")
                it: Mapping[str, Any] = raw_it if isinstance(raw_it, Mapping) else {}
                self._add(
                    event_type="unresolved_cleared", operation=op, severity="info",
                    source_provider=src or None, destination_provider=dst or None,
                    source_instance=si or None, destination_instance=di or None,
                    reason_code="unresolved_cleared", reason="unresolved_cleared",
                    item_key=k, **_item_fields(it),
                )
            self._flush()
            return

        if event == "debug" and str(f.get("msg") or "") == "blocked.counts":
            bb = int(f.get("blocked_blackbox") or 0)
            src, si, dst, di = self._destination_route(f.get("dst"), f.get("destination_instance"))
            dst_p = dst or None
            pair_k = _norm_pair_key(f.get("pair"), self._pair)
            rows = f.get("blackbox_items") or []
            if bb > 0:
                self._add(
                    event_type="blackbox_blocked",
                    severity="warn",
                    source_provider=src or None,
                    destination_provider=dst_p,
                    source_instance=si or None,
                    destination_instance=di or None,
                    pair_key=pair_k,
                    reason_code="blackbox",
                    detail={"blocked": bb},
                )
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                k = str(row.get("key") or "")
                if not k:
                    continue
                if self._seen_blackbox_item(
                    feature=f.get("feature") or self._feature,
                    pair_key=pair_k,
                    dst=dst_p,
                    src_instance=si,
                    dst_instance=di,
                    item_key=k,
                ):
                    continue
                raw_it = row.get("item")
                it: Mapping[str, Any] = raw_it if isinstance(raw_it, Mapping) else {}
                self._add(
                    event_type="blackbox_blocked", operation="add", severity="warn",
                    source_provider=src or None,
                    destination_provider=dst_p, source_instance=si or None,
                    destination_instance=di or None, pair_key=pair_k, item_key=k,
                    reason_code="blackbox", reason="blackbox", **_item_fields(it),
                )
            if bb > 0 or rows:
                self._flush()
            return

    def _write_guards(self) -> None:
        guards, self._guards = list(self._guards.values()), {}
        ran, self._ran = list(self._ran), []
        state: dict[tuple[str, str, str], list[dict[str, Any]]] = {key: [] for key in ran}
        user = self._sync_user
        for f in guards:
            self._sync_user = str(f.get("_sync_user") or "")
            provider, pinst = _norm_prov(f.get("provider")), str(f.get("provider_instance") or "default").lower()
            src, dst = _norm_prov(f.get("src")), _norm_prov(f.get("dst"))
            si, di = str(f.get("src_instance") or "default").lower(), str(f.get("dst_instance") or "default").lower()
            scope = _scope_key(src, si, dst, di)
            pair_key = _pair_key(src, dst)
            reading = f.get("guard") in ("drop_guard", "source_down")
            wrong_side = (dst, di) if reading else (src, si)
            right_side = (src, si) if reading else (dst, di)
            if f.get("mode") == "two-way" and (provider, pinst) == wrong_side and (provider, pinst) != right_side:
                src, dst, si, di = dst, src, di, si
            detail = {k: f.get(k) for k in ("guard", "op", "count", "baseline", "limit", "prev_count", "cur_count", "mode",
                                            "provider", "provider_instance", "pair_id", "target", "titles_omitted") if f.get(k) not in (None, "")}
            detail["scope_key"] = scope
            titles = [str(t) for t in _as_list(f.get("titles")) if str(t or "").strip()]
            if titles:
                fitted = _fit_titles({}, titles)
                detail["titles"] = fitted.get("shows") or []
                detail["titles_omitted"] = int(detail.get("titles_omitted") or 0) + int(fitted.get("shows_omitted") or 0)
            self._add(
                event_type="guard_triggered", operation=str(f.get("op") or "all"), severity="warn",
                feature=str(f.get("feature") or "") or None, pair_key=pair_key,
                source_provider=src or None, destination_provider=dst or None,
                source_instance=si or None, destination_instance=di or None,
                reason_code=str(f.get("guard") or ""), reason=str(f.get("guard") or ""), detail=detail,
            )
            if f.get("pair_id"):
                state.setdefault((str(f["pair_id"]), scope, str(f.get("feature") or "")), []).append(
                    {**detail, "feature": str(f.get("feature") or ""), "src": src, "dst": dst, "src_instance": si, "dst_instance": di})
        self._sync_user = user
        self._save_guard_state(state)

    def _save_guard_state(self, state: Mapping[tuple[str, str, str], list[dict[str, Any]]]) -> None:
        c = self._conn or get_conn()
        if c is None or not state:
            return
        now = int(time.time())
        try:
            with c:
                for (pair_id, scope, feature), rows in state.items():
                    if rows:
                        c.execute("INSERT OR REPLACE INTO pair_guard_state(pair_id,scope_key,feature,run_id,updated_at,guards) "
                                  "VALUES(?,?,?,?,?,?)", (pair_id, scope, feature, self._run_id, now,
                                                          json.dumps(rows, ensure_ascii=False, sort_keys=True)))
                    else:
                        c.execute("DELETE FROM pair_guard_state WHERE pair_id=? AND scope_key=? AND feature=?", (pair_id, scope, feature))
        except Exception as exc:
            _LOG.warning("event archive guard state write failed: %s", exc)

    def close(self) -> None:
        try:
            self._write_guards()
        except Exception:
            pass
        try:
            self._flush(force=True)
        except Exception:
            pass
        try:
            from .groups import correlate
            correlate(conn=self._conn)
        except Exception as exc:
            _LOG.warning("event correlation after run failed: %s", exc)


def _fit_titles(base: Mapping[str, Any], titles: list[str], limit: int = DETAIL_TITLE_BUDGET) -> dict[str, Any]:
    kept: list[str] = []
    for title in titles:
        trial = {**base, "shows": [*kept, title[:200]], "shows_omitted": len(titles) - len(kept) - 1}
        if len(json.dumps(trial, ensure_ascii=False, sort_keys=True)) > limit:
            break
        kept.append(title[:200])
    out = {**base, "shows": kept}
    if len(kept) < len(titles):
        out["shows_omitted"] = len(titles) - len(kept)
    return out


def _item_fields(it: Mapping[str, Any]) -> dict[str, Any]:
    ids = _as_map(it.get("ids"))
    show_ids = _as_map(it.get("show_ids"))
    year = it.get("year")
    try:
        year = int(year) if year not in (None, "") else None
    except Exception:
        year = None
    season = it.get("season")
    episode = it.get("episode")
    try:
        season = int(season) if season not in (None, "") else None
    except Exception:
        season = None
    try:
        episode = int(episode) if episode not in (None, "") else None
    except Exception:
        episode = None
    is_ep = str(it.get("type") or "").lower() == "episode" or (season is not None and episode is not None)
    if is_ep:
        title = (it.get("series_title") or it.get("show_title") or it.get("show")
                 or it.get("grandparent_title") or it.get("title") or it.get("name"))
    else:
        title = it.get("title") or it.get("series_title") or it.get("show_title") or it.get("name")
    return {
        "title": str(title) if title else None,
        "year": year,
        "media_type": str(it.get("type") or "") or None,
        "season": season,
        "episode": episode,
        "match_basis": _first_id_token(ids) or _first_id_token(show_ids),
    }


def compact_ids(it: Mapping[str, Any]) -> dict[str, str]:
    from .titles import compact_ids as _compact

    return _compact(_as_map(it.get("ids")), _as_map(it.get("show_ids")))


def _first_id_token(ids: Mapping[str, Any]) -> str | None:
    if not isinstance(ids, Mapping):
        return None
    for k in ("imdb", "tmdb", "tvdb", "trakt", "simkl", "slug"):
        v = ids.get(k)
        if v not in (None, ""):
            return f"{k}:{v}"
    return None
