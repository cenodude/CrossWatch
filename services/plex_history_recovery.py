# services/plex_history_recovery.py
# CrossWatch - Plex history recovery into the CrossWatch tracker
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field, fields, replace
import hashlib
import json
import logging
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import threading
import time
from typing import Any, Literal
import uuid
import zipfile
from email.utils import parsedate_to_datetime

from fastapi import APIRouter, File, HTTPException, Query, Request, UploadFile
from pydantic import BaseModel, ConfigDict, Field
from starlette.concurrency import run_in_threadpool

from cw_platform.access_policy import request_user, user_can_access_instance
from cw_platform.config_base import load_config
from cw_platform.history_events import history_epoch_from_value
from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.tracker_history_identity import PLEX_ORIGINS, TYPE_ORIGINS, event_identities, plex_origins, type_origins
from cw_platform.provider_instances import build_provider_config_view, list_instance_ids, normalize_instance_id, provider_instance_uid_for
from . import importer, plex_recovery_store

router = APIRouter(prefix="/api/import/plex-recovery", tags=["import"])
RATE_WAIT_BUDGET = 900
LOCK = threading.RLock()
JOBS: dict[str, Job] = {}
UPLOADS: dict[str, dict[str, Any]] = {}
LOG = logging.getLogger(__name__)
AUTO_MATCH_INTERVAL = 0.5
AUTO_MATCH_STORAGE_ERROR = "Auto match paused. Recovery storage could not be written. Suggestions are kept in this session; check disk space and storage permissions before continuing."
RECOVERY_TTL_SECONDS = 24 * 60 * 60
UPLOAD_TTL_SECONDS = 60 * 60
DATABASE_FOLDER = Path(tempfile.gettempdir()) / "crosswatch-plex-recovery"
_LOADED_STORE: Path | None = None


class Start(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source_instance: str = Field(default="default", max_length=128)
    target_instance: str = Field(default="default", max_length=128)
    source: Literal["plex", "tautulli", "tracearr", "plex_db"] = "plex"
    tautulli_instance: str = Field(default="default", max_length=128)
    tracearr_instance: str = Field(default="default", max_length=128)
    upload_id: str = Field(default="", max_length=64)
    db_account: int | None = None
    ignore_live_tv: bool = True


class Commit(importer.ImportCommitFields):
    revision: int = Field(ge=0)
    status: Literal["all", "ready", "needs_review", "exists", "same_watch", "duplicate", "missing_identity", "unsupported", "invalid"] = "all"


class Match(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=0)
    row_id: str = Field(max_length=80)
    title: str = Field(min_length=1, max_length=512)
    tmdb: str = Field(default="", max_length=20)
    tvdb: str = Field(default="", max_length=20)
    imdb: str = Field(default="", max_length=20)
    season: int | None = Field(default=None, ge=0, le=10000)
    episode: int | None = Field(default=None, ge=0, le=100000)
    media_type: Literal["movie", "episode"] | None = None
    catalog: str = Field(default="", max_length=256)
    match_query: str = Field(default="", max_length=200)


class AcceptTitleMatches(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=0)
    q: str = Field(default="", max_length=1000)


class GroupEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    group_id: str = Field(min_length=1, max_length=64)
    title: str = Field(min_length=1, max_length=512)
    ids: dict[str, str] = Field(max_length=12)
    media_type: Literal["movie", "episode"] | None = None
    catalog: str = Field(default="", max_length=256)
    match_query: str = Field(default="", max_length=200)
    language: str = Field(default="en-US", pattern=r"^[a-z]{2}-[A-Z]{2}$")


class GroupMatches(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=0)
    edits: list[GroupEdit] = Field(min_length=1, max_length=50_000)


class AutoMatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=0)
    catalog: str = Field(min_length=1, max_length=512)
    language: str = Field(default="en-US", pattern=r"^[a-z]{2}-[A-Z]{2}$")
    group_ids: list[str] = Field(min_length=1, max_length=50_000)


@dataclass
class Job:
    owner: str
    source: str
    target: str
    source_hash: str
    target_hash: str = ""
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    status: str = "reading"
    message: str = "Connecting to Plex"
    stage: str = "connecting"
    done: int = 0
    total: int = 0
    revision: int = 0
    touched: float = field(default_factory=time.time)
    cancel: threading.Event = field(default_factory=threading.Event)
    raw: list[dict[str, Any]] = field(default_factory=list)
    rows: list[dict[str, Any]] = field(default_factory=list)
    receipt: list[str] = field(default_factory=list)
    pending_receipt: list[str] = field(default_factory=list)
    activity: dict[str, Any] = field(default_factory=dict)
    recent: list[dict[str, str]] = field(default_factory=list)
    match_cache: dict[str, Any] = field(default_factory=dict)
    auto: dict[str, Any] = field(default_factory=dict)
    suggestions: dict[str, Any] = field(default_factory=dict)
    auto_attempts: dict[str, Any] = field(default_factory=dict)
    auto_cooldowns: dict[str, float] = field(default_factory=dict)
    auto_stop: threading.Event = field(default_factory=threading.Event)
    auto_thread: threading.Thread | None = None
    tautulli: str = ""
    tracearr: str = ""
    database: str = ""
    db_folder: str = ""
    db_path: str = ""
    db_account: int | None = None
    ignore_live_tv: bool = True
    restored: bool = False

    def public(self):
        return dict(id=self.id, import_id=self.id, status=self.status, message=self.message, stage=self.stage,
                    done=self.done, total=self.total, revision=self.revision, source_instance=self.source,
                    target_instance=self.target, imported=len(self.receipt),
                    source="tautulli" if self.tautulli else "tracearr" if self.tracearr else "plex_db" if self.database else "plex",
                    tautulli_instance=self.tautulli, tracearr_instance=self.tracearr, database=self.database,
                    ignore_live_tv=self.ignore_live_tv,
                    activity=dict(self.activity), recent=[dict(item) for item in self.recent], auto_match=dict(self.auto))


def _owner(request):
    user = request_user(request)
    if user and not user.get("is_admin") and not (user.get("permissions") or {}).get("write"):
        raise HTTPException(403, "Write permission required")
    return str((user or {}).get("id") or (user or {}).get("username") or "local")


def _access(cfg, request, provider, instance):
    if instance not in list_instance_ids(cfg, provider.lower()) or not user_can_access_instance(cfg, request_user(request), provider, instance):
        raise HTTPException(403, "Profile unavailable")


def _source_hash(cfg, instance, tautulli="", tracearr=""):
    block = build_provider_config_view(cfg, "PLEX", instance).get("plex") or {}
    if tautulli:
        block = [block, _tautulli_block(cfg, tautulli)]
    if tracearr:
        block = [block, _tracearr_block(cfg, tracearr)]
    return hashlib.sha256(json.dumps(block, sort_keys=True, default=str).encode()).hexdigest()


def _job_source_hash(cfg, job):
    return _source_hash(cfg, job.source, job.tautulli, job.tracearr)


def _tautulli_block(cfg, instance):
    return build_provider_config_view(cfg, "TAUTULLI", instance).get("tautulli") or {}


def _tracearr_block(cfg, instance):
    return build_provider_config_view(cfg, "TRACEARR", instance).get("tracearr") or {}


def _tautulli_ready(block):
    return bool((block.get("server_url") or block.get("server")) and block.get("api_key"))


def _tracearr_user(cfg, instance):
    return str((_tracearr_block(cfg, instance).get("history") or {}).get("user_id") or "").strip()


def _plex_token(cfg, instance):
    block = build_provider_config_view(cfg, "PLEX", instance).get("plex") or {}
    return str(block.get("account_token") or block.get("token") or "").strip()


def _target_hash(cfg, instance):
    block = build_provider_config_view(cfg, "CROSSWATCH", instance).get("crosswatch") or {}
    return hashlib.sha256(json.dumps(block, sort_keys=True, default=str).encode()).hexdigest()


def _search_fingerprint(cfg, job: Job, choice):
    from .interactive_sync_catalogs import provider_block
    route = choice["route"]
    catalog = {"api_key": (cfg.get("tmdb") or {}).get("api_key")} if choice["catalog"] == "tmdb" else provider_block(cfg, route["provider"], route["instance"])
    dependencies = [_job_source_hash(cfg, job), _target_hash(cfg, job.target), route, catalog]
    return hashlib.sha256(json.dumps(dependencies, sort_keys=True, default=str).encode()).hexdigest()


def _recovery_candidates(result):
    for candidate in result["results"]:
        ids = {key: str(value) for key, value in candidate.get("ids", {}).items() if key in {"tmdb", "tvdb", "imdb"}
               and re.fullmatch(r"tt\d+" if key == "imdb" else r"[1-9]\d*", str(value))}
        if not ids:
            candidate["mapping_unavailable"] = "No valid TMDb, TVDB or IMDb identity. Try another search provider."
    return result


def _search_language(choice, language):
    return language if choice["catalog"] == "tmdb" or choice["route"]["provider"] == "TMDB" else ""


def _save_job(job, *, raw=False):
    if job.cancel.is_set():
        plex_recovery_store.delete(job.id)
        return
    excluded = {"cancel", "auto_stop", "auto_thread", "raw", "rows", "db_folder", "db_path", "restored"}
    data = {entry.name: getattr(job, entry.name) for entry in fields(Job) if entry.name not in excluded}
    plex_recovery_store.save(data, job.raw if raw else None)


def _save_review(job, candidate):
    candidate.revision = job.revision + 1
    _save_job(candidate, raw=True)
    job.raw, job.rows, job.suggestions = candidate.raw, candidate.rows, candidate.suggestions
    job.revision = candidate.revision


def _restore_jobs():
    global _LOADED_STORE
    target = plex_recovery_store.path()
    if _LOADED_STORE == target:
        return
    try:
        saved = plex_recovery_store.load()
        for data in saved:
            job = Job(**data)
            if job.id in JOBS:
                continue
            if job.status == "reading":
                job.status, job.stage = "error", "interrupted"
                job.message = "The scan was interrupted by a restart. Close this recovery and start a new scan. Nothing was imported."
            if job.auto.get("status") == "running":
                job.auto.update(status="paused", message="Auto match was interrupted by a restart. Saved suggestions are kept; run Auto match again to continue.")
            job.restored = True
            JOBS[job.id] = job
    except (OSError, sqlite3.Error, ValueError, TypeError) as error:
        LOG.exception("plex_recovery_restore_failed")
        raise HTTPException(503, "Saved recovery could not be read. Check the recovery storage before starting another scan.") from error
    _LOADED_STORE = target


def _prune():
    _restore_jobs()
    for key, job in list(JOBS.items()):
        if job.status != "reading" and not _auto_running(job) and time.time() - job.touched > RECOVERY_TTL_SECONDS:
            plex_recovery_store.delete(key)
            del JOBS[key]
    _prune_uploads()


def _new_folder() -> Path:
    DATABASE_FOLDER.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix="db-", dir=DATABASE_FOLDER))


def _drop_upload(key):
    upload = UPLOADS.pop(key, None)
    if upload:
        shutil.rmtree(upload["folder"], ignore_errors=True)


def _prune_uploads():
    for key, upload in list(UPLOADS.items()):
        if time.time() - upload["created"] > UPLOAD_TTL_SECONDS:
            _drop_upload(key)
    if not DATABASE_FOLDER.is_dir():
        return
    keep = {str(Path(u["folder"])) for u in UPLOADS.values()} | {str(Path(j.db_folder)) for j in JOBS.values() if j.db_folder}
    for folder in DATABASE_FOLDER.iterdir():
        try:
            stale = time.time() - folder.stat().st_mtime > UPLOAD_TTL_SECONDS
        except OSError:
            continue
        if str(folder) not in keep and stale:
            shutil.rmtree(folder, ignore_errors=True)


def _owned_job(sid, request):
    _prune()
    job = JOBS.get(sid)
    if job is None or job.owner != _owner(request):
        raise HTTPException(404, "Recovery expired or not found. Start another scan.")
    return job


def _job(sid, request, cfg):
    job = _owned_job(sid, request)
    _access(cfg, request, "PLEX", job.source)
    if job.tautulli:
        _access(cfg, request, "TAUTULLI", job.tautulli)
    if job.tracearr:
        _access(cfg, request, "TRACEARR", job.tracearr)
    _access(cfg, request, "CROSSWATCH", job.target)
    job.touched = time.time()
    plex_recovery_store.touch(job.id, job.touched)
    return job


def _check_target(job, cfg):
    if job.target_hash and job.target_hash != _target_hash(cfg, job.target):
        raise HTTPException(409, "Tracker settings changed. Start a new recovery scan.")


def _review_rows(job, cfg):
    _check_target(job, cfg)
    if job.source_hash != _job_source_hash(cfg, job):
        raise HTTPException(409, "Connection settings changed. Start a new recovery scan.")
    if job.restored and job.status == "review":
        _shape(job, cfg)
        job.restored = False


def _history_snapshot(cfg, target):
    history = importer._existing_keys(cfg, target)["history"]
    if not isinstance(history, dict):
        raise HTTPException(503, "The tracker could not be read. Try again before continuing recovery.")
    return history


def _reconcile_receipt(job, cfg):
    _check_target(job, cfg)
    if not job.pending_receipt:
        return
    existing = _history_snapshot(cfg, job.target)
    receipt = list(dict.fromkeys([*job.receipt, *(key for key in job.pending_receipt if key in existing)]))
    candidate = replace(job, receipt=receipt, pending_receipt=[])
    _save_job(candidate)
    job.receipt, job.pending_receipt = candidate.receipt, candidate.pending_receipt


def _recovery_title_key(raw, index):
    item = raw["item"]
    if raw["recovery_valid"] and not raw.get("recovery_requires_review"):
        identity = canonical_key(id_minimal(item))
    else:
        source = raw.get("original_group") or (item.get("ids") or {}).get("plex") or raw.get("original_title")
        identity = json.dumps([item.get("type"), source, raw.get("original_year"), item.get("season"), item.get("episode")])
    if item.get("type") == "episode" and (item.get("season") is None or item.get("episode") is None):
        identity = f"unresolved:{index}"
    return identity


def _fold_recovery_events(rows, raw):
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        index = int(row["id"])
        grouped.setdefault(json.dumps([_recovery_title_key(raw[index], index), row["status"] == "same_watch"]), []).append(row)
    folded = []
    for events in grouped.values():
        latest = max(events, key=lambda row: value if (value := history_epoch_from_value(row["item"].get("watched_at"))) is not None else float("-inf"))
        pending = [row for row in events if row["status"] in {"ready", "needs_review", "same_watch"}]
        status = next((row for row in pending if row["status"] == "ready"), None)
        status = status or next(iter(pending), None) or next((row for row in events if row["status"] == "missing_identity"), None) or next((row for row in events if row["status"] == "exists"), latest)
        folded.append({**latest, **{key: status[key] for key in ("status", "reason", "importable", "default_included")},
                       "recovery_row_ids": [index for row in events for index in row["recovery_row_ids"]],
                       "recovery_events": pending,
                       "watch_count": len(events), "pending_watch_count": len(pending),
                       "existing_watch_count": sum(row["status"] == "exists" for row in events),
                       "missing_date_count": sum(history_epoch_from_value(row["item"].get("watched_at")) is None for row in events),
                       "watch_details": [{"watched_at": row["item"].get("watched_at"), "status": row["status"],
                                          "reason": row["reason"]} for row in events]})
    return folded


def _shape(job, cfg):
    saved = _history_snapshot(cfg, job.target)
    remembered = plex_origins(saved)
    block = build_provider_config_view(cfg, "PLEX", job.source).get("plex") or {}
    source_scope = [provider_instance_uid_for(cfg, "PLEX", job.source) or job.source,
                    block.get("machine_id") or block.get("server_url") or block.get("baseurl") or ""]
    grouped: dict[str, list[int]] = {}
    for index, raw in enumerate(job.raw):
        item = raw["item"]
        if raw.get("recovery_source") and not job.tautulli and not job.tracearr:
            origin = hashlib.sha256(json.dumps([source_scope, raw["recovery_source"]]).encode()).hexdigest()
            item[PLEX_ORIGINS] = [origin]
        identity = _recovery_title_key(raw, index)
        timestamp = history_epoch_from_value(item.get("watched_at"))
        identity = json.dumps([identity, timestamp if timestamp is not None else f"undated:{index}"])
        if not plex_origins({"item": item}).isdisjoint(remembered):
            identity = f"remembered:{identity}"
        grouped.setdefault(identity, []).append(index)
    selected = [(max(indices, key=lambda i: history_epoch_from_value(job.raw[i]["item"].get("watched_at")) or 0), indices)
                for indices in grouped.values()]
    order = sorted(range(len(selected)), key=lambda position: bool(not job.raw[selected[position][0]]["recovery_valid"]
                   or job.raw[selected[position][0]].get("recovery_requires_review")))
    shaped = importer._shape_rows([job.raw[selected[position][0]] for position in order], cfg, job.target, "plex_recovery")
    rows = [row for _, row in sorted(zip(order, shaped))]
    corrected = type_origins(saved)
    existing_events: dict[str, set[str]] = {}
    for key, item in saved.items():
        for identity in event_identities(item):
            existing_events.setdefault(identity, set()).add(key)
    for row, (index, indices) in zip(rows, selected):
        raw = job.raw[index]
        origins = type_origins({str(i): job.raw[i]["item"] for i in indices})
        if origins:
            row["item"][TYPE_ORIGINS] = sorted(origins)
        sources = plex_origins({str(i): job.raw[i]["item"] for i in indices})
        if sources:
            row["item"][PLEX_ORIGINS] = sorted(sources)
        row["id"] = str(index)
        row["recovery_row_ids"] = [str(i) for i in indices]
        row.update(recovery_match=raw["recovery_match"], original_title=raw["original_title"])
        if not raw["recovery_valid"]:
            row.update(status="missing_identity", reason="missing_identity", importable=False, default_included=False)
        elif row["status"] == "ready" and raw.get("recovery_requires_review", False):
            row.update(status="needs_review", reason="title_guess", default_included=False)
        present = not event_identities(raw["item"]).isdisjoint(existing_events)
        if (sources and sources <= remembered) or (raw["recovery_valid"] and
                (present or (corrected and not event_identities(raw["item"]).isdisjoint(corrected)))):
            row.update(status="exists", reason="already_exists", importable=False, default_included=False)
        if sources - remembered and raw["recovery_valid"] and any(job.raw[i].get("recovery_manual_match") for i in indices):
            matches = {key for identity in event_identities(raw["item"]) for key in existing_events.get(identity, ())}
            if len(matches) == 1:
                key = next(iter(matches))
                origins = plex_origins({"saved": saved[key]}) | sources
                row.update(status="ready", reason="remember_match", importable=True, default_included=True, key=key,
                           item={**saved[key], PLEX_ORIGINS: sorted(origins)},
                           recovery_match="Match confirmed — import to remember it on the existing watch")
                types = type_origins({"saved": saved[key], **{str(i): job.raw[i]["item"] for i in indices}})
                if types:
                    row["item"][TYPE_ORIGINS] = sorted(types)
    job.rows = _fold_recovery_events(rows, job.raw)


def _scan_error(job, error):
    from providers.sync.plex._common import PlexRateLimited

    if str(error).startswith(("tautulli_history_", "tracearr_history_")):
        source = "Tautulli" if job.tautulli else "Tracearr"
        return f"Recovery could not finish. {source} did not return complete, readable history. Check the connection and retry the scan. Nothing was imported."
    if isinstance(error, PlexRateLimited):
        return "Recovery could not finish. Plex kept limiting the lookups. Wait a few minutes, then retry. Nothing was imported."
    if job.database:
        from providers.sync.plex._recovery_db import RecoveryError
        if isinstance(error, RecoveryError):
            return f"Recovery could not finish. {error} Nothing was imported."
        if isinstance(error, PermissionError) and error.errno is None:
            return "Recovery could not finish. Plex rejected the account token. Reconnect Plex, then retry. Nothing was imported."
        return "Recovery could not finish. Check the Plex connection and that there is enough free disk space for the database, then retry. Nothing was imported."
    if job.tracearr:
        return "Recovery could not finish. Check the Tracearr connection and its API key, then retry. Nothing was imported."
    if not job.tautulli:
        return "Recovery could not finish. Check that the Plex connection has server-owner access to play history, and check the connection and library access, then retry. Nothing was imported."
    if isinstance(error, PermissionError):
        return "Recovery could not finish. Plex rejected the account token. Reconnect Plex, then retry. Nothing was imported."
    return "Recovery could not finish. Check the Tautulli connection and the Plex account used for the ID lookup, then retry. Nothing was imported."


def _scan_tautulli(job, cfg, progress, check_cancel):
    from providers.sync._mod_TAUTULLI import TAUTULLIModule, _HistoryAdapter
    from providers.sync.plex import _recovery as plex_recovery
    from providers.sync.plex._common import configure_plex_context
    from providers.sync.tautulli import _recovery as tautulli_recovery

    token = _plex_token(cfg, job.source)
    configure_plex_context(baseurl=None, token=token, account_token=token)
    module = TAUTULLIModule(build_provider_config_view(cfg, "TAUTULLI", job.tautulli))
    try:
        return tautulli_recovery.scan(_HistoryAdapter(cfg=module.client.raw_cfg, client=module.client),
                                      resolve=plex_recovery.guid_resolver(token), progress=progress,
                                      check_cancel=check_cancel, max_rows=None,
                                      ignore_live_tv=job.ignore_live_tv)
    finally:
        module.client.session.close()


def _scan_tracearr(job, cfg, progress, check_cancel):
    from providers.sync._mod_TRACEARR import TRACEARRModule, _HistoryAdapter
    from providers.sync.tracearr import _recovery as tracearr_recovery

    module = TRACEARRModule(build_provider_config_view(cfg, "TRACEARR", job.tracearr))
    try:
        return tracearr_recovery.scan(_HistoryAdapter(cfg=module.client.raw_cfg, client=module.client),
                                      progress=progress, check_cancel=check_cancel, max_rows=None)
    finally:
        module.client.session.close()


def _scan_database(job, cfg, adapter, progress, check_cancel):
    from providers.sync.plex import _common as common, _recovery as plex_recovery, _recovery_db as recovery_db

    token = _plex_token(cfg, job.source)
    resolve = plex_recovery.guid_resolver(token)
    if adapter is None:
        path, account, libraries = Path(job.db_path), job.db_account, set()
    else:
        folder = _new_folder()
        with LOCK:
            job.db_folder = str(folder)
        path = recovery_db.download(adapter, folder, progress=progress, check_cancel=check_cancel)
        account = common.plex_cfg_get(adapter, "account_id", None) or getattr(adapter.client, "user_account_id", None)
        libraries = common.plex_feature_library_ids(adapter, "history")
    if account is None:
        raise RuntimeError("Plex account unavailable")
    common.configure_plex_context(baseurl=None, token=token, account_token=token)
    return recovery_db.scan(path, account=int(account), libraries=libraries, resolve=resolve, progress=progress,
                            check_cancel=check_cancel, max_rows=None,
                            release_tag=str((cfg.get("anime_mapping") or {}).get("release_tag") or "v3"),
                            search=plex_recovery.title_resolver(token, check_cancel),
                            ignore_live_tv=job.ignore_live_tv)


def _scan(job, cfg):
    from api import syncAPI
    from providers.sync._mod_PLEX import PLEXModule
    from providers.sync.plex._common import cloud_wait_budget, isolated_plex_context, release_id_files_when_idle
    from providers.sync.plex._recovery import scan

    def check_cancel():
        if job.cancel.is_set():
            raise InterruptedError("Recovery cancelled. Nothing was imported.")

    def progress(stage, message, done, total, activity=None):
        with LOCK:
            job.stage, job.message, job.done, job.total = stage, message, done, total
            if activity is not None:
                job.activity = {key:value for key,value in activity.items() if key != "event"}
                if activity.get("event"):
                    job.recent = [*job.recent, dict(activity["event"])][-8:]

    def waiting(seconds):
        with LOCK:
            job.message = f"Plex is limiting lookups. Waiting {max(1, round(seconds))}s, then continuing."

    adapter = None
    try:
        with isolated_plex_context(), cloud_wait_budget(RATE_WAIT_BUDGET, on_wait=waiting, cancel=check_cancel):
            check_cancel()
            if job.tautulli:
                raw = _scan_tautulli(job, cfg, progress, check_cancel)
            elif job.tracearr:
                raw = _scan_tracearr(job, cfg, progress, check_cancel)
            elif job.database == "upload":
                raw = _scan_database(job, cfg, None, progress, check_cancel)
            else:
                adapter = PLEXModule(build_provider_config_view(cfg, "PLEX", job.source))
                if job.database:
                    raw = _scan_database(job, cfg, adapter, progress, check_cancel)
                else:
                    raw = scan(adapter, progress=progress, check_cancel=check_cancel, max_rows=None)
            check_cancel()
            progress("review", "Checking recovered events against the CW tracker", 0, 0)
            with LOCK:
                job.raw = raw
                _shape(job, cfg)
                job.status = "review"
                job.message = "Review the recovered watch events. Nothing has been imported."
                job.revision += 1
                _save_job(job, raw=True)
    except InterruptedError:
        with LOCK:
            job.status, job.message = "cancelled", "Recovery cancelled. Nothing was imported."
    except Exception as error:
        LOG.exception("plex_recovery_failed job=%s", job.id)
        with LOCK:
            job.status = "error"
            job.message = _scan_error(job, error)
    finally:
        if adapter is not None:
            for session in (getattr(adapter.client, "session", None), getattr(getattr(adapter.client, "server", None), "_session", None)):
                if session is not None:
                    try:
                        session.close()
                    except Exception:
                        LOG.debug("plex_recovery_session_close_failed", exc_info=True)
        if job.db_folder:
            shutil.rmtree(job.db_folder, ignore_errors=True)
        with LOCK:
            job.touched = time.time()
            try:
                _save_job(job, raw=job.status != "review")
            except (OSError, sqlite3.Error):
                LOG.exception("plex_recovery_save_failed")
                job.status = "error"
                job.message = "The recovery could not be saved. Check available disk space and storage permissions before retrying."
        rt = syncAPI._rt()
        with rt[2]:
            if rt[1].get("SYNC") is threading.current_thread():
                rt[1].pop("SYNC", None)
        release_id_files_when_idle()


@router.get("/options")
def options(request: Request):
    _owner(request)
    cfg = load_config() or {}
    sources = []
    lookups = []
    for instance in list_instance_ids(cfg, "plex"):
        if not user_can_access_instance(cfg, request_user(request), "PLEX", instance):
            continue
        block = build_provider_config_view(cfg, "PLEX", instance).get("plex") or {}
        if _plex_token(cfg, instance):
            lookups.append(dict(id=instance, label=block.get("label") or instance, user=block.get("username") or "Plex account"))
        pms = block.get("pms") or {}
        if not (block.get("baseurl") or block.get("server_url") or pms.get("url") or pms.get("baseurl")):
            continue
        sources.append(dict(id=instance, label=block.get("label") or instance,
                            user=block.get("username") or "Server account",
                            libraries=(block.get("history") or {}).get("libraries") or []))
    tautulli = []
    for instance in list_instance_ids(cfg, "tautulli"):
        block = _tautulli_block(cfg, instance)
        if _tautulli_ready(block) and user_can_access_instance(cfg, request_user(request), "TAUTULLI", instance):
            tautulli.append(dict(id=instance, label=block.get("label") or instance,
                                 user=str((block.get("history") or {}).get("user_id") or "")))
    tracearr = []
    for instance in list_instance_ids(cfg, "tracearr"):
        block = _tracearr_block(cfg, instance)
        if _tautulli_ready(block) and user_can_access_instance(cfg, request_user(request), "TRACEARR", instance):
            tracearr.append(dict(id=instance, label=block.get("label") or instance,
                                 user=str((block.get("history") or {}).get("user_id") or "")))
    targets = [t for t in importer._target_instances(cfg) if user_can_access_instance(cfg, request_user(request), "CROSSWATCH", t["id"])]
    return dict(sources=sources, targets=targets, lookups=lookups, tautulli=tautulli, tracearr=tracearr)


@router.post("/database")
async def upload_database(request: Request, file: UploadFile = File(...)):
    from providers.sync.plex import _recovery_db as recovery_db
    owner = _owner(request)
    folder: Path | None = _new_folder()
    try:
        source = folder / "upload"
        total = 0
        with open(source, "wb") as out:
            while chunk := await file.read(1024 * 1024):
                total += len(chunk)
                if total > recovery_db.MAX_DATABASE_BYTES:
                    raise HTTPException(413, recovery_db.TOO_LARGE)
                out.write(chunk)
        try:
            path = await run_in_threadpool(recovery_db.prepare, source, folder)
            accounts = await run_in_threadpool(recovery_db.accounts, path)
        except recovery_db.RecoveryError as error:
            raise HTTPException(400, str(error))
        except (sqlite3.DatabaseError, zipfile.BadZipFile, OSError):
            raise HTTPException(400, recovery_db.NOT_A_DATABASE)
        if path != source:
            source.unlink(missing_ok=True)
        upload_id, filename = uuid.uuid4().hex, str(file.filename or "Plex database")[:255]
        upload: dict[str, Any] = dict(id=upload_id, owner=owner, folder=str(folder), path=str(path), created=time.time(),
                                      filename=filename, size=total, accounts=accounts)
        with LOCK:
            _prune_uploads()
            for key, previous in list(UPLOADS.items()):
                if previous["owner"] == owner:
                    _drop_upload(key)
            UPLOADS[upload_id] = upload
        folder = None
        return dict(upload_id=upload_id, filename=filename, size=total, accounts=accounts)
    finally:
        await file.close()
        if folder is not None:
            shutil.rmtree(folder, ignore_errors=True)


@router.delete("/database/{upload_id}")
def discard_database(upload_id: str, request: Request):
    owner = _owner(request)
    with LOCK:
        upload = UPLOADS.get(upload_id)
        if upload and upload["owner"] == owner:
            _drop_upload(upload_id)
    return dict(ok=True)


@router.post("")
def start(payload: Start, request: Request):
    from api import syncAPI
    cfg = load_config() or {}
    owner = _owner(request)
    source, target = normalize_instance_id(payload.source_instance), normalize_instance_id(payload.target_instance)
    tautulli = normalize_instance_id(payload.tautulli_instance) if payload.source == "tautulli" else ""
    tracearr = normalize_instance_id(payload.tracearr_instance) if payload.source == "tracearr" else ""
    database = ("upload" if payload.upload_id else "server") if payload.source == "plex_db" else ""
    _access(cfg, request, "PLEX", source)
    _access(cfg, request, "CROSSWATCH", target)
    if tautulli:
        _access(cfg, request, "TAUTULLI", tautulli)
        if not _tautulli_ready(_tautulli_block(cfg, tautulli)):
            raise HTTPException(409, "Connect Tautulli before recovering its history.")
        if not str((_tautulli_block(cfg, tautulli).get("history") or {}).get("user_id") or "").strip():
            raise HTTPException(409, "Choose your Tautulli user in the Tautulli settings before recovering its history.")
        if not _plex_token(cfg, source):
            raise HTTPException(409, "Connect a Plex account before recovering Tautulli history.")
    if tracearr:
        _access(cfg, request, "TRACEARR", tracearr)
        if not _tautulli_ready(_tracearr_block(cfg, tracearr)):
            raise HTTPException(409, "Connect Tracearr before recovering its history.")
        if not _tracearr_user(cfg, tracearr):
            raise HTTPException(409, "Choose your Tracearr user in the Tracearr settings before recovering its history.")
    if database and not _plex_token(cfg, source):
        raise HTTPException(409, "Connect a Plex account before recovering history from the Plex database.")
    if database == "upload":
        with LOCK:
            _prune_uploads()
            upload = UPLOADS.get(payload.upload_id)
        if not upload or upload["owner"] != owner:
            raise HTTPException(404, "The uploaded database expired. Upload it again.")
        if payload.db_account not in {account["id"] for account in upload["accounts"]}:
            raise HTTPException(400, "Choose the Plex account to recover from the database.")
    if not importer._target_connected(cfg, target):
        raise HTTPException(409, "Connect the CrossWatch tracker before recovering history.")
    rt = syncAPI._rt()
    with LOCK, rt[2]:
        _prune()
        for key, previous in list(JOBS.items()):
            if previous.cancel.is_set() and previous.status != "reading" and not _auto_running(previous):
                JOBS.pop(key, None)
        if any(previous.cancel.is_set() for previous in JOBS.values()):
            raise HTTPException(409, "The previous recovery is still stopping. Try again shortly.")
        if JOBS:
            raise HTTPException(409, "A Plex recovery is already open. Return to it or close it before starting another.")
        if syncAPI._is_sync_running():
            raise HTTPException(409, "Another sync or recovery is running. Try again when it finishes.")
        message = "Connecting to Tautulli" if tautulli else "Connecting to Tracearr" if tracearr else "Reading the uploaded Plex database" if database == "upload" else "Connecting to Plex"
        job = Job(owner, source, target, _source_hash(cfg, source, tautulli, tracearr), target_hash=_target_hash(cfg, target),
                  tautulli=tautulli, tracearr=tracearr, database=database, message=message, ignore_live_tv=payload.ignore_live_tv)
        if database == "upload":
            upload = UPLOADS.get(payload.upload_id)
            if upload is None:
                raise HTTPException(404, "The uploaded database expired. Upload it again.")
            job.db_folder, job.db_path, job.db_account = upload["folder"], upload["path"], payload.db_account
        _save_job(job, raw=True)
        if database == "upload":
            UPLOADS.pop(payload.upload_id, None)
        JOBS[job.id] = job
        thread = threading.Thread(target=_scan, args=(job, deepcopy(cfg)), daemon=True)
        rt[1]["SYNC"] = thread
        thread.start()
        return job.public()


@router.get("/active")
def active(request: Request):
    owner = _owner(request)
    cfg = load_config() or {}
    with LOCK:
        _prune()
        for job in JOBS.values():
            if job.owner != owner or job.cancel.is_set():
                continue
            try:
                _access(cfg, request, "PLEX", job.source)
                if job.tautulli:
                    _access(cfg, request, "TAUTULLI", job.tautulli)
                if job.tracearr:
                    _access(cfg, request, "TRACEARR", job.tracearr)
                _access(cfg, request, "CROSSWATCH", job.target)
            except HTTPException:
                return dict(job=dict(id=job.id, status="error", unavailable=True,
                                     message="A connection used by this recovery is no longer accessible. Close this recovery before starting another scan."), busy=True)
            return dict(job=job.public(), busy=True)
        stopping = any(job.cancel.is_set() and (job.status == "reading" or _auto_running(job)) for job in JOBS.values())
        return dict(job=None, busy=stopping or any(not job.cancel.is_set() for job in JOBS.values()), **({"stopping": True} if stopping else {}))


@router.get("/{sid}")
def status(sid: str, request: Request):
    with LOCK:
        return _job(sid, request, load_config() or {}).public()


@router.delete("/{sid}")
def close(sid: str, request: Request):
    with LOCK:
        job = _owned_job(sid, request)
        plex_recovery_store.delete(job.id)
        job.cancel.set()
        job.auto_stop.set()
        if job.status != "reading" and not _auto_running(job):
            JOBS.pop(sid, None)
        return dict(ok=True)


@router.get("/{sid}/rows")
def rows(sid: str, request: Request, q: str = Query("", max_length=1000), status: str = "all",
         limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0)):
    with LOCK:
        cfg = load_config() or {}
        job = _job(sid, request, cfg)
        _review_rows(job, cfg)
        found = importer._filtered_rows(job.rows, features={"history"}, media_types=set(), status="all", q=q)
        filtered = [r for r in found if status == "all" or r["status"] == status]
        public = importer._public_rows(filtered, limit, offset)
        for item, row in zip(public, filtered[offset:offset + limit]):
            item.update(recovery_match=row["recovery_match"], original_title=row["original_title"])
            if "watch_count" in row:
                item.update({key: row[key] for key in ("watch_count", "pending_watch_count", "existing_watch_count", "missing_date_count", "watch_details")})
        return dict(**job.public(), rows=public, filtered_total=len(filtered), summary=importer._summary(found))


def _matching_job(sid, revision, request, cfg):
    job = _job(sid, request, cfg)
    if job.cancel.is_set() or job.status != "review" or job.revision != revision:
        raise HTTPException(409, "The recovery changed. Reopen matching.")
    _review_rows(job, cfg)
    return job


def _auto_running(job: Job) -> bool:
    return job.auto_thread is not None and job.auto_thread.is_alive()


def _require_idle_matching(job: Job):
    if _auto_running(job):
        raise HTTPException(409, "Auto match is running. Stop it or wait before changing or importing matches.")


def _auto_view(job: Job):
    return dict(auto_match=dict(job.auto), suggestions={} if job.auto.get("status") == "running" else deepcopy(job.suggestions))


def _retry_delay(error: HTTPException) -> float:
    value = (error.headers or {}).get("Retry-After", "60")
    try:
        return max(1, float(value))
    except (ValueError, TypeError):
        try:
            return max(1, parsedate_to_datetime(value).timestamp() - time.time())
        except (ValueError, TypeError, OverflowError):
            return 60


def _auto_match(job: Job, payload: AutoMatch, groups: list[dict[str, Any]], request: Request, fingerprint: str):
    from .interactive_sync_mapping import search_candidates

    def check():
        if job.auto_stop.is_set() or job.cancel.is_set():
            raise InterruptedError()
        cfg = load_config() or {}
        _matching_job(job.id, payload.revision, request, cfg)
        choice = _match_catalogs(cfg, request).get(payload.catalog)
        if choice is None:
            raise HTTPException(403, "Search provider is no longer accessible.")
        if _search_fingerprint(cfg, job, choice) != fingerprint:
            raise HTTPException(409, "Search provider settings changed. Reopen matching before continuing.")
        return cfg, choice

    try:
        for group in groups:
            with LOCK:
                cfg, choice = check()
                title, year = group["item"]["title"], group["item"].get("year")
                language = _search_language(choice, payload.language)
                key = json.dumps([fingerprint, payload.catalog, group["item"]["type"], title.strip().casefold(), language])
                attempt = json.dumps([key, year])
                job.auto.update(current_title=title, message="Finding title matches")
                cached = attempt in job.auto_attempts
                result = deepcopy(job.match_cache.get(key))
            if not cached:
                if result is None:
                    for retry in range(3):
                        delay = max(0, job.auto_cooldowns.get(payload.catalog, 0) - time.time())
                        if delay > 300:
                            raise HTTPException(429, f"Provider rate limit reached. Retry in {int(delay)} seconds.")
                        if delay:
                            with LOCK:
                                job.auto["message"] = f"Provider rate limit reached. Waiting {int(delay)} seconds before retrying."
                            if job.auto_stop.wait(delay):
                                raise InterruptedError()
                        with LOCK:
                            cfg, choice = check()
                            job.auto["searches"] += 1
                        try:
                            result = _recovery_candidates(search_candidates(cfg, dict(choice["route"], item=deepcopy(group["item"]), metadata_language=language), title, catalog=choice["catalog"]))
                            break
                        except HTTPException as error:
                            if error.status_code != 429:
                                raise
                            delay = _retry_delay(error)
                            with LOCK:
                                job.auto_cooldowns[payload.catalog] = time.time() + delay
                            if delay > 300 or retry == 2:
                                raise
                    with LOCK:
                        check()
                        if len(job.match_cache) >= 512:
                            job.match_cache.pop(next(iter(job.match_cache)))
                        job.match_cache[key] = deepcopy(result)
                    if job.auto_stop.wait(AUTO_MATCH_INTERVAL):
                        raise InterruptedError()
                matches = [m for m in (result or {}).get("results", []) if m.get("exact_title")
                           and (not year or not m.get("year") or str(year) == str(m["year"]))]
                suggestion = None
                if len(matches) == 1 and not matches[0].get("mapping_unavailable"):
                    candidate = matches[0]
                    ids = {k: str(v) for k, v in candidate.get("ids", {}).items() if k in {"tmdb", "tvdb", "imdb"}
                           and re.fullmatch(r"tt\d+" if k == "imdb" else r"[1-9]\d*", str(v))}
                    if ids:
                        suggestion = dict(title=candidate["title"], ids=ids, year=candidate.get("year"))
                with LOCK:
                    check()
                    job.auto_attempts[attempt] = suggestion
            with LOCK:
                check()
                suggestion = job.auto_attempts[attempt]
                job.suggestions[group["id"]] = dict(match=deepcopy(suggestion), catalog=payload.catalog,
                                                   reason="" if suggestion else "Choose a title manually; no single reliable match was found.")
                job.auto["done"] += 1
                job.auto["matched"] += int(suggestion is not None)
                job.auto["cached"] += int(cached)
                _save_job(job)
        with LOCK:
            job.auto.update(status="complete", message="Auto match finished. Review the suggestions, then save checked matches. Nothing was imported.")
    except InterruptedError:
        with LOCK:
            job.auto.update(status="stopped", message="Auto match stopped. Suggestions are kept. Run Auto match again to continue.")
    except Exception as error:
        with LOCK:
            detail = str(error.detail) if isinstance(error, HTTPException) else "The search provider could not finish the request."
            message = AUTO_MATCH_STORAGE_ERROR if isinstance(error, (OSError, sqlite3.Error)) else f"Auto match paused. {detail} Suggestions are kept; run Auto match again to continue."
            job.auto.update(status="paused", message=message)
    finally:
        with LOCK:
            job.touched = time.time()
            try:
                _save_job(job)
            except (OSError, sqlite3.Error):
                LOG.exception("plex_recovery_auto_match_save_failed")
                job.auto.update(status="paused", message=AUTO_MATCH_STORAGE_ERROR)
            if job.cancel.is_set():
                JOBS.pop(job.id, None)


@router.post("/{sid}/auto-match")
def start_auto_match(sid: str, payload: AutoMatch, request: Request):
    cfg = load_config() or {}
    with LOCK:
        job = _matching_job(sid, payload.revision, request, cfg)
        _require_idle_matching(job)
        choice = _match_catalogs(cfg, request).get(payload.catalog)
        if choice is None:
            raise HTTPException(403, "Search provider is unavailable or not accessible.")
        groups = {group["id"]: group for group in _match_groups(job)}
        if any(key not in groups for key in payload.group_ids):
            raise HTTPException(409, "The unresolved titles changed. Reopen matching.")
        selected = [groups[key] for key in dict.fromkeys(payload.group_ids) if not job.suggestions.get(key, {}).get("match")]
        if not selected:
            return _auto_view(job)
        candidate = replace(job, auto=dict(id=uuid.uuid4().hex, status="running", catalog=payload.catalog, language=payload.language, total=len(selected), done=0,
                                          matched=0, searches=0, cached=0, current_title="", message="Starting Auto match"))
        _save_job(candidate, raw=True)
        job.auto_stop.clear()
        job.auto = candidate.auto
        fingerprint = _search_fingerprint(cfg, job, choice)
        thread = threading.Thread(target=_auto_match, args=(job, payload, deepcopy(selected), request, fingerprint), daemon=True)
        job.auto_thread = thread
        thread.start()
        return _auto_view(job)


@router.get("/{sid}/auto-match")
def auto_match_status(sid: str, request: Request):
    with LOCK:
        return _auto_view(_job(sid, request, load_config() or {}))


@router.delete("/{sid}/auto-match")
def stop_auto_match(sid: str, request: Request):
    with LOCK:
        job = _job(sid, request, load_config() or {})
        job.auto_stop.set()
        return _auto_view(job)


def _match_groups(job: Job, q: str = "") -> list[dict[str, Any]]:
    groups: dict[str, dict[str, Any]] = {}
    visible = {row["id"] for row in importer._filtered_rows(job.rows, features={"history"}, media_types=set(), status="all", q=q)}
    for row in job.rows:
        raw = job.raw[int(row["id"])]
        if row["status"] == "exists" or (raw["recovery_valid"] and not raw.get("recovery_requires_review")):
            continue
        item = raw["item"]
        kind = "show" if item.get("type") == "episode" else "movie"
        title = raw.get("original_title") or item.get("series_title") or item.get("title") or "Untitled item"
        identity = raw.setdefault("original_group", json.dumps([kind, title, raw.get("original_year"), (item.get("ids") or {}).get("plex")]))
        key = hashlib.sha256(identity.encode()).hexdigest()
        group = groups.setdefault(key, dict(id=key, provider="PLEX", instance=job.source, feature="history",
                                           item=dict(type=kind, title=title, year=raw.get("original_year"), ids={}), row_ids=[], recovery_count=0))
        group["row_ids"].extend(row["recovery_row_ids"])
        group["recovery_count"] += 1
    return [group for group in groups.values() if visible.intersection(group["row_ids"])]


def _match_catalogs(cfg, request):
    from .interactive_sync_catalogs import NATIVE, search_catalogs
    choices = {}
    for provider in sorted(NATIVE):
        for instance in list_instance_ids(cfg, provider.lower()):
            if not user_can_access_instance(cfg, request_user(request), provider, instance):
                continue
            route = dict(provider=provider, instance=instance)
            catalogs = search_catalogs(cfg, route)["catalogs"]
            if not isinstance(catalogs, list):
                continue
            for catalog in catalogs:
                if catalog["id"] != "destination":
                    continue
                key = json.dumps([provider, instance, "destination"])
                label = catalog["label"] + (f" · {instance}" if instance != "default" else "")
                choices[key] = dict(id=key, label=label, route=route, catalog="destination")
    if (cfg.get("tmdb") or {}).get("api_key"):
        choices["tmdb"] = dict(id="tmdb", label="TMDb metadata", route=dict(provider="TMDB", instance="default", metadata_only=True), catalog="tmdb")
    priority = {"TMDB": 0, "TRAKT": 1, "SIMKL": 2, "MDBLIST": 3, "PLEX": 4}
    return dict(sorted(choices.items(), key=lambda entry: priority.get(entry[1]["route"]["provider"], 5)))


@router.get("/{sid}/match-groups")
def match_groups(sid: str, revision: int, request: Request, q: str = Query("", max_length=1000)):
    cfg = load_config() or {}
    with LOCK:
        job = _matching_job(sid, revision, request, cfg)
        groups = _match_groups(job, q)
        catalogs = [dict(id=c["id"], label=c["label"], supports_language=bool(_search_language(c, "en-US"))) for c in _match_catalogs(cfg, request).values()]
        return dict(revision=job.revision, rows=groups, catalogs=catalogs, total=len(groups),
                    auto_match=dict(job.auto), suggestions=deepcopy(job.suggestions))


@router.get("/{sid}/match-search")
def match_search(sid: str, revision: int, catalog: str, request: Request, group_id: str = "",
                 q: str = Query(min_length=1, max_length=200), language: str = Query("en-US", pattern=r"^[a-z]{2}-[A-Z]{2}$"),
                 row_id: str = Query("", max_length=80), media_type: Literal["movie", "episode"] | None = None):
    from .interactive_sync_mapping import search_candidates
    cfg = load_config() or {}
    with LOCK:
        job = _matching_job(sid, revision, request, cfg)
        if row_id:
            row = next((r for r in job.rows if r["id"] == row_id), None)
            kind = media_type or (row or {}).get("media_type")
            group = {"item": {"type": "movie" if kind == "movie" else "show"}} if row else None
        else:
            group = next((g for g in _match_groups(job) if g["id"] == group_id), None)
            if group is not None and media_type is not None:
                group["item"]["type"] = "movie" if media_type == "movie" else "show"
        if group is None:
            raise HTTPException(404, "Unresolved movie or series not found")
        choice = _match_catalogs(cfg, request).get(catalog)
        if choice is None:
            raise HTTPException(403, "Search provider is unavailable or not accessible.")
        fingerprint = _search_fingerprint(cfg, job, choice)
        language = _search_language(choice, language)
        cache_key = json.dumps([fingerprint, catalog, group["item"]["type"], q.strip().casefold(), language])
        if cache_key in job.match_cache:
            return deepcopy(job.match_cache[cache_key])
        route = dict(choice["route"], item=deepcopy(group["item"]), metadata_language=language)
    result = _recovery_candidates(search_candidates(cfg, route, q.strip(), catalog=choice["catalog"]))
    with LOCK:
        current_cfg = load_config() or {}
        job = _matching_job(sid, revision, request, current_cfg)
        current_choice = _match_catalogs(current_cfg, request).get(catalog)
        if current_choice is None or _search_fingerprint(current_cfg, job, current_choice) != fingerprint:
            raise HTTPException(409, "Search provider settings changed. Reopen matching.")
        if len(job.match_cache) >= 512:
            job.match_cache.pop(next(iter(job.match_cache)))
        job.match_cache[cache_key] = deepcopy(result)
        return result


@router.post("/{sid}/match-groups")
def save_group_matches(sid: str, payload: GroupMatches, request: Request):
    cfg = load_config() or {}
    with LOCK:
        job = _matching_job(sid, payload.revision, request, cfg)
        _require_idle_matching(job)
        groups = {g["id"]: g for g in _match_groups(job)}
        updated = deepcopy(job.raw)
        seen = set()
        changed = 0
        for edit in payload.edits:
            if edit.group_id in seen or edit.group_id not in groups:
                raise HTTPException(409, "The unresolved selection changed. Reopen matching.")
            seen.add(edit.group_id)
            ids = {key: value.strip() for key, value in edit.ids.items() if key in {"tmdb", "tvdb", "imdb"} and value.strip()}
            if not edit.title.strip() or not ids or any(not re.fullmatch(r"tt\d+" if key == "imdb" else r"[1-9]\d*", value) for key, value in ids.items()):
                raise HTTPException(400, "Enter a title and valid TMDb, TVDB or IMDb IDs.")
            group = groups[edit.group_id]
            kind = edit.media_type or ("episode" if group["item"]["type"] == "show" else "movie")
            conversion = (kind == "movie") != (group["item"]["type"] == "movie")
            selected = None
            if conversion:
                if kind != "movie":
                    raise HTTPException(400, "Set season and episode numbers on an individual recovered item.")
                choice = _match_catalogs(cfg, request).get(edit.catalog)
                if choice is None:
                    raise HTTPException(400, "Search and select a movie match before saving.")
                cache_key = json.dumps([_search_fingerprint(cfg, job, choice), edit.catalog, "movie",
                                        edit.match_query.strip().casefold(), _search_language(choice, edit.language)])
                selected = next((candidate for candidate in job.match_cache.get(cache_key, {}).get("results", [])
                                 if candidate.get("type") == "movie" and not candidate.get("mapping_unavailable")
                                 and {k: str(v) for k, v in candidate.get("ids", {}).items() if k in {"tmdb", "tvdb", "imdb"}} == ids), None)
                if selected is None:
                    raise HTTPException(400, "Search again and select a movie match before saving.")
            for row_id in groups[edit.group_id]["row_ids"]:
                raw = updated[int(row_id)]
                item = raw["item"]
                if selected is not None:
                    origins = sorted(set(item.get(TYPE_ORIGINS) or []) | event_identities(item))
                    item = {key: item[key] for key in ("watched_at", "watched") if key in item}
                    item.update(type="movie", year=selected.get("year"))
                    if origins:
                        item[TYPE_ORIGINS] = origins
                    raw["item"] = item
                valid = True
                if item["type"] == "episode":
                    item.update(ids={}, show_ids=dict(ids), series_title=edit.title.strip())
                    valid = item.get("season") is not None and item.get("episode") is not None
                else:
                    item["ids"] = dict(ids)
                item["title"] = edit.title.strip()
                raw.update(recovery_valid=valid, recovery_requires_review=False, recovery_manual_match=True, recovery_match="Confirmed bulk match")
            changed += groups[edit.group_id]["recovery_count"]
        candidate = replace(job, raw=updated, rows=[])
        _shape(candidate, cfg)
        edited = {edit.group_id for edit in payload.edits}
        candidate.suggestions = {key: value for key, value in job.suggestions.items() if key not in edited}
        _save_review(job, candidate)
        return dict(**job.public(), matched_events=changed)


@router.post("/{sid}/match")
def match(sid: str, payload: Match, request: Request):
    cfg = load_config() or {}
    with LOCK:
        job = _matching_job(sid, payload.revision, request, cfg)
        _require_idle_matching(job)
        row = next((r for r in job.rows if r["id"] == payload.row_id), None)
        if row is None:
            raise HTTPException(404, "Watch event not found")
        ids = {k: getattr(payload, k).strip() for k in ("tmdb", "tvdb", "imdb") if getattr(payload, k).strip()}
        if not ids or any(not re.fullmatch(r"tt\d+" if k == "imdb" else r"[1-9]\d*", value) for k, value in ids.items()):
            raise HTTPException(400, "Enter a valid TMDb, TVDB or IMDb ID.")
        kind = payload.media_type or row["media_type"]
        conversion = kind != row["media_type"]
        selected = None
        if conversion:
            choice = _match_catalogs(cfg, request).get(payload.catalog)
            if choice is None:
                raise HTTPException(400, "Search and select a match for the new media type.")
            entity = "movie" if kind == "movie" else "show"
            cache_key = json.dumps([_search_fingerprint(cfg, job, choice), payload.catalog, entity,
                                    payload.match_query.strip().casefold(), _search_language(choice, "en-US")])
            selected = next((candidate for candidate in job.match_cache.get(cache_key, {}).get("results", [])
                             if candidate.get("type") == entity and not candidate.get("mapping_unavailable")
                             and {k: str(v) for k, v in candidate.get("ids", {}).items() if k in {"tmdb", "tvdb", "imdb"}} == ids), None)
            if selected is None:
                raise HTTPException(400, "Search again and select a match for the new media type before saving.")
        if kind == "episode" and (payload.season is None or payload.episode is None):
            raise HTTPException(400, "Enter season and episode numbers.")
        updated = deepcopy(job.raw)
        for row_id in row["recovery_row_ids"]:
            raw = updated[int(row_id)]
            item = raw["item"]
            if conversion:
                origins = sorted(set(item.get(TYPE_ORIGINS) or []) | event_identities(item))
                item = {key: item[key] for key in ("watched_at", "watched") if key in item}
                item.update(type=kind, year=selected.get("year") if selected else None)
                if origins:
                    item[TYPE_ORIGINS] = origins
                raw["item"] = item
            if kind == "episode":
                item.update(show_ids=dict(ids), ids={}, series_title=payload.title.strip(), season=payload.season, episode=payload.episode)
            else:
                item["ids"] = dict(ids)
            item["title"] = payload.title.strip()
            raw.update(recovery_valid=True, recovery_requires_review=False, recovery_manual_match=True, recovery_match="Manually matched")
        candidate = replace(job, raw=updated, rows=[])
        _shape(candidate, cfg)
        _save_review(job, candidate)
        return job.public()


@router.post("/{sid}/accept-title-matches")
def accept_title_matches(sid: str, payload: AcceptTitleMatches, request: Request):
    cfg = load_config() or {}
    with LOCK:
        job = _matching_job(sid, payload.revision, request, cfg)
        _require_idle_matching(job)
        candidate = replace(job, raw=deepcopy(job.raw), rows=[])
        _shape(candidate, cfg)
        matches = importer._filtered_rows(candidate.rows, features={"history"}, media_types={"movie", "episode"},
                                          status="needs_review", q=payload.q)
        for row in matches:
            for row_id in row["recovery_row_ids"]:
                candidate.raw[int(row_id)].update(recovery_requires_review=False, recovery_match="Confirmed title match")
        _shape(candidate, cfg)
        _save_review(job, candidate)
        return dict(**job.public(), accepted=len(matches))


@router.post("/{sid}/commit")
def commit(sid: str, payload: Commit, request: Request):
    from api import syncAPI
    cfg = load_config() or {}
    rt = syncAPI._rt()
    with LOCK, rt[2]:
        job = _job(sid, request, cfg)
        _require_idle_matching(job)
        if job.status != "review" or payload.revision != job.revision:
            raise HTTPException(409, "The recovery changed. Reload the preview.")
        if syncAPI._is_sync_running():
            raise HTTPException(409, "Another sync is running. Wait before importing.")
        if job.target_hash and job.target_hash != _target_hash(cfg, job.target):
            raise HTTPException(409, "Tracker settings changed. Start a new recovery scan.")
        if job.source_hash != _job_source_hash(cfg, job):
            raise HTTPException(409, ("Connection" if job.tautulli or job.tracearr else "Plex") + " settings changed. Start a new recovery scan.")
        if normalize_instance_id(payload.target_instance) != job.target or payload.import_id != sid:
            raise HTTPException(400, "The import destination changed. Start a new preview.")
        _reconcile_receipt(job, cfg)
        _shape(job, cfg)
        job.restored = False
        args = payload.model_dump(exclude={"revision"})
        args.update(features=["history"], media_types=["movie", "episode"], include_existing=False)
        explicit = set(payload.row_ids)
        excluded = set(payload.excluded_row_ids)
        bulk = "same_watch" if payload.status == "same_watch" else "ready"
        selected = [r for r in importer._filtered_rows(job.rows, features={"history"}, media_types={"movie", "episode"}, status=payload.status, q=payload.q)
                    if r["id"] not in excluded
                    and ((r["status"] == bulk and (payload.mode != "selected" or r["id"] in explicit))
                         or (r["status"] in ("needs_review", "same_watch") and r["id"] in explicit))]
        selected = [event for row in selected for event in row["recovery_events"]
                    if event["status"] == "ready" or row["id"] in explicit
                    or (payload.mode != "selected" and row["status"] == "same_watch" == bulk)]
        titles: dict[str, dict[str, Any]] = {}
        for row in selected:
            identity = importer._key_for("history", row["item"])
            previous = titles.get(identity)
            if previous is None or (history_epoch_from_value(row["item"].get("watched_at")) or 0) > (history_epoch_from_value(previous["item"].get("watched_at")) or 0):
                titles[identity] = row
            if previous is not None:
                origins = type_origins({"previous": previous["item"], "current": row["item"]})
                if origins:
                    winner = titles[identity]
                    titles[identity] = {**winner, "item": {**winner["item"], TYPE_ORIGINS: sorted(origins)}}
                sources = plex_origins({"previous": previous["item"], "current": row["item"]})
                if sources:
                    winner = titles[identity]
                    titles[identity] = {**winner, "item": {**winner["item"], PLEX_ORIGINS: sorted(sources)}}
        selected = list(titles.values())
        job.pending_receipt = [row["key"] for row in selected]
        _save_job(job, raw=True)
        approved = [{**r, "status": "ready"} for r in selected]
        importer._PREVIEWS[job.id] = dict(created_at=time.time(), owner=importer.preview_owner(request), target_instance=job.target, rows=approved,
                                        recovery_target_hash=job.target_hash or _target_hash(cfg, job.target),
                                        local_history_type_origins=True, local_plex_history_origins=True)
        args.update(mode="ready", row_ids=[], excluded_row_ids=[], status="all", q="")
        try:
            result = importer.api_import_commit(importer.ImportCommitRequest(**args), request=request)
        finally:
            importer._PREVIEWS.pop(job.id, None)
        _reconcile_receipt(job, cfg)
        _shape(job, cfg)
        job.revision += 1
        _save_job(job, raw=True)
        return dict(**result, revision=job.revision, receipt_id=job.id, imported_keys=job.receipt)


@router.get("/{sid}/receipt")
def receipt(sid: str, request: Request):
    cfg = load_config() or {}
    with LOCK:
        job = _job(sid, request, cfg)
        _reconcile_receipt(job, cfg)
        return dict(provider="CROSSWATCH", instance=job.target, feature="history", keys=list(job.receipt))
