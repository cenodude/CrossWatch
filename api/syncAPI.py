# /api/syncAPI.py
# CrossWatch - Synchronization API for multiple services
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Literal, cast
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from datetime import datetime, timezone, date
from contextlib import contextmanager
from copy import deepcopy

import dataclasses as _dc, importlib, inspect, json, os, re, shlex, shutil, sqlite3, threading, time, uuid
import asyncio

from fastapi import APIRouter, Body, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel
from cw_platform.modules_registry import get_sync_module_path_by_name, sync_provider_names, sync_provider_supports_feature
from cw_platform.access_policy import filter_pairs_for_profile, filter_pairs_for_user, managed_profile_id, managed_profile_instances, pair_ids_for_user, request_user, requested_assign_profile, user_can_access_pair
from cw_platform.identity_links import clean_identity_map
from cw_platform.provider_instances import DEFAULT_OVERVIEW_SCOPE, list_user_profiles, normalize_overview_scope, normalize_user_profile_id
from cw_platform.provider_usage import find_pair_schedule_usage, pair_conflict_payload
from cw_platform.local_db.legacy_files import LAST_SYNC_JSON
from cw_platform.memory_release import clear_caches, release_memory
from cw_platform.reason_labels import friendly_reason, reason_hint, reason_message
from cw_platform.run_control import (
    SYNC_MEMORY_ERROR,
    SyncCancelled,
    cancel_requested,
    cancel_state,
    clear_cancel,
    clear_queue_stop,
    request_cancel,
)
from cw_platform.value_coercion import coerce_bool
from services.scheduler_webhooks import notify_scheduler_webhook, resolve_completion_event
from services import run_summary

__all__ = ["router", "_is_sync_running", "_load_state", "_find_state_path"]

router = APIRouter(prefix="/api", tags=["synchronization"])


def _public_error(message: str = "operation_failed") -> str:
    return str(message or "operation_failed")

def _env():
    from cw_platform.config_base import load_config, save_config
    return load_config, save_config

def _rt():
    import sys, importlib
    m = sys.modules.get("crosswatch") or sys.modules.get("__main__")
    if m is None or not hasattr(m, "LOG_BUFFERS"):
        m = importlib.import_module("crosswatch")
    return (
        m.LOG_BUFFERS,      # 0
        m.RUNNING_PROCS,    # 1
        m.SYNC_PROC_LOCK,   # 2
        None,               # 3
        (),                 # 4
        None,               # 5
        m.REPORT_DIR,       # 6
        m.strip_ansi,       # 7
        m._append_log,      # 8
        m.minimal,          # 9
        m.canonical_key,    # 10
    )


FEATURE_KEYS = ["watchlist", "ratings", "history", "playlists", "progress", "collection"]
_ALLOWED_RATING_TYPES: tuple[str, ...] = ("movies", "shows", "seasons", "episodes")
_ALLOWED_RATING_MODES: tuple[str, ...] = ("only_new", "from_date", "all")
_ALLOWED_COLLECTION_TYPES: tuple[str, ...] = ("movies", "shows", "seasons", "episodes")

def _normalize_progress_block(v: dict | bool | None) -> dict:
    if isinstance(v, bool):
        return {
            "enable": coerce_bool(v),
            "add": coerce_bool(v),
            "remove": False,
            "min_seconds": 60,
            "delta_seconds": 30,
            "max_percent": 95,
            "propagate_timestamp_updates": False,
        }

    d = dict(v or {})
    d["enable"] = coerce_bool(d.get("enable", d.get("enabled", False)))
    d["add"] = coerce_bool(d.get("add", True), True)
    d["remove"] = coerce_bool(d.get("remove", False))

    def _i(x: Any, default: int) -> int:
        try:
            if x is None:
                return int(default)
            return int(float(x))
        except Exception:
            return int(default)

    def _f(x: Any, default: float) -> float:
        try:
            if x is None:
                return float(default)
            return float(x)
        except Exception:
            return float(default)

    min_s = _i(d.get("min_seconds", d.get("minSeconds")), 60)
    delta_s = _i(d.get("delta_seconds", d.get("deltaSeconds")), 30)
    max_p = _f(d.get("max_percent", d.get("maxPercent")), 95)

    d["min_seconds"] = max(0, min_s)
    d["delta_seconds"] = max(0, delta_s)
    d["max_percent"] = float(min(100.0, max(0.0, max_p)))
    d["replay_enabled"] = coerce_bool(d.get("replay_enabled", False))
    tolerance = _i(d.get("timestamp_tolerance_seconds"), 30)
    d["timestamp_tolerance_seconds"] = max(0, min(300, tolerance))
    d["propagate_timestamp_updates"] = coerce_bool(
        d.get("propagate_timestamp_updates", d.get("propagateTimestampUpdates", False))
    )
    d["continue_watching_removals"] = coerce_bool(d.get("continue_watching_removals", False))

    # Strip legacy keys if present.
    for kk in ("minSeconds", "deltaSeconds", "maxPercent", "enabled"):
        d.pop(kk, None)

    return d

def _normalize_ratings_block(v: dict | bool | None) -> dict:
    if isinstance(v, bool):
        return {
            "enable": coerce_bool(v), "add": coerce_bool(v), "remove": False,
            "types": ["movies", "shows"], "mode": "only_new", "from_date": "",
        }

    d = dict(v or {})
    d["enable"] = coerce_bool(d.get("enable", d.get("enabled", False)))
    d["add"] = coerce_bool(d.get("add", True), True)
    d["remove"] = coerce_bool(d.get("remove", False))

    t = d.get("types", [])
    if isinstance(t, str):
        t = [t]
    t_norm = [str(x).strip().lower() for x in t if isinstance(x, str)]
    if "all" in t_norm:
        d["types"] = list(_ALLOWED_RATING_TYPES)
    else:
        keep = [x for x in _ALLOWED_RATING_TYPES if x in t_norm]
        d["types"] = keep or ["movies", "shows"]

    mode = str(d.get("mode", "only_new")).strip().lower()
    d["mode"] = mode if mode in _ALLOWED_RATING_MODES else "only_new"

    fd = str(d.get("from_date", "") or "").strip()
    if d["mode"] == "from_date":
        try:
            iso = date.fromisoformat(fd).isoformat()
            if date.fromisoformat(iso) > date.today():
                d["mode"], d["from_date"] = "only_new", ""
            else:
                d["from_date"] = iso
        except Exception:
            d["mode"], d["from_date"] = "only_new", ""
    else:
        d["from_date"] = ""

    return d

def _normalize_collection_block(v: dict | bool | None) -> dict:
    if isinstance(v, bool):
        return {
            "enable": coerce_bool(v), "add": coerce_bool(v), "remove": False,
            "types": ["movies"],
        }

    d = dict(v or {})
    d["enable"] = coerce_bool(d.get("enable", d.get("enabled", False)))
    d["add"] = coerce_bool(d.get("add", True), True)
    d["remove"] = coerce_bool(d.get("remove", False))

    t = d.get("types", [])
    if isinstance(t, str):
        t = [t]
    t_norm = [str(x).strip().lower() for x in t if isinstance(x, str)]
    if "all" in t_norm:
        d["types"] = list(_ALLOWED_COLLECTION_TYPES)
    else:
        keep = [x for x in _ALLOWED_COLLECTION_TYPES if x in t_norm]
        d["types"] = keep or ["movies"]

    return d

def _normalize_remove_mode(raw: Any) -> str | None:
    mode = str(raw or "").strip().lower()
    if not mode:
        return None
    return "mirror" if mode == "mirror" else "source_deletes"

def _normalize_features(f: dict | None) -> dict:
    f = dict(f or {})
    for k in FEATURE_KEYS:
        v = f.get(k)
        if k == "ratings":
            f[k] = _normalize_ratings_block(v)
        elif k == "collection":
            f[k] = _normalize_collection_block(v)
        elif k == "progress":
            if isinstance(v, (bool, dict)):
                f[k] = _normalize_progress_block(v)
        elif isinstance(v, bool):
            f[k] = {"enable": coerce_bool(v), "add": coerce_bool(v), "remove": False}
        elif isinstance(v, dict):
            v["enable"] = coerce_bool(v.get("enable", True), True)
            v["add"] = coerce_bool(v.get("add", True), True)
            v["remove"] = coerce_bool(v.get("remove", False))
        if k == "history" and isinstance(f.get(k), dict):
            f[k]["rewatches"] = coerce_bool(f[k].get("rewatches", False))
            if "use_source_status" in f[k]:
                f[k]["use_source_status"] = coerce_bool(f[k].get("use_source_status", False))
            if "undated_as_today" in f[k]:
                f[k]["undated_as_today"] = coerce_bool(f[k].get("undated_as_today", False))
            if "update_all_copies" in f[k]:
                f[k]["update_all_copies"] = coerce_bool(f[k].get("update_all_copies", False))
        if k in ("history", "ratings", "progress", "watchlist") and isinstance(f.get(k), dict) and "library_only" in f[k]:
            f[k]["library_only"] = coerce_bool(f[k].get("library_only", False))
        if k in ("history", "progress", "ratings") and isinstance(f.get(k), dict):
            f[k]["include_specials"] = coerce_bool(f[k].get("include_specials", True), True)
        if isinstance(f.get(k), dict) and "remove_mode" in f[k]:
            mode = _normalize_remove_mode(f[k].get("remove_mode"))
            if mode is None:
                f[k].pop("remove_mode", None)
            else:
                f[k]["remove_mode"] = mode
        if isinstance(f.get(k), dict) and ("use_anime_mapping" in f[k] or "anime_only_sync" in f[k]):
            use_map = coerce_bool(f[k].get("use_anime_mapping", False))
            f[k]["use_anime_mapping"] = use_map
            f[k]["anime_only_sync"] = coerce_bool(f[k].get("anime_only_sync", False)) if use_map else False
    return f

def _playlist_managed_pair(pair: Mapping[str, Any] | None) -> bool:
    feats = pair.get("features") if isinstance(pair, Mapping) else None
    pl = feats.get("playlists") if isinstance(feats, Mapping) else None
    return str(pl.get("managed_by") if isinstance(pl, Mapping) else "").strip().lower() == "playlists"

def _enforce_pair_feature_constraints(pair: dict[str, Any]) -> None:
    from cw_platform.path_matching import pair_enabled

    pair["path_matching"] = pair_enabled(pair)
    src = str(pair.get("source") or "").strip().upper()
    dst = str(pair.get("target") or "").strip().upper()
    feats = pair.get("features")
    if not isinstance(feats, dict) or not feats:
        return

    # Progress/ratings are only supported between providers that expose the feature via sync OPS.
    if not sync_provider_supports_feature(src, "progress") or not sync_provider_supports_feature(dst, "progress"):
        feats.pop("progress", None)
    if not sync_provider_supports_feature(src, "ratings") or not sync_provider_supports_feature(dst, "ratings"):
        feats.pop("ratings", None)
    if "collection" in feats:
        collection_sources = {"PLEX", "EMBY", "JELLYFIN", "SILO", "TOFA", "KODI", "TRAKT", "MDBLIST", "CROSSWATCH", "PUNCHPLAY", "FLOPPY", "SCROB", "FLICKLIST", "WETRAKR"}
        collection_targets = {"TRAKT", "MDBLIST", "CROSSWATCH", "PUNCHPLAY", "FLOPPY", "SCROB", "FLICKLIST", "WETRAKR"}
        if src not in collection_sources or dst not in collection_targets or str(pair.get("mode") or "").strip().lower().startswith("two"):
            feats.pop("collection", None)
    raw_providers = pair.get("providers")
    providers: Mapping[str, Any] = raw_providers if isinstance(raw_providers, Mapping) else {}
    plex = next((v for k, v in providers.items() if str(k).strip().lower() == "plex"), None)
    plex_history = plex.get("history") if isinstance(plex, Mapping) else None
    if isinstance(plex_history, Mapping) and plex_history.get("discover_fallback") is True and isinstance(feats.get("history"), dict):
        feats["history"]["library_only"] = False

_DROPPED_SHOW_PROVIDERS = frozenset({"trakt", "mdblist", "simkl", "wetrakr", "flicklist", "crosswatch", "movieparadise", "bingebase"})


def _normalize_pair_providers(p: Any) -> dict[str, Any]:
    if not isinstance(p, dict):
        return {}
    out: dict[str, Any] = {}
    for k, v in p.items():
        key = str(k or "").strip().lower()
        if not key:
            continue
        if isinstance(v, bool):
            out[key] = {"strict_id_matching": coerce_bool(v)}
            continue
        if not isinstance(v, dict):
            continue
        blk: dict[str, Any] = {}
        if "strict_id_matching" in v:
            blk["strict_id_matching"] = coerce_bool(v.get("strict_id_matching"))
        if key == "jellyfin" and "targeted_lookup" in v:
            blk["targeted_lookup"] = coerce_bool(v.get("targeted_lookup"), True)
        if key in _DROPPED_SHOW_PROVIDERS:
            if "history_ignore_dropped_shows" in v:
                blk["history_ignore_dropped_shows"] = coerce_bool(v.get("history_ignore_dropped_shows"))
            mode = str(v.get("history_dropped_mode") or "").strip().lower()
            if mode in {"sync", "ignore", "tag"}:
                blk["history_dropped_mode"] = mode
        if key == "floppy" and "anime_library" in v:
            blk["anime_library"] = coerce_bool(v.get("anime_library"))
        for kk, vv in v.items():
            if kk in {"strict_id_matching", "history_ignore_dropped_shows", "history_dropped_mode"}:
                continue
            if key == "floppy" and kk == "anime_library":
                continue
            if key == "jellyfin" and kk == "targeted_lookup":
                continue
            blk[str(kk)] = vv
        if blk:
            out[key] = blk
    return out


def _cfg_pairs(cfg: dict[str, Any]) -> list[dict[str, Any]]:
    arr = cfg.get("pairs")
    if not isinstance(arr, list):
        arr = []
        cfg["pairs"] = arr
    return arr

def _gen_id(prefix: str = "pair") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def _norm_instance_id(v: Any) -> str:
    s = str(v or "").strip()
    return "default" if not s or s.lower() == "default" else s

# Orchestrator state loading
SUMMARY_LOCK = threading.Lock()
_PLAN_CHANGE_FIELDS = ("adds", "removes", "updates", "add_to_A", "add_to_B", "upd_to_A", "upd_to_B", "rem_from_A", "rem_from_B")
_APPLY_TRACKED_EVENTS = frozenset({
    "run:pair", "run:feature", "feature:done", "one:plan", "two:plan", "plan:selected",
    "apply:add:start", "apply:update:start", "apply:remove:start",
    "apply:add:progress", "apply:update:progress", "apply:remove:progress",
    "apply:add:done", "apply:update:done", "apply:remove:done",
})
SUMMARY: dict[str, Any] = {}

def _summary_reset() -> None:
    with SUMMARY_LOCK:
        SUMMARY.clear()
        SUMMARY.update(
            {
                "running": False,
                "current_pair": None,
                "started_at": None,
                "finished_at": None,
                "duration_sec": None,
                "cmd": "",
                "version": "",
                "emby_pre": None,
                "emby_post": None,
                "plex_pre": None,
                "simkl_pre": None,
                "trakt_pre": None,
                "jellyfin_pre": None,
                "mdblist_pre": None,
                "publicmetadb_pre": None,
                "tmdb_pre": None,
                "crosswatch_pre": None,
                "plex_post": None,
                "simkl_post": None,
                "trakt_post": None,
                "jellyfin_post": None,
                "mdblist_post": None,
                "publicmetadb_post": None,
                "tmdb_post": None,
                "crosswatch_post": None,
                "result": "",
                "exit_code": None,
                "cancel_requested": False,
                "cancelled": False,
                "timeline": {"start": False, "pre": False, "post": False, "done": False},
                "raw_started_ts": None,
                "_phase": {
                    "snapshot": {"total": 0, "done": 0, "final": False},
                    "apply": {"total": 0, "done": 0, "final": False},
                },
            }
        )

def _summary_set(k: str, v: Any) -> None:
    with SUMMARY_LOCK:
        SUMMARY[k] = v

def _summary_set_timeline(flag: str, value: bool = True) -> None:
    with SUMMARY_LOCK:
        SUMMARY.setdefault("timeline", {})
        SUMMARY["timeline"][flag] = value

def _summary_snapshot() -> dict[str, Any]:
    with SUMMARY_LOCK:
        return deepcopy(SUMMARY)

def _epoch_seconds(v: Any) -> int | None:
    if v in (None, ""):
        return None
    try:
        n = float(v)
        if n > 0:
            return int(n / 1000) if n > 1e12 else int(n)
    except Exception:
        pass
    try:
        s = str(v).strip()
        if not s:
            return None
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None

def _summary_has_run(snap: Mapping[str, Any]) -> bool:
    if snap.get("running") or snap.get("run_id") or snap.get("raw_started_ts"):
        return True
    if snap.get("started_at") or snap.get("finished_at") or snap.get("exit_code") is not None:
        return True
    tl = snap.get("timeline")
    return isinstance(tl, Mapping) and any(bool(v) for v in tl.values())

def _final_timeline(timeline: Any, *, finished: bool) -> dict[str, bool]:
    raw = timeline if isinstance(timeline, Mapping) else {}
    out = {
        "start": bool(raw.get("start") or raw.get("started")),
        "pre": bool(raw.get("pre") or raw.get("discovery") or raw.get("discovering")),
        "post": bool(raw.get("post") or raw.get("syncing") or raw.get("apply")),
        "done": bool(raw.get("done") or raw.get("finished") or raw.get("complete")),
    }
    if finished or out["done"]:
        out.update({"start": True, "pre": True, "post": True, "done": True})
    return out

def _final_phase(features: Any) -> dict[str, dict[str, Any]]:
    total = 0
    if isinstance(features, Mapping):
        for lane in features.values():
            if not isinstance(lane, Mapping):
                continue
            try:
                total += int(lane.get("added") or 0) + int(lane.get("removed") or 0) + int(lane.get("updated") or 0)
            except Exception:
                pass
    return {
        "snapshot": {"total": 1, "done": 1, "final": True},
        "apply": {"total": total, "done": total, "final": True},
    }

def _latest_report_summary() -> dict[str, Any] | None:
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.local_db.sync_reports import list_reports

        rows = list_reports(CONFIG, limit=1, feature_keys=FEATURE_KEYS, include_pair_summaries=True)
    except Exception:
        rows = []
    if not rows:
        return None
    row = dict(rows[0])
    finished = bool(row.get("finished_at") or row.get("exit_code") is not None)
    row["running"] = False
    if finished and row.get("exit_code") is None:
        row["exit_code"] = 0
    row["timeline"] = _final_timeline(row.get("timeline"), finished=finished)
    row["_phase"] = _final_phase(row.get("features"))
    return row

def _last_sync_summary() -> dict[str, Any] | None:
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.local_db import last_sync as sqlite_last_sync

        last = sqlite_last_sync.load_last_sync(CONFIG)
    except Exception:
        last = {}
    if not isinstance(last, Mapping) or not last:
        return None

    started = _epoch_seconds(last.get("started_at"))
    finished = _epoch_seconds(last.get("finished_at"))
    if not (started or finished):
        return None
    raw_result = last.get("result")
    result: Mapping[str, Any] = raw_result if isinstance(raw_result, Mapping) else {}
    exit_code = last.get("exit_code")
    if exit_code is None and finished:
        exit_code = 0
    out: dict[str, Any] = {
        "running": False,
        "run_id": str(last.get("run_id") or f"last-sync-{finished or started}"),
        "raw_started_ts": started,
        "started_at": started,
        "finished_at": finished,
        "duration_sec": last.get("duration_sec"),
        "result": raw_result or "",
        "exit_code": exit_code,
        "timeline": _final_timeline(last.get("timeline"), finished=bool(finished)),
        "features": {},
        "enabled": _lanes_enabled_defaults(),
        "_phase": _final_phase({}),
    }
    for key in ("added", "removed", "updated", "skipped", "unresolved", "errors", "blocked"):
        if key in result:
            out[f"{key}_last" if key in {"added", "removed", "updated"} else key] = result.get(key)
    return out

def _load_persisted_summary() -> dict[str, Any] | None:
    return _latest_report_summary() or _last_sync_summary()

def _summary_snapshot_for_response() -> dict[str, Any]:
    snap = _summary_snapshot()
    if _summary_has_run(snap):
        return snap
    persisted = _load_persisted_summary()
    if not persisted:
        return snap
    with SUMMARY_LOCK:
        if not _summary_has_run(SUMMARY):
            SUMMARY.clear()
            SUMMARY.update(persisted)
        return deepcopy(SUMMARY)

def _summary_stream_replay_start_index(buf: Sequence[Any], snap: Mapping[str, Any], *, log_visible: bool = True) -> int:
    if not log_visible:
        return len(buf or [])
    tl = snap.get("timeline") if isinstance(snap, Mapping) else {}
    running = bool(snap.get("running")) or str(snap.get("state") or "").lower() == "running"
    finished = bool(snap.get("exit_code") is not None or (isinstance(tl, Mapping) and tl.get("done")))
    return 0 if running and not finished else len(buf or [])

# Provider counts (pre/post) seeding for UI/report parity
def _seed_summary_provider_counts(phase: str) -> None:
    ph = str(phase or "").strip().lower()
    if ph not in ("pre", "post"):
        return
    try:
        with _PROVIDER_COUNTS_LOCK:
            counts = _refresh_summary_counts()
    except Exception:
        counts = _provider_count_defaults()
    if not isinstance(counts, dict):
        return
    _summary_set(f"provider_counts_{ph}", counts)
    if ph == "post":
        _summary_set("provider_counts", counts)
    for k, v in counts.items():
        key = str(k or "").strip().lower()
        if not key:
            continue
        try:
            _summary_set(f"{key}_{ph}", int(v or 0))
        except Exception:
            _summary_set(f"{key}_{ph}", 0)
    _summary_set_timeline(ph, True)

# Sync progress logging
def _slim_sync_log_obj(obj: Any) -> dict[str, Any] | None:
    if not isinstance(obj, dict):
        return None

    def _slim_counts(d: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if "ok" in d:
            out["ok"] = bool(d.get("ok"))
        if "attempted" in d:
            try:
                out["attempted"] = int(d.get("attempted") or 0)
            except Exception:
                out["attempted"] = 0
        conf = d.get("confirmed")
        if conf is None:
            conf = d.get("count")
        if conf is None:
            conf = d.get("added") or d.get("removed") or d.get("updated") or 0
        try:
            out["confirmed"] = int(conf or 0)
        except Exception:
            out["confirmed"] = 0
        return out

    ev = str(obj.get("event") or "")
    if ev == "ui:spotlight":
        return {}
    if ev in ("apply:unresolved", "status_mapping:skipped"):
        return {}
    if ev in ("archive:item_failures", "archive:item_successes"):
        return {}
    if ev == "debug" and str(obj.get("msg") or "") == "blocked.counts" and isinstance(obj.get("blackbox_items"), list):
        out = dict(cast(dict[str, Any], obj))
        out["blackbox_items"] = len(out["blackbox_items"])
        return out
    if ev == "feature:error" and obj.get("traceback"):
        out = dict(cast(dict[str, Any], obj))
        out.pop("traceback", None)
        return out
    if "confirmed_keys" in obj and not ev:
        return _slim_counts(cast(dict[str, Any], obj))

    _VERBOSE_RESULT_KEYS = ("confirmed_keys", "skipped_keys", "unresolved_keys", "skipped_reported")

    is_apply_done = ev.endswith(":done") and "apply:" in ev
    if is_apply_done:
        out = dict(cast(dict[str, Any], obj))
        res = out.get("result")
        if isinstance(res, dict):
            res2 = dict(cast(dict[str, Any], res))
            for k in _VERBOSE_RESULT_KEYS:
                res2.pop(k, None)
            out["result"] = res2
        out.pop("confirmed_keys", None)
        return out

    if "confirmed_keys" in obj or (isinstance(obj.get("result"), dict) and "confirmed_keys" in obj["result"]):
        out = dict(cast(dict[str, Any], obj))
        out.pop("confirmed_keys", None)
        res = out.get("result")
        if isinstance(res, dict):
            res2 = dict(cast(dict[str, Any], res))
            for k in _VERBOSE_RESULT_KEYS:
                res2.pop(k, None)
            out["result"] = res2
        return out

    return None

def _slim_sync_log_line(line: str) -> str:
    s = str(line or "")
    if not s.lstrip().startswith("{"):
        return s
    try:
        obj = json.loads(s)
    except Exception:
        return s
    out = _slim_sync_log_obj(obj)
    if out is None:
        return s
    if out == {}:
        return ""
    try:
        return json.dumps(out, ensure_ascii=False, separators=(",", ":"), default=str)
    except Exception:
        return s

def _sync_progress_ui(msg: str):
    rt = _rt()
    strip_ansi, _append_log = rt[7], rt[8]
    try:
        try:
            _parse_sync_line(strip_ansi(msg))
        except Exception as e:
            _append_log("SYNC", f"[!] progress-parse failed: {e}")
        slim = _slim_sync_log_line(msg)
        if str(slim or "").strip():
            _append_log("SYNC", slim)
    except Exception:
        pass


def _sync_version_line() -> None:
    try:
        from cw_platform.app_version import app_version
        from cw_platform.build_files import version_mark

        _sync_progress_ui(f"CrossWatch {app_version()}{version_mark()}")
    except Exception:
        pass


def _sync_exit(code: int) -> None:
    _sync_version_line()
    _sync_progress_ui(f"[SYNC] exit code: {code}")


def _item_sig_key(v: dict) -> str:
    rt = _rt()
    canonical_key = rt[10]
    try:
        return canonical_key(v)
    except Exception:
        ids = v.get("ids") or {}
        for k in ("tmdb", "imdb", "tvdb", "slug"):
            val = ids.get(k)
            if val:
                return f"{k}:{val}".lower()
        t = (str(v.get("title") or v.get("name") or "")).strip().lower()
        y = str(v.get("year") or v.get("release_year") or "")
        typ = (v.get("type") or "").lower()
        return f"{typ}|title:{t}|year:{y}"

def _spot_sig(it: dict) -> str:
    try:
        return _item_sig_key(it)
    except Exception:
        t = (str(it.get("title") or it.get("name") or it.get("key") or "")).strip().lower()
        y = str(it.get("year") or it.get("release_year") or "")
        typ = (it.get("type") or "").lower()
        return f"{typ}|title:{t}|year:{y}"

def _friendly_unresolved_reason(raw: Any) -> str:
    return friendly_reason(raw)

def _format_unresolved_line(it: Mapping[str, Any]) -> str:
    nested = it.get("item")
    if isinstance(nested, Mapping):
        merged = dict(nested)
        for field in ("reason", "hint", "feature", "provider"):
            if it.get(field) not in (None, ""):
                merged[field] = it.get(field)
        it = merged
    series = str(it.get("series_title") or it.get("show_title") or "").strip()
    title = str(it.get("title") or it.get("name") or "").strip()
    raw_reason = it.get("reason")
    message = reason_message(raw_reason, provider=it.get("provider"), feature=it.get("feature"))
    provider_hint = reason_hint(it.get("hint"), raw_reason)
    if provider_hint:
        message = reason_message(provider_hint, provider=it.get("provider"), feature=it.get("feature")) or message
        raw_reason = f"{raw_reason}; {provider_hint}"
    reason = f"{message} [{raw_reason}]" if message else _friendly_unresolved_reason(raw_reason)
    code = ""
    season = it.get("season")
    episode = it.get("episode")
    try:
        if season not in (None, "") and episode not in (None, ""):
            code = f"S{int(season):02d}E{int(episode):02d}"
    except Exception:
        code = ""
    head = series or title or "Unknown"
    if code:
        head = f"{head} - {code}"
    return f"{head} | {reason}"

def _unresolved_display_item(row: Mapping[str, Any]) -> Mapping[str, Any]:
    item = row.get("item")
    return item if isinstance(item, Mapping) else row

def _unresolved_display_key(row: Mapping[str, Any]) -> str:
    feature = str(row.get("feature") or "").strip().lower()
    item = _unresolved_display_item(row)
    if feature == "history":
        try:
            from cw_platform.history_events import history_sync_key

            key = str(history_sync_key(item, row.get("_cw_event_key") or row.get("key"), event_mode=False) or "").strip()
            if key:
                return key
        except Exception:
            pass
    try:
        from cw_platform.id_map import canonical_key

        key = str(canonical_key(item) or "").strip()
        if key:
            return key
    except Exception:
        pass
    line = _format_unresolved_line(row).rsplit("|", 1)[0].strip().lower()
    return line or repr(sorted((str(k), repr(v)) for k, v in item.items()))

def _unresolved_display_score(row: Mapping[str, Any]) -> int:
    item = _unresolved_display_item(row)
    typ = str(item.get("type") or "").strip().lower()
    reason = str(row.get("reason") or row.get("hint") or row.get("error") or "").strip().lower()
    if typ == "episode" and ("episode" in reason or "episodes" in reason):
        return 4
    if typ == "episode" and ("show" in reason or "shows" in reason):
        return 3
    if typ and typ in reason:
        return 3
    if reason:
        return 2
    return 1

def _dedupe_unresolved_for_display(items: Sequence[Any]) -> list[dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    scores: dict[str, int] = {}
    for raw in items or []:
        if not isinstance(raw, Mapping):
            continue
        row = dict(raw)
        key = _unresolved_display_key(row)
        score = _unresolved_display_score(row)
        if key not in out or score >= scores.get(key, 0):
            out[key] = row
            scores[key] = score
    return list(out.values())

def _emit_unresolved_details(total_unresolved: int | None = None) -> None:
    with SUMMARY_LOCK:
        items = list(SUMMARY.get("unresolved_items") or [])
        started = SUMMARY.get("raw_started_ts")
    if not items and started:
        try:
            from cw_platform.orchestrator._unresolved import load_unresolved_items
            items = load_unresolved_items(since=int(float(started)))
        except Exception:
            items = []
    if not items:
        return
    items = _dedupe_unresolved_for_display(items)
    seen: set[str] = set()
    lines: list[str] = []
    for it in items:
        if not isinstance(it, Mapping):
            continue
        line = _format_unresolved_line(it)
        sig = line.strip().lower()
        if not sig or sig in seen:
            continue
        seen.add(sig)
        lines.append(line)
    if not lines:
        return
    try:
        total = int(total_unresolved or 0)
    except Exception:
        total = 0
    cap = 25
    shown = lines[:cap]
    full_total = max(total, len(lines))
    if full_total > len(shown):
        _sync_progress_ui(f"[i] Unresolved item examples ({len(shown)} shown, {full_total} total):")
        for line in shown:
            _sync_progress_ui(f"[i] {line}")
        _sync_progress_ui("[i] ::CW_UNRESOLVED_MORE::")
    else:
        _sync_progress_ui(f"[i] Unresolved items ({len(shown)}):")
        for line in shown:
            _sync_progress_ui(f"[i] {line}")

def _run_pairs_thread_entry(run_id: str, overrides: dict | None = None, *, interactive: Any = None,
                            import_pair: Mapping[str, Any] | None = None) -> None:
    try:
        _run_pairs_thread(run_id, overrides, interactive=interactive, import_pair=import_pair)
    finally:
        with _STATE_CACHE_LOCK:
            _STATE_CACHE.update(key=None, data={}, checked_ts=0.0)
        with _TITLE_MAP_CACHE_LOCK:
            _TITLE_MAP_CACHE.update(key=None, key_map={}, id_map={})
        with _EP_META_CACHE_LOCK:
            _EP_META_CACHE.update(key=None, code_map={})
        try:
            from api.dashboardAPI import warm_dashboard_widgets

            warm_dashboard_widgets()
        except Exception:
            pass
        try:
            from api.profileAPI import warm_profile_indexes

            warm_profile_indexes()
        except Exception:
            pass

_SCHEDULER_TRIGGERS = {
    "standard": ("schedule", ()),
    "profile": ("profile_schedule", ("profile_id",)),
    "advanced": ("advanced_job", ("job_id",)),
    "advanced_workflow": ("workflow", ("workflow_id", "workflow_step_id")),
}


def _run_trigger(overrides: Mapping[str, Any], *, interactive: Any = None, import_pair: Mapping[str, Any] | None = None) -> dict[str, Any]:
    source = str(overrides.get("source") or "").strip().lower()
    if import_pair is not None or source == "tracker-import":
        return {"kind": "tracker_import"}
    if interactive is not None:
        return {"kind": "interactive"}
    if source == "scheduler_event":
        raw_event = overrides.get("trigger_event")
        event: Mapping[str, Any] = raw_event if isinstance(raw_event, Mapping) else {}
        return {
            "kind": "event_rule",
            "rule_id": str(overrides.get("scheduler_rule_id") or ""),
            "provider": str(event.get("provider") or ""),
            "event": str(event.get("event") or ""),
            "title": str(event.get("title") or ""),
        }
    if source == "scheduler":
        found = _SCHEDULER_TRIGGERS.get(str(overrides.get("scheduler_mode") or "").strip().lower())
        if found:
            kind, keys = found
            return {"kind": kind, **{key: str(overrides.get(key) or "") for key in keys}}
    return {"kind": "manual"}


def _run_pairs_thread(run_id: str, overrides: dict | None = None, *, interactive: Any = None,
                      import_pair: Mapping[str, Any] | None = None) -> None:
    rt = _rt()
    LOG_BUFFERS, _append_log, strip_ansi = rt[0], rt[8], rt[7]
    overrides = overrides or {}
    import_pair = dict(import_pair) if isinstance(import_pair, Mapping) else None
    scheduler_context = dict(overrides)
    scheduler_context["run_id"] = str(run_id)
    scheduler_webhook_cfg: dict[str, Any] | None = None
    scheduler_started = False
    was_cancelled = False
    from cw_platform.log_context import log_run_id
    from cw_platform.event_archive.recorder import run_trigger
    log_token = log_run_id.set(str(run_id))
    trigger_token = run_trigger.set(_run_trigger(overrides, interactive=interactive, import_pair=import_pair))
    archived_run = None
    run_totals: dict[str, int] = {}
    try:
        from services.log_archive import archive
        log_cfg = _env()[0]()
        requested = str(overrides.get("pair_id") or overrides.get("pair_scope") or "").strip()
        raw_log_scope = overrides.get("pair_scope_ids")
        scope = {str(value or '').strip() for value in raw_log_scope if str(value or '').strip()} if isinstance(raw_log_scope, list) else set()
        log_pairs = [{key: p.get(key) for key in ("id", "source", "source_instance", "src_instance", "target", "target_instance", "dst_instance", "mode", "features")}
                     for p in log_cfg.get("pairs", []) if isinstance(p, dict) and coerce_bool(p.get("enabled", True), True)
                     and (not requested or str(p.get("id")) == requested)
                     and (not scope or str(p.get("id") or '').strip() in scope)]
        if import_pair:
            log_pairs = [{key: import_pair.get(key) for key in ("id", "source", "source_instance", "target", "target_instance", "mode", "features")}]
        archived_run = archive().start(str(run_id), log_pairs)
    except Exception:
        pass
    current = threading.current_thread()
    if getattr(current, "_cw_preview", (None,))[0] == str(run_id):
        delattr(current, "_cw_preview")
    _summary_reset()
    _summary_set("run_id", str(run_id))
    LOG_BUFFERS["SYNC"] = []
    _summary_set("cancel_requested", cancel_requested(run_id))
    _sync_progress_ui("::CLEAR::")
    _sync_progress_ui(f"SYNC start: orchestrator pairs run_id={run_id}")
    _sync_version_line()

    pair_scope = (
        os.getenv("CW_PAIR_KEY")
        or os.getenv("CW_PAIR_SCOPE")
        or os.getenv("CW_SYNC_PAIR")
        or os.getenv("CW_PAIR")
    )
    pair_src = os.getenv("CW_PAIR_SRC") or "SYNCAPI"
    pair_dst = os.getenv("CW_PAIR_DST") or "SYNCAPI"
    pair_mode = (os.getenv("CW_PAIR_MODE") or "run").strip().lower()

    def _totals_from_log(buf: list[str]) -> dict:
        t = {"attempted": 0, "added": 0, "removed": 0, "updated": 0, "skipped": 0, "unresolved": 0, "errors": 0, "blocked": 0}
        for line in buf or []:
            s = strip_ansi(line).strip()
            if not s.startswith("{"):
                continue
            try:
                o = json.loads(s)
            except Exception:
                continue

            ev = str(o.get("event") or "")
            if ev == "apply:add:done":
                t["attempted"] += int(o.get("attempted", 0))
                t["skipped"] += int(o.get("skipped", 0))
                t["unresolved"] += int(o.get("unresolved", 0))
                t["errors"] += int(o.get("errors", 0))
                t["added"] += int(o.get("added", o.get("count", 0)) or 0)

            elif ev == "apply:remove:done":
                t["attempted"] += int(o.get("attempted", 0))
                t["skipped"] += int(o.get("skipped", 0))
                t["unresolved"] += int(o.get("unresolved", 0))
                t["errors"] += int(o.get("errors", 0))
                t["removed"] += int(o.get("removed", o.get("count", 0)) or 0)

            elif ev == "apply:update:done":
                t["attempted"] += int(o.get("attempted", 0))
                t["skipped"] += int(o.get("skipped", 0))
                t["unresolved"] += int(o.get("unresolved", 0))
                t["errors"] += int(o.get("errors", 0))
                t["updated"] += int(o.get("updated", o.get("count", 0)) or 0)

            elif ev == "debug":
                msg = str(o.get("msg") or "")
                if msg == "manual.blocks":
                    t["blocked"] += int(o.get("adds_blocked", 0) or 0) + int(o.get("removes_blocked", 0) or 0)
                elif msg == "blocked.manual":
                    t["blocked"] += int(o.get("blocked_items", o.get("blocked_keys", 0)) or 0)
                elif msg == "blocked.counts":
                    t["blocked"] += int(o.get("blocked_blackbox", 0) or 0) + int(o.get("blocked_manual", 0) or 0)

            elif ev == "blocked.counts":
                t["blocked"] += int(o.get("blocked_blackbox", 0) or 0) + int(o.get("blocked_manual", 0) or 0)

            elif ev == "run:done":
                t["blocked"] = max(t["blocked"], int(o.get("blocked", 0) or 0))
                t["updated"] = max(t["updated"], int(o.get("updated", 0) or 0))
        return t

    try:
        load_config, _save = _env()
        cfg = load_config()
        if import_pair:
            cfg = {**cfg, "pairs": [dict(import_pair)]}
        if interactive is not None:
            from cw_platform.orchestrator._interactive import config_fingerprint

            if config_fingerprint(cfg) != interactive.config_hash:
                return
            if not interactive.preview and interactive.override_dry_run:
                cfg = {**cfg, "sync": {**(cfg.get("sync") or {}), "dry_run": False}}
        scheduler_webhook_cfg = cfg if isinstance(cfg, dict) else {}

        scheduler_started = True
        try:
            notify_scheduler_webhook(
                scheduler_webhook_cfg,
                "start",
                scheduler_context,
                _summary_snapshot(),
                log_fn=lambda msg: _append_log("SYNC", msg),
            )
        except Exception:
            pass

        req_pair_id = ""
        try:
            req_pair_id = str((overrides or {}).get("pair_id") or (overrides or {}).get("pair_scope") or "").strip()
        except Exception:
            req_pair_id = ""
        req_pair_ids: set[str] = set()
        try:
            raw_scope = (overrides or {}).get("pair_scope_ids")
            if isinstance(raw_scope, list):
                req_pair_ids = {str(value or "").strip() for value in raw_scope if str(value or "").strip()}
        except Exception:
            req_pair_ids = set()

        pair_scope_ids: set[str] = set(req_pair_ids)

        if req_pair_ids:
            _summary_set("pair_scope_ids", sorted(req_pair_ids))

        if req_pair_id:
            if req_pair_ids and req_pair_id not in req_pair_ids:
                _sync_progress_ui(f"[!] Pair not found or disabled: {req_pair_id}")
                _sync_exit(1)
                return
            pair = next((p for p in (cfg.get("pairs") or []) if str(p.get("id") or "") == req_pair_id), None)
            if not pair or not coerce_bool(pair.get("enabled", True), True):
                _sync_progress_ui(f"[!] Pair not found or disabled: {req_pair_id}")
                _sync_exit(1)
                return
            pair_scope_ids = {req_pair_id}
            pair_scope = req_pair_id
            pair_src = str(pair.get("source") or pair_src)
            pair_dst = str(pair.get("target") or pair_dst)
            pair_mode = str(pair.get("mode") or pair_mode).strip().lower() or pair_mode
            _summary_set("pair_scope_ids", [req_pair_id])
            _sync_progress_ui(f"[i] Running single pair: {pair_src} → {pair_dst} ({req_pair_id})")

        def _pair_has_enabled_features(p: dict) -> bool:
            fmap = p.get("features") or {}
            for _, fcfg in (fmap.items() or []):
                if isinstance(fcfg, bool) and fcfg:
                    return True
                if isinstance(fcfg, dict) and coerce_bool(fcfg.get("enable", True), True):
                    return True
            return False

        pairs_for_run = [
            p for p in (cfg.get("pairs") or [])
            if isinstance(p, dict)
            and (not pair_scope_ids or str(p.get("id") or "") in pair_scope_ids)
        ]

        from cw_platform.orchestrator._pairs import expand_sync_user_pairs
        summary_pairs = expand_sync_user_pairs({**cfg, "pairs": [p for p in pairs_for_run if coerce_bool(p.get("enabled", True), True)]})
        with SUMMARY_LOCK:
            run_summary.initialize(SUMMARY, summary_pairs)

        for pair in pairs_for_run:
            if not coerce_bool(pair.get("enabled", True), True):
                continue
            if "features" in pair and not _pair_has_enabled_features(pair):
                src = pair.get("source") or "?"
                dst = pair.get("target") or "?"
                pid = pair.get("id") or ""
                _sync_progress_ui(
                    f"[!] Pair {src} → {dst} ({pid}) has no enabled features; it will not transfer any data."
                )

        dry = coerce_bool((cfg.get("sync") or {}).get("dry_run", False)) or coerce_bool((overrides or {}).get("dry_run"))
        runtime_cfg = cfg.get("runtime") or {}
        sync_cfg = cfg.get("sync") or {}
        write_state_json = coerce_bool(
            sync_cfg.get("write_state_json", runtime_cfg.get("write_state_json", True)),
            True,
        ) and not import_pair

        def report_progress(line):
            _sync_progress_ui(line)
            if interactive is not None and interactive.on_progress is not None:
                interactive.on_progress(line)

        from services.sync_execution import execute, process_enabled, review_request

        scope = (_sanitize_scope(pair_scope), pair_src, pair_dst, pair_mode) if pair_scope else None
        job = dict(run_id=str(run_id), config=cfg, dry_run=dry, pair_scope_ids=sorted(pair_scope_ids),
                   write_state_json=write_state_json, scope=scope, trigger=run_trigger.get())
        if process_enabled(cfg):
            from services.sync_supervisor import supervise

            job["review"] = review_request(interactive)
            try:
                result = supervise(job, report_progress, _append_log, interactive)
            finally:
                clear_caches(after_worker=True)
                release_memory()
        else:
            from cw_platform.local_db.operation_lock import exclusive_operation

            with exclusive_operation(kind="sync", grace=0.1):
                try:
                    result = execute(job, report_progress, interactive)
                finally:
                    clear_caches()
                    release_memory()
        if interactive is not None:
            interactive.result = result

        if coerce_bool(result.get("cancelled")) or cancel_requested(run_id):
            was_cancelled = True
            _summary_set("cancelled", True)
            _sync_progress_ui("[!] Sync cancelled - already applied changes were kept.")

        if not write_state_json:
            _append_log("SYNC", "[i] State persistence disabled; state-backed stats skipped.")

        totals = _totals_from_log(list(LOG_BUFFERS.get("SYNC") or []))

        def _merge_total(key: str) -> int:
            v_result = int(result.get(key) or 0)
            v_log = int(totals.get(key) or 0)
            return max(v_result, v_log)

        def _merge_unresolved_total() -> int:
            if "unresolved" in result:
                try:
                    return int(result.get("unresolved") or 0)
                except Exception:
                    return 0
            with SUMMARY_LOCK:
                items = list(SUMMARY.get("unresolved_items") or [])
            deduped = _dedupe_unresolved_for_display(items)
            if deduped:
                return len(deduped)
            return int(totals.get("unresolved") or 0)

        added = _merge_total("added")
        removed = _merge_total("removed")
        updated = _merge_total("updated")
        skipped = _merge_total("skipped")
        unresolved = _merge_unresolved_total()
        errors = _merge_total("errors")
        blocked = _merge_total("blocked")
        run_totals.update(added=added, removed=removed, updated=updated)
        guards = [dict(row) for row in (result.get("guards") or []) if isinstance(row, Mapping)]
        guarded = len(guards)
        for key, value in (("skipped", skipped), ("unresolved", unresolved), ("errors", errors), ("blocked", blocked),
                           ("guarded", guarded), ("guards", guards)):
            _summary_set(key, value)
        extra = f", Total blocked: {blocked}, Total guarded: {guarded}"
        for row in guards:
            _sync_progress_ui(f"[!] Guard {row.get('guard')}: {row.get('src')} to {row.get('dst')} {row.get('feature')}, "
                              f"provider {row.get('provider')}, {row.get('op')} held {row.get('count')}")

        _sync_progress_ui(
            f"[i] {'Cancelled' if was_cancelled else 'Done'}. Total added: {added}, Total removed: {removed}, Total updated: {updated}, "
            f"Total skipped: {skipped}, Total unresolved: {unresolved}, Total errors: {errors}{extra}"
        )
        if unresolved > 0:
            try:
                _emit_unresolved_details(unresolved)
            except Exception:
                pass
        _sync_exit(0)
    except SyncCancelled:
        if interactive is not None:
            interactive.result = {"ok": False, "cancelled": True}
        was_cancelled = True
        _summary_set("cancelled", True)
        _sync_progress_ui("[!] Sync cancelled - already applied changes were kept.")
        _sync_exit(0)
    except MemoryError:
        _summary_set("errors", max(1, int(_summary_snapshot().get("errors") or 0)))
        _sync_progress_ui(f"[!] {SYNC_MEMORY_ERROR}")
        _sync_exit(1)
        if interactive is not None:
            raise
    except Exception as e:
        _sync_progress_ui(f"[!] Sync error: {e}")
        _sync_exit(1)
    finally:
        try:
            snap = {**_summary_snapshot(), "run_totals": dict(run_totals)}
            exit_code = snap.get("exit_code")
            if exit_code is not None:
                event = resolve_completion_event(scheduler_webhook_cfg, snap)
                notify_scheduler_webhook(
                    scheduler_webhook_cfg,
                    event,
                    scheduler_context,
                    snap,
                    log_fn=lambda msg: _append_log("SYNC", msg),
                )
            elif scheduler_started:
                notify_scheduler_webhook(
                    scheduler_webhook_cfg,
                    "failure",
                    scheduler_context,
                    snap,
                    log_fn=lambda msg: _append_log("SYNC", msg),
                )
        except Exception:
            pass
        try:
            from services.scheduling import record_scheduler_item_run

            snap = _summary_snapshot()
            status = "cancelled" if was_cancelled else "failed" if snap.get("exit_code") not in (0, "0") or snap.get("errors") else "ok"
            record_scheduler_item_run(scheduler_context, status=status, duration_sec=snap.get("duration_sec"), counts=run_totals)
        except Exception:
            pass
        clear_cancel()
        if archived_run:
            try:
                snap = _summary_snapshot()
                outcome = "cancelled" if was_cancelled else "failed" if snap.get("exit_code") not in (0, "0") or snap.get("errors") else "issues" if snap.get("unresolved") or snap.get("blocked") or snap.get("guarded") else "completed"
                archive().finish(archived_run, outcome)
            except Exception:
                pass
        run_trigger.reset(trigger_token)
        log_run_id.reset(log_token)

def _lanes_enabled_defaults() -> dict[str, bool]:
    return {"watchlist": True, "ratings": True, "history": True, "progress": True, "playlists": True, "collection": True}

def _count_of(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0

def _run_fraction(phase: Mapping[str, Any]) -> float:
    planned = _count_of(phase.get("step_planned"))
    step = min(1.0, (_count_of(phase.get("step_settled")) + _count_of(phase.get("current"))) / planned) if planned else 0.0
    if phase.get("step_finished"):
        step = 1.0
    features = max(1, _count_of(phase.get("feature_count")))
    pairs = max(1, _count_of(phase.get("pair_count")))
    earlier = min(features - 1, max(0, _count_of(phase.get("feature_index")) - 1))
    return min(1.0, (max(0, _count_of(phase.get("pair_index")) - 1) + (earlier + step) / features) / pairs)

def _track_apply_progress(ev: str, o: Mapping[str, Any], target: dict[str, Any] | None = None) -> None:
    if ev not in _APPLY_TRACKED_EVENTS:
        return
    with SUMMARY_LOCK:
        target = SUMMARY if target is None else target
        phase = target.setdefault("_phase", {}).setdefault("apply", {"total": 0, "done": 0, "final": False})
        if ev == "run:pair":
            target["current_pair"] = {key: o[key] for key in ("pair_id", "src", "dst", "src_instance", "dst_instance", "mode") if key in o}
            features = o.get("features")
            phase.update(pair_index=_count_of(o.get("i")), pair_count=_count_of(o.get("n")), feature_count=len(features) if isinstance(features, list) else 1,
                         feature_index=0, step_planned=0, step_settled=0, step_finished=False, current=0)
        elif ev == "run:feature":
            if isinstance(target.get("current_pair"), dict):
                target["current_pair"]["feature"] = str(o.get("feature") or "")
            phase.update(feature_index=_count_of(o.get("i")), feature_count=_count_of(o.get("n")), step_planned=0, step_settled=0, step_finished=False, current=0)
        elif ev == "feature:done":
            phase["step_finished"] = True
        elif ev in ("one:plan", "two:plan"):
            planned = sum(_count_of(o.get(field)) for field in _PLAN_CHANGE_FIELDS)
            phase["total"] = _count_of(phase.get("total")) + planned
            phase["step_planned"] = _count_of(phase.get("step_planned")) + planned
        elif ev == "plan:selected":
            selected = _count_of(o.get("count"))
            phase["total"] = max(0, _count_of(phase.get("total")) - _count_of(phase.get("step_planned")) + selected)
            phase["step_planned"] = selected
        elif ev.endswith(":start"):
            phase["current"] = 0
        elif ev.endswith(":progress"):
            phase["current"] = _count_of(o.get("done"))
        else:
            finished = max(_count_of(o.get("attempted")), _count_of(o.get("count")))
            phase["settled"] = _count_of(phase.get("settled")) + finished
            phase["step_settled"] = _count_of(phase.get("step_settled")) + finished
            phase["current"] = 0
        phase["done"] = _count_of(phase.get("settled")) + _count_of(phase.get("current"))
        phase["progress"] = max(float(phase.get("progress") or 0.0), round(_run_fraction(phase), 4))

def _parse_sync_line(line: str) -> None:
    s = _rt()[7](line).strip()
    try:
        o = json.loads(s)
        if isinstance(o, dict) and o.get("event"):
            ev = str(o.get("event") or "")
            _track_apply_progress(ev, o)
            with SUMMARY_LOCK:
                pair_summary = run_summary.record_event(SUMMARY, o, merge=_merge_spotlight_items, resolve=_spotlight_items_from_keys)
            if pair_summary is not None:
                _track_apply_progress(ev, {**o, "i": 1, "n": 1} if ev == "run:pair" else o, pair_summary)
            if ev == "snapshot:start":
                _summary_set_timeline("pre", True)
            elif ev in ("apply:add:start", "apply:update:start", "apply:remove:start"):
                _summary_set_timeline("post", True)

            if ev in ("one:plan", "two:plan"):
                return

            if ev == "history:episode_identity":
                with SUMMARY_LOCK:
                    SUMMARY.setdefault("notices", []).append(str(o.get("reason") or ""))
                return

            if ev == "apply:unresolved":
                raw_items = o.get("items")
                if isinstance(raw_items, list) and raw_items:
                    feat_u = str(o.get("feature") or "")
                    prov_u = str(o.get("provider") or "")
                    with SUMMARY_LOCK:
                        bucket = SUMMARY.setdefault("unresolved_items", [])
                        for it in raw_items:
                            if isinstance(it, dict):
                                rec = dict(it)
                                rec.setdefault("feature", feat_u)
                                rec.setdefault("provider", prov_u)
                                bucket.append(rec)
                        SUMMARY["unresolved_items"] = _dedupe_unresolved_for_display(bucket)
                return

            feat = str(o.get("feature") or "").lower()
            if feat in ("watchlist", "history", "ratings", "progress", "playlists", "collection"):
                F = SUMMARY.setdefault("features", {})
                if feat not in F:
                    F[feat] = {
                        "added": 0,
                        "removed": 0,
                        "updated": 0,
                        "spotlight_add": [],
                        "spotlight_remove": [],
                        "spotlight_update": [],
                    }
                if ev == "ui:spotlight":
                    try:
                        action = str(o.get("action") or "").lower()
                        bucket = (
                            "spotlight_add"
                            if action == "add"
                            else "spotlight_remove"
                            if action == "remove"
                            else "spotlight_update"
                        )
                        cur_bucket = F[feat].get(bucket)
                        if not isinstance(cur_bucket, list):
                            cur_bucket = []
                            F[feat][bucket] = cur_bucket
                        items = o.get("items")
                        if isinstance(items, list) and items:
                            _merge_spotlight_items(cur_bucket, items, limit=25)
                            _summary_set("features", F)
                    except Exception:
                        pass
                    return
                getc = lambda obj: int(
                    (
                        (obj.get("result") or {}).get("count")
                        if isinstance(obj.get("result"), dict)
                        else None
                    )
                    or obj.get("count")
                    or 0
                )
                if ev in ("apply:add:done", "apply:remove:done", "apply:update:done"):
                    cnt = getc(o)
                    if ev == "apply:add:done":
                        F[feat]["added"] += cnt
                    elif ev == "apply:remove:done":
                        F[feat]["removed"] += cnt
                    else:
                        F[feat]["updated"] += cnt
                    _summary_set("features", F)

                    try:
                        result_obj = o.get("result")
                        res: dict[str, Any] = result_obj if isinstance(result_obj, dict) else {}
                        bucket = (
                            "spotlight_add"
                            if ev == "apply:add:done"
                            else "spotlight_remove"
                            if ev == "apply:remove:done"
                            else "spotlight_update"
                        )
                        cur_bucket = F[feat].get(bucket)
                        if not isinstance(cur_bucket, list):
                            cur_bucket = []
                            F[feat][bucket] = cur_bucket
                        spotlight = o.get("spotlight")
                        if not isinstance(spotlight, list) or not spotlight:
                            ckeys = res.get("confirmed_keys") or o.get("confirmed_keys") or []
                            spotlight = _spotlight_items_from_keys(ckeys) if isinstance(ckeys, list) and ckeys else []
                        _merge_spotlight_items(cur_bucket, spotlight, limit=25)
                    except Exception:
                        pass
                    return

                if ev == "debug" and str(o.get("msg") or "") == "apply:add:corrected":
                    eff = int(o.get("effective") or 0)
                    if eff > int(F[feat].get("added") or 0):
                        F[feat]["added"] = eff
                    _summary_set("features", F)
                    return
    except Exception:
        pass

    m = re.match(r"^(?:>\s*)?SYNC start:\s+(?P<cmd>.+)$", s)
    if m:
        if not SUMMARY.get("running"):
            _summary_set("running", True)
            SUMMARY["raw_started_ts"] = time.time()
            _summary_set("started_at", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        cmd_str = m.group("cmd")
        short_cmd = cmd_str
        try:
            parts = shlex.split(cmd_str)
            script = next((os.path.basename(p) for p in reversed(parts) if p.endswith(".py")), None)
            if script:
                short_cmd = script
            elif parts:
                short_cmd = os.path.basename(parts[0])
        except Exception:
            pass
        _summary_set("cmd", short_cmd)
        _summary_set_timeline("start", True)
        try:
            if SUMMARY.get("plex_pre") is None:
                _seed_summary_provider_counts("pre")
        except Exception:
            pass
        return

    m = re.search(r"Pre-sync counts:\s*(?P<pairs>.+)$", s, re.IGNORECASE)
    if m:
        pairs = re.findall(r"\b([A-Za-z][A-Za-z0-9_-]*)\s*=\s*(\d+)", m.group("pairs"))
        for name, val in pairs:
            key = name.lower()
            try:
                val_i = int(val)
            except Exception:
                continue
            if key in ("plex", "simkl", "trakt", "jellyfin", "emby", "mdblist", "publicmetadb", "tmdb", "crosswatch"):
                _summary_set(f"{key}_pre", val_i)
        _summary_set_timeline("pre", True)
        return

    m = re.search(r"Post-sync:\s*(?P<rest>.+)$", s, re.IGNORECASE)
    if m:
        rest = m.group("rest")
        pairs = re.findall(r"\b([A-Za-z][A-Za-z0-9_-]*)\s*=\s*(\d+)", rest)
        for name, val in pairs:
            key = name.lower()
            try:
                val_i = int(val)
            except Exception:
                continue
            if key in ("plex", "simkl", "trakt", "jellyfin", "emby", "mdblist", "publicmetadb", "tmdb", "crosswatch"):
                _summary_set(f"{key}_post", val_i)
        mres = re.search(r"(?:→|->|=>)\s*([A-Za-z]+)", rest)
        if mres:
            _summary_set("result", mres.group(1).upper())
        _summary_set_timeline("post", True)
        return

    m = re.search(r"\[SYNC\]\s+exit code:\s+(?P<code>\d+)", s)
    if m:
        code = int(m.group("code"))
        with SUMMARY_LOCK:
            run_summary.finish(SUMMARY, failed=code != 0, cancelled=bool(SUMMARY.get("cancelled")))
        _summary_set("exit_code", code)
        started = SUMMARY.get("raw_started_ts")
        if started:
            dur = max(0.0, time.time() - float(started))
            _summary_set("duration_sec", round(dur, 2))
        _summary_set("finished_at", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        try:
            _seed_summary_provider_counts("post")
        except Exception:
            pass
        _summary_set("running", False)
        _summary_set_timeline("done", True)
        try:
            phase = SUMMARY.setdefault("_phase", {})
            prev_apply = phase.get("apply") or {}
            snap_phase = phase.setdefault(
                "snapshot",
                {"total": 1, "done": 1, "final": True},
            )
            apply_phase = phase.setdefault(
                "apply",
                {
                    "total": int(prev_apply.get("total") or 0),
                    "done": int(prev_apply.get("done") or 0),
                    "final": True,
                },
            )
            apply_phase["final"] = True
            snap_phase["final"] = True
            if not snap_phase.get("total"):
                snap_phase["total"] = 1
            snap_phase["done"] = snap_phase.get("total")
            _summary_set("_phase", phase)
        except Exception:
            pass
        try:
            tl = SUMMARY.get("timeline") or {}
            if tl.get("done"):
                if not tl.get("pre"):
                    _summary_set_timeline("pre", True)
                if not tl.get("post"):
                    _summary_set_timeline("post", True)
        except Exception:
            pass

        try:
            snap = _summary_snapshot()
            lanes = snap.get("features") or {}
            enabled = snap.get("enabled") or _lanes_enabled_defaults()
            a = r = u = 0
            for name, lane in (lanes or {}).items():
                if isinstance(enabled, dict) and enabled.get(name) is False:
                    continue
                a += int((lane or {}).get("added") or 0)
                r += int((lane or {}).get("removed") or 0)
                u += int((lane or {}).get("updated") or 0)
            _summary_set("added_last", a)
            _summary_set("removed_last", r)
            _summary_set("updated_last", u)
        except Exception:
            pass
        try:
            REPORT_DIR = _rt()[6]
            from cw_platform.local_db.sync_reports import base_path_from_report_dir, save_report

            save_report(base_path_from_report_dir(REPORT_DIR), _summary_snapshot())
        except Exception:
            pass

# State file helpers
def _find_state_path() -> Path | None:
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.local_db import crosswatch_db_path

        db_path = crosswatch_db_path(CONFIG)
        if db_path.exists():
            return db_path
    except Exception:
        pass
    return None

_STATE_CACHE_LOCK = threading.Lock()
_STATE_CACHE: dict[str, Any] = {"key": None, "data": {}, "checked_ts": 0.0}
_STATE_CACHE_MIN_CHECK = 0.25

_TITLE_MAP_CACHE_LOCK = threading.Lock()
_TITLE_MAP_CACHE: dict[str, Any] = {"key": None, "key_map": {}, "id_map": {}}

def _peek_state_key() -> Any:
    sp = _find_state_path()
    if not sp:
        return None
    try:
        st = sp.stat()
        mt = int(getattr(st, "st_mtime_ns", int(st.st_mtime * 1e9)))
        return (str(sp), mt, int(st.st_size))
    except Exception:
        return (str(sp), 0, 0)

def _load_state() -> dict[str, Any]:
    now = time.time()
    try:
        key = _peek_state_key()
    except Exception:
        key = None

    with _STATE_CACHE_LOCK:
        prev_key = _STATE_CACHE.get("key")
        prev_data = _STATE_CACHE.get("data") if isinstance(_STATE_CACHE.get("data"), dict) else {}
        last_check = float(_STATE_CACHE.get("checked_ts") or 0.0)
        if prev_key and (now - last_check) < _STATE_CACHE_MIN_CHECK:
            return cast(dict[str, Any], prev_data)
        if key and prev_key == key and isinstance(prev_data, dict):
            _STATE_CACHE["checked_ts"] = now
            return cast(dict[str, Any], prev_data)

    data: dict[str, Any] = {}
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.orchestrator._state_store import StateStore

        obj = StateStore(CONFIG).load_state()
        data = obj if isinstance(obj, dict) else {}
    except Exception:
        data = {}

    with _STATE_CACHE_LOCK:
        _STATE_CACHE["key"] = key
        _STATE_CACHE["data"] = data
        _STATE_CACHE["checked_ts"] = now
    return data


def _load_state_features(features: set[str] | list[str] | tuple[str, ...]) -> dict[str, Any]:
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.orchestrator._state_store import StateStore

        obj = StateStore(CONFIG).load_state_features(features)
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def _show_title_maps_from_state(state: dict[str, Any]) -> tuple[dict[str, str], dict[str, str]]:
    key_map: dict[str, str] = {}
    id_map: dict[str, str] = {}

    provs = (state or {}).get("providers") or {}
    if not isinstance(provs, dict):
        return key_map, id_map

    def put(d: dict[str, str], k: str, v: str, *, force: bool = False) -> None:
        k0 = str(k or "").strip().lower()
        v0 = str(v or "").strip()
        if not k0 or not v0:
            return
        if force:
            d[k0] = v0
            return
        if k0 not in d:
            d[k0] = v0

    def _iter_nodes(pdata: dict[str, Any], feat: str) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        node = pdata.get(feat)
        if isinstance(node, dict):
            out.append(node)
        insts = pdata.get("instances")
        if isinstance(insts, dict):
            for _iid, idata in insts.items():
                if not isinstance(idata, dict):
                    continue
                node2 = idata.get(feat)
                if isinstance(node2, dict):
                    out.append(node2)
        return out

    for _, pdata in provs.items():
        if not isinstance(pdata, dict):
            continue

        for feat in ("history", "ratings", "watchlist", "playlists", "collection"):
            for node in _iter_nodes(pdata, feat):
                baseline = node.get("baseline")
                base: dict[str, Any] = baseline if isinstance(baseline, dict) else node
                items = base.get("items")

                if isinstance(items, dict):
                    iters = items.items()
                elif isinstance(items, list):
                    iters = ((it.get("key"), it) for it in items if isinstance(it, dict))
                else:
                    continue

                for k, it in iters:
                    if not isinstance(it, dict):
                        continue

                    typ = str(it.get("type") or "").lower()
                    is_show = typ in ("show", "series", "anime")

                    title = (
                        it.get("series_title")
                        or it.get("show_title")
                        or it.get("title")
                        or it.get("name")
                        or ""
                    ).strip()
                    if not title:
                        continue

                    for kk in (k, it.get("key")):
                        if not kk:
                            continue
                        kk0 = str(kk).strip().lower()
                        put(key_map, kk0, title, force=is_show)
                        if "|" in kk0:
                            put(key_map, kk0.split("|")[-1], title, force=is_show)
                        if "#" in kk0:
                            put(key_map, kk0.split("#", 1)[0], title, force=is_show)

                    raw_show_ids = it.get("show_ids")
                    show_ids = raw_show_ids if isinstance(raw_show_ids, dict) else {}
                    raw_item_ids = it.get("ids")
                    item_ids = raw_item_ids if isinstance(raw_item_ids, dict) else {}
                    for ids in (show_ids, item_ids):
                        if not isinstance(ids, dict):
                            continue
                        for idk in ("tmdb", "imdb", "tvdb", "simkl", "slug"):
                            v = ids.get(idk)
                            if v:
                                force = is_show and (idk != "slug")
                                put(id_map, f"{idk}:{str(v).lower()}", title, force=force)

    return key_map, id_map

_EP_META_CACHE_LOCK = threading.Lock()
_EP_META_CACHE: dict[str, Any] = {"key": None, "code_map": {}}

def _episode_code_map_from_state(state: dict[str, Any]) -> dict[str, tuple[int, int]]:
    out: dict[str, tuple[int, int]] = {}
    def _to_int(v: Any) -> int | None:
        if isinstance(v, int):
            return v
        if isinstance(v, float) and v.is_integer():
            return int(v)
        if isinstance(v, str):
            s = v.strip()
            if s.isdigit():
                return int(s)
        return None
    provs = (state or {}).get("providers") or {}
    if not isinstance(provs, dict):
        return out

    def add_key(k: Any, s: int, e: int) -> None:
        k0 = str(k or "").strip().lower()
        if not k0:
            return
        out.setdefault(k0, (s, e))
        if "#" in k0:
            out.setdefault(k0.split("#", 1)[0], (s, e))
        parts = k0.split(":")
        if len(parts) >= 3:
            out.setdefault(f"{parts[0]}:{parts[-1]}", (s, e))

    def _iter_nodes(pdata: dict[str, Any], feat: str) -> list[dict[str, Any]]:
        out_nodes: list[dict[str, Any]] = []
        node = pdata.get(feat)
        if isinstance(node, dict):
            out_nodes.append(node)
        insts = pdata.get("instances")
        if isinstance(insts, dict):
            for _iid, idata in insts.items():
                if not isinstance(idata, dict):
                    continue
                node2 = idata.get(feat)
                if isinstance(node2, dict):
                    out_nodes.append(node2)
        return out_nodes

    for _, pdata in provs.items():
        if not isinstance(pdata, dict):
            continue
        for feat in ("history", "ratings", "watchlist", "playlists", "collection"):
            for node in _iter_nodes(pdata, feat):
                baseline = node.get("baseline")
                base: dict[str, Any] = baseline if isinstance(baseline, dict) else node
                items = base.get("items")
                if isinstance(items, dict):
                    iters = items.items()
                elif isinstance(items, list):
                    iters = ((it.get("key"), it) for it in items if isinstance(it, dict))
                else:
                    continue
                for k, it in iters:
                    if not isinstance(it, dict):
                        continue
                    typ = str(it.get("type") or "").strip().lower()
                    if typ != "episode":
                        continue
                    s = _to_int(it.get("season"))
                    e = _to_int(it.get("episode"))
                    if s is None or e is None:
                        continue
                    add_key(k, s, e)
                    add_key(it.get("key"), s, e)
                    raw_ids = it.get("ids")
                    ids = raw_ids if isinstance(raw_ids, dict) else {}
                    for idk in ("tmdb", "imdb", "tvdb", "simkl", "slug"):
                        v = ids.get(idk)
                        if v:
                            add_key(f"{idk}:{str(v).lower()}", s, e)
    return out

def _get_episode_code_map() -> dict[str, tuple[int, int]]:
    skey = _peek_state_key()
    with _EP_META_CACHE_LOCK:
        if skey and _EP_META_CACHE.get("key") == skey:
            cm = _EP_META_CACHE.get("code_map")
            if isinstance(cm, dict):
                return cast(dict[str, tuple[int, int]], cm)
    state = _load_state_features({"history", "ratings", "watchlist", "playlists", "collection"})
    cm2 = _episode_code_map_from_state(state or {})
    with _EP_META_CACHE_LOCK:
        _EP_META_CACHE["key"] = skey
        _EP_META_CACHE["code_map"] = cm2
    return cm2

def _get_title_maps() -> tuple[dict[str, str], dict[str, str]]:
    skey = _peek_state_key()
    with _TITLE_MAP_CACHE_LOCK:
        if skey and _TITLE_MAP_CACHE.get("key") == skey:
            km = _TITLE_MAP_CACHE.get("key_map")
            im = _TITLE_MAP_CACHE.get("id_map")
            if isinstance(km, dict) and isinstance(im, dict):
                return cast(dict[str, str], km), cast(dict[str, str], im)
    state = _load_state_features({"history", "ratings", "watchlist", "playlists", "collection"})
    km2, im2 = _show_title_maps_from_state(state or {})
    with _TITLE_MAP_CACHE_LOCK:
        _TITLE_MAP_CACHE["key"] = skey
        _TITLE_MAP_CACHE["key_map"] = km2
        _TITLE_MAP_CACHE["id_map"] = im2
    return km2, im2


def _key_lookup_candidates(raw_key: Any) -> list[str]:
    k = str(raw_key or "").strip().lower()
    if not k:
        return []

    out: list[str] = []

    def add(x: str) -> None:
        x = str(x or "").strip().lower()
        if x and x not in out:
            out.append(x)

    _ID_NS = {
        "tmdb",
        "imdb",
        "tvdb",
        "trakt",
        "simkl",
        "slug",
        "plex",
        "guid",
        "anidb",
        "mal",
        "anilist",
        "kitsu",
    }

    def add_variants(x: str) -> None:
        x0 = str(x or "").strip().lower()
        if not x0:
            return

        raws: set[str] = {x0}
        if "@" in x0:
            raws.add(x0.split("@", 1)[0])

        for r in list(raws):
            if "|" in r:
                raws.add(r.split("|")[-1])

        for base in raws:
            base = str(base or "").strip().lower()
            if not base:
                continue

            add(base)

            if "#" in base:
                add(base.split("#", 1)[0])

            parts = base.split(":")
            if len(parts) >= 3 and parts[0] in _ID_NS:
                add(f"{parts[0]}:{parts[-1]}")

            if "#" in base:
                base2 = base.split("#", 1)[0]
                parts2 = base2.split(":")
                if len(parts2) >= 3 and parts2[0] in _ID_NS:
                    add(f"{parts2[0]}:{parts2[-1]}")

    add_variants(k)
    return out

def _spotlight_items_from_keys(keys: Any, *, limit: int = 25) -> list[dict[str, Any]]:
    if not isinstance(keys, list) or not keys:
        return []
    try:
        key_map, id_map = _get_title_maps()
    except Exception:
        key_map, id_map = {}, {}
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in keys:
        key = str(raw or "").strip()
        if not key:
            continue
        item: dict[str, Any] = {"key": key, "ts": int(time.time())}
        title = ""
        for cand in _key_lookup_candidates(key):
            title = str(id_map.get(cand) or key_map.get(cand) or "").strip()
            if title:
                break
        item["title"] = title or key
        _ensure_series_title({"key": key}, item, key_map, id_map)
        _finalize_spotlight_item(item)
        sig = _spot_sig(item)
        if sig in seen:
            continue
        seen.add(sig)
        out.append(item)
        if len(out) >= limit:
            break
    return out

def _spot_label(it: Any) -> str:
    if isinstance(it, dict):
        return str(it.get("display_title") or it.get("title") or it.get("key") or "").strip()
    return str(it or "").strip()

def _spot_is_placeholder(it: Any) -> bool:
    if not isinstance(it, dict):
        return False
    key = str(it.get("key") or "").strip()
    label = _spot_label(it)
    return bool(key) and bool(label) and label.lower() == key.lower()

def _merge_spotlight_items(dst: list[Any], items: list[Any], *, limit: int = 25) -> None:
    by_sig: dict[str, int] = {}
    for idx, cur in enumerate(list(dst or [])):
        try:
            sig = _spot_sig(cur) if isinstance(cur, dict) else str(cur)
        except Exception:
            sig = str(cur)
        by_sig[sig] = idx

    for item in items or []:
        if not isinstance(item, dict):
            continue
        sig = _spot_sig(item)
        if sig in by_sig:
            idx = by_sig[sig]
            if _spot_is_placeholder(dst[idx]) and not _spot_is_placeholder(item):
                dst[idx] = item
            elif isinstance(dst[idx], dict) and item.get("rating") not in (None, ""):
                dst[idx]["rating"] = item["rating"]
            continue
        dst.append(item)
        by_sig[sig] = len(dst) - 1
        if len(dst) > limit:
            del dst[:-limit]
            by_sig = {}
            for i, cur in enumerate(list(dst or [])):
                try:
                    cur_sig = _spot_sig(cur) if isinstance(cur, dict) else str(cur)
                except Exception:
                    cur_sig = str(cur)
                by_sig[cur_sig] = i

class _PreviewLog(list[str]):
    def __init__(self, pair_id: str):
        super().__init__()
        self.pair_id = pair_id


def _summary_log(buffers: Mapping[str, list[str]]) -> list[str]:
    lines = buffers.get("SYNC")
    return [] if isinstance(lines, _PreviewLog) else lines or []


def _hydrate_summary_spotlights_from_log(summary_obj: dict[str, Any], *, max_lines: int = 800) -> None:
    feats = summary_obj.get("features")
    if not isinstance(feats, dict):
        return

    try:
        buf = _summary_log(_rt()[0])
    except Exception:
        buf = []
    if not isinstance(buf, list) or not buf:
        return

    lines = buf[-max_lines:] if len(buf) > max_lines else buf
    for raw in lines:
        try:
            s = str(raw or "").strip()
            if not s.startswith("{"):
                continue
            obj = json.loads(s)
        except Exception:
            continue

        ev = str(obj.get("event") or "")
        if ev not in ("apply:add:done", "apply:remove:done", "apply:update:done"):
            continue
        feat = str(obj.get("feature") or "").lower()
        if feat not in ("watchlist", "history", "ratings", "progress", "playlists", "collection"):
            continue

        lane = feats.get(feat)
        if not isinstance(lane, dict):
            continue

        bucket = (
            "spotlight_add"
            if ev == "apply:add:done"
            else "spotlight_remove"
            if ev == "apply:remove:done"
            else "spotlight_update"
        )
        cur = lane.get(bucket)
        if not isinstance(cur, list):
            cur = []
            lane[bucket] = cur

        spotlight = obj.get("spotlight")
        if not isinstance(spotlight, list) or not spotlight:
            result_obj = obj.get("result")
            res = result_obj if isinstance(result_obj, dict) else {}
            spotlight = _spotlight_items_from_keys(
                (res.get("confirmed_keys") if isinstance(res, dict) else None)
                or obj.get("confirmed_keys")
                or [],
                limit=3,
            )
        if not spotlight:
            continue

        _merge_spotlight_items(cur, spotlight, limit=25)


def _ensure_series_title(
    e: dict[str, Any],
    slim: dict[str, Any],
    key_map: dict[str, str],
    id_map: dict[str, str],
) -> None:
    if slim.get("series_title") or slim.get("show_title"):
        if not slim.get("series_title") and slim.get("show_title"):
            slim["series_title"] = slim["show_title"]
        return

    show = (e.get("series_title") or e.get("show_title") or "").strip()
    if show:
        slim["series_title"] = show
        return

    for k in _key_lookup_candidates(e.get("key")):
        if k in key_map:
            slim["series_title"] = key_map[k]
            return
        title = id_map.get(k)
        if title:
            slim["series_title"] = title
            return

    raw_show_ids = e.get("show_ids")
    show_ids = raw_show_ids if isinstance(raw_show_ids, dict) else {}
    raw_item_ids = e.get("ids")
    item_ids = raw_item_ids if isinstance(raw_item_ids, dict) else {}
    for ids in (show_ids, item_ids):
        if not isinstance(ids, dict):
            continue
        for idk in ("tmdb", "imdb", "tvdb", "simkl", "slug"):
            v = ids.get(idk)
            if not v:
                continue
            kk = f"{idk}:{str(v).lower()}"
            title = id_map.get(kk)
            if title:
                slim["series_title"] = title
                return


_EP_CODE_RE = re.compile(r"^s(\d{1,3})e(\d{1,3})$", re.I)

def _finalize_spotlight_item(it: dict[str, Any]) -> None:
    raw_title = str(it.get("title") or it.get("name") or "").strip()
    raw_type = str(it.get("type") or "").strip().lower()
    show = str(it.get("series_title") or it.get("show_title") or "").strip()
    key = str(it.get("key") or "").strip()

    def _looks_like_id_label(v: str) -> bool:
        s = str(v or "").strip().lower()
        if not s:
            return False
        if key and s == key.lower():
            return True
        return bool(re.match(r"^(tmdb|imdb|tvdb|trakt|slug|mdblist|mal|anilist|kitsu):", s))

    def _to_int(v: Any) -> int | None:
        if isinstance(v, int):
            return v
        if isinstance(v, float) and v.is_integer():
            return int(v)
        if isinstance(v, str):
            s = v.strip()
            if s.isdigit():
                return int(s)
        return None

    season = _to_int(it.get("season"))
    episode = _to_int(it.get("episode"))

    m_key = re.search(r"#s(\d{1,3})e(\d{1,3})", key, flags=re.I)
    if m_key:
        if season is None:
            season = int(m_key.group(1))
            it["season"] = season
        if episode is None:
            episode = int(m_key.group(2))
            it["episode"] = episode
        if not raw_type:
            raw_type = "episode"
            it["type"] = "episode"

    m_season = re.search(r"#season:(\d{1,3})", key, flags=re.I)
    if m_season and season is None:
        season = int(m_season.group(1))
        it["season"] = season
        if not raw_type:
            raw_type = "season"
            it["type"] = "season"

    m = _EP_CODE_RE.match(raw_title)
    if m:
        if season is None:
            season = int(m.group(1))
            it["season"] = season
        if episode is None:
            episode = int(m.group(2))
            it["episode"] = episode
        if not raw_type:
            raw_type = "episode"
            it["type"] = "episode"

    # loopkup season/episode by key if missing and type is episode or unknown
    if key and (raw_type == "episode") and (season is None or episode is None):
        try:
            cm = _get_episode_code_map()
            for kk in _key_lookup_candidates(key):
                v = cm.get(kk)
                if v:
                    season = season if season is not None else int(v[0])
                    episode = episode if episode is not None else int(v[1])
                    it["season"] = season
                    it["episode"] = episode
                    break
        except Exception:
            pass

    is_episode = raw_type == "episode" or (show and season is not None and episode is not None)
    if is_episode:
        if show and season is not None and episode is not None:
            it["display_title"] = f"{show} - S{season:02d}E{episode:02d}"
        elif show:
            it["display_title"] = show
        return

    if raw_type == "season" and show and season is not None:
        it["display_title"] = f"{show} - Season {season}"
        return

    if raw_type in ("show", "anime"):
        title = show if show and _looks_like_id_label(raw_title) else raw_title or show
        it["display_title"] = title or "Item"
        return

    title = raw_title
    if show and _looks_like_id_label(title):
        title = show
    it["display_title"] = title or show or "Item"


def _start_run_thread(thread: threading.Thread, run_id: str, running: dict, *, preview_pair_id: str | None = None) -> None:
    clear_cancel()
    if preview_pair_id is not None:
        setattr(thread, "_cw_preview", (run_id, preview_pair_id))
        _rt()[0]["SYNC"] = _PreviewLog(preview_pair_id)
    else:
        _summary_reset()
        _summary_set("run_id", run_id)
    running["SYNC"] = thread
    try:
        thread.start()
    except Exception:
        running.pop("SYNC", None)
        raise


_SYNC_PROBE_LOCK = threading.Lock()


def _external_sync_running() -> bool:
    from cw_platform.local_db.operation_lock import operation_busy

    with _SYNC_PROBE_LOCK:
        return operation_busy(kind="sync")


def _is_sync_running() -> bool:
    RUNNING_PROCS = _rt()[1]
    t = RUNNING_PROCS.get("SYNC")
    if t and t.is_alive():
        return True
    return _external_sync_running()

# API endpoint to list sync providers
@router.get("/sync/providers")
def api_sync_providers(request: Request = cast(Request, None)) -> JSONResponse:
    HIDDEN = {"BASE"}
    FEATURE_KEYS = ("watchlist", "ratings", "history", "playlists", "progress", "collection")
    try:
        from cw_platform.config_base import load_config
        from cw_platform.provider_instances import build_provider_config_view, list_instance_ids
        cfg = dict(load_config() or {})
    except Exception:
        cfg = {}
        build_provider_config_view = None  # type: ignore[assignment]
        list_instance_ids = None  # type: ignore[assignment]

    def _asdict_dc(obj):
        try:
            if _dc.is_dataclass(obj):
                return _dc.asdict(obj if not isinstance(obj, type) else obj())
        except Exception:
            return None

    def _norm_features(f: dict | None) -> dict:
        f = dict(f or {})
        return {
            k: bool(
                (f.get(k) or {}).get("enable", (f.get(k) or {}).get("enabled", False))
                if isinstance(f.get(k), dict)
                else f.get(k)
            )
            for k in FEATURE_KEYS
        }

    def _norm_progress_caps(caps: Any) -> dict:
        if not isinstance(caps, Mapping):
            return {}

        out: dict[str, Any] = {}
        for key in ("server_completion_percent", "requires_duration"):
            if key in caps:
                out[key] = caps.get(key)

        policy = caps.get("completion_policy")
        if isinstance(policy, Mapping):
            write = policy.get("progress_write")
            if isinstance(write, Mapping):
                clean_write: dict[str, Any] = {}
                for key in ("mode", "percent", "auto_completes_at_percent", "default_percent", "min_duration_seconds", "setting"):
                    if key in write:
                        clean_write[key] = write.get(key)
                if clean_write:
                    out["completion_policy"] = {"progress_write": clean_write}

        return out

    def _norm_caps(caps: dict | None) -> dict:
        caps = dict(caps or {})
        out: dict[str, Any] = {"bidirectional": bool(caps.get("bidirectional", False))}
        if caps.get("can_target") is False:
            out["can_target"] = False
        progress = _norm_progress_caps(caps.get("progress"))
        if progress:
            out["progress"] = progress
        history = caps.get("history")
        if isinstance(history, Mapping):
            rewatches = history.get("rewatches")
            if isinstance(rewatches, Mapping):
                clean: dict[str, Any] = {
                    "read": bool(rewatches.get("read", False)),
                    "write": bool(rewatches.get("write", False)),
                }
                if rewatches.get("account_gate"):
                    clean["account_gate"] = str(rewatches.get("account_gate"))
                out["history"] = {"rewatches": clean}
            elif isinstance(rewatches, bool):
                out["history"] = {"rewatches": {"read": rewatches, "write": rewatches}}
        presence = caps.get("library_presence")
        if isinstance(presence, Mapping):
            out["library_presence"] = {"features": [str(x) for x in (presence.get("features") or [])]}
        return out

    def _configured_state(mod, provider_name: str) -> bool:
        ops = getattr(mod, "OPS", None)
        if ops is None or not hasattr(ops, "is_configured"):
            return True
        try:
            inst_ids = list_instance_ids(cfg, provider_name) if callable(list_instance_ids) else ["default"]
        except Exception:
            inst_ids = ["default"]
        for inst in inst_ids or ["default"]:
            try:
                cfg_view = build_provider_config_view(cfg, provider_name, inst) if callable(build_provider_config_view) else cfg
                if bool(ops.is_configured(cfg_view)):
                    return True
            except Exception:
                continue
        return False

    def _manifest_from_module(mod) -> dict | None:
        if hasattr(mod, "get_manifest") and callable(mod.get_manifest):
            try:
                mf = dict(cast(Any, mod.get_manifest()))
            except Exception:
                mf = None
                
            if mf and not (mf.get("hidden") or mf.get("is_template")):
                return {
                    "name": (mf.get("name") or "").upper(),
                    "label": mf.get("label") or (mf.get("name") or "").title(),
                    "features": _norm_features(mf.get("features")),
                    "capabilities": _norm_caps(mf.get("capabilities")),
                    "configured": _configured_state(mod, (mf.get("name") or "").upper()),
                    "version": mf.get("version"),
                    "vendor": mf.get("vendor"),
                    "description": mf.get("description"),
                }
        cand = [
            cls
            for _, cls in inspect.getmembers(mod, inspect.isclass)
            if cls.__module__ == mod.__name__ and cls.__name__.endswith("Module")
        ]
        if cand:
            cls = cand[0]
            info = getattr(cls, "info", None)
            if info is not None:
                caps = _asdict_dc(getattr(info, "capabilities", None)) or {}
                name = (
                    getattr(info, "name", None)
                    or getattr(cls, "__name__", "").replace("Module", "")
                ).upper()
                label = (getattr(info, "name", None) or name).title()
                if bool(
                    getattr(info, "hidden", False) or getattr(info, "is_template", False)
                ):
                    return None
                supported_features = getattr(cls, "supported_features", None)
                try:
                    raw_feats = supported_features() if callable(supported_features) else {}
                    feats = dict(raw_feats) if isinstance(raw_feats, Mapping) else {}
                except Exception:
                    feats = {}
                return {
                    "name": name,
                    "label": label,
                    "features": _norm_features(feats),
                    "capabilities": _norm_caps(caps),
                    "configured": _configured_state(mod, name),
                    "version": getattr(info, "version", None),
                    "vendor": getattr(info, "vendor", None),
                    "description": getattr(info, "description", None),
                }
        ops = getattr(mod, "OPS", None)
        if ops is not None:
            try:
                name = str(ops.name()).upper()
                label = str(ops.label() if hasattr(ops, "label") else name.title())
                feats = dict(ops.features()) if hasattr(ops, "features") else {}
                caps = dict(ops.capabilities()) if hasattr(ops, "capabilities") else {}
                return {
                    "name": name,
                    "label": label,
                    "features": _norm_features(feats),
                    "capabilities": _norm_caps(caps),
                    "configured": _configured_state(mod, name),
                    "version": None,
                    "vendor": None,
                    "description": None,
                }
            except Exception:
                return None
        return None

    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for prov_key in sync_provider_names(upper=True):
        if prov_key in HIDDEN:
            continue
        module_path = get_sync_module_path_by_name(prov_key)
        if not module_path:
            continue
        try:
            mod = importlib.import_module(module_path)
        except Exception:
            continue
        mf = _manifest_from_module(mod)
        if not mf:
            continue
        mf["name"] = (mf["name"] or prov_key).upper()
        mf["label"] = mf.get("label") or mf["name"].title()
        mf["features"] = _norm_features(mf.get("features"))
        mf["capabilities"] = _norm_caps(mf.get("capabilities"))
        from providers.sync._status_mapping import provider_caps
        status_caps = provider_caps(mf["name"])
        if status_caps:
            mf["capabilities"]["status_mapping"] = status_caps
        from providers.sync._continue_watching import provider_caps as continue_watching_caps
        cw_caps = continue_watching_caps(mf["name"])
        if cw_caps:
            mf["capabilities"]["continue_watching"] = cw_caps
        if mf["name"] in seen:
            continue
        seen.add(mf["name"])
        items.append(mf)
    items.sort(key=lambda x: (x.get("label") or x.get("name") or "").lower())
    user = request_user(request)
    if user and not bool(user.get("is_admin")):
        allowed = set(managed_profile_instances(cfg, user).keys())
        items = [item for item in items if str(item.get("name") or "").strip().upper() in allowed]
    return JSONResponse(items)

# Pairs data models
class PairIn(BaseModel):
    source: str
    target: str
    source_instance: str | None = None
    target_instance: str | None = None
    mode: str | None = None
    enabled: bool | None = None
    path_matching: bool | None = None
    providers: dict[str, Any] | None = None
    status_mapping: dict[str, Any] | None = None
    features: dict[str, Any] | None = None
    profile_id: str | None = None
    match_users: bool | None = None
    user_matches: dict[str, Any] | None = None

class PairPatch(BaseModel):
    source: str | None = None
    target: str | None = None
    source_instance: str | None = None
    target_instance: str | None = None
    mode: str | None = None
    enabled: bool | None = None
    path_matching: bool | None = None
    providers: dict[str, Any] | None = None
    status_mapping: dict[str, Any] | None = None
    features: dict[str, Any] | None = None
    profile_id: str | None = None
    match_users: bool | None = None
    user_matches: dict[str, Any] | None = None


def _apply_pair_user_matching(pair: dict[str, Any], upd: dict[str, Any]) -> None:
    if "match_users" in upd:
        if coerce_bool(upd.pop("match_users"), False):
            pair["match_users"] = True
        else:
            pair.pop("match_users", None)
    if "user_matches" in upd:
        clean = clean_identity_map(upd.pop("user_matches"))
        if clean:
            pair["user_matches"] = clean
        else:
            pair.pop("user_matches", None)


class TopologyBaselineIn(BaseModel):
    version: Literal[1]
    pairs: list[dict[str, Any]]
    findings: list[dict[str, Any]]
    unsupportedPairs: int = 0


def _topology_pairs(cfg: dict[str, Any], profile_id: str) -> list[dict[str, Any]]:
    profile = next((row for row in list_user_profiles(cfg) if row["id"] == profile_id), None)
    if profile_id and profile is None:
        raise HTTPException(404, "Topology profile no longer exists.")
    pairs = []
    for pair in _cfg_pairs(cfg):
        if pair.get("enabled") is False:
            continue
        if profile:
            assigned = pair.get("profile_id")
            if assigned and assigned != profile_id:
                continue
            if not assigned and not all(
                _norm_instance_id(pair.get(f"{side}_instance")) in profile["instances"].get(str(pair.get(side) or "").strip().upper(), [])
                for side in ("source", "target")
            ):
                continue
        pairs.append({
            "id": str(pair.get("id") or ""),
            "source": str(pair.get("source") or "").strip().upper(),
            "target": str(pair.get("target") or "").strip().upper(),
            "source_instance": _norm_instance_id(pair.get("source_instance")),
            "target_instance": _norm_instance_id(pair.get("target_instance")),
            "mode": "two-way" if str(pair.get("mode") or "one-way").lower().startswith("two") else "one-way",
            "features": pair.get("features") or {},
        })
    return sorted(pairs, key=lambda pair: pair["id"])


@router.get("/sync/topology/baseline")
def api_topology_baseline(profile_id: str = "") -> JSONResponse:
    cfg = _env()[0]()
    _topology_pairs(cfg, profile_id)
    return JSONResponse({"baseline": (cfg.get("topology_baselines") or {}).get(profile_id or "all")}, headers={"Cache-Control": "no-store"})


@router.put("/sync/topology/baseline")
def api_topology_acknowledge(payload: TopologyBaselineIn, profile_id: str = "") -> dict[str, Any]:
    from cw_platform.config_base import update_config

    def mutate(cfg: dict[str, Any]) -> dict[str, Any]:
        if payload.pairs != _topology_pairs(cfg, profile_id):
            raise HTTPException(409, "Topology changed. Reload the sync configuration and review it again.")
        baseline = {**payload.model_dump(), "accepted_at": datetime.now(timezone.utc).isoformat()}
        cfg.setdefault("topology_baselines", {})[profile_id or "all"] = baseline
        return baseline

    return {"baseline": update_config(mutate)[1]}


@router.delete("/sync/topology/baseline")
def api_topology_reset(profile_id: str = "") -> dict[str, Any]:
    from cw_platform.config_base import update_config

    def mutate(cfg: dict[str, Any]) -> None:
        _topology_pairs(cfg, profile_id)
        cfg.setdefault("topology_baselines", {}).pop(profile_id or "all", None)

    update_config(mutate)
    return {"baseline": None}


def _same_pair_endpoint(pair: Mapping[str, Any]) -> bool:
    source = str(pair.get("source") or "").strip().upper()
    target = str(pair.get("target") or "").strip().upper()
    return bool(source and source == target and _norm_instance_id(pair.get("source_instance")) == _norm_instance_id(pair.get("target_instance")))


def _request_user(request: Request | None) -> dict[str, Any] | None:
    try:
        user = request_user(request)
        return dict(user) if isinstance(user, Mapping) else None
    except Exception:
        return None


def _managed_pair_blocked(cfg: dict[str, Any], request: Request | None, pair: Mapping[str, Any]) -> bool:
    user = _request_user(request)
    return bool(user and not user.get("is_admin") and not user_can_access_pair(cfg, user, pair))


def _valid_profile_ids(cfg: Mapping[str, Any]) -> set[str]:
    return {normalize_user_profile_id(row.get("id")) for row in list_user_profiles(cfg) if normalize_user_profile_id(row.get("id"))}


def _normalize_pair_profile_id(cfg: Mapping[str, Any], raw: Any) -> str:
    pid = normalize_user_profile_id(raw)
    return pid if pid and pid in _valid_profile_ids(cfg) else ""


def _apply_pair_profile_scope(cfg: dict[str, Any], request: Request | None, item: dict[str, Any]) -> None:
    user = _request_user(request)
    if user and not user.get("is_admin"):
        item["profile_id"] = managed_profile_id(user)
        return
    pid = _normalize_pair_profile_id(cfg, item.get("profile_id")) or requested_assign_profile(cfg, request)
    if pid:
        item["profile_id"] = pid
    else:
        item.pop("profile_id", None)


@router.get("/pairs")
def api_pairs_list(request: Request = cast(Request, None)) -> JSONResponse:
    load_config, save_config = _env()
    try:
        cfg = load_config()
        arr = _cfg_pairs(cfg)
        dirty = False
        for it in arr:
            newf = _normalize_features(it.get("features"))
            if newf != (it.get("features") or {}):
                it["features"] = newf
                dirty = True

            # Enforce provider-dependent constraints (e.g. Progress pair eligibility).
            before_feats = dict(it.get("features") or {})
            _enforce_pair_feature_constraints(it)
            if before_feats != (it.get("features") or {}):
                dirty = True
            si = _norm_instance_id(it.get("source_instance"))
            ti = _norm_instance_id(it.get("target_instance"))
            if it.get("source_instance") != si:
                it["source_instance"] = si
                dirty = True
            if it.get("target_instance") != ti:
                it["target_instance"] = ti
                dirty = True
            if it.get("providers") is not None:
                newp = _normalize_pair_providers(it.get("providers"))
                if newp != (it.get("providers") or {}):
                    it["providers"] = newp
                    dirty = True
            pid = _normalize_pair_profile_id(cfg, it.get("profile_id"))
            if pid:
                if it.get("profile_id") != pid:
                    it["profile_id"] = pid
                    dirty = True
            elif "profile_id" in it:
                it.pop("profile_id", None)
                dirty = True
        user = _request_user(request)
        if dirty and not (user and (not user.get("is_admin") or user.get("monitor_view"))):
            save_config(cfg)
        return JSONResponse(filter_pairs_for_user(cfg, user, arr))
    except Exception as e:
        try:
            _rt()[8]("TRBL", f"/api/pairs GET failed: {e}")
        except Exception:
            pass
        return JSONResponse({"ok": False, "error": _public_error("pairs_list_failed")}, status_code=500)


@router.get("/pairs/last-runs")
def api_pairs_last_runs(request: Request = cast(Request, None)) -> JSONResponse:
    from cw_platform.event_archive import pair_last_runs

    load_config, _ = _env()
    try:
        cfg = load_config()
        ids = [str(p.get("id") or "") for p in filter_pairs_for_user(cfg, _request_user(request), _cfg_pairs(cfg)) if isinstance(p, dict)]
    except Exception:
        return JSONResponse({"ok": False, "error": _public_error("pairs_list_failed")}, status_code=500)
    from services import plex_cloud_worker

    try:
        queued = plex_cloud_worker.status(cfg)
    except Exception:
        queued = {}
    return JSONResponse({"pairs": pair_last_runs(ids), "cloud_queue": {pid: queued[pid] for pid in ids if pid in queued}})


@router.delete("/pairs/{pair_id}/cloud-queue")
def api_pairs_cancel_cloud_queue(pair_id: str, request: Request = cast(Request, None)) -> dict[str, Any]:
    from services import plex_cloud_worker

    load_config, _ = _env()
    cfg = load_config()
    pair = next((it for it in _cfg_pairs(cfg) if str(it.get("id")) == str(pair_id)), None)
    if pair is None:
        return {"ok": False, "error": "pair_not_found"}
    if _managed_pair_blocked(cfg, request, pair):
        return {"ok": False, "error": "profile_scope_denied"}
    try:
        return {"ok": True, "removed": plex_cloud_worker.cancel(cfg, pair_id)}
    except (OSError, sqlite3.Error):
        return {"ok": False, "error": "cloud_queue_cancel_failed"}


def _default_pair_library_only(item: dict[str, Any]) -> None:
    from cw_platform import library_presence
    from cw_platform.modules_registry import load_sync_ops

    sides = [item.get("target")] + ([item.get("source")] if str(item.get("mode") or "").lower().startswith("two") else [])
    ops = [o for o in (load_sync_ops(str(name or "").upper()) for name in sides) if o is not None]
    raw = item.get("features")
    features: dict[str, Any] = raw if isinstance(raw, dict) else {}
    for feature in ("history", "ratings", "progress", "watchlist"):
        block = features.get(feature)
        if isinstance(block, dict) and "library_only" not in block and any(library_presence.supported(o, feature) for o in ops):
            block["library_only"] = True


def _default_pair_anime_mapping(cfg: Mapping[str, Any], item: dict[str, Any]) -> None:
    source = str(item.get("source") or "").strip().lower()
    target = str(item.get("target") or "").strip().lower()
    anime_pair = bool({source, target} & {"simkl", "myanimelist", "kitsu", "anilist", "crosswatch"})
    enabled = bool((cfg.get("anime_mapping") or {}).get("enabled")) and anime_pair
    tmdb_ready = bool(str((cfg.get("tmdb") or {}).get("api_key") or (cfg.get("metadata") or {}).get("tmdb_api_key") or "").strip())
    two_way = str(item.get("mode") or "").lower().startswith("two")
    for feature in ("watchlist", "ratings", "history", "progress"):
        block = (item.get("features") or {}).get(feature)
        if not isinstance(block, dict):
            continue
        eligible = enabled
        if feature == "history":
            eligible = eligible and tmdb_ready
        elif feature == "progress":
            eligible = eligible and (target == "simkl" or (two_way and source == "simkl"))
        block.setdefault("use_anime_mapping", eligible)


@router.post("/pairs")
def api_pairs_add(payload: PairIn = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    load_config, save_config = _env()
    try:
        cfg = load_config()
        arr = _cfg_pairs(cfg)

        item = payload.model_dump()
        matching = {k: item.pop(k, None) for k in ("match_users", "user_matches")}
        _apply_pair_user_matching(item, {k: v for k, v in matching.items() if v is not None})
        item.setdefault("mode", "one-way")
        item["source_instance"] = _norm_instance_id(item.get("source_instance"))
        item["target_instance"] = _norm_instance_id(item.get("target_instance"))
        if _same_pair_endpoint(item):
            return {"ok": False, "error": "same_provider_instance"}
        item["enabled"] = coerce_bool(item.get("enabled", False))
        item["features"] = _normalize_features(item.get("features") or {"watchlist": True})
        _apply_pair_profile_scope(cfg, request, item)
        _default_pair_anime_mapping(cfg, item)
        _default_pair_library_only(item)
        _enforce_pair_feature_constraints(item)
        if _managed_pair_blocked(cfg, request, item):
            return {"ok": False, "error": "profile_scope_denied"}
        prov = _normalize_pair_providers(item.get("providers"))
        if prov:
            item["providers"] = prov
        else:
            item.pop("providers", None)
        item["id"] = _gen_id("pair")

        from cw_platform.orchestrator._status_mapping import validate_pair
        from cw_platform.status_mapping import STATUS_MAPPING_ERRORS, StatusMappingValidationError
        try:
            validate_pair(item)
        except StatusMappingValidationError as exc:
            return {"ok": False, "error": STATUS_MAPPING_ERRORS.get(exc.code, "Invalid status mapping configuration")}

        arr.append(item)
        save_config(cfg)
        return {"ok": True, "id": item["id"]}
    except Exception as e:
        try:
            _rt()[8]("TRBL", f"/api/pairs POST failed: {e}")
        except Exception:
            pass
        return {"ok": False, "error": _public_error("pair_create_failed")}

@router.post("/pairs/reorder")
def api_pairs_reorder(order: list[str] = Body(...), request: Request = cast(Request, None)) -> dict:
    load_config, save_config = _env()
    try:
        cfg = load_config()
        arr = _cfg_pairs(cfg)
        user = _request_user(request)
        if user and not user.get("is_admin"):
            allowed_ids = {str(pair.get("id") or "") for pair in filter_pairs_for_user(cfg, user, arr)}
            order = [pid for pid in (order or []) if str(pid) in allowed_ids]

        index_map = {str(p.get("id")): i for i, p in enumerate(arr)}
        seen: set[str] = set()
        wanted_ids: list[str] = []
        for pid in (order or []):
            spid = str(pid)
            if spid in index_map and spid not in seen:
                wanted_ids.append(spid)
                seen.add(spid)

        id_set = set(wanted_ids)
        head = [next(p for p in arr if str(p.get("id")) == pid) for pid in wanted_ids]
        tail = [p for p in arr if str(p.get("id")) not in id_set]
        new_arr = head + tail

        prev_ids = [str(p.get("id")) for p in arr]
        final_ids = [str(p.get("id")) for p in new_arr]
        changed = prev_ids != final_ids
        if changed:
            cfg["pairs"] = new_arr
            save_config(cfg)

        unknown_ids = [str(pid) for pid in (order or []) if str(pid) not in index_map]
        return {
            "ok": True,
            "reordered": changed,
            "count": len(new_arr),
            "unknown_ids": unknown_ids,
            "final_order": final_ids,
        }
    except Exception as e:
        try:
            _rt()[8]("TRBL", f"/api/pairs/reorder failed: {e}")
        except Exception:
            pass
        return {"ok": False, "error": _public_error("pair_reorder_failed")}

def _pair_mutation_guard():
    from cw_platform.config_base import CONFIG
    from cw_platform.local_db.operation_lock import exclusive_operation

    operation = exclusive_operation(CONFIG)
    try:
        operation.__enter__()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail="database_operation_busy") from exc
    try:
        yield
    finally:
        operation.__exit__(None, None, None)


@router.put("/pairs/{pair_id}")
def api_pairs_update(pair_id: str, payload: PairPatch = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    load_config, save_config = _env()
    try:
        cfg = load_config()
        arr = _cfg_pairs(cfg)
        upd = payload.model_dump(exclude_unset=True, exclude_none=True)
        if "status_mapping" in payload.model_fields_set:
            upd["status_mapping"] = payload.status_mapping

        for it in arr:
            if str(it.get("id")) == str(pair_id):
                if _managed_pair_blocked(cfg, request, it):
                    return {"ok": False, "error": "profile_scope_denied"}
                if _playlist_managed_pair(it):
                    return {"ok": False, "error": "playlist_managed_pair"}
                if _same_pair_endpoint({**it, **upd}):
                    return {"ok": False, "error": "same_provider_instance"}
                from cw_platform.orchestrator._status_mapping import validate_pair
                from cw_platform.status_mapping import STATUS_MAPPING_ERRORS, StatusMappingValidationError
                try:
                    validate_pair({**it, **upd})
                except StatusMappingValidationError as exc:
                    return {"ok": False, "error": STATUS_MAPPING_ERRORS.get(exc.code, "Invalid status mapping configuration")}
                if "features" in upd:
                    it["features"] = _normalize_features(upd.pop("features"))
                if "providers" in upd:
                    upd["providers"] = _normalize_pair_providers(upd.get("providers"))
                if "source_instance" in upd:
                    upd["source_instance"] = _norm_instance_id(upd.get("source_instance"))
                if "target_instance" in upd:
                    upd["target_instance"] = _norm_instance_id(upd.get("target_instance"))
                _apply_pair_user_matching(it, upd)
                for k, v in upd.items():
                    it[k] = v
                if "profile_id" in upd:
                    _apply_pair_profile_scope(cfg, request, it)

                _enforce_pair_feature_constraints(it)
                if _managed_pair_blocked(cfg, request, it):
                    return {"ok": False, "error": "profile_scope_denied"}
                save_config(cfg)
                return {"ok": True}
        return {"ok": False, "error": "not_found"}
    except Exception as e:
        try:
            _rt()[8]("TRBL", f"/api/pairs PUT failed: {e}")
        except Exception:
            pass
        return {"ok": False, "error": _public_error("pair_update_failed")}



def _cw_state_dir() -> Path:
    try:
        from crosswatch import CW_STATE_DIR
        return Path(CW_STATE_DIR)
    except Exception:
        from cw_platform.config_base import state_dir
        return state_dir()

def _purge_pair_state(pair_id: str, scopes: Sequence[str] = ()) -> dict[str, Any]:
    from cw_platform.status_mapping_store import StatusStore
    StatusStore().purge(pair_id)
    from cw_platform.review_store import ReviewedIssueStore
    ReviewedIssueStore().purge(pair_id)
    state_dir = _cw_state_dir()
    token = str(pair_id or '').strip()
    removed: list[str] = []
    errors: list[str] = []

    if scopes:
        try:
            from cw_platform.config_base import CONFIG
            from services.pair_state import clear_pair_state

            scoped = clear_pair_state(CONFIG, state_dir, scopes)
            removed.extend(scoped.get('files') or [])
            errors.extend(scoped.get('errors') or [])
            clear_caches()
        except Exception as e:
            errors.append(f'pair_state: {e}')

    if not token or not state_dir.exists():
        return {'removed': removed, 'errors': errors}

    paths: list[Path] = []

    try:
        for p in state_dir.rglob('*'):
            try:
                if token in p.name:
                    paths.append(p)
            except Exception:
                continue
    except Exception as e:
        return {'removed': removed, 'errors': [*errors, f'scan_failed: {e}']}

    paths.sort(key=lambda x: len(x.parts), reverse=True)

    for p in paths:
        try:
            rel = str(p.relative_to(state_dir))
        except Exception:
            rel = p.name
        try:
            if p.is_dir():
                shutil.rmtree(p, ignore_errors=False)
            else:
                p.unlink(missing_ok=True)
            removed.append(rel)
        except Exception as e:
            errors.append(f'{rel}: {e}')

    return {'removed': removed, 'errors': errors}

@router.delete("/pairs/{pair_id}", dependencies=[Depends(_pair_mutation_guard)])
def api_pairs_delete(pair_id: str, purge_state: bool = True, request: Request = cast(Request, None)) -> Any:
    load_config, save_config = _env()
    state = {"removed": [], "errors": []}
    try:
        cfg = load_config()
        arr = _cfg_pairs(cfg)
        pair = next((it for it in arr if str(it.get("id")) == str(pair_id)), None)
        if pair is not None and _managed_pair_blocked(cfg, request, pair):
            return {"ok": False, "error": "profile_scope_denied"}
        if pair is not None and _playlist_managed_pair(pair):
            return {"ok": False, "error": "playlist_managed_pair"}
        usages = find_pair_schedule_usage(cfg, pair_id) if pair is not None else []
        if usages:
            return JSONResponse(pair_conflict_payload(pair_id, usages), status_code=409)
        scopes: list[str] = []
        if purge_state and pair is not None:
            try:
                from services.pair_state import pair_scopes, owned_pair_scopes
                from cw_platform.config_base import CONFIG

                scopes = list((pair_scopes(cfg, pair_id) or {}).values())
                scopes.extend(owned_pair_scopes(CONFIG, pair_id))
            except Exception as exc:
                state["errors"].append(f"scope_inventory: {exc}")
        before = len(arr)
        arr[:] = [it for it in arr if str(it.get("id")) != str(pair_id)]
        deleted = before - len(arr)
        if deleted:
            save_config(cfg)
        if purge_state and deleted and pair is not None:
            try:
                cleaned = _purge_pair_state(pair_id, scopes)
                state["removed"].extend(cleaned.get("removed") or [])
                state["errors"].extend(cleaned.get("errors") or [])
            except Exception as exc:
                state["errors"].append(f"pair_state: {exc}")
            try:
                from cw_platform.config_base import CONFIG_BASE
                from services.ignored_items import forget_removed_pairs

                forget_removed_pairs(CONFIG_BASE(), cfg)
            except Exception as exc:
                state["errors"].append(f"ignored_items: {exc}")
        inventory_removed = 0
        if purge_state and deleted and pair is not None:
            try:
                from cw_platform.config_base import CONFIG
                from services.pair_state import clear_uncovered_inventory

                inventory_removed = int(clear_uncovered_inventory(CONFIG, cfg, pair).get("baselines") or 0)
                if inventory_removed:
                    clear_caches()
            except Exception as e:
                state.setdefault("errors", []).append(f"inventory: {e}")
        return {
            "ok": True,
            "deleted": deleted,
            "inventory_removed": inventory_removed,
            "state_removed": len(state.get("removed") or []),
            "state_errors": len(state.get("errors") or []),
            "warnings": ["pair_state_cleanup_failed"] if state.get("errors") else [],
            "state_removed_preview": (state.get("removed") or [])[:25],
        }
    except Exception as e:
        try:
            _rt()[8]("TRBL", f"/api/pairs DELETE failed: {e}")
        except Exception:
            pass
        return {"ok": False, "error": _public_error("pair_delete_failed")}

# Provider counts endpoint
_PROVIDER_COUNTS_CACHE: dict[str, Any] = {"ts": 0.0, "data": None, "revision": None}
_PROVIDER_COUNTS_LOCK = threading.Lock()

def _provider_count_defaults(extra: Any = None) -> dict[str, int]:
    names = sync_provider_names(upper=True)
    if isinstance(extra, Mapping):
        for name in extra.keys():
            key = str(name or "").strip().upper()
            if key and key not in names:
                names.append(key)
    return {name: 0 for name in names}

def _counts_from_state(state: dict | None) -> dict | None:
    if not isinstance(state, dict):
        return None
    provs = state.get("providers")
    if not isinstance(provs, dict) or not provs:
        return None

    out = _provider_count_defaults(provs)
    _append_log = _rt()[8]

    for name, pdata in provs.items():
        key = str(name or "").upper()
        if not key:
            continue

        if not isinstance(pdata, dict):
            _append_log(
                "SYNC",
                f"[!] counts: provider '{key}' node is {type(pdata).__name__} (expected dict); skipping",
            )
            continue

        wl = pdata.get("watchlist")
        count = 0

        if isinstance(wl, dict):
            chk = wl.get("checkpoint")
            if isinstance(chk, dict) and isinstance(chk.get("items"), dict):
                count = len(chk["items"])
            else:
                base = wl.get("baseline")
                if isinstance(base, dict) and isinstance(base.get("items"), dict):
                    count = len(base["items"])
                else:
                    items_node = wl.get("items")
                    if isinstance(items_node, dict):
                        count = len(items_node)
                    elif isinstance(items_node, list):
                        count = len(items_node)
                    elif isinstance(items_node, (int, str)):
                        try:
                            count = int(items_node)
                        except Exception:
                            _append_log(
                                "SYNC",
                                f"[!] counts: provider '{key}' watchlist.items is non-numeric {type(items_node).__name__}; using 0",
                            )
                            count = 0
        elif isinstance(wl, list):
            count = len(wl)
        elif isinstance(wl, (int, str)):
            try:
                count = int(wl)
            except Exception:
                _append_log(
                    "SYNC",
                    f"[!] counts: provider '{key}' watchlist is non-numeric {type(wl).__name__}; using 0",
                )
                count = 0
        elif wl is not None:
            _append_log(
                "SYNC",
                f"[!] counts: provider '{key}' watchlist unexpected type {type(wl).__name__}; using 0",
            )

        out[key] = count

    return out


def _provider_counts_from_db() -> dict[str, int] | None:
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.orchestrator._state_store import StateStore

        counts = StateStore(CONFIG).provider_feature_counts("watchlist")
    except Exception:
        return None
    if not counts:
        return {}
    out = _provider_count_defaults(counts)
    for key, value in counts.items():
        name = str(key or "").strip().upper()
        if not name:
            continue
        out[name] = int(value or 0)
    return out


def _provider_counts_current() -> dict[str, int]:
    counts = _provider_counts_from_db()
    if counts:
        return counts
    cached = _PROVIDER_COUNTS_CACHE.get("data")
    return dict(cached) if isinstance(cached, dict) else _provider_count_defaults()


def _watchlist_revision() -> tuple[Any, ...] | None:
    from cw_platform.config_base import CONFIG
    from cw_platform.local_db.state import fingerprint

    try:
        return fingerprint(CONFIG, {"watchlist"})
    except Exception:
        return None


def _refresh_summary_counts() -> dict[str, int]:
    revision = _watchlist_revision()
    cached = _PROVIDER_COUNTS_CACHE.get("data")
    if revision is None:
        return dict(cached) if cached is not None else _provider_count_defaults()
    if cached is not None and revision == _PROVIDER_COUNTS_CACHE.get("revision"):
        return dict(cached)
    counts = _provider_counts_from_db()
    if counts is None:
        return dict(cached) if cached is not None else _provider_count_defaults()
    data = counts or _provider_count_defaults()
    _PROVIDER_COUNTS_CACHE.update(ts=time.time(), data=data, revision=revision)
    return dict(data)


def _summary_provider_counts(snap: Mapping[str, Any]) -> dict[str, int]:
    cached = _PROVIDER_COUNTS_CACHE.get("data")
    if snap.get("running"):
        return dict(snap.get("provider_counts_pre") or cached or _provider_count_defaults())
    revision = _watchlist_revision()
    if revision is not None and (cached is None or revision != _PROVIDER_COUNTS_CACHE.get("revision")):
        if _PROVIDER_COUNTS_LOCK.acquire(blocking=False):
            def refresh() -> None:
                try:
                    _refresh_summary_counts()
                finally:
                    _PROVIDER_COUNTS_LOCK.release()

            try:
                threading.Thread(target=refresh, name="summary-counts", daemon=True).start()
            except RuntimeError:
                _PROVIDER_COUNTS_LOCK.release()
    return dict(cached or snap.get("provider_counts_post") or snap.get("provider_counts") or _provider_count_defaults())


def _sanitize_scope(v: str) -> str:
    s = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(v or "").strip())
    s = s.strip("_ ")
    return s or "ui"

@contextmanager
def _scope_env(scope: str, *, src: str = "SYNCAPI", dst: str = "SYNCAPI", mode: str = "ui", feature: str = "ui") -> Iterator[None]:
    key = _sanitize_scope(scope)
    new = {
        "CW_PAIR_KEY": key,
        "CW_PAIR_SCOPE": key,
        "CW_SYNC_PAIR": key,
        "CW_PAIR": key,
        "CW_PAIR_SRC": str(src).upper(),
        "CW_PAIR_DST": str(dst).upper(),
        "CW_PAIR_MODE": str(mode or "").strip().lower(),
        "CW_PAIR_FEATURE": str(feature or "").strip().lower(),
    }
    old = {k: os.environ.get(k) for k in new.keys()}
    try:
        for k, v in new.items():
            os.environ[k] = str(v)
        yield
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

def _provider_counts_fast(*, max_age: int = 30, force: bool = False) -> dict:
    now = time.time()
    if (
        not force
        and _PROVIDER_COUNTS_CACHE["data"]
        and (now - _PROVIDER_COUNTS_CACHE["ts"] < max(0, int(max_age)))
    ):
        return dict(_PROVIDER_COUNTS_CACHE["data"])
    counts = _provider_counts_from_db()
    if not counts:
        counts = dict(_PROVIDER_COUNTS_CACHE.get("data") or _provider_count_defaults())
    _PROVIDER_COUNTS_CACHE.update(ts=now, data=counts, revision=None)
    return counts

def _provider_counts_for_user(cfg: Mapping[str, Any], user: Mapping[str, Any]) -> dict[str, int]:
    instances = managed_profile_instances(cfg, user)
    out = _provider_count_defaults()
    if not instances:
        return out
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.orchestrator._state_store import StateStore

        counts = StateStore(CONFIG).provider_feature_counts("watchlist", instances=instances) or {}
    except Exception:
        return out
    for key, value in counts.items():
        name = str(key or "").strip().upper()
        if name:
            out[name] = int(value or 0)
    return out


@router.get("/sync/providers/counts")
def api_provider_counts(
    max_age: int = 30,
    force: bool = False,
    source: str = "state",
    request: Request = cast(Request, None),
) -> dict:
    user = _request_user(request)
    if user and not user.get("is_admin"):
        return _provider_counts_for_user(_env()[0]() or {}, user)
    src = (source or "state").lower().strip()
    if src in ("state", "auto"):
        return _provider_counts_current()
    return _provider_counts_fast(max_age=max_age, force=bool(force))


def _enabled_from_pairs(pairs: Sequence[Mapping[str, Any]]) -> dict[str, bool]:
    out = _lanes_enabled_defaults()
    for key in FEATURE_KEYS:
        out[key] = False
    for pair in pairs:
        feats = pair.get("features")
        if not isinstance(feats, Mapping):
            continue
        for key in FEATURE_KEYS:
            value = feats.get(key)
            if isinstance(value, Mapping):
                out[key] = out[key] or coerce_bool(value.get("enable", value.get("enabled", True)), True)
            else:
                out[key] = out[key] or coerce_bool(value, False)
    return out


def _empty_summary_for_pairs(pairs: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return {
        "running": False,
        "features": {key: {"added": 0, "removed": 0, "updated": 0} for key in FEATURE_KEYS},
        "enabled": _enabled_from_pairs(pairs),
        "timeline": {},
        "provider_counts": {},
        "pair_scope_ids": [str(pair.get("id") or "").strip() for pair in pairs if str(pair.get("id") or "").strip()],
    }


def _scope_summary_for_user(cfg: dict[str, Any], user: Mapping[str, Any] | None, snap: dict[str, Any],
                            requested_profile: str = "", *, global_progress: bool = False) -> dict[str, Any]:
    admin = not isinstance(user, Mapping) or bool(user.get("is_admin"))
    defaults = admin and normalize_overview_scope(requested_profile) == DEFAULT_OVERVIEW_SCOPE
    if admin and not defaults:
        return {key: value for key, value in snap.items() if key not in {"pair_summaries", "pair_attribution_complete", "_active_pair_summary"}}
    from cw_platform.orchestrator._pairs import expand_sync_user_pairs

    candidates = [pair for pair in cfg.get("pairs", []) if isinstance(pair, dict)]
    parents = filter_pairs_for_profile(cfg, DEFAULT_OVERVIEW_SCOPE, candidates) if defaults else filter_pairs_for_user(cfg, user, candidates)
    pairs = [dict(pair) for pair in expand_sync_user_pairs({**cfg, "pairs": parents})]
    scope = DEFAULT_OVERVIEW_SCOPE if defaults else managed_profile_id(user) or "__none__"
    out = run_summary.scoped_summary(snap, pairs, scope=scope, global_progress=defaults or global_progress, merge=_merge_spotlight_items)
    out["enabled"] = _enabled_from_pairs(pairs)
    return out


def _scope_request_summary(cfg: dict[str, Any], request: Request | None, snap: dict[str, Any]) -> dict[str, Any]:
    user = _request_user(request)
    requested = str(request.query_params.get("user_profile") or "") if request is not None else ""
    original = getattr(getattr(request, "state", None), "cw_user", None)
    admin = isinstance(original, Mapping) and bool(original.get("is_admin"))
    return _scope_summary_for_user(cfg, user, snap, requested, global_progress=admin)

_MANAGED_RUN_KEYS = frozenset({"pair_id", "pairId", "pair_scope", "source", "dry_run"})


def _managed_run_payload(payload: Any) -> dict[str, Any]:
    out = {key: value for key, value in payload.items() if key in _MANAGED_RUN_KEYS} if isinstance(payload, dict) else {}
    if str(out.get("source") or "").strip().lower() == "scheduler":
        out.pop("source")
    return out


# Trigger sync run endpoint
@router.post("/run")
def api_run_sync(payload: dict | None = Body(None), request: Request = cast(Request, None)) -> dict[str, Any]:
    rt = _rt()
    LOG_BUFFERS, RUNNING_PROCS, SYNC_PROC_LOCK = rt[0], rt[1], rt[2]
    with SYNC_PROC_LOCK:
        if _is_sync_running():
            return {"ok": False, "error": "Sync already running"}
        cfg = _env()[0]()
        pairs = list((cfg or {}).get("pairs") or [])
        user = _request_user(request)
        if user and not user.get("is_admin"):
            pairs = filter_pairs_for_user(cfg, user, pairs)
            payload = _managed_run_payload(payload)
        requested_scope = (payload or {}).get("pair_scope_ids") if isinstance(payload, dict) else None
        scheduler_scope = isinstance(requested_scope, list) and str((payload or {}).get("source") or "").strip().lower() == "scheduler"
        if scheduler_scope:
            wanted = {str(value or "").strip() for value in (requested_scope or []) if str(value or "").strip()}
            pairs = [p for p in pairs if str(p.get("id") or "") in wanted]

        pair_id = ""
        try:
            if isinstance(payload, dict):
                pair_id = str(payload.get("pair_id") or payload.get("pairId") or payload.get("pair_scope") or "").strip()
        except Exception:
            pair_id = ""

        if pair_id:
            pair = next((p for p in pairs if str(p.get("id") or "") == pair_id), None)
            if not pair:
                return {"ok": False, "error": f"Pair not found: {pair_id}"}
            if not coerce_bool(pair.get("enabled", True), True):
                return {"ok": False, "error": f"Pair disabled: {pair_id}"}
            pairs = [pair]
        if not any(p.get("enabled", True) for p in pairs):
            _summary_reset()
            _summary_set("raw_started_ts", str(time.time()))
            _summary_set("started_at", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
            _summary_set_timeline("start", True)
            _sync_progress_ui("[i] No pairs configured - skipping sync. Configure/Enable one or more pairs to enable syncing.")
            _sync_progress_ui("[SYNC] exit code: 0")

            return {"ok": True, "skipped": "no_pairs_configured"}
        if str((payload or {}).get("source") or "").strip().lower() != "scheduler":
            clear_queue_stop()

        run_id = str(int(time.time() * 1000))
        overrides = {
            key: value
            for key, value in (payload or {}).items()
            if key not in {"pair_id", "pairId", "pair_scope", "pair_scope_ids", "_cw_on_start"}
        }
        if pair_id:
            overrides["pair_id"] = pair_id
        if (user and not user.get("is_admin")) or scheduler_scope:
            overrides["pair_scope_ids"] = [str(pair.get("id") or "") for pair in pairs if str(pair.get("id") or "")]
        th = threading.Thread(
            target=_run_pairs_thread_entry,
            args=(run_id,),
            kwargs={"overrides": overrides},
            daemon=True,
        )
        _start_run_thread(th, run_id, RUNNING_PROCS)
        on_start = (payload or {}).get("_cw_on_start") if isinstance(payload, dict) else None
        if callable(on_start):
            on_start(th)
        _rt()[8]("SYNC", f"[i] Triggered sync run {run_id}")
        return {"ok": True, "run_id": run_id}

def run_log_visible_to_user(cfg: Mapping[str, Any], user: Mapping[str, Any] | None,
                            buffer: list[str] | None = None) -> bool:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")):
        return True
    try:
        allowed = pair_ids_for_user(dict(cfg or {}), user)
        scope_raw = [buffer.pair_id] if isinstance(buffer, _PreviewLog) else _summary_snapshot().get("pair_scope_ids")
        scope_ids = {str(value or "").strip() for value in scope_raw if str(value or "").strip()} if isinstance(scope_raw, list) else set()
    except Exception:
        return False
    return bool(scope_ids) and scope_ids.issubset(allowed)


@router.post("/run/cancel")
def api_cancel_sync(request: Request = cast(Request, None)) -> Any:
    if not _is_sync_running():
        clear_cancel()
        return {"ok": False, "error": "No sync running", "running": False}
    thread = _rt()[1].get("SYNC")
    if (thread is None or not thread.is_alive()) and _external_sync_running():
        return {"ok": False, "error": "This sync must be cancelled where it was started.", "running": True}
    preview = getattr(thread, "_cw_preview", None)
    user = _request_user(request)
    if user and not user.get("is_admin"):
        try:
            cfg = _env()[0]()
            allowed_ids = pair_ids_for_user(cfg, user)
            scope_raw = [preview[1]] if preview else _summary_snapshot().get("pair_scope_ids")
            scope_ids = {str(value or "").strip() for value in scope_raw if str(value or "").strip()} if isinstance(scope_raw, list) else set()
            if not scope_ids or not scope_ids.issubset(allowed_ids):
                return JSONResponse({"ok": False, "error": "profile_scope_denied"}, status_code=403)
        except Exception:
            return JSONResponse({"ok": False, "error": "profile_scope_denied"}, status_code=403)
    with _rt()[2]:
        if _rt()[1].get("SYNC") is not thread or (thread is not None and not thread.is_alive()):
            return {"ok": False, "error": "The requested sync has finished.", "running": _is_sync_running()}
        state = _request_run_cancel()
    return {"ok": True, "running": True, "run_id": state.get("run_id"), "requested_at": state.get("requested_at")}


def _request_run_cancel() -> dict[str, Any]:
    preview = getattr(_rt()[1].get("SYNC"), "_cw_preview", None)
    run_id = str(preview[0] if preview else _summary_snapshot().get("run_id") or "")
    state = request_cancel(run_id, reason="user")
    if not preview:
        _summary_set("cancel_requested", True)
    _rt()[8]("SYNC", "[!] Cancel requested; stopping after the current batch.")
    return state


def start_import_run(pair: Mapping[str, Any], run_id: str, on_done: Any) -> dict[str, Any]:
    rt = _rt()
    RUNNING_PROCS, SYNC_PROC_LOCK = rt[1], rt[2]

    def run() -> None:
        try:
            _run_pairs_thread_entry(run_id, {"source": "tracker-import"}, import_pair=pair)
        finally:
            on_done(_summary_snapshot())

    with SYNC_PROC_LOCK:
        if _is_sync_running():
            return {"ok": False, "error": "sync_running"}
        clear_queue_stop()
        th = threading.Thread(target=run, name="tracker-import", daemon=True)
        _start_run_thread(th, run_id, RUNNING_PROCS)
        rt[8]("SYNC", f"[i] Triggered tracker import {run_id}")
        return {"ok": True, "run_id": run_id}


def import_run_snapshot(run_id: str) -> dict[str, Any] | None:
    snap = _summary_snapshot()
    return snap if str(snap.get("run_id") or "") == str(run_id) else None


def cancel_import_run(run_id: str) -> bool:
    thread = _rt()[1].get("SYNC")
    if not thread or not thread.is_alive() or getattr(thread, "_cw_preview", None) or import_run_snapshot(run_id) is None:
        return False
    _request_run_cancel()
    return True


@router.get("/run/cancel")
def api_cancel_status() -> dict[str, Any]:
    state = cancel_state()
    return {
        "ok": True,
        "running": _is_sync_running(),
        "cancel_requested": bool(state.get("run_id")),
        "run_id": state.get("run_id"),
        "requested_at": state.get("requested_at"),
    }


@router.get("/run/summary")
def api_run_summary(request: Request = cast(Request, None)) -> JSONResponse:
    try:
        cfg = _env()[0]()
    except Exception:
        cfg = {}
    snap0 = _summary_snapshot_for_response()
    snap = dict(snap0 or {})
    snap.setdefault("features", {})
    snap.setdefault("enabled", _lanes_enabled_defaults())

    tl = snap.get("timeline") or {}
    if tl.get("done") and not tl.get("post"):
        tl["post"] = True
        tl["pre"] = True
        snap["timeline"] = tl

    try:
        _hydrate_summary_spotlights_from_log(snap)
    except Exception:
        pass

    scoped = _scope_request_summary(cfg, request, snap)
    if "summary_scope" not in scoped:
        scoped["provider_counts"] = _summary_provider_counts(snap)
    return JSONResponse(scoped)

@router.get("/run/unresolved")
def api_run_unresolved(request: Request = cast(Request, None)) -> JSONResponse:
    user = _request_user(request)
    if user and not user.get("is_admin"):
        try:
            cfg = _env()[0]()
        except Exception:
            cfg = {}
        if not run_log_visible_to_user(cfg, user):
            return JSONResponse({"total": 0, "items": []})
    try:
        from cw_platform.orchestrator._unresolved import load_unresolved_items
        records = load_unresolved_items()
    except Exception:
        records = []

    items: list[dict[str, Any]] = []
    for rec in records:
        if not isinstance(rec, Mapping):
            continue
        raw_item = rec.get("item")
        item: Mapping[str, Any] = raw_item if isinstance(raw_item, Mapping) else {}
        merged: dict[str, Any] = dict(item)
        merged["reason"] = rec.get("reason")
        line = _format_unresolved_line(merged)
        series = str(item.get("series_title") or item.get("show_title") or "").strip()
        title = str(item.get("title") or item.get("name") or "").strip()
        code = ""
        s, e = item.get("season"), item.get("episode")
        try:
            if s not in (None, "") and e not in (None, ""):
                code = f"S{int(s):02d}E{int(e):02d}"
        except Exception:
            code = ""
        items.append({
            "line": line,
            "title": series or title or "Unknown",
            "code": code,
            "type": str(item.get("type") or ""),
            "reason": _friendly_unresolved_reason(rec.get("reason")),
            "reason_code": str(rec.get("reason") or ""),
            "feature": str(rec.get("feature") or ""),
        })

    items.sort(key=lambda x: (x["reason"], x["title"].lower(), x["code"]))
    return JSONResponse({"total": len(items), "items": items})

@router.get("/run/summary/file")
def api_run_summary_file(request: Request = cast(Request, None)) -> Response:
    try:
        cfg = _env()[0]()
    except Exception:
        cfg = {}
    snap0 = _summary_snapshot_for_response()
    snap = dict(snap0 or {})
    snap.setdefault("features", {})
    snap.setdefault("enabled", _lanes_enabled_defaults())

    js = json.dumps(_scope_request_summary(cfg, request, snap), indent=2)
    return Response(
        content=js,
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="{LAST_SYNC_JSON}"'},
    )

_SSE_HEARTBEAT_SEC = 15.0
_SSE_HEARTBEAT_COMMENT = ": keep-alive\n\n"
_SUMMARY_STREAM_IDLE_SEC = 2.0


def _summary_stream_signal() -> tuple[int, bool] | None:
    import sys
    try:
        module = sys.modules.get("crosswatch") or sys.modules.get("__main__")
        if module is None or getattr(module, "LOG_BUFFERS", None) is not _rt()[0]:
            return None
        return int(module.LOG_NEXT_SEQ.get("SYNC") or 0), _is_sync_running()
    except Exception:
        return None


@router.get("/run/summary/stream")
async def api_run_summary_stream(request: Request) -> StreamingResponse:
    import html, re
    TAG_RE = re.compile(r"<[^>]+>")
    user_for_scope = _request_user(request)
    managed_scope = bool(user_for_scope and not user_for_scope.get("is_admin"))
    scoped_view = managed_scope or normalize_overview_scope(request.query_params.get("user_profile")) == DEFAULT_OVERVIEW_SCOPE

    def snapshot_for_view(hydrate: bool) -> dict[str, Any]:
        try:
            cfg = _env()[0]()
        except Exception:
            cfg = {}
        snap = _summary_snapshot_for_response()
        if hydrate and not scoped_view:
            try:
                _hydrate_summary_spotlights_from_log(snap)
            except Exception:
                pass
        return _scope_request_summary(cfg, request, snap)

    def dehtml(s: str) -> str:
        return html.unescape(TAG_RE.sub("", s or ""))

    def _spot_list_sig(items: Any) -> tuple[int, str]:
        if not isinstance(items, list) or not items:
            return (0, "")
        try:
            tail = [
                f"{_spot_sig(it)}|{_spot_label(it)}"
                for it in items[-3:]
                if isinstance(it, dict)
            ]
            return (len(items), "||".join(tail))
        except Exception:
            return (len(items), "")

    def _lane_key(feats: Any) -> tuple[Any, ...]:
        if not isinstance(feats, dict):
            return ()
        out: list[Any] = []
        for name in FEATURE_KEYS:
            lane = feats.get(name) if isinstance(feats.get(name), dict) else {}
            out.append(
                (
                    name,
                    int((lane or {}).get("added") or 0),
                    int((lane or {}).get("removed") or 0),
                    int((lane or {}).get("updated") or 0),
                    _spot_list_sig((lane or {}).get("spotlight_add")),
                    _spot_list_sig((lane or {}).get("spotlight_remove")),
                    _spot_list_sig((lane or {}).get("spotlight_update")),
                )
            )
        return tuple(out)

    def _phase_key(phase: Any) -> tuple[Any, ...]:
        apply_phase = phase.get("apply") if isinstance(phase, Mapping) else None
        if not isinstance(apply_phase, Mapping):
            return ()
        return (apply_phase.get("total"), apply_phase.get("done"), apply_phase.get("progress"))

    def _enabled_key(enabled: Any) -> tuple[Any, ...]:
        if not isinstance(enabled, dict):
            return ()
        try:
            return tuple(sorted((str(k), coerce_bool(v)) for k, v in enabled.items()))
        except Exception:
            return ()

    def _provider_counts_key(counts: Any) -> tuple[Any, ...]:
        if not isinstance(counts, Mapping):
            return ()
        try:
            return tuple(sorted((str(k).upper(), int(v or 0)) for k, v in counts.items()))
        except Exception:
            return ()
    async def agen():
        last_key = None
        last_hydrate_sig = None
        last_emit = time.monotonic()
        last_signal = None
        last_build = 0.0
        busy = True
        LOG_BUFFERS = _rt()[0]
        try:
            initial_buf = _summary_log(LOG_BUFFERS)
            initial_log_visible = not scoped_view
            last_idx = _summary_stream_replay_start_index(
                initial_buf,
                await asyncio.to_thread(_summary_snapshot_for_response),
                log_visible=initial_log_visible,
            )
        except Exception:
            last_idx = 0

        while True:
            if await request.is_disconnected():
                break
            emitted = False
            buf_len = 0
            log_visible = not scoped_view
            try:
                buf = _summary_log(LOG_BUFFERS)
                buf_len = len(buf)
                if last_idx > len(buf):
                    last_idx = 0
                if last_idx < len(buf):
                    for line in buf[last_idx:] if log_visible else []:
                        raw = dehtml(line).strip()
                        if raw.startswith("{"):
                            try:
                                obj = json.loads(raw)
                                obj = _slim_sync_log_obj(obj) or obj
                            except Exception:
                                continue
                            evt = (str(obj.get("event") or "log").strip() or "log")
                            yield f"event: {evt}\n"
                            yield f"data: {json.dumps(obj, separators=(',',':'))}\n\n"
                            emitted = True
                    last_idx = len(buf)
            except Exception:
                pass

            signal = _summary_stream_signal()
            if busy or signal is None or signal[1] or signal != last_signal or time.monotonic() - last_build >= _SUMMARY_STREAM_IDLE_SEC:
                last_signal, last_build = signal, time.monotonic()
                snap = await asyncio.to_thread(snapshot_for_view, buf_len != last_hydrate_sig)
                last_hydrate_sig = buf_len
                busy = bool(snap.get("running") or snap.get("run_busy") or snap.get("waiting"))
                key = (
                    snap.get("waiting"),
                    snap.get("run_busy"),
                    snap.get("run_id"),
                    snap.get("details_available"),
                    snap.get("running"),
                    json.dumps(snap.get("current_pair"), sort_keys=True),
                    snap.get("exit_code"),
                    snap.get("cancel_requested"),
                    snap.get("cancelled"),
                    _provider_counts_key(snap.get("provider_counts") or snap.get("provider_counts_post")),
                    snap.get("result"),
                    snap.get("duration_sec"),
                    (snap.get("timeline", {}) or {}).get("done"),
                    (snap.get("timeline", {}) or {}).get("pre"),
                    (snap.get("timeline", {}) or {}).get("post"),
                    _phase_key(snap.get("_phase")),
                    _lane_key(snap.get("features")),
                    _enabled_key(snap.get("enabled")),
                )

                if key != last_key:
                    last_key = key
                    yield f"data: {json.dumps(snap, separators=(',',':'))}\n\n"
                    emitted = True

            now = time.monotonic()
            if emitted:
                last_emit = now
            elif (now - last_emit) >= _SSE_HEARTBEAT_SEC:
                yield _SSE_HEARTBEAT_COMMENT
                last_emit = now

            await asyncio.sleep(0.25)

    return StreamingResponse(
        agen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, proxy-revalidate",
            "Pragma": "no-cache",
            "Expires": "0",
            "X-Accel-Buffering": "no",
        },
    )
