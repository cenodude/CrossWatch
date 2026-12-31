# services/analyzer.py
# CrossWatch - Data analyzer for state
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import asyncio
import importlib
import importlib.util
import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Iterable, Iterator, Mapping, cast
from pathlib import Path, PurePosixPath, PureWindowsPath
import hashlib
import json
import re
import sqlite3
import threading
from contextlib import contextmanager
from contextvars import ContextVar
import functools

import requests
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from services.analyzer_mapping import MappingRequest, handle_mapping
from services.analyzer_release import ReleaseRequest, block_ref, handle_release
from services.analyzer_guards import last_run_guards

from cw_platform.access_policy import filter_pairs_for_user, pair_ids_for_user, request_user
from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.trakt_http import paced_request as trakt_paced_request
from cw_platform.id_map import _norm_type, migrate_media_key
from cw_platform.pair_scope import pair_feature_scope
from cw_platform.orchestrator._state_store import StateStore
from cw_platform.orchestrator._scope import scope_safe as endpoint_scope
from cw_platform.anime_mapping.history_coords import (
    HistoryCoordinateAliases,
    build_history_coordinate_aliases,
    limited_fragment_ids,
    native_anime_absolute,
)
from cw_platform.anime_mapping.storage import index_ready as anime_index_ready
from cw_platform.anime_mapping.service import (
    ANIME_ONLY_TARGET_KEYS, AnimeMappingService, anime_only_adds, mapping_enabled_for_pair,
)
from cw_platform.config_base import CONFIG as CONFIG_DIR, load_config
from cw_platform.orchestrator._history_rewatches import HistoryEventIndex, history_event_matches, history_timestamp_tolerance_seconds
from cw_platform.orchestrator._unresolved import is_remove_retry
from cw_platform.ignored_items import REASON as IGNORED, IgnoredItems
from cw_platform.local_db import ignored_items as ignored_store
from cw_platform.orchestrator._anime_kinds import match_type
from cw_platform.orchestrator._pair_skips import PairSkips, load_pair_skips
from cw_platform.local_db import state as sqlite_state
from cw_platform.local_db.legacy_files import DB_MANAGED_ARTIFACTS
from cw_platform.memory_release import register_cache
from cw_platform.modules_registry import get_sync_module_path_by_name, sync_provider_names, load_sync_ops
from cw_platform.history_dates import is_unknown_watch, unknown_date_reason
from cw_platform.provider_instances import normalize_instance_id
from cw_platform.reason_labels import TRACKER_TO_MEDIA_SERVER_MESSAGE, friendly_reason, reason_hint, reason_message
from cw_platform.matching_details import match_details

router = APIRouter(prefix="/api", tags=["analyzer"])
CWS_DIR = CONFIG_DIR / ".cw_state"
_MANUAL_POLICY_REF = "manual policy"
_ANALYZER_FEATURES = ("history", "watchlist", "ratings", "progress", "collection")
REPO_ROOT = Path(__file__).resolve().parents[1]
PROVIDERS_SYNC_DIR = REPO_ROOT / "providers" / "sync"
ORCH_ROOT_DIR = REPO_ROOT / "cw_platform"
ORCH_DIR = ORCH_ROOT_DIR / "orchestrator"
_LOCK = threading.Lock()
_ANALYSIS_CACHE_LOCK = threading.Lock()
_ANALYSIS_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_STATE_CACHE_LOCK = threading.Lock()
_STATE_CACHE: dict[tuple[Any, ...], tuple[Any, ...]] = {}
_STATE_CACHE_MAX = 8
_STATE_USERS: dict[tuple[Any, ...], int] = {}
_SYSTEM_CACHE_LOCK = threading.Lock()
_SYSTEM_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_INFLIGHT_LOCK = threading.Lock()
_INFLIGHT_LOCKS: dict[tuple[Any, ...], threading.Lock] = {}


def _clear_analyzer_caches() -> None:
    for lock, cache in ((_ANALYSIS_CACHE_LOCK, _ANALYSIS_CACHE), (_STATE_CACHE_LOCK, _STATE_CACHE), (_SYSTEM_CACHE_LOCK, _SYSTEM_CACHE)):
        with lock:
            cache.clear()


register_cache("analyzer", _clear_analyzer_caches)

_LOG = logging.getLogger("crosswatch.analyzer")
_TRACKER_PROVIDER_BASES = {"CROSSWATCH", "TRAKT", "SIMKL", "MDBLIST", "ANILIST", "KITSU", "MYANIMELIST", "WETRAKR", "MOVIEPARADISE", "BINGEBASE", "NUVIO"}
_MEDIA_SERVER_PROVIDER_BASES = {"PLEX", "EMBY", "JELLYFIN", "SILO", "TOFA"}
_STRICT_PAIRS_PREFIX = "__cw_strict_pairs__:"


def _sig_lock(sig: tuple[Any, ...]) -> threading.Lock:
    with _INFLIGHT_LOCK:
        if len(_INFLIGHT_LOCKS) > 32:
            _INFLIGHT_LOCKS.clear()
        lk = _INFLIGHT_LOCKS.get(sig)
        if lk is None:
            lk = threading.Lock()
            _INFLIGHT_LOCKS[sig] = lk
        return lk

_DEFAULT_INSTANCE = "default"
_PROV_TOKEN_SEPS = ("@", "#", ":")
_CW_STATE_PARSE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"^(?P<provider>[a-z0-9]+)\.watermarks(?:\.(?P<scope>.+))?\.json$", re.I),
    re.compile(r"^(?P<provider>[a-z0-9]+)[._](?P<feature>[a-z0-9_]+)\.(?P<kind>shadow|index|unresolved|flap|blackbox)(?:\.(?P<scope>.+))?\.json$", re.I),
    re.compile(r"^(?P<provider>[a-z0-9]+)[._](?P<feature>[a-z0-9_]+)(?:\.(?P<scope>.+))?\.(?P<kind>shadow|index|unresolved|flap|blackbox)\.json$", re.I),
    re.compile(r"^(?P<provider>[a-z0-9]+)\.(?P<feature>[a-z0-9_]+)\.(?P<kind>shadow|index|unresolved|flap|blackbox)(?:\.(?P<scope>.+))?\.json$", re.I),
)

def _split_prov_token(v: Any) -> tuple[str, str]:
    raw = str(v or "").strip()
    if not raw:
        return "", _DEFAULT_INSTANCE
    for sep in _PROV_TOKEN_SEPS:
        if sep in raw:
            a, b = raw.split(sep, 1)
            return str(a or "").upper().strip(), normalize_instance_id(b)
    return raw.upper(), _DEFAULT_INSTANCE

def _split_prov_token_ex(v: Any) -> tuple[str, str, bool]:
    raw = str(v or "").strip()
    if not raw:
        return "", _DEFAULT_INSTANCE, False
    for sep in _PROV_TOKEN_SEPS:
        if sep in raw:
            a, b = raw.split(sep, 1)
            return str(a or "").upper().strip(), normalize_instance_id(b), True
    return raw.upper(), _DEFAULT_INSTANCE, False


def _prov_token(prov: str, inst: Any = None) -> str:
    p = str(prov or "").upper().strip()
    i = normalize_instance_id(inst)
    return p if i == _DEFAULT_INSTANCE else f"{p}@{i}"

def _norm_prov_token(v: Any) -> str:
    base, inst = _split_prov_token(v)
    return _prov_token(base, inst)


def _provider_base(v: Any) -> str:
    base, _ = _split_prov_token(v)
    return base


def _is_tracker_provider(v: Any) -> bool:
    return _provider_base(v) in _TRACKER_PROVIDER_BASES


def _is_media_server_provider(v: Any) -> bool:
    return _provider_base(v) in _MEDIA_SERVER_PROVIDER_BASES


def _is_tracker_to_media_server(src: Any, targets: Iterable[Any]) -> bool:
    return _is_tracker_provider(src) and any(_is_media_server_provider(t) for t in targets)


def _sev_rank(value: Any) -> int:
    sev = str(value or "info").strip().lower()
    return {"error": 0, "warn": 1, "warning": 1, "info": 2}.get(sev, 3)


def _problem_sort_key(prob: dict[str, Any]) -> tuple[Any, ...]:
    return (
        _sev_rank(prob.get("severity")),
        str(prob.get("category") or ""),
        str(prob.get("type") or ""),
        str(prob.get("provider") or prob.get("module") or prob.get("artifact") or ""),
        str(prob.get("feature") or ""),
        str(prob.get("key") or ""),
        str(prob.get("path") or prob.get("source") or ""),
    )


def _rel_repo_path(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(REPO_ROOT.resolve())).replace("\\", "/")
    except Exception:
        return str(path)


def _rel_config_path(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(CONFIG_DIR.resolve())).replace("\\", "/")
    except Exception:
        return str(path)


def _json_load_file(path: Path) -> tuple[Any, str | None]:
    try:
        return json.loads(path.read_text(encoding="utf-8")), None
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"


def _problem(
    severity: str,
    typ: str,
    message: str,
    **extra: Any,
) -> dict[str, Any]:
    return {"severity": severity, "type": typ, "message": message, **extra}


def _diagnostic_summary(problems: list[dict[str, Any]]) -> dict[str, Any]:
    by_severity: dict[str, int] = {"error": 0, "warn": 0, "info": 0}
    by_category: dict[str, int] = {}
    by_type: dict[str, int] = {}
    for prob in problems:
        sev = str(prob.get("severity") or "info").strip().lower()
        if sev not in by_severity:
            by_severity[sev] = 0
        by_severity[sev] += 1
        cat = str(prob.get("category") or "general").strip().lower()
        by_category[cat] = int(by_category.get(cat, 0)) + 1
        typ = str(prob.get("type") or "unknown").strip().lower()
        by_type[typ] = int(by_type.get(typ, 0)) + 1
    return {
        "total": len(problems),
        "by_severity": by_severity,
        "by_category": by_category,
        "by_type": by_type,
    }


def _artifact_problem(
    severity: str,
    typ: str,
    path: Path,
    message: str,
    **extra: Any,
) -> dict[str, Any]:
    return {
        "severity": severity,
        "category": "artifact",
        "type": typ,
        "artifact": path.name,
        "path": _rel_config_path(path),
        "message": message,
        **extra,
    }


def _module_problem(
    severity: str,
    typ: str,
    path: Path,
    message: str,
    *,
    category: str,
    module: str,
    **extra: Any,
) -> dict[str, Any]:
    return {
        "severity": severity,
        "category": category,
        "type": typ,
        "module": module,
        "path": _rel_repo_path(path),
        "message": message,
        **extra,
    }




def _cfg() -> dict[str, Any]:
    try:
        cfg = load_config()
    except Exception:
        return {}
    cfg = cfg or {}
    if any(isinstance(pair, Mapping) and pair.get("match_users") for pair in cfg.get("pairs") or []):
        from cw_platform.orchestrator._pairs import expand_sync_user_pairs

        cfg = {**cfg, "pairs": [dict(pair) for pair in expand_sync_user_pairs(cfg)]}
    return cfg


def _tmdb_key() -> str:
    blk = _cfg().get("tmdb")
    if isinstance(blk, dict):
        k = str(blk.get("api_key") or "").strip()
        if k:
            return k
        insts = blk.get("instances")
        if isinstance(insts, dict):
            for _, ib in insts.items():
                if isinstance(ib, dict):
                    k2 = str(ib.get("api_key") or "").strip()
                    if k2:
                        return k2
    return ""

def _trakt_headers() -> dict[str, str]:
    cfg = _cfg()
    base = cfg.get("trakt")
    blocks: list[dict[str, Any]] = []
    if isinstance(base, dict):
        blocks.append(base)
        insts = base.get("instances")
        if isinstance(insts, dict):
            for _, ib in insts.items():
                if isinstance(ib, dict):
                    blocks.append(ib)

    client_id = ""
    token = ""
    for b in blocks:
        if not client_id:
            client_id = str(b.get("client_id") or "").strip()
        if not token:
            token = str(b.get("access_token") or "").strip()
        if client_id and token:
            break

    h: dict[str, str] = {
        "Content-Type": "application/json",
        "trakt-api-version": "2",
        "trakt-api-key": client_id,
        "User-Agent": http_user_agent("Analyzer", override_env="CW_TRAKT_UA"),
    }
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h

def _safe_scope(value: str) -> str:
    s = "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in str(value))
    s = s.strip("_ ")
    while "__" in s:
        s = s.replace("__", "_")
    return s[:96] if s else "default"


def _parse_pairs_raw(pairs_raw: str | None) -> list[str]:
    if not pairs_raw:
        return []
    raw_text = str(pairs_raw)
    if raw_text.startswith(_STRICT_PAIRS_PREFIX):
        raw_text = raw_text[len(_STRICT_PAIRS_PREFIX):]
    out: list[str] = []
    seen: set[str] = set()
    for part in raw_text.split(","):
        v = str(part or "").strip()
        if not v or v in seen:
            continue
        seen.add(v)
        out.append(v)
    return out


def _scoped_pairs_arg(request: Request | None, pairs_raw: str | None) -> str | None:
    user = request_user(request)
    if not user or bool(user.get("is_admin")):
        return pairs_raw
    cfg = _cfg()
    allowed = pair_ids_for_user(cfg, user)
    requested = _parse_pairs_raw(pairs_raw)
    selected = [pid for pid in requested if pid in allowed] if requested else sorted(allowed)
    return _STRICT_PAIRS_PREFIX + ",".join(selected)


def _pair_id(pair: Mapping[str, Any]) -> str:
    return str(pair.get("id") or pair.get("pair_id") or "").strip()


def _config_for_pairs(cfg: dict[str, Any], pairs_raw: str | None) -> dict[str, Any]:
    """Return a shallow config view containing only explicitly selected pairs."""
    selected = set(_parse_pairs_raw(pairs_raw))
    if not selected and not str(pairs_raw or "").startswith(_STRICT_PAIRS_PREFIX):
        return cfg
    out = dict(cfg or {})
    out["_analyzer_pairs_selected"] = True
    out["pairs"] = [
        pair
        for pair in (cfg.get("pairs") or [])
        if isinstance(pair, dict) and _pair_id(pair) in selected
    ]
    return out


def _legacy_state_token(value: Any) -> str | None:
    raw = str(value or "").strip()
    if not raw:
        return None

    posix = PurePosixPath(raw)
    win = PureWindowsPath(raw)
    if posix.name != raw or win.name != raw:
        return None
    if posix.is_absolute() or win.is_absolute() or win.drive or win.root:
        return None
    if raw in (".", ".."):
        return None
    return raw


def _resolve_analyzer_path(path: Path) -> Path:
    candidate = path.resolve()
    roots = [CONFIG_DIR.resolve(), CWS_DIR.resolve()]
    for root in roots:
        try:
            candidate.relative_to(root)
            return candidate
        except ValueError:
            continue
    raise HTTPException(400, "Invalid analyzer path")


def _state_candidates(token: str) -> list[Path]:
    return [
        CONFIG_DIR / f"state.{token}.json",
        CWS_DIR / f"state.{token}.json",
    ]


def _pick_existing(paths: list[Path]) -> Path | None:
    for p in paths:
        try:
            candidate = _resolve_analyzer_path(p)
        except HTTPException:
            continue
        if candidate.exists():
            return candidate
    return None


def _main_state_db_exists() -> bool:
    try:
        from cw_platform.local_db import crosswatch_db_path

        return crosswatch_db_path(CONFIG_DIR).exists()
    except Exception:
        return False


def _feature_set(features: Iterable[str] | None = None) -> set[str]:
    wanted = {str(feature or "").strip().lower() for feature in (features or _ANALYZER_FEATURES)}
    return {feature for feature in wanted if feature in _ANALYZER_FEATURES}


def _load_main_state(features: Iterable[str] | None = None) -> dict[str, Any]:
    try:
        from cw_platform.orchestrator._state_store import StateStore

        state = StateStore(CONFIG_DIR).load_state_features(_feature_set(features))
        return state if isinstance(state, dict) else {}
    except Exception:
        raise HTTPException(500, "Failed to load state")


def _feature_block(state: dict[str, Any], provider: str, feature: str) -> tuple[str, str, str, dict[str, Any]] | None:
    providers = state.get("providers") if isinstance(state, dict) else None
    if not isinstance(providers, dict):
        return None
    base, inst, _ = _split_prov_token_ex(provider)
    node = providers.get(base)
    if not isinstance(node, dict):
        return None
    target = node
    if inst != _DEFAULT_INSTANCE:
        insts = node.get("instances")
        if not isinstance(insts, dict) or not isinstance(insts.get(inst), dict):
            return None
        target = insts.get(inst) or {}
    feat = str(feature or "").strip().lower()
    block = target.get(feat)
    if not isinstance(block, dict):
        return None
    return base, inst, feat, block


def _save_main_feature(state: dict[str, Any], provider: str, feature: str) -> None:
    try:
        from cw_platform.orchestrator._state_store import StateStore

        block = _feature_block(state, provider, feature)
        if block is None:
            raise HTTPException(500, "Invalid analyzer state feature")
        base, inst, feat, feat_block = block
        StateStore(CONFIG_DIR).save_feature_blocks({(base, inst, feat): feat_block})
    except Exception:
        raise HTTPException(500, "Failed to save state")


def _load_state_at(path: Path) -> dict[str, Any]:
    path_resolved = _resolve_analyzer_path(path)
    try:
        return json.loads(path_resolved.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise HTTPException(404, f"{path.name} not found")
    except Exception:
        raise HTTPException(500, f"Failed to parse {path.name}")


def _analysis_pair_ids(pairs_raw: str | None) -> list[str]:
    cfg = _config_for_pairs(_cfg(), pairs_raw)
    ids = [_pair_id(pair) for pair in cfg.get("pairs") or [] if isinstance(pair, Mapping) and _pair_id(pair) and pair.get("enabled") is not False]
    return list(dict.fromkeys(ids))


def _load_state_handles(pairs_raw: str | None, features: Iterable[str] | None = None) -> list[dict[str, Any]]:
    cfg = _cfg()
    selected = set(_analysis_pair_ids(pairs_raw))
    handles: list[dict[str, Any]] = []
    wanted = _feature_set(features)
    for index, pair in enumerate(cfg.get("pairs") or [], 1):
        if not isinstance(pair, Mapping) or _pair_id(pair) not in selected:
            continue
        pid = _pair_id(pair)
        for feature in wanted:
            scope = pair_feature_scope(cfg, pair, feature, index)
            state = StateStore(CONFIG_DIR).for_pair(scope, pair_id=pid).load_state_features({feature})
            handles.append({"pair": pid, "safe": scope, "state": state})
    if handles or cfg.get("pairs") or str(pairs_raw or "").startswith(_STRICT_PAIRS_PREFIX):
        return handles
    state = _load_main_state(features)
    if state.get("providers") or _main_state_db_exists():
        return [{"pair": None, "safe": None, "main": True, "state": state}]
    raise HTTPException(404, "No analyzer state found")


def _merge_states(handles: list[dict[str, Any]], features: Iterable[str] | None = None) -> dict[str, Any]:
    merged: dict[str, Any] = {"providers": {}}
    wanted = _feature_set(features)

    def merge_feat(dst_blk: dict[str, Any], src_blk: dict[str, Any], feat: str) -> None:
        items = ((src_blk.get(feat) or {}).get("baseline") or {}).get("items")
        if not isinstance(items, dict):
            return
        mb = dst_blk.setdefault(feat, {}).setdefault("baseline", {}).setdefault("items", {})
        if not isinstance(mb, dict):
            return

        for k, it in items.items():
            if k not in mb:
                mb[k] = dict(it or {})
                continue

            a = mb.get(k)
            if not isinstance(a, dict) or not isinstance(it, dict):
                continue

            ida = dict(a.get("ids") or {})
            idb = dict(it.get("ids") or {})
            for ns, vv in idb.items():
                if ns not in ida and vv:
                    ida[ns] = vv
            if ida:
                a["ids"] = ida

            for fld in ("title", "year", "type", "series_title", "season", "episode"):
                if fld not in a and fld in it:
                    a[fld] = it.get(fld)

    for h in handles:
        s = h.get("state") or {}
        provs = s.get("providers") if isinstance(s, dict) else None
        if not isinstance(provs, dict):
            continue

        for prov, pv in provs.items():
            if not isinstance(pv, dict):
                continue
            mpv = merged["providers"].setdefault(prov, {})  # type: ignore[index]
            if not isinstance(mpv, dict):
                continue

            for feat in wanted:
                merge_feat(mpv, pv, feat)

            insts = pv.get("instances")
            if not isinstance(insts, dict) or not insts:
                continue

            minst = mpv.setdefault("instances", {})
            if not isinstance(minst, dict):
                minst = {}
                mpv["instances"] = minst

            for inst_id, blk in insts.items():
                if not isinstance(blk, dict):
                    continue
                dib = minst.setdefault(str(inst_id), {})
                if not isinstance(dib, dict):
                    dib = {}
                    minst[str(inst_id)] = dib
                for feat in wanted:
                    merge_feat(dib, blk, feat)

    return merged

def _load_state(pairs_raw: str | None = None, features: Iterable[str] | None = None) -> dict[str, Any]:
    handles = _load_state_handles(pairs_raw, features)
    return _merge_states(handles, features)


def _save_state_at(path: Path, s: dict[str, Any]) -> None:
    path = _resolve_analyzer_path(path)
    with _LOCK:
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(s, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(path)


def _save_state_handle(
    handle: dict[str, Any],
    state: dict[str, Any],
    *,
    provider: str | None = None,
    feature: str | None = None,
) -> None:
    if handle.get("main"):
        if provider and feature:
            _save_main_feature(state, provider, feature)
            return
        raise HTTPException(500, "Analyzer main DB writes require a provider and feature")
    if handle.get("pair") and handle.get("safe"):
        block = _feature_block(state, provider, feature) if provider and feature else None
        if block is None:
            raise HTTPException(400, "A pair feature is required")
        base, instance, name, value = block
        StateStore(CONFIG_DIR).for_pair(handle["safe"]).save_feature_blocks({(base, instance, name): value})
        return
    path = handle.get("path")
    if not isinstance(path, Path):
        raise HTTPException(500, "Invalid analyzer state handle")
    _save_state_at(path, state)


def _save_state(s: dict[str, Any]) -> None:
    raise HTTPException(500, "Analyzer full-state DB writes are disabled")


def _load_manual_state() -> dict[str, Any]:
    try:
        from cw_platform.local_db import manual_policy as sqlite_manual_policy

        return sqlite_manual_policy.load_policy(CONFIG_DIR)
    except Exception:
        return {}

def _block_keys(raw: Any) -> set[str]:
    if isinstance(raw, dict):
        return {str(x) for x in raw.keys() if x}
    if isinstance(raw, (list, tuple, set)):
        return {str(x) for x in raw if x}
    return set()


def _manual_add_blocks(manual: dict[str, Any]) -> dict[tuple[str, str], set[str]]:
    out: dict[tuple[str, str], set[str]] = {}

    def collect(token: str, node: Any) -> None:
        if not isinstance(node, dict):
            return
        for feat, feat_data in node.items():
            if feat == "instances" or not isinstance(feat_data, dict):
                continue
            blocks = _block_keys(feat_data.get("blocks"))
            if blocks:
                out.setdefault((token, str(feat).lower()), set()).update(blocks)

    providers = manual.get("providers") if isinstance(manual, dict) else None
    if not isinstance(providers, dict):
        return out
    for prov, prov_data in providers.items():
        if not isinstance(prov_data, dict):
            continue
        collect(_prov_token(prov), prov_data)
        insts = prov_data.get("instances")
        if isinstance(insts, dict):
            for inst, inst_data in insts.items():
                collect(_prov_token(prov, inst), inst_data)
    return out


def _manual_blocks_for(manual_blocks: dict[tuple[str, str], set[str]], prov: str, feat: str) -> set[str]:
    out: set[str] = set()
    for token in (prov, _provider_base(prov)):
        found = manual_blocks.get((token, feat))
        if found:
            out |= found
    return out

def _iter_items(s: dict[str, Any]) -> Iterable[tuple[str, str, str, dict[str, Any]]]:
    provs = s.get("providers") if isinstance(s, dict) else None
    if not isinstance(provs, dict):
        return
    for prov, pv in provs.items():
        if not isinstance(pv, dict):
            continue

        for feat in _ANALYZER_FEATURES:
            items = (((pv.get(feat) or {}).get("baseline") or {}).get("items") or {})
            if isinstance(items, dict):
                for k, it in items.items():
                    yield _prov_token(str(prov)), feat, str(k), (it or {})

        insts = pv.get("instances")
        if not isinstance(insts, dict) or not insts:
            continue
        for inst_id, blk in insts.items():
            if not isinstance(blk, dict):
                continue
            tok = _prov_token(str(prov), inst_id)
            for feat in _ANALYZER_FEATURES:
                items = (((blk.get(feat) or {}).get("baseline") or {}).get("items") or {})
                if not isinstance(items, dict):
                    continue
                for k, it in items.items():
                    yield tok, feat, str(k), (it or {})

def _bucket(s: dict[str, Any], prov: str, feat: str) -> dict[str, Any] | None:
    provs = s.get("providers") if isinstance(s, dict) else None
    if not isinstance(provs, dict):
        return None

    p, inst, _ = _split_prov_token_ex(prov)
    if not p:
        return None

    pv = provs.get(p)
    if not isinstance(pv, dict):
        return None

    blk: dict[str, Any] = pv
    if inst != _DEFAULT_INSTANCE:
        insts = pv.get("instances")
        if isinstance(insts, dict) and isinstance(insts.get(inst), dict):
            blk = insts.get(inst) or {}
        else:
            return None

    try:
        items = blk[feat]["baseline"]["items"]  # type: ignore[index]
        return items if isinstance(items, dict) else None
    except Exception:
        return None

def _iter_buckets_for_selector(
    s: dict[str, Any],
    prov_selector: str,
    feat: str,
) -> Iterable[tuple[str, dict[str, Any]]]:
    provs = s.get("providers") if isinstance(s, dict) else None
    if not isinstance(provs, dict):
        return

    p, inst, explicit = _split_prov_token_ex(prov_selector)
    if not p:
        return
    pv = provs.get(p)
    if not isinstance(pv, dict):
        return

    if explicit:
        tok = _prov_token(p, inst)
        b = _bucket(s, tok, feat)
        if b is not None:
            yield tok, b
        return

    b0 = _bucket(s, p, feat)
    if b0 is not None:
        yield _prov_token(p, _DEFAULT_INSTANCE), b0

    insts = pv.get("instances")
    if not isinstance(insts, dict):
        return
    for inst_id, blk in insts.items():
        if not isinstance(blk, dict):
            continue
        tok = _prov_token(p, inst_id)
        b = _bucket(s, tok, feat)
        if b is not None:
            yield tok, b


def _find_items(
    s: dict[str, Any],
    prov_selector: str,
    feat: str,
    key: str,
) -> list[tuple[str, dict[str, Any], dict[str, Any]]]:
    hits: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
    for tok, b in _iter_buckets_for_selector(s, prov_selector, feat):
        if key in b and isinstance(b.get(key), dict):
            hits.append((tok, b, b[key]))
    return hits

def _find_item(
    s: dict[str, Any],
    prov: str,
    feat: str,
    key: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    hits = _find_items(s, prov, feat, key)
    if not hits:
        return None, None
    _, b, it = hits[0]
    return b, it

def _counts(s: dict[str, Any]) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    for prov, feat, _, _ in _iter_items(s):
        cur = out.setdefault(prov, {**{name: 0 for name in _ANALYZER_FEATURES}, "total": 0})
        if feat in _ANALYZER_FEATURES:
            cur[feat] = int(cur.get(feat, 0)) + 1
            cur["total"] = int(cur.get("total", 0)) + 1
    return out

def _collect_items(s: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for prov_tok, feat, k, it in _iter_items(s):
        base, inst = _split_prov_token(prov_tok)
        out.append(
            {
                "provider": prov_tok,
                "provider_base": base,
                "instance": None if inst == _DEFAULT_INSTANCE else inst,
                "feature": feat,
                "key": k,
                "title": it.get("title"),
                "year": it.get("year"),
                "type": it.get("type"),
                "series_title": it.get("series_title"),
                "season": it.get("season"),
                "episode": it.get("episode"),
                "ids": it.get("ids") or {},
            }
        )
    return out


def _scoped_item_rows(s: dict[str, Any], cfg: dict[str, Any]) -> list[dict[str, Any]]:
    routes = _pair_map(cfg, s)
    if not routes:
        return [] if cfg.get("pairs") or cfg.get("_analyzer_pairs_selected") else _collect_items(s)
    scope: set[tuple[str, str]] = set(routes.keys())
    for (src, feat), targets in routes.items():
        scope.add((_norm_prov_token(src), feat))
        scope.update((_norm_prov_token(dst), feat) for dst in targets)
    out: list[dict[str, Any]] = []
    for prov_tok, feat, key, item in _iter_items(s):
        if (_norm_prov_token(prov_tok), feat) not in scope:
            continue
        base, inst = _split_prov_token(prov_tok)
        out.append({
            "provider": prov_tok,
            "provider_base": base,
            "instance": None if inst == _DEFAULT_INSTANCE else inst,
            "feature": feat,
            "key": key,
            "title": item.get("title"),
            "year": item.get("year"),
            "type": item.get("type"),
            "series_title": item.get("series_title"),
            "season": item.get("season"),
            "episode": item.get("episode"),
            "ids": item.get("ids") or {},
        })
    return out


def _counts_from_rows(rows: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    for row in rows:
        prov = str(row.get("provider") or "")
        feat = str(row.get("feature") or "").lower()
        cur = out.setdefault(prov, {**{name: 0 for name in _ANALYZER_FEATURES}, "total": 0})
        if feat in _ANALYZER_FEATURES:
            cur[feat] += 1
            cur["total"] += 1
    return out


_ID_RX: dict[str, re.Pattern[str]] = {
    "imdb": re.compile(r"^tt\d{5,}$"),
    "tmdb": re.compile(r"^\d+$"),
    "tvdb": re.compile(r"^\d+$"),
    "plex": re.compile(r"^\d+$"),
    "trakt": re.compile(r"^\d+$"),
    "simkl": re.compile(r"^\d+$"),
    "emby": re.compile(r"^[A-Za-z0-9-]{4,}$"),
    "mdblist": re.compile(r"^\d+$"),
}


def _read_cw_state(allowed_scopes: set[str] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if not (CWS_DIR.exists() and CWS_DIR.is_dir()):
        return out

    scopes = set(allowed_scopes or [])
    scopes.update(scope for scope, (base, _) in _endpoint_retry_scopes(_cfg()).items() if base in scopes)
    for p in sorted(CWS_DIR.glob("*.json")):
        if allowed_scopes is not None:
            scope = str(_cw_state_meta(p).get("scope") or "").removeprefix("pending.")
            if scope not in scopes and not any(p.name.endswith(f".{safe}.json") for safe in scopes):
                continue
        try:
            out[p.name] = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            out[p.name] = {"_error": "parse_error"}
    return out


def _iter_analyzer_artifacts() -> Iterable[Path]:
    if CONFIG_DIR.exists():
        for p in sorted(CONFIG_DIR.glob("*.json")):
            if p.name in DB_MANAGED_ARTIFACTS:
                continue
            yield p
        for p in sorted(CONFIG_DIR.glob("*.json.tmp")):
            yield p
    if CWS_DIR.exists():
        for p in sorted(CWS_DIR.glob("*.json")):
            yield p
        for p in sorted(CWS_DIR.glob("*.json.tmp")):
            yield p


def _validate_state_document(path: Path, data: Any) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_problem("error", "artifact_schema_mismatch", path, "State document must be an object.")]
    providers = data.get("providers")
    if providers is not None and not isinstance(providers, dict):
        probs.append(_artifact_problem("error", "artifact_schema_mismatch", path, "state.providers must be an object."))
    last_sync_epoch = data.get("last_sync_epoch")
    if last_sync_epoch is not None:
        try:
            int(last_sync_epoch)
        except Exception:
            probs.append(_artifact_problem("warn", "artifact_schema_mismatch", path, "last_sync_epoch should be numeric."))
    return probs


def _validate_unresolved_document(path: Path, data: Any, *, pending: bool) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_problem("error", "artifact_schema_mismatch", path, "Unresolved artifact must be an object.")]

    if pending:
        keys = data.get("keys")
        items = data.get("items")
        hints = data.get("hints")
        if keys is not None and not isinstance(keys, list):
            probs.append(_artifact_problem("warn", "artifact_schema_mismatch", path, "Pending unresolved keys must be a list."))
        if items is not None and not isinstance(items, dict):
            probs.append(_artifact_problem("warn", "artifact_schema_mismatch", path, "Pending unresolved items must be an object."))
        if hints is not None and not isinstance(hints, dict):
            probs.append(_artifact_problem("warn", "artifact_schema_mismatch", path, "Pending unresolved hints must be an object."))
        return probs

    bad_rows = 0
    for _, row in data.items():
        if not isinstance(row, dict):
            bad_rows += 1
    if bad_rows:
        probs.append(
            _artifact_problem(
                "warn",
                "artifact_schema_mismatch",
                path,
                "Unresolved artifact rows should be objects.",
                bad_rows=bad_rows,
            )
        )
    return probs


def _validate_blackbox_document(path: Path, data: Any) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_problem("error", "artifact_schema_mismatch", path, "Blackbox artifact must be an object.")]
    bad_rows = 0
    for row in data.values():
        if row is not None and not isinstance(row, dict):
            bad_rows += 1
    if bad_rows:
        probs.append(_artifact_problem("warn", "artifact_schema_mismatch", path, "Blackbox entries should be objects.", bad_rows=bad_rows))
    return probs


def _validate_flap_document(path: Path, data: Any) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_problem("error", "artifact_schema_mismatch", path, "Flap artifact must be an object.")]
    bad_rows = 0
    for row in data.values():
        if not isinstance(row, dict):
            bad_rows += 1
            continue
        if "consecutive" in row:
            try:
                int(row.get("consecutive") or 0)
            except Exception:
                bad_rows += 1
    if bad_rows:
        probs.append(_artifact_problem("warn", "artifact_schema_mismatch", path, "Flap entries should contain numeric counters.", bad_rows=bad_rows))
    return probs


def _validate_tombstones_document(path: Path, data: Any) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_problem("error", "artifact_schema_mismatch", path, "Tombstones document must be an object.")]
    keys = data.get("keys")
    if keys is not None and not isinstance(keys, dict):
        probs.append(_artifact_problem("error", "artifact_schema_mismatch", path, "tombstones.keys must be an object."))
    return probs


def _validate_generic_artifact(path: Path, data: Any) -> list[dict[str, Any]]:
    if isinstance(data, (dict, list)):
        return []
    return [_artifact_problem("warn", "artifact_schema_mismatch", path, "JSON artifact should be an object or list.")]


def _artifact_schema_problems(path: Path, data: Any) -> list[dict[str, Any]]:
    name = path.name.lower()
    if name.endswith(".json.tmp"):
        return []
    if name in DB_MANAGED_ARTIFACTS:
        return _validate_generic_artifact(path, data)
    if name.startswith("state.") and name.endswith(".json"):
        return _validate_state_document(path, data)
    if name == "tombstones.json":
        return _validate_tombstones_document(path, data)
    if name == "ratings_changes.json":
        return _validate_generic_artifact(path, data)
    if ".unresolved.pending." in name or name.endswith(".unresolved.pending.json"):
        return _validate_unresolved_document(path, data, pending=True)
    if ".unresolved." in name or name.endswith(".unresolved.json") or name.endswith("_unresolved.json"):
        return _validate_unresolved_document(path, data, pending=False)
    if name.endswith(".blackbox.json"):
        return _validate_blackbox_document(path, data)
    if name.endswith(".flap.json"):
        return _validate_flap_document(path, data)
    return _validate_generic_artifact(path, data)


def _artifact_diagnostics() -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    for path in _iter_analyzer_artifacts():
        if path.name.endswith(".json.tmp"):
            probs.append(_artifact_problem("warn", "artifact_tmp_leftover", path, "Temporary JSON artifact was left behind."))
            continue
        data, err = _json_load_file(path)
        if err:
            probs.append(_artifact_problem("error", "artifact_parse_error", path, "Artifact JSON could not be parsed.", error=err))
            continue
        probs.extend(_artifact_schema_problems(path, data))
    return probs


def _state_epoch() -> int | None:
    try:
        raw = _load_main_state()
        if isinstance(raw, dict):
            value = raw.get("last_sync_epoch")
            if value is not None:
                return int(value)
    except Exception:
        return None
    return None


def _safe_scope_for_pair(pair: Mapping[str, Any]) -> str:
    pid = str(pair.get("id") or "").strip()
    if pid:
        return _safe_scope(pid)
    src = _prov_token(
        str(pair.get("src") or pair.get("source") or ""),
        pair.get("src_instance") or pair.get("source_instance"),
    )
    dst = _prov_token(
        str(pair.get("dst") or pair.get("target") or ""),
        pair.get("dst_instance") or pair.get("target_instance"),
    )
    mode = str(pair.get("mode") or "one-way").strip().lower() or "one-way"
    return _safe_scope(f"{mode}_{src}-{dst}")


def _active_pairs_by_scope(cfg: dict[str, Any]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for pair in cfg.get("pairs") or []:
        if not isinstance(pair, dict) or pair.get("enabled") is False:
            continue
        src = str(pair.get("src") or pair.get("source") or "").strip().upper()
        dst = str(pair.get("dst") or pair.get("target") or "").strip().upper()
        if not src or not dst:
            continue
        feats = pair.get("features") or {}
        features: list[str] = []
        if isinstance(feats, dict):
            for feat_name, feat_cfg in feats.items():
                if isinstance(feat_cfg, dict):
                    if feat_cfg.get("enable") or feat_cfg.get("enabled"):
                        features.append(str(feat_name).lower())
                elif feat_cfg:
                    features.append(str(feat_name).lower())
        out[_safe_scope_for_pair(pair)] = {
            "id": str(pair.get("id") or "").strip() or None,
            "source": src,
            "target": dst,
            "features": features,
        }
    return out


def _endpoint_retry_scopes(cfg: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
    out: dict[str, tuple[str, str]] = {}
    for index, pair in enumerate(cfg.get("pairs") or [], 1):
        if not isinstance(pair, dict) or pair.get("enabled") is False:
            continue
        src = _provider_base(pair.get("source") or pair.get("src"))
        dst = _provider_base(pair.get("target") or pair.get("dst"))
        if not src or src != dst:
            continue
        instances = {normalize_instance_id(pair.get("source_instance") or pair.get("src_instance")),
                     normalize_instance_id(pair.get("target_instance") or pair.get("dst_instance"))}
        feats = pair.get("features")
        if not isinstance(feats, dict) or not feats:
            feats = {feature: {} for feature in _ANALYZER_FEATURES}
        for feature, fcfg in feats.items():
            if fcfg is False or isinstance(fcfg, dict) and fcfg.get("enable", True) is False:
                continue
            base = pair_feature_scope(cfg, pair, str(feature).lower(), index)
            for instance in instances:
                out[endpoint_scope(instance, pair=base)] = (base, f"{src}@{instance}")
    return out


def _active_feature_scopes(cfg: Mapping[str, Any]) -> set[str]:
    out: set[str] = set()
    for index, pair in enumerate(cfg.get("pairs") or [], 1):
        if not isinstance(pair, dict) or pair.get("enabled") is False:
            continue
        feats = pair.get("features")
        if not isinstance(feats, dict) or not feats:
            feats = {feature: {} for feature in _ANALYZER_FEATURES}
        for feature, fcfg in feats.items():
            if isinstance(fcfg, dict) and fcfg.get("enable", True) is False:
                continue
            try:
                out.add(pair_feature_scope(cfg, pair, str(feature).lower(), index).lower())
            except Exception:
                continue
    out.update(scope.lower() for scope in _endpoint_retry_scopes(cfg))
    return out


def _orphaned_unresolved_scope(meta: Mapping[str, Any], active_scopes: set[str]) -> bool:
    scope = str(meta.get("scope") or "").lower()
    if scope.startswith("pending."):
        scope = scope[len("pending."):]
    return bool(scope) and scope not in active_scopes


def _cw_state_meta(path: Path) -> dict[str, Any]:
    name = path.name
    lower = name.lower()
    if not lower.endswith(".json"):
        return {"name": name, "kind": None}
    base = name[:-5]
    if lower.startswith("state."):
        return {"name": name, "kind": "pair_state", "scope": base[6:]}
    if lower == "tombstones.json":
        return {"name": name, "kind": "tombstones"}
    for rx in _CW_STATE_PARSE_PATTERNS:
        m = rx.match(name)
        if not m:
            continue
        info = {k: v for k, v in m.groupdict().items() if v is not None}
        if ".watermarks" in lower:
            info["kind"] = "watermarks"
        if "provider" in info:
            info["provider"] = str(info["provider"]).upper()
        if "feature" in info:
            info["feature"] = str(info["feature"]).lower()
        if "kind" in info:
            info["kind"] = str(info["kind"]).lower()
        return {"name": name, **info}
    return {"name": name, "kind": "generic"}


def _parse_epochish(value: Any) -> int | None:
    if value is None:
        return None
    try:
        if isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            return int(value)
        s = str(value).strip()
        if not s:
            return None
        if s.isdigit():
            return int(s)
        from datetime import datetime
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    except Exception:
        return None


def _artifact_meta_problem(
    severity: str,
    typ: str,
    path: Path,
    message: str,
    meta: Mapping[str, Any],
    **extra: Any,
) -> dict[str, Any]:
    out = _artifact_problem(severity, typ, path, message, **extra)
    for key in ("provider", "feature", "scope", "kind"):
        if key in meta:
            out[key] = meta.get(key)
    return out


def _preview_item_label(item: Mapping[str, Any] | None, key: str) -> str:
    if not isinstance(item, Mapping):
        return str(key)
    typ = str(item.get("type") or "").strip().lower()
    series = str(item.get("series_title") or item.get("show_title") or item.get("show") or "").strip()
    title = str(item.get("title") or "").strip()
    season = item.get("season")
    episode = item.get("episode")
    try:
        if typ == "episode" and season is not None and episode is not None:
            base = series or title or str(key)
            return f"{base} - S{int(season):02d}E{int(episode):02d}"
        if typ == "season" and season is not None:
            base = series or title or str(key)
            return f"{base} - S{int(season):02d}"
    except (TypeError, ValueError, OverflowError):
        pass
    return title or series or str(key)


def _state_preview_for_key(
    s: Mapping[str, Any] | None,
    provider: str,
    feature: str,
    key: str,
    item: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    provider_key = str(provider or "").upper()
    feature_key = str(feature or "").lower()
    key_str = str(key or "").strip()
    if not key_str:
        return {"key": key_str, "label": ""}

    def label_score(src: Mapping[str, Any] | None) -> tuple[int, int]:
        if not isinstance(src, Mapping):
            return (0, 0)
        typ = str(src.get("type") or "").strip().lower()
        has_series = 1 if str(src.get("series_title") or src.get("show_title") or src.get("show") or "").strip() else 0
        has_title = 1 if str(src.get("title") or "").strip() else 0
        if typ == "episode":
            return (has_series * 3 + has_title, 2)
        if typ == "season":
            return (has_series * 3 + has_title, 1)
        return (has_title * 3 + has_series, 0)

    def pack(found: Mapping[str, Any] | None, found_key: str) -> dict[str, Any]:
        rec: dict[str, Any] = {
            "key": key_str,
            "label": _preview_item_label(found or item, found_key or key_str),
        }
        src = found if isinstance(found, Mapping) else item
        if isinstance(src, Mapping):
            if src.get("type"):
                rec["type"] = str(src.get("type"))
            ids = src.get("ids")
            if isinstance(ids, Mapping):
                rec["ids"] = dict(ids)
        return rec

    if isinstance(s, Mapping):
        bucket = _bucket(dict(s), provider_key, feature_key) or {}
        direct = bucket.get(key_str)
        if isinstance(direct, Mapping):
            return pack(direct, key_str)

        probe = dict(item or {})
        probe["_key"] = key_str
        aliases = set(_alias_keys(probe)) | {key_str}
        best_same: tuple[tuple[int, int], str, Mapping[str, Any]] | None = None
        for cand_key, cand in bucket.items():
            if not isinstance(cand, Mapping):
                continue
            probe_cand = dict(cand)
            probe_cand["_key"] = cand_key
            if aliases.intersection(_alias_keys(probe_cand)):
                score = label_score(cand)
                if best_same is None or score > best_same[0]:
                    best_same = (score, cand_key, cand)
        if best_same is not None:
            return pack(best_same[2], best_same[1])

        best_any: tuple[tuple[int, int, int], str, Mapping[str, Any]] | None = None
        for prov, feat, cand_key, cand in _iter_items(dict(s)):
            if not isinstance(cand, Mapping):
                continue
            probe_cand = dict(cand)
            probe_cand["_key"] = cand_key
            if aliases.intersection(_alias_keys(probe_cand)):
                same_feat = 1 if feat == feature_key else 0
                same_prov = 1 if prov == provider_key else 0
                score2 = (*label_score(cand), same_feat + same_prov)
                if best_any is None or score2 > best_any[0]:
                    best_any = (score2, cand_key, cand)
        if best_any is not None:
            return pack(best_any[2], best_any[1])

    return pack(item, key_str)


def _cw_state_watermark_problems(path: Path, data: Any, meta: Mapping[str, Any], *, now_epoch: int | None) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_meta_problem("error", "cw_state_watermark_invalid", path, "Watermark file must be an object.", meta)]
    # Watermarks are provider-owned runtime state, not user config: validate that
    # values are parseable timestamps, but do not warn about unknown feature keys.
    seen_valid = 0
    for key, value in data.items():
        ep = _parse_epochish(value)
        if ep is None:
            probs.append(_artifact_meta_problem("warn", "cw_state_watermark_invalid", path, "Watermark value could not be parsed as a timestamp.", meta, watermark_key=str(key), value=value))
            continue
        seen_valid += 1
        if now_epoch is not None and ep > now_epoch + 86400:
            probs.append(_artifact_meta_problem("warn", "cw_state_watermark_future", path, "Watermark timestamp is in the future.", meta, watermark_key=str(key), value=value))
    if not seen_valid and data:
        probs.append(_artifact_meta_problem("warn", "cw_state_watermark_empty", path, "Watermark file has keys but no valid timestamps.", meta))
    return probs


def _cw_state_shadow_problems(path: Path, data: Any, meta: Mapping[str, Any]) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    provider = str(meta.get("provider") or "").upper()
    feature = str(meta.get("feature") or "").lower()
    if not isinstance(data, dict):
        return [_artifact_meta_problem("error", "cw_state_shadow_invalid", path, "Shadow file must be an object.", meta)]

    if provider == "TRAKT" and feature == "watchlist":
        if "items" not in data or not isinstance(data.get("items"), dict):
            probs.append(_artifact_meta_problem("warn", "cw_state_shadow_invalid", path, "Trakt watchlist shadow should contain an items map.", meta))
        if "etag" in data and not isinstance(data.get("etag"), str):
            probs.append(_artifact_meta_problem("warn", "cw_state_shadow_invalid", path, "Trakt watchlist shadow etag should be a string.", meta))
    elif provider == "SIMKL" and feature == "watchlist":
        if "items" not in data or not isinstance(data.get("items"), dict):
            probs.append(_artifact_meta_problem("warn", "cw_state_shadow_invalid", path, "Simkl watchlist shadow should contain an items map.", meta))
        buckets = data.get("buckets_seen")
        if buckets is not None and not isinstance(buckets, dict):
            probs.append(_artifact_meta_problem("warn", "cw_state_shadow_invalid", path, "Simkl watchlist shadow buckets_seen should be an object.", meta))
    elif provider == "SIMKL" and feature == "activities":
        if not isinstance(data.get("data"), dict):
            probs.append(_artifact_meta_problem("warn", "cw_state_shadow_invalid", path, "Simkl activities shadow should contain a data object.", meta))
    elif provider == "MDBLIST" and feature == "watchlist":
        if not isinstance(data.get("items"), dict):
            probs.append(_artifact_meta_problem("warn", "cw_state_shadow_invalid", path, "MDBList watchlist shadow should contain an items map.", meta))
    elif provider == "PUBLICMETADB" and feature in {"watchlist", "history", "ratings"}:
        if not isinstance(data.get("items"), dict):
            probs.append(_artifact_meta_problem("warn", "cw_state_shadow_invalid", path, "PublicMetaDB shadow should contain an items map.", meta))
    elif provider in {"JELLYFIN", "EMBY"} and feature in {"history", "ratings"}:
        bad_rows = 0
        total_count = 0
        for row in data.values():
            if isinstance(row, dict):
                cnt = row.get("count", row.get("c", row.get("n", 0)))
                try:
                    total_count += max(0, int(cnt or 0))
                except Exception:
                    bad_rows += 1
            elif isinstance(row, int):
                total_count += max(0, int(row))
            else:
                bad_rows += 1
        if bad_rows:
            probs.append(_artifact_meta_problem("warn", "cw_state_shadow_invalid", path, "Shadow counters should be ints or objects with count fields.", meta, bad_rows=bad_rows))
        if total_count > 0:
            probs.append(_artifact_meta_problem("info", "cw_state_shadow_backlog", path, "Shadow file still tracks outstanding mirrored state.", meta, entries=len(data), total_count=total_count))
    return probs


def _cw_state_unresolved_problems(
    s: Mapping[str, Any] | None,
    path: Path,
    data: Any,
    meta: Mapping[str, Any],
    *,
    now_epoch: int | None,
) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_meta_problem("error", "cw_state_unresolved_invalid", path, "Unresolved file must be an object.", meta)]
    pending = ".pending." in path.name.lower()
    if pending:
        keys = data.get("keys") or []
        items = data.get("items") or {}
        hints = data.get("hints") or {}
        unique_keys = {str(x) for x in keys if x} if isinstance(keys, list) else set()
        if isinstance(items, dict):
            unique_keys.update(str(x) for x in items.keys() if x)
        count = len(unique_keys)
        if count > 0:
            preview: list[dict[str, Any]] = []
            seen: set[str] = set()
            if isinstance(keys, list):
                for raw_key in keys:
                    key = str(raw_key or "").strip()
                    if not key or key in seen:
                        continue
                    seen.add(key)
                    item = items.get(key) if isinstance(items, dict) else None
                    hint = hints.get(key) if isinstance(hints, dict) else None
                    rec = _state_preview_for_key(
                        s,
                        str(meta.get("provider") or ""),
                        str(meta.get("feature") or ""),
                        key,
                        item if isinstance(item, dict) else None,
                    )
                    if isinstance(hint, dict) and hint.get("reason"):
                        rec["reason"] = str(hint.get("reason"))
                        _annotate_reason_message(
                            rec,
                            str(meta.get("provider") or ""),
                            str(meta.get("feature") or ""),
                        )
                    preview.append(rec)
                    if len(preview) >= 5:
                        break
            probs.append(
                _artifact_meta_problem(
                    "info",
                    "cw_state_unresolved_backlog",
                    path,
                    "Pending unresolved entries are waiting to be reconciled.",
                    meta,
                    count=count,
                    affected_items=preview,
                )
            )
        return probs
    count = 0
    stale = 0
    attempts_hot = 0
    preview: list[dict[str, Any]] = []
    for row in data.values():
        if not isinstance(row, dict):
            continue
        count += 1
        ep = _parse_epochish(row.get("ts") or row.get("last_attempt_ts") or row.get("updated") or row.get("since"))
        if now_epoch is not None and ep is not None and ep < (now_epoch - 7 * 86400):
            stale += 1
        tries = row.get("attempts")
        try:
            if tries is not None and int(tries) >= 3:
                attempts_hot += 1
        except Exception:
            pass
    for raw_key, row in list(data.items())[:5]:
        if not isinstance(row, dict):
            continue
        key = str(raw_key or "").strip()
        item = row.get("item") if isinstance(row.get("item"), dict) else None
        rec = _state_preview_for_key(
            s,
            str(meta.get("provider") or ""),
            str(meta.get("feature") or ""),
            key,
            item if isinstance(item, dict) else None,
        )
        if row.get("reason"):
            rec["reason"] = str(row.get("reason"))
        elif row.get("error"):
            rec["reason"] = str(row.get("error"))
        _annotate_reason_message(
            rec,
            str(meta.get("provider") or ""),
            str(meta.get("feature") or ""),
        )
        tries = row.get("attempts")
        if tries is not None:
            try:
                rec["attempts"] = int(tries)
            except Exception:
                pass
        preview.append(rec)
    if count > 0:
        probs.append(
            _artifact_meta_problem(
                "warn",
                "cw_state_unresolved_backlog",
                path,
                "Unresolved entries still exist for this provider/feature.",
                meta,
                count=count,
                stale=stale,
                hot=attempts_hot,
                affected_items=preview,
            )
        )
    return probs


def _cw_state_flap_problems(
    s: Mapping[str, Any] | None,
    path: Path,
    data: Any,
    meta: Mapping[str, Any],
    *,
    promote_after: int,
) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_meta_problem("error", "cw_state_flap_invalid", path, "Flap file must be an object.", meta)]
    hot = 0
    active = 0
    preview: list[dict[str, Any]] = []
    for raw_key, row in data.items():
        if not isinstance(row, dict):
            continue
        try:
            cons = int(row.get("consecutive") or 0)
        except Exception:
            cons = 0
        if cons > 0:
            active += 1
        if cons >= promote_after:
            hot += 1
            if len(preview) < 5:
                rec = _state_preview_for_key(s, str(meta.get("provider") or ""), str(meta.get("feature") or ""), str(raw_key or "").strip(), None)
                rec["reason"] = f"{cons} failed writes in a row" + (f" ({row.get('last_reason')})" if row.get("last_reason") else "")
                preview.append(rec)
    if hot:
        probs.append(_artifact_meta_problem("warn", "cw_state_flap_hot", path, "Some flap counters have reached blackbox promotion threshold.", meta, count=hot, hot=hot, promote_after=promote_after, affected_items=preview))
    elif active:
        probs.append(_artifact_meta_problem("info", "cw_state_flap_active", path, "Flap counters show recent repeated sync friction.", meta, active=active))
    return probs


def _cw_state_blackbox_problems(
    s: Mapping[str, Any] | None,
    path: Path,
    data: Any,
    meta: Mapping[str, Any],
    *,
    now_epoch: int | None,
    cooldown_days: int,
) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(data, dict):
        return [_artifact_meta_problem("error", "cw_state_blackbox_invalid", path, "Blackbox file must be an object.", meta)]
    count = len(data)
    if count <= 0:
        return probs
    prunable = 0
    preview: list[dict[str, Any]] = []
    if now_epoch is not None and cooldown_days > 0:
        for row in data.values():
            if not isinstance(row, dict):
                continue
            since = _parse_epochish(row.get("since"))
            if since is not None and since < (now_epoch - cooldown_days * 86400):
                prunable += 1
    for raw_key, row in list(data.items())[:5]:
        key = str(raw_key or "").strip()
        rec = _state_preview_for_key(
            s,
            str(meta.get("provider") or ""),
            str(meta.get("feature") or ""),
            key,
            None,
        )
        if isinstance(row, dict):
            if row.get("reason"):
                rec["reason"] = str(row.get("reason"))
            since = row.get("since")
            if since is not None:
                rec["since"] = since
        preview.append(rec)
    probs.append(
        _artifact_meta_problem(
            "warn",
            "cw_state_blackbox_active",
            path,
            "Blackbox file is actively blocking keys from sync.",
            meta,
            count=count,
            prunable=prunable,
            affected_items=preview,
        )
    )
    return probs


def _cw_state_pair_state_problems(path: Path, data: Any, meta: Mapping[str, Any], *, active_pairs: Mapping[str, dict[str, Any]]) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    scope = str(meta.get("scope") or "")
    pair = active_pairs.get(scope)
    if pair is None:
        probs.append(_artifact_meta_problem("info", "cw_state_pair_state_orphaned", path, "Pair-scoped state file does not map to an enabled pair.", meta))
        return probs
    if not isinstance(data, dict):
        return [_artifact_meta_problem("error", "cw_state_pair_state_invalid", path, "Pair-scoped state file must be an object.", meta)]
    provs = data.get("providers")
    if not isinstance(provs, dict):
        return [_artifact_meta_problem("error", "cw_state_pair_state_invalid", path, "Pair-scoped state file is missing providers.", meta)]
    missing: list[str] = []
    for side in ("source", "target"):
        prov = str(pair.get(side) or "").upper()
        if prov and prov not in provs:
            missing.append(prov)
    if missing:
        probs.append(_artifact_meta_problem("warn", "cw_state_pair_state_incomplete", path, "Pair-scoped state file is missing one or more pair providers.", meta, missing=missing))
    return probs


_ORPHANABLE_STATE_KINDS = ("unresolved", "blackbox", "flap")


def orphaned_state_files(cfg: Mapping[str, Any] | None = None) -> list[Path]:
    """State artifacts whose pair scope no longer exists, so sync can never read them."""
    try:
        config = cfg if isinstance(cfg, Mapping) else _cfg()
        active_scopes = _active_feature_scopes(config)
    except Exception:
        return []
    out: list[Path] = []
    try:
        paths = sorted(CWS_DIR.glob("*.json"))
    except Exception:
        return []
    for path in paths:
        try:
            meta = _cw_state_meta(path)
        except Exception:
            continue
        kind = str(meta.get("kind") or "")
        if kind not in _ORPHANABLE_STATE_KINDS:
            continue
        if kind == "unresolved":
            if not _orphaned_unresolved_scope(meta, active_scopes):
                continue
        elif str(meta.get("scope") or "").lower() in active_scopes:
            continue
        out.append(path)
    return out


def _cw_state_semantic_diagnostics() -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    try:
        state = _load_main_state()
    except Exception:
        state = {}
    now_epoch = _state_epoch()
    cfg = _cfg()
    bb_cfg = ((cfg.get("sync") or {}).get("blackbox") or {}) if isinstance(cfg, dict) else {}
    try:
        promote_after = max(1, int(bb_cfg.get("promote_after", 3) or 3))
    except Exception:
        promote_after = 3
    try:
        cooldown_days = max(0, int(bb_cfg.get("cooldown_days", 30) or 30))
    except Exception:
        cooldown_days = 30
    active_pairs = _active_pairs_by_scope(cfg)
    active_scopes = _active_feature_scopes(cfg)
    for path in sorted(CWS_DIR.glob("*.json")):
        data, err = _json_load_file(path)
        if err:
            probs.append(_artifact_problem("error", "cw_state_diagnostic_read_failed", path, "Analyzer could not read this state artifact.", error=err))
            continue
        try:
            meta = _cw_state_meta(path)
            kind = str(meta.get("kind") or "")
            if kind == "watermarks":
                probs.extend(_cw_state_watermark_problems(path, data, meta, now_epoch=now_epoch))
            elif kind == "shadow":
                probs.extend(_cw_state_shadow_problems(path, data, meta))
            elif kind == "unresolved" and _orphaned_unresolved_scope(meta, active_scopes):
                continue
            elif kind == "unresolved":
                probs.extend(_cw_state_unresolved_problems(state, path, data, meta, now_epoch=now_epoch))
            elif kind in ("flap", "blackbox") and str(meta.get("scope") or "").lower() not in active_scopes:
                continue
            elif kind == "flap":
                probs.extend(_cw_state_flap_problems(state, path, data, meta, promote_after=promote_after))
            elif kind == "blackbox":
                probs.extend(_cw_state_blackbox_problems(state, path, data, meta, now_epoch=now_epoch, cooldown_days=cooldown_days))
            elif kind == "pair_state":
                probs.extend(_cw_state_pair_state_problems(path, data, meta, active_pairs=active_pairs))
        except Exception as exc:
            probs.append(_artifact_problem("error", "cw_state_diagnostic_failed", path, "Analyzer could not inspect this state artifact.", error=f"{type(exc).__name__}: {exc}"))
    return probs


def _validate_manifest_shape(path: Path, module_name: str, manifest: Any, expected_name: str) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    if not isinstance(manifest, dict):
        return [
            _module_problem(
                "error",
                "provider_manifest_invalid",
                path,
                "Provider manifest must be an object.",
                category="provider",
                module=module_name,
                provider=expected_name,
            )
        ]
    if str(manifest.get("name") or "").strip().upper() != expected_name:
        probs.append(
            _module_problem(
                "warn",
                "provider_manifest_name_mismatch",
                path,
                "Provider manifest name does not match the module name.",
                category="provider",
                module=module_name,
                provider=expected_name,
                manifest_name=manifest.get("name"),
            )
        )
    feats = manifest.get("features")
    if feats is not None and not isinstance(feats, dict):
        probs.append(
            _module_problem(
                "warn",
                "provider_manifest_invalid",
                path,
                "Provider manifest features should be an object.",
                category="provider",
                module=module_name,
                provider=expected_name,
            )
        )
    return probs


def _provider_module_diagnostics() -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    required_ops = ("name", "label", "features", "capabilities", "build_index", "add", "remove")
    for expected_name in sync_provider_names(upper=True):
        if expected_name == "BASE":
            continue
        module_name = get_sync_module_path_by_name(expected_name)
        if not module_name:
            continue
        path = PROVIDERS_SYNC_DIR / f"_mod_{expected_name}.py"
        try:
            spec = importlib.util.find_spec(module_name)
            if spec and spec.origin:
                path = Path(spec.origin)
        except Exception:
            pass
        try:
            mod = importlib.import_module(module_name)
        except Exception as e:
            probs.append(
                _module_problem(
                    "error",
                    "provider_import_failed",
                    path,
                    "Provider module could not be imported.",
                    category="provider",
                    module=module_name,
                    provider=expected_name,
                    error=f"{type(e).__name__}: {e}",
                )
            )
            continue

        ops = getattr(mod, "OPS", None)
        if ops is None:
            probs.append(_module_problem("error", "provider_ops_missing", path, "Provider module does not expose OPS.", category="provider", module=module_name, provider=expected_name))
        else:
            missing = [name for name in required_ops if not hasattr(ops, name)]
            if missing:
                probs.append(
                    _module_problem(
                        "error",
                        "provider_ops_incomplete",
                        path,
                        "Provider OPS is missing required methods.",
                        category="provider",
                        module=module_name,
                        provider=expected_name,
                        missing=missing,
                    )
                )
            else:
                try:
                    ops_name = str(ops.name() or "").strip().upper()
                except Exception as e:
                    probs.append(
                        _module_problem(
                            "error",
                            "provider_ops_name_failed",
                            path,
                            "Provider OPS.name() raised an exception.",
                            category="provider",
                            module=module_name,
                            provider=expected_name,
                            error=f"{type(e).__name__}: {e}",
                        )
                    )
                else:
                    if ops_name != expected_name:
                        probs.append(
                            _module_problem(
                                "warn",
                                "provider_ops_name_mismatch",
                                path,
                                "Provider OPS name does not match the module name.",
                                category="provider",
                                module=module_name,
                                provider=expected_name,
                                ops_name=ops_name,
                            )
                        )

        get_manifest = getattr(mod, "get_manifest", None)
        if not callable(get_manifest):
            probs.append(_module_problem("error", "provider_manifest_missing", path, "Provider module does not expose get_manifest().", category="provider", module=module_name, provider=expected_name))
            continue
        try:
            probs.extend(_validate_manifest_shape(path, module_name, get_manifest(), expected_name))
        except Exception as e:
            probs.append(
                _module_problem(
                    "error",
                    "provider_manifest_failed",
                    path,
                    "Provider manifest could not be evaluated.",
                    category="provider",
                    module=module_name,
                    provider=expected_name,
                    error=f"{type(e).__name__}: {e}",
                )
            )
    return probs


def _orchestrator_module_diagnostics() -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    for path in sorted(ORCH_DIR.glob("*.py")):
        if path.name == "__init__.py":
            continue
        module_name = f"cw_platform.orchestrator.{path.stem}"
        try:
            importlib.import_module(module_name)
        except Exception as e:
            probs.append(
                _module_problem(
                    "error",
                    "orchestrator_import_failed",
                    path,
                    "Orchestrator module could not be imported.",
                    category="orchestrator",
                    module=module_name,
                    error=f"{type(e).__name__}: {e}",
                )
            )
    return probs


def _system_diagnostics() -> list[dict[str, Any]]:
    probs = []
    probs.extend(_artifact_diagnostics())
    probs.extend(_cw_state_semantic_diagnostics())
    probs.extend(_provider_module_diagnostics())
    probs.extend(_orchestrator_module_diagnostics())
    return sorted(probs, key=_problem_sort_key)


_ALIAS_ID_NAMESPACES = (
    "tmdb", "imdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu",
    "plex", "emby", "guid", "mdblist", "publicmetadb", "wetrakr",
)


def _alias_scope_fragment(obj: Mapping[str, Any]) -> str:
    t = (obj.get("type") or "").lower()
    if t not in ("season", "episode"):
        return ""
    season = _hist_num(obj.get("season") if obj.get("season") is not None else obj.get("season_number"))
    if not isinstance(season, int):
        return ""
    if t == "season":
        return f"#season:{season}"
    episode = _hist_num(obj.get("episode") if obj.get("episode") is not None else obj.get("episode_number"))
    if not isinstance(episode, int):
        return ""
    return f"#s{season:02d}e{episode:02d}"


def _alias_keys(obj: dict[str, Any]) -> list[str]:
    t = _norm_type(obj.get("type")) if obj.get("type") else ""
    if t == "anime":
        t = "show"
    ids = dict(obj.get("ids") or {})
    show_ids_raw = obj.get("show_ids")
    show_ids = dict(show_ids_raw) if isinstance(show_ids_raw, Mapping) and show_ids_raw else {}
    out: list[str] = []
    seen: set[str] = set()

    if obj.get("_key"):
        out.append(migrate_media_key(obj["_key"], obj))

    scoped = t in ("season", "episode") and bool(show_ids)
    scope_ids = show_ids if scoped else ids
    frag = _alias_scope_fragment(obj) if scoped else ""

    for ns in _ALIAS_ID_NAMESPACES:
        v = scope_ids.get(ns)
        if v:
            vs = f"{v}{frag}"
            out.append(f"{ns}:{vs}#show" if ns == "tmdb" and t == "show" else f"{ns}:{vs}")
            if t in ("movie", "show", "season", "episode"):
                out.append(f"{t}:{ns}:{vs}")

    if t in ("season", "episode"):
        for ns in _ALIAS_ID_NAMESPACES:
            v = ids.get(ns)
            if v and str(show_ids.get(ns) or "") != str(v):
                out.append(f"ep:{ns}:{v}")

    title = (obj.get("title") or "").strip().lower()
    year = obj.get("year")
    if title and year:
        out.append(f"t:{title}|y:{year}|ty:{t}")

    res: list[str] = []
    for k in out:
        if k not in seen:
            seen.add(k)
            res.append(k)
    return res


def _alias_index(items: dict[str, Any]) -> dict[str, str]:
    idx: dict[str, str] = {}
    for k, v in items.items():
        vv = dict(v)
        vv["_key"] = k
        for ak in _alias_keys(vv):
            idx.setdefault(ak, k)
    return idx

def _class_key(it: dict[str, Any]) -> tuple[str, str, int | None]:
    return ((it.get("type") or "").lower(), (it.get("title") or "").strip().lower(), it.get("year"))

def _pair_map(cfg: dict[str, Any], _state: dict[str, Any]) -> dict[tuple[str, str], list[str]]:
    mp: dict[tuple[str, str], list[str]] = defaultdict(list)
    pairs = cfg.get("pairs") or []

    def add(src: str, feat: str, dst: str) -> None:
        k = (src, feat)
        if dst not in mp[k]:
            mp[k].append(dst)

    for pr in pairs:
        for src_tok, f, dst_tok in _pair_routes(pr):
            add(src_tok, f, dst_tok)

    return mp


def _pair_routes(pr: Any) -> list[tuple[str, str, str]]:
    if not isinstance(pr, dict):
        return []
    src = str(pr.get("src") or pr.get("source") or "").upper().strip()
    dst = str(pr.get("dst") or pr.get("target") or "").upper().strip()
    if not (src and dst) or pr.get("enabled") is False:
        return []

    si = normalize_instance_id(pr.get("src_instance") or pr.get("source_instance"))
    ti = normalize_instance_id(pr.get("dst_instance") or pr.get("target_instance"))
    src_tok = _prov_token(src, si)
    dst_tok = _prov_token(dst, ti)

    mode = str(pr.get("mode") or "one-way").lower()
    feats = pr.get("features")
    feats_list: list[str] = []
    if isinstance(feats, (list, tuple)):
        feats_list = [str(f).lower() for f in feats]
    elif isinstance(feats, dict):
        for name in _ANALYZER_FEATURES:
            f = feats.get(name)
            if isinstance(f, bool):
                if f:
                    feats_list.append(name)
            elif isinstance(f, dict) and (f.get("enable") or f.get("enabled")):
                feats_list.append(name)
    else:
        feats_list = ["history"]

    out: list[tuple[str, str, str]] = []
    for f in feats_list:
        out.append((src_tok, f, dst_tok))
        if mode in ("two-way", "bi", "both", "mirror", "two", "two_way", "two way"):
            out.append((dst_tok, f, src_tok))
    return out


def _history_rewatch_pair_set(cfg: dict[str, Any]) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    for pr in cfg.get("pairs") or []:
        if not isinstance(pr, dict) or pr.get("enabled") is False:
            continue
        feats = pr.get("features")
        hist = feats.get("history") if isinstance(feats, dict) else None
        if not isinstance(hist, dict) or not bool(hist.get("rewatches")):
            continue
        src = str(pr.get("src") or pr.get("source") or "").upper().strip()
        dst = str(pr.get("dst") or pr.get("target") or "").upper().strip()
        if not (src and dst):
            continue
        si = normalize_instance_id(pr.get("src_instance") or pr.get("source_instance"))
        ti = normalize_instance_id(pr.get("dst_instance") or pr.get("target_instance"))
        src_tok = _prov_token(src, si)
        dst_tok = _prov_token(dst, ti)
        out.add((src_tok, dst_tok))
        mode = str(pr.get("mode") or "one-way").lower()
        if mode in ("two-way", "bi", "both", "mirror", "two", "two_way", "two way"):
            out.add((dst_tok, src_tok))
    return out

def _supports_pair_libs(prov: str) -> bool:
    base, _ = _split_prov_token(prov)
    return base in ("PLEX", "EMBY", "JELLYFIN", "SILO", "TOFA")


_TYPE_TOKEN_MAP: dict[str, str] = {
    "movie": "movie",
    "movies": "movie",
    "show": "show",
    "shows": "show",
    "tv": "show",
    "episode": "episode",
    "episodes": "episode",
    "season": "season",
    "seasons": "season",
    "anime": "anime",
    "animes": "anime",
}

def _item_type(it: dict[str, Any]) -> str:
    t = str((it or {}).get("type") or "").strip().lower()
    return _TYPE_TOKEN_MAP.get(t, t)

def _pair_type_filters(cfg: dict[str, Any]) -> dict[tuple[str, str, str], set[str]]:
    out: dict[tuple[str, str, str], set[str]] = {}

    def is_on(feat: Any) -> bool:
        if isinstance(feat, dict) and "enable" in feat:
            return bool(feat.get("enable"))
        return bool(feat)

    def norm_types(raw: Any) -> set[str]:
        if not isinstance(raw, (list, tuple)):
            return set()
        out0: set[str] = set()
        for x in raw:
            s = str(x or "").strip().lower()
            if not s:
                continue
            out0.add(_TYPE_TOKEN_MAP.get(s, s))
        return out0

    def merge_dir(a: str, b: str, feat: str, types0: set[str]) -> None:
        if not types0:
            return
        key = (a, feat, b)
        if key in out:
            out[key] = out[key].intersection(types0)
        else:
            out[key] = set(types0)

    two_way = ("two-way", "bi", "both", "mirror", "two", "two_way", "two way")

    for pr in cfg.get("pairs") or []:
        if not isinstance(pr, dict):
            continue
        src = str(pr.get("src") or pr.get("source") or "").upper().strip()
        dst = str(pr.get("dst") or pr.get("target") or "").upper().strip()
        if not src or not dst:
            continue
        if pr.get("enabled") is False:
            continue

        si = normalize_instance_id(pr.get("src_instance") or pr.get("source_instance"))
        ti = normalize_instance_id(pr.get("dst_instance") or pr.get("target_instance"))
        src_tok = _prov_token(src, si)
        dst_tok = _prov_token(dst, ti)

        mode = str(pr.get("mode") or "one-way").lower()
        feats = pr.get("features") or {}
        if not isinstance(feats, dict):
            continue

        for feat in _ANALYZER_FEATURES:
            fcfg = feats.get(feat)
            if not is_on(fcfg):
                continue

            raw_types = fcfg.get("types") if isinstance(fcfg, dict) else None
            if raw_types is not None:
                if isinstance(raw_types, dict):
                    merge_dir(
                        src_tok,
                        dst_tok,
                        feat,
                        norm_types(
                            raw_types.get(src_tok)
                            or raw_types.get(src)
                            or raw_types.get(src.lower())
                            or raw_types.get(src.upper())
                        ),
                    )
                    if mode in two_way:
                        merge_dir(
                            dst_tok,
                            src_tok,
                            feat,
                            norm_types(
                                raw_types.get(dst_tok)
                                or raw_types.get(dst)
                                or raw_types.get(dst.lower())
                                or raw_types.get(dst.upper())
                            ),
                        )
                else:
                    merge_dir(src_tok, dst_tok, feat, norm_types(raw_types))
                    if mode in two_way:
                        merge_dir(dst_tok, src_tok, feat, norm_types(raw_types))

    return out

def _passes_pair_type_filter(
    pair_types: dict[tuple[str, str, str], set[str]] | None,
    prov: str,
    feat: str,
    dst: str,
    item: dict[str, Any],
) -> bool:
    if not pair_types:
        return True
    p = _norm_prov_token(prov)
    f = str(feat or "").lower()
    d = _norm_prov_token(dst)
    allowed = pair_types.get((p, f, d))
    if not allowed:
        return True
    t = _item_type(item)
    if not t:
        return True
    return t in allowed

def _item_library_id(it: dict[str, Any]) -> str | None:
    if not isinstance(it, dict):
        return None

    for k in (
        "library_id",
        "libraryId",
        "library",
        "section_id",
        "sectionId",
        "section",
        "lib_id",
        "libraryid",
    ):
        v = it.get(k)
        if v not in (None, "", []):
            return str(v).strip()

    for nest_key in ("meta", "server", "userData", "userdata", "extra"):
        nest = it.get(nest_key) or {}
        if isinstance(nest, dict):
            for k in ("library_id", "libraryId", "library", "section_id", "sectionId", "section"):
                v = nest.get(k)
                if v not in (None, "", []):
                    return str(v).strip()

    return None

def _pair_lib_filters(cfg: dict[str, Any]) -> dict[tuple[str, str, str], set[str]]:
    out: dict[tuple[str, str, str], set[str]] = {}
    for pr in cfg.get("pairs") or []:
        src = str(pr.get("src") or pr.get("source") or "").upper().strip()
        dst = str(pr.get("dst") or pr.get("target") or "").upper().strip()
        if not (src and dst):
            continue
        if pr.get("enabled") is False:
            continue

        si = normalize_instance_id(pr.get("src_instance") or pr.get("source_instance"))
        ti = normalize_instance_id(pr.get("dst_instance") or pr.get("target_instance"))
        src_tok = _prov_token(src, si)
        dst_tok = _prov_token(dst, ti)

        mode = str(pr.get("mode") or "one-way").lower()
        feats = pr.get("features") or {}
        if not isinstance(feats, dict):
            continue

        for feat in _ANALYZER_FEATURES:
            fcfg = feats.get(feat) or {}
            if not (isinstance(fcfg, dict) and (fcfg.get("enable") or fcfg.get("enabled"))):
                continue

            libs_dict = fcfg.get("libraries") or {}
            if not isinstance(libs_dict, dict):
                libs_dict = {}

            def add_dir(a_tok: str, a_base: str, b_tok: str) -> None:
                if not _supports_pair_libs(a_tok):
                    return
                endpoint_key = f"{a_base}#{_split_prov_token(a_tok)[1]}"
                raw = libs_dict[endpoint_key] if endpoint_key in libs_dict else (
                    libs_dict.get(a_tok)
                    or libs_dict.get(a_base)
                    or libs_dict.get(a_base.lower())
                    or libs_dict.get(a_base.upper())
                )
                if isinstance(raw, (list, tuple)) and raw:
                    allowed = {str(x).strip() for x in raw if str(x).strip()}
                    if allowed:
                        out[(a_tok, feat, b_tok)] = allowed

            add_dir(src_tok, src, dst_tok)
            if mode in ("two-way", "bi", "both", "mirror", "two", "two_way", "two way"):
                add_dir(dst_tok, dst, src_tok)

    return out

def _passes_pair_lib_filter(
    pair_libs: dict[tuple[str, str, str], set[str]] | None,
    prov: str,
    feat: str,
    dst: str,
    item: dict[str, Any],
) -> bool:
    if not pair_libs:
        return True
    p = _norm_prov_token(prov)
    f = str(feat or "").lower()
    d = _norm_prov_token(dst)
    allowed = pair_libs.get((p, f, d))
    if not allowed:
        return True
    lid = _item_library_id(item)
    if lid is None:
        return True
    return lid in allowed

def _indices_for(s: dict[str, Any]) -> dict[tuple[str, str], dict[str, str]]:
    out: dict[tuple[str, str], dict[str, str]] = {}
    for p, f, _, _ in _iter_items(s):
        key = (p, f)
        if key not in out:
            out[key] = _alias_index(_bucket(s, p, f) or {})
    return out


def _hist_num(v: Any) -> Any:
    try:
        if v is None or v == "":
            return None
        return int(v)
    except Exception:
        return v


_SERVER_SCOPED_ID_KEYS = frozenset({"plex", "jellyfin", "emby", "guid"})


def _history_exact_keys(item: Mapping[str, Any]) -> set[tuple[str, str, Any, Any]]:
    typ = str(item.get("type") or "").strip().lower()
    if typ not in {"episode", "season"}:
        return set()
    sigs = _history_show_signatures(item)
    if not sigs:
        return set()
    season = _hist_num(item.get("season"))
    episode = _hist_num(item.get("episode")) if typ == "episode" else None
    return {(sig, typ, season, episode) for sig in sigs}


def _history_exact_key(item: Mapping[str, Any]) -> tuple[str, str, Any, Any] | None:
    keys = _history_exact_keys(item)
    if not keys:
        return None
    sig = _history_show_signature(dict(item))
    for key in keys:
        if key[0] == sig:
            return key
    return next(iter(keys))


def _history_event_tokens(item: Mapping[str, Any]) -> set[str]:
    typ = str(item.get("type") or "").strip().lower()
    show_ids = item.get("show_ids") if typ in {"episode", "season"} and isinstance(item.get("show_ids"), Mapping) else None
    ids_raw = show_ids if show_ids is not None else item.get("ids")
    ids = ids_raw if isinstance(ids_raw, Mapping) else {}
    show_scope = show_ids is not None or typ == "show"
    out: set[str] = set()
    if typ == "episode":
        season = _hist_num(item.get("season"))
        episode = _hist_num(item.get("episode"))
        if season is None or episode is None:
            return out
        frag = f"#s{int(season):02d}e{int(episode):02d}" if isinstance(season, int) and isinstance(episode, int) else f"#s{season}e{episode}"
    elif typ == "season":
        season = _hist_num(item.get("season"))
        if season is None:
            return out
        frag = f"#season:{season}"
    else:
        frag = ""
    local: set[str] = set()
    for key, value in ids.items():
        if value in (None, ""):
            continue
        namespace = str(key).lower()
        token = f"{namespace}:{str(value).lower()}{frag}"
        if show_scope and namespace in _SERVER_SCOPED_ID_KEYS:
            local.add(token)
        else:
            out.add(token)
    return out or local


def _history_exact_indices(s: dict[str, Any]) -> dict[str, set[tuple[str, str, Any, Any]]]:
    out: dict[str, set[tuple[str, str, Any, Any]]] = {}
    for prov, feat, _, item in _iter_items(s):
        if feat != "history" or not isinstance(item, dict):
            continue
        keys = _history_exact_keys(item)
        if keys:
            out.setdefault(_norm_prov_token(prov), set()).update(keys)
    return out


def _history_show_index(s: dict[str, Any]) -> dict[str, dict[str, dict[str, Any]]]:
    out: dict[str, dict[str, dict[str, Any]]] = {}
    for prov, feat, _, item in _iter_items(s):
        if feat != "history" or not isinstance(item, dict):
            continue
        sigs = _history_show_signatures(item)
        if not sigs:
            continue
        prov_map = out.setdefault(_norm_prov_token(prov), {})
        is_episode = str(item.get("type") or "").strip().lower() == "episode"
        season = item.get("season")
        episode = item.get("episode")
        for sig in sigs:
            entry = prov_map.setdefault(sig, {"episode_count": 0, "episodes": set()})
            if is_episode:
                entry["episode_count"] += 1
                if season is not None and episode is not None:
                    entry["episodes"].add((season, episode))
    return out



def _minute_epoch(value: Any) -> int | None:
    ts = _parse_epochish(value)
    return None if ts is None else ts // 60


def _alias_destination_key(rec: Mapping[str, Any]) -> str:
    dest = str(rec.get("destination_key") or "").strip()
    if dest:
        return dest
    event = str(rec.get("destination_event_key") or "").strip()
    return event.split("@", 1)[0] if event else ""


def _expected_alias_scopes(cfg: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
    out: dict[str, tuple[str, str]] = {}
    for index, pair in enumerate(cfg.get("pairs") or [], 1):
        if not isinstance(pair, Mapping) or pair.get("enabled") is False:
            continue
        src = str(pair.get("src") or pair.get("source") or "").upper().strip()
        dst = str(pair.get("dst") or pair.get("target") or "").upper().strip()
        if not (src and dst):
            continue
        si = normalize_instance_id(pair.get("src_instance") or pair.get("source_instance"))
        ti = normalize_instance_id(pair.get("dst_instance") or pair.get("target_instance"))
        mode = str(pair.get("mode") or "one-way")
        key = pair_feature_scope(cfg, pair, "history", index)
        src_tok = _prov_token(src, si)
        dst_tok = _prov_token(dst, ti)
        out[f"{key}|{src}>{dst}"] = (src_tok, dst_tok)
        if mode.lower() in {"two-way", "two_way", "two way", "bi", "both", "mirror", "two"}:
            out[f"{key}|{dst}>{src}"] = (dst_tok, src_tok)
    return out


def _history_pair_alias_index(
    pairs: Mapping[tuple[str, str], list[str]],
    cfg: Mapping[str, Any] | None = None,
) -> dict[tuple[str, str], dict[str, Any]]:
    out: dict[tuple[str, str], dict[str, Any]] = {}
    if not CWS_DIR.exists() or not CWS_DIR.is_dir():
        return out

    allowed = {
        (src, dst)
        for (src, feat), targets in (pairs or {}).items()
        if str(feat or "").lower() == "history"
        for dst in targets
    }
    if not allowed:
        return out

    expected = _expected_alias_scopes(cfg or {})

    for path in sorted(CWS_DIR.glob("*history.pair_alias*.json")):
        try:
            doc = json.loads(path.read_text("utf-8"))
        except Exception:
            continue
        if not isinstance(doc, Mapping):
            continue
        scoped = expected.get(str(doc.get("scope") or "").strip())
        if scoped is None or scoped not in allowed:
            continue
        items = doc.get("items")
        if not isinstance(items, Mapping):
            continue

        entry = out.setdefault(scoped, {"by_event": {}, "by_minute": {}, "by_plain": {}, "ambiguous": set()})
        for src_event_key, rec in items.items():
            if not isinstance(rec, Mapping):
                continue
            dest_key = _alias_destination_key(rec)
            if not dest_key:
                continue
            event_key = str(src_event_key or "").strip()
            if not event_key:
                continue
            base, _, stamp = event_key.partition("@")
            entry["by_event"][event_key] = dest_key
            minute = _minute_epoch(rec.get("watched_at"))
            if minute is None and stamp:
                minute = _minute_epoch(stamp)
            if minute is not None:
                entry["by_minute"][(base, minute)] = dest_key
            if base in entry["by_plain"] and entry["by_plain"][base] != dest_key:
                entry["ambiguous"].add(base)
            else:
                entry["by_plain"][base] = dest_key

    for entry in out.values():
        for base in entry["ambiguous"]:
            entry["by_plain"].pop(base, None)
    return out


def _history_key_index(s: dict[str, Any]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for prov, feat, key, item in _iter_items(s):
        if feat != "history" or not isinstance(item, dict):
            continue
        out.setdefault(_norm_prov_token(prov), {})[str(key)] = item
    return out


def _alias_peer_key(
    ctx: "_AnalysisContext",
    src_tok: str,
    dst_tok: str,
    item_key: str,
    item: Mapping[str, Any],
) -> str | None:
    entry = (ctx.history_pair_aliases or {}).get((src_tok, dst_tok))
    if not entry:
        return None
    base = str(item_key or "").split("@", 1)[0]
    if not base:
        return None
    minute = _minute_epoch(item.get("watched_at"))
    ts = _parse_epochish(item.get("watched_at"))
    if ts is not None:
        hit = entry["by_event"].get(f"{base}@{ts}")
        if hit:
            return hit
    if minute is not None:
        hit = entry["by_minute"].get((base, minute))
        if hit:
            return hit
    return entry["by_plain"].get(base)


def _alias_peer_present(ctx: "_AnalysisContext", dst_tok: str, dest_key: str, item: Mapping[str, Any]) -> bool:
    dest_items = (ctx.history_keys or {}).get(dst_tok) or {}
    dest_item = dest_items.get(dest_key)
    if not isinstance(dest_item, Mapping):
        return False
    src_minute = _minute_epoch(item.get("watched_at"))
    dst_minute = _minute_epoch(dest_item.get("watched_at"))
    if src_minute is not None and dst_minute is not None and src_minute != dst_minute:
        return False
    return True


def _history_coord_peer_tokens(item: Mapping[str, Any], aliases: Any = None) -> set[str]:
    typ = str(item.get("type") or "").strip().lower()
    if typ not in {"episode", "season"}:
        return set()
    season = _hist_num(item.get("season") if item.get("season") is not None else item.get("season_number"))
    if season is None:
        return set()
    if typ == "episode":
        episode = _hist_num(item.get("episode") if item.get("episode") is not None else item.get("episode_number"))
        if episode is None:
            return set()
        frag = (
            f"#s{int(season):02d}e{int(episode):02d}"
            if isinstance(season, int) and isinstance(episode, int)
            else f"#s{season}e{episode}"
        )
    else:
        frag = f"#season:{season}"

    out: set[str] = set()
    show_ids = item.get("show_ids")
    for source in (limited_fragment_ids(aliases, item, show_ids) if isinstance(show_ids, Mapping) else None, item.get("ids")):
        if not isinstance(source, Mapping):
            continue
        for key, value in source.items():
            if value in (None, ""):
                continue
            out.add(f"{str(key).strip().lower()}:{str(value).strip().lower()}{frag}")
    return out


@dataclass
class _AnimeCoordPair:
    aliases: HistoryCoordinateAliases
    peer_minutes: dict[str, list[int | None]]


class _AnimeHistoryCoords:
    def __init__(self, state: dict[str, Any], cfg: Mapping[str, Any] | None) -> None:
        self.state = state
        self.cfg = dict(cfg or {})
        block = self.cfg.get("anime_mapping")
        self.enabled = bool(isinstance(block, Mapping) and block.get("enabled", False))
        self._pairs: dict[tuple[str, str], _AnimeCoordPair | None] = {}

    def _build(self, src_tok: str, dst_tok: str) -> _AnimeCoordPair | None:
        src_items = _bucket(self.state, src_tok, "history") or {}
        dst_items = _bucket(self.state, dst_tok, "history") or {}
        if not src_items or not dst_items:
            return None
        aliases = build_history_coordinate_aliases(self.cfg, "history", (src_items, dst_items))
        if not aliases.enabled:
            return None
        peers: dict[str, list[int | None]] = {}
        for value in dst_items.values():
            if not isinstance(value, Mapping):
                continue
            tokens = set(aliases.tokens(value)) | _history_coord_peer_tokens(value, aliases)
            if not tokens:
                continue
            minute = _minute_epoch(value.get("watched_at"))
            for token in tokens:
                peers.setdefault(token, []).append(minute)
        if not peers:
            return None
        return _AnimeCoordPair(aliases=aliases, peer_minutes=peers)

    def pair(self, src_tok: str, dst_tok: str) -> _AnimeCoordPair | None:
        if not self.enabled:
            return None
        key = (src_tok, dst_tok)
        if key not in self._pairs:
            try:
                self._pairs[key] = self._build(src_tok, dst_tok)
            except Exception:
                self._pairs[key] = None
        return self._pairs[key]

    def match(
        self,
        src_tok: str,
        dst_tok: str,
        item: Mapping[str, Any],
        *,
        require_minute: bool = False,
    ) -> bool:
        entry = self.pair(src_tok, dst_tok)
        if entry is None:
            return False
        tokens = entry.aliases.tokens(item)
        if not tokens:
            return False
        src_minute = _minute_epoch(item.get("watched_at")) if require_minute else None
        for token in tokens:
            for dst_minute in entry.peer_minutes.get(token) or ():
                if not require_minute:
                    return True
                if src_minute is None or dst_minute is None or src_minute == dst_minute:
                    return True
        return False


class _IgnoredRoutes:
    def __init__(self, config: Mapping[str, Any]) -> None:
        self.routes: dict[tuple[str, str, str], list[tuple[int, str]]] = defaultdict(list)
        self.rules: list[list[dict[str, Any]]] = []
        self.pairs: dict[tuple[str, frozenset[str]], int] = {}
        self.details: dict[int, dict[str, Any]] = {}
        self.matchers: dict[tuple[int, str], IgnoredItems] = {}
        self.checked: dict[tuple[str, str, str], dict[int, tuple[Mapping[str, Any], dict[str, Any] | None]]] = defaultdict(dict)
        self.found = False
        for pair in config.get("pairs") or []:
            routes = _pair_routes(pair)
            if not routes:
                continue
            ends = [(name, instance) for name, instance in {_split_prov_token(token) for src, _, dst in routes for token in (src, dst)}]
            try:
                rules = list(ignored_store.rows(CONFIG_DIR, pair_id=_pair_id(pair), accounts=ends))
            except ignored_store.StorageUnavailable:
                rules = []
            self.found = self.found or bool(rules)
            self.pairs[(_pair_id(pair), frozenset(routes[0][::2]))] = len(self.rules)
            self.rules.append(rules)
            for rule in rules:
                self.details[rule["id"]] = {name: rule[name] for name in ("id", "kind", "pair_id", "provider", "instance", "feature")}
            for src, feature, dst in routes:
                self.routes[(src, feature, dst)].append((len(self.rules) - 1, feature))

    def __bool__(self) -> bool:
        return self.found

    def matcher(self, where: tuple[int, str]) -> IgnoredItems:
        if where not in self.matchers:
            index, feature = where
            self.matchers[where] = IgnoredItems((rule for rule in self.rules[index] if rule["feature"] in ("", feature)), kind_of=match_type)
        return self.matchers[where]

    def matcher_for_pair(self, pair_id: str, ends: Iterable[str], feature: str) -> IgnoredItems | None:
        index = self.pairs.get((pair_id, frozenset(ends)))
        return None if index is None else self.matcher((index, feature))

    def rule_for(self, src: str, feature: str, dst: str, item: Mapping[str, Any]) -> dict[str, Any] | None:
        route = (src, feature, dst)
        checked = self.checked[route]
        answer = checked.get(id(item))
        if answer is None:
            answer = checked[id(item)] = (item, self._find(route, item))
        return answer[1]

    def _find(self, route: tuple[str, str, str], item: Mapping[str, Any]) -> dict[str, Any] | None:
        found = None
        for where in self.routes.get(route, ()):
            rule = self.matcher(where).rule_for(item)
            if rule is None:
                return None
            found = found or self.details[rule]
        return found


@dataclass
class _AnalysisContext:
    state: dict[str, Any]
    cfg: dict[str, Any]
    pairs: dict[tuple[str, str], list[str]]
    aliases: dict[tuple[str, str], dict[str, str]]
    history_exact: dict[str, set[tuple[str, str, Any, Any]]]
    pair_libs: dict[tuple[str, str, str], set[str]]
    pair_types: dict[tuple[str, str, str], set[str]]
    history_show_index: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)
    history_pair_aliases: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    history_keys: dict[str, dict[str, Any]] = field(default_factory=dict)
    history_rewatch_pairs: set[tuple[str, str]] = field(default_factory=set)
    history_matches: dict[tuple[str, str], dict[str, str]] = field(default_factory=dict)
    history_events: dict[str, HistoryEventIndex] = field(default_factory=dict)
    history_identity_items: dict[str, dict[str, list[tuple[str, Mapping[str, Any]]]]] = field(default_factory=dict)
    anime_coords: _AnimeHistoryCoords | None = None
    anime_eligibility: dict[tuple[str, str, str], dict[int, bool]] = field(default_factory=dict)
    episode_groups: Any = None

    cloud_confirmations: dict[str, set[str]] = field(default_factory=dict)
    pair_skips: PairSkips | None = None
    ignored: _IgnoredRoutes | None = None

    def ignored_rule(self, src: str, feat: str, dst: str, item: Mapping[str, Any]) -> dict[str, Any] | None:
        return self.ignored.rule_for(_norm_prov_token(src), feat, _norm_prov_token(dst), item) if self.ignored else None

    def ignored_on_all_routes(self, provider: str, feat: str, item: Mapping[str, Any]) -> bool:
        if not self.ignored:
            return False
        where = _norm_prov_token(provider)
        routes = [(src, dst) for (src, feature), targets in self.pairs.items() if feature == feat for dst in targets
                  if where in (_norm_prov_token(src), _norm_prov_token(dst))]
        return bool(routes) and all(self.ignored_rule(src, feat, dst, item) for src, dst in routes)

    def skip_reason(self, src: str, feat: str, dst: str, item: Mapping[str, Any], *, with_ignored: bool = True) -> str:
        if with_ignored and self.ignored_rule(src, feat, dst, item):
            return IGNORED
        if feat == "history" and is_unknown_watch(item):
            provider, _ = _split_prov_token(dst)
            event_mode = (_norm_prov_token(src), _norm_prov_token(dst)) in self.history_rewatch_pairs
            reason = unknown_date_reason(load_sync_ops(provider), item, event_mode=event_mode)
            if reason:
                return reason
        if not self.pair_skips:
            return ""
        reason = self.pair_skips.reason(feat, _norm_prov_token(src), _norm_prov_token(dst), item)
        if reason == "rewatch_window":
            from cw_platform.orchestrator._same_watch import window_hours

            if not window_hours(_provider_base(dst), self.cfg):
                return ""
        return reason

    def cloud_confirmed(self, target, item):
        from types import SimpleNamespace
        from cw_platform.provider_instances import build_provider_config_view, is_sync_user_instance
        from providers.sync.plex._discover_history import completed_items, _signature

        provider, instance = _split_prov_token(target)
        if provider != "PLEX" or is_sync_user_instance(instance):
            return False
        cache = self.cloud_confirmations
        if target not in cache:
            view = build_provider_config_view(self.cfg, provider, instance)
            plex = dict(view.get("plex") or {})
            plex["history"] = dict(plex.get("history") or {}, discover_fallback=True)
            adapter = SimpleNamespace(config={"plex": plex}, client=SimpleNamespace(user_username=plex.get("username"), selected_username=plex.get("username"), selected_account_id=plex.get("account_id")))
            cache[target] = completed_items(adapter, None)
        return _signature(item) in cache[target]

    def groups(self):
        if self.episode_groups is None:
            from services.analyzer_episode_groups import AnalyzerEpisodeGroups

            self.episode_groups = AnalyzerEpisodeGroups(self)
        return self.episode_groups

    def passes_anime_filter(self, src: str, feat: str, dst: str, item: dict[str, Any]) -> bool:
        target = _provider_base(dst).lower()
        if target not in ANIME_ONLY_TARGET_KEYS:
            return True

        def eligibility(rows: list[dict[str, Any]]) -> dict[int, bool]:
            prepared = rows
            if mapping_enabled_for_pair(self.cfg, _provider_base(src), target):
                svc = AnimeMappingService(self.cfg)
                if svc.ready():
                    prepared = []
                    for row in rows:
                        try:
                            prepared.append(svc.enrich_item(row))
                        except Exception:
                            prepared.append(row)
            kept, _ = anime_only_adds(prepared, self.cfg, {}, feat, target=target)
            accepted = {id(row) for row in kept}
            return {id(row): id(candidate) in accepted for row, candidate in zip(rows, prepared)}

        route = (_norm_prov_token(src), str(feat).lower(), _norm_prov_token(dst))
        if route not in self.anime_eligibility:
            rows = [row for row in (_bucket(self.state, src, feat) or {}).values() if isinstance(row, dict)]
            self.anime_eligibility[route] = eligibility(rows)
        cached = self.anime_eligibility[route].get(id(item))
        if cached is not None:
            return cached
        return eligibility([item])[id(item)]

    def anime_history_match(self, src_tok: str, dst_tok: str, item: Mapping[str, Any], *, require_minute: bool = False) -> bool:
        coords = self.anime_coords
        if coords is None:
            return False
        return coords.match(src_tok, dst_tok, item, require_minute=require_minute)


def _analysis_context(s: dict[str, Any], cfg: dict[str, Any] | None = None) -> _AnalysisContext:
    config = cfg if cfg is not None else _cfg()
    pairs = _pair_map(config, s)
    return _AnalysisContext(
        state=s,
        cfg=config,
        pairs=pairs,
        aliases=_indices_for(s),
        history_exact=_history_exact_indices(s),
        pair_libs=_pair_lib_filters(config),
        pair_types=_pair_type_filters(config),
        history_show_index=_history_show_index(s),
        history_pair_aliases=_history_pair_alias_index(pairs, config),
        history_keys=_history_key_index(s),
        history_rewatch_pairs=_history_rewatch_pair_set(config),
        anime_coords=_AnimeHistoryCoords(s, config),
        pair_skips=_pair_skips_for(config),
        ignored=_IgnoredRoutes(config),
    )


def _pair_skips_for(config: Mapping[str, Any]) -> PairSkips:
    entries: list[tuple[str, str, list[tuple[str, str]]]] = []
    try:
        for index, pair in enumerate(config.get("pairs") or [], 1):
            routes: dict[str, list[tuple[str, str]]] = defaultdict(list)
            for src_tok, feature, dst_tok in _pair_routes(pair):
                routes[feature].append((src_tok, dst_tok))
            entries.extend((pair_feature_scope(config, pair, feature, index), feature, found) for feature, found in routes.items())
        return load_pair_skips(CONFIG_DIR, entries)
    except Exception:
        return load_pair_skips(CONFIG_DIR, ())


def _history_peer_matches(ctx: _AnalysisContext, src: str, dst: str) -> dict[str, str]:
    pair = (src, dst)
    if pair in ctx.history_matches:
        return ctx.history_matches[pair]
    coords = ctx.anime_coords.pair(src, dst) if ctx.anime_coords else None

    def prepared(provider: str, *, source: bool) -> dict[str, Any]:
        out = {}
        for key, item in ctx.history_keys.get(provider, {}).items():
            if ctx.groups().contains(provider, dst if source else src, item):
                continue
            if source and (
                not _passes_pair_lib_filter(ctx.pair_libs, src, "history", dst, item)
                or not _passes_pair_type_filter(ctx.pair_types, src, "history", dst, item)
                or not ctx.passes_anime_filter(src, "history", dst, item)
            ):
                continue
            alias = _alias_peer_key(ctx, src, dst, key, item) if source else None
            tokens = _history_event_tokens(item)
            if coords:
                tokens |= set(coords.aliases.tokens(item)) | _history_coord_peer_tokens(item, coords.aliases)
            if alias:
                tokens = {f"pair_alias:{alias}"}
            elif not source:
                tokens |= {f"pair_alias:{key}", f"pair_alias:{key.split('@', 1)[0]}"}
            out[key] = {**item, "_cw_history_match_tokens": tokens}
        return out

    matches = history_event_matches(
        prepared(src, source=True), prepared(dst, source=False),
        lambda item: item["_cw_history_match_tokens"],
        tolerance_seconds=history_timestamp_tolerance_seconds(ctx.cfg),
    )
    ctx.history_matches[pair] = matches
    return matches


def _target_peer_match(
    ctx: _AnalysisContext,
    prov: str,
    feat: str,
    item_key: str,
    item: dict[str, Any],
    dst: str,
    *,
    with_ignored: bool = True,
) -> str:
    prov_key = _norm_prov_token(prov)
    feat_key = str(feat or "").lower()
    dst_key = _norm_prov_token(dst)
    if not _passes_pair_lib_filter(ctx.pair_libs, prov_key, feat_key, dst_key, item):
        return "filtered"
    if not _passes_pair_type_filter(ctx.pair_types, prov_key, feat_key, dst_key, item):
        return "filtered"
    if not ctx.passes_anime_filter(prov_key, feat_key, dst_key, item):
        return "filtered"
    if ctx.skip_reason(prov_key, feat_key, dst_key, item, with_ignored=with_ignored):
        return "filtered"

    vv = dict(item)
    vv["_key"] = item_key
    # For history episodes/seasons, exact show+season+episode identity wins over
    # generic alias overlap: provider episode IDs differ across Emby/Jellyfin.
    if feat_key == "history":
        group = ctx.groups().match(prov_key, dst_key, item)
        if group:
            return "episode_group_" + group["status"]
        if ctx.groups().contains(dst_key, prov_key, item):
            return ""
        if (prov_key, dst_key) in ctx.history_rewatch_pairs:
            return "history_event" if item_key in _history_peer_matches(ctx, prov_key, dst_key) else ""
        alias_dest = _alias_peer_key(ctx, prov_key, dst_key, item_key, item)
        if alias_dest:
            return "pair_alias" if _alias_peer_present(ctx, dst_key, alias_dest, item) else ""
        exact_keys = _history_exact_keys(item)
        if exact_keys:
            if exact_keys & (ctx.history_exact.get(dst_key) or set()):
                return "history_exact"
    target_aliases = ctx.aliases.get((dst_key, feat_key)) or {}
    if any(alias in target_aliases for alias in _alias_keys(vv)):
        return "alias"
    if feat_key == "history" and ctx.anime_history_match(prov_key, dst_key, item):
        return "anime_coords"
    return ""


def _history_time_differences(
    ctx: _AnalysisContext, prov: str, feat: str, item: Mapping[str, Any], targets: Iterable[str],
) -> list[dict[str, Any]]:
    """Explain unmatched events without accepting a different watch as synchronized."""
    if feat != "history":
        return []
    source_epoch = _parse_epochish(item.get("watched_at"))
    if source_epoch is None:
        return []
    tokens = _history_event_tokens(item)
    differences = []
    for dst in targets:
        if ctx.groups().match(_norm_prov_token(prov), _norm_prov_token(dst), item):
            continue
        if (_norm_prov_token(prov), _norm_prov_token(dst)) not in ctx.history_rewatch_pairs:
            continue
        if dst not in ctx.history_identity_items:
            index: dict[str, list[tuple[str, Mapping[str, Any]]]] = defaultdict(list)
            for key, peer in (ctx.history_keys.get(dst) or {}).items():
                if isinstance(peer, Mapping):
                    for token in _history_event_tokens(peer):
                        index[token].append((key, peer))
            ctx.history_identity_items[dst] = dict(index)
        candidates = {key: peer for token in tokens for key, peer in ctx.history_identity_items[dst].get(token, [])}
        dated = [(abs(source_epoch - epoch), key, peer, epoch) for key, peer in candidates.items()
                 if (epoch := _parse_epochish(peer.get("watched_at"))) is not None]
        if not dated or any(delta == 0 for delta, *_ in dated):
            continue
        _, key, peer, epoch = min(dated, key=lambda row: (row[0], row[1]))
        differences.append({
            "target": dst, "source": prov, "source_watched_at": item.get("watched_at"),
            "target_watched_at": peer.get("watched_at"), "difference_seconds": source_epoch - epoch,
            "target_key": key, "candidate_count": len(dated),
            "message": f"{dst} has this item, but no watch at the source timestamp. The closest recorded watch is shown; it may represent a different playback.",
        })
    return differences


def _target_has_peer(
    ctx: _AnalysisContext,
    prov: str,
    feat: str,
    item_key: str,
    item: dict[str, Any],
    dst: str,
) -> bool:
    match = _target_peer_match(ctx, prov, feat, item_key, item, dst)
    return bool(match) and match not in {"episode_group_pending", "episode_group_waiting", "episode_group_held"}


def _coverage_comparable(feature: str, item: Mapping[str, Any]) -> bool:
    return feature != "history" or _norm_type(item.get("type")) not in {"show", "season"}


def _eligible_targets(ctx: _AnalysisContext, prov: str, feat: str, item: dict[str, Any]) -> list[str]:
    prov_key = _norm_prov_token(prov)
    feat_key = str(feat or "").lower()
    if not _coverage_comparable(feat_key, item):
        return []
    return [
        dst
        for dst in ctx.pairs.get((prov_key, feat_key), [])
        if _bucket(ctx.state, dst, feat_key) is not None
        and _passes_pair_lib_filter(ctx.pair_libs, prov_key, feat_key, dst, item)
        and _passes_pair_type_filter(ctx.pair_types, prov_key, feat_key, dst, item)
        and ctx.passes_anime_filter(prov_key, feat_key, dst, item)
        and not ctx.skip_reason(prov_key, feat_key, dst, item)
    ]


def _missing_targets(
    ctx: _AnalysisContext,
    prov: str,
    feat: str,
    item_key: str,
    item: dict[str, Any],
) -> list[str]:
    return [
        dst
        for dst in _eligible_targets(ctx, prov, feat, item)
        if _target_peer_match(ctx, prov, feat, item_key, item, dst) in {"", "episode_group_pending"}
    ]


def _ignored_problem(ctx: _AnalysisContext, prov: str, feat: str, item_key: str, item: dict[str, Any]) -> list[dict[str, Any]]:
    found: dict[int, tuple[dict[str, Any], list[str]]] = {}
    if not _coverage_comparable(feat, item):
        return []
    for dst in ctx.pairs.get((prov, feat), []):
        rule = ctx.ignored_rule(prov, feat, dst, item)
        if not rule or _bucket(ctx.state, dst, feat) is None:
            continue
        match = _target_peer_match(ctx, prov, feat, item_key, item, dst, with_ignored=False)
        if match == "episode_group_held" and not all(ctx.groups().match(prov, dst, item)["coverage"][dst]):
            match = ""
        if not match:
            found.setdefault(rule["id"], (rule, []))[1].append(dst)
    return [{"severity": "info", "type": "blocked_manual", "provider": prov, "feature": feat, "key": item_key, "ids": item.get("ids") or {},
             "item_type": item.get("type"), **{name: item.get(name) for name in ("title", "year", "series_title", "season", "episode")},
             "targets": targets, "ignored": rule} for rule, targets in found.values()]


def _has_peer_by_pairs(
    s: dict[str, Any],
    pairs: dict[tuple[str, str], list[str]],
    prov: str,
    feat: str,
    item_key: str,
    item: dict[str, Any],
    idx_cache: dict[tuple[str, str], dict[str, str]],
    pair_libs: dict[tuple[str, str, str], set[str]] | None = None,
    pair_types: dict[tuple[str, str, str], set[str]] | None = None,
    cfg: dict[str, Any] | None = None,
) -> bool:
    if feat not in _ANALYZER_FEATURES:
        return True

    prov_key = _norm_prov_token(prov)
    feat_key = str(feat or "").lower()
    targets = pairs.get((prov_key, feat_key), [])
    if not targets:
        return True

    ctx = _AnalysisContext(
        state=s,
        cfg=cfg or {},
        pairs=pairs,
        aliases=idx_cache,
        history_exact=_history_exact_indices(s),
        pair_libs=pair_libs or {},
        pair_types=pair_types or {},
        history_pair_aliases=_history_pair_alias_index(pairs, cfg or {}),
        history_keys=_history_key_index(s),
        history_rewatch_pairs=_history_rewatch_pair_set(cfg or {}),
        anime_coords=_AnimeHistoryCoords(s, cfg or {}),
    )
    filtered_targets = _eligible_targets(ctx, prov_key, feat_key, item)
    if not filtered_targets:
        return True
    return all(_target_has_peer(ctx, prov_key, feat_key, item_key, item, dst) for dst in filtered_targets)


def _pair_stats(
    s: dict[str, Any],
    cfg: dict[str, Any] | None = None,
    ctx: _AnalysisContext | None = None,
) -> list[dict[str, Any]]:
    stats: list[dict[str, Any]] = []
    analysis = ctx or _analysis_context(s, cfg)
    for (prov, feat), targets in analysis.pairs.items():
        src_items = _bucket(s, prov, feat) or {}
        for dst in targets:
            if _bucket(s, prov, feat) is None or _bucket(s, dst, feat) is None:
                continue
            total = 0
            synced = 0
            anime_synced = 0
            not_comparable = 0
            group_waiting = group_held = group_synced = 0

            for k, v in src_items.items():
                if not isinstance(v, dict):
                    continue
                if not _passes_pair_lib_filter(analysis.pair_libs, prov, feat, dst, v) or not _passes_pair_type_filter(analysis.pair_types, prov, feat, dst, v):
                    continue
                if not analysis.passes_anime_filter(prov, feat, dst, v):
                    continue
                if analysis.skip_reason(prov, feat, dst, v):
                    continue

                if not _coverage_comparable(feat, v):
                    not_comparable += 1
                    continue

                total += 1
                match = _target_peer_match(analysis, prov, feat, k, v, dst)
                if match == "episode_group_waiting":
                    group_waiting += 1
                elif match == "episode_group_held":
                    group_held += 1
                elif match and match != "episode_group_pending":
                    synced += 1
                if match == "episode_group_synced":
                    group_synced += 1
                if match == "anime_coords":
                    anime_synced += 1

            rec: dict[str, Any] = {
                "source": prov,
                "target": dst,
                "feature": feat,
                "total": total,
                "synced": synced,
                "unsynced": max(total - synced - group_waiting - group_held, 0),
            }
            if not_comparable:
                rec["not_comparable"] = not_comparable
            if anime_synced:
                rec["anime_synced"] = anime_synced
            if group_synced or group_waiting or group_held:
                rec.update(episode_group_synced=group_synced, episode_group_waiting=group_waiting, episode_group_held=group_held)
            stats.append(rec)
    return stats


def _snapshot_gaps(ctx: _AnalysisContext) -> list[dict[str, Any]]:
    gaps = []
    seen = set()
    for (src, feature), targets in ctx.pairs.items():
        for dst in targets:
            route = (tuple(sorted((src, dst))), feature)
            missing = [provider for provider in (src, dst) if _bucket(ctx.state, provider, feature) is None]
            if missing and route not in seen:
                seen.add(route)
                gaps.append(dict(source=src, target=dst, feature=feature, missing=missing))
    return gaps


def _pair_exclusions(
    s: dict[str, Any],
    cfg: dict[str, Any] | None = None,
    ctx: _AnalysisContext | None = None,
) -> list[dict[str, Any]]:
    analysis = ctx or _analysis_context(s, cfg)
    out: list[dict[str, Any]] = []

    for (prov, feat), targets in analysis.pairs.items():
        if not targets:
            continue
        src_items = _bucket(s, prov, feat) or {}
        if not src_items:
            continue

        for dst in targets:
            excluded_types: dict[str, int] = {}
            excluded_libs: dict[str, int] = {}
            excluded_anime = 0
            excluded_skips: dict[str, int] = {}

            scanned_total = 0
            accepted_total = 0

            for v in src_items.values():
                if not isinstance(v, dict):
                    continue

                scanned_total += 1

                if not _passes_pair_type_filter(analysis.pair_types, prov, feat, dst, v):
                    t = _item_type(v)
                    if t:
                        excluded_types[t] = excluded_types.get(t, 0) + 1
                    continue

                if not _passes_pair_lib_filter(analysis.pair_libs, prov, feat, dst, v):
                    lid = _item_library_id(v) or "unknown"
                    excluded_libs[lid] = excluded_libs.get(lid, 0) + 1
                    continue

                if not analysis.passes_anime_filter(prov, feat, dst, v):
                    excluded_anime += 1
                    continue

                skip = analysis.skip_reason(prov, feat, dst, v)
                if skip:
                    excluded_skips[skip] = excluded_skips.get(skip, 0) + 1
                    continue

                accepted_total += 1
            total = sum(excluded_types.values()) + sum(excluded_libs.values()) + excluded_anime + sum(excluded_skips.values())
            if not total:
                continue

            rec: dict[str, Any] = {
                "source": prov,
                "target": dst,
                "feature": feat,
                "excluded_total": total,
                "scanned_total": scanned_total,
                "accepted_total": accepted_total,
            }
            if excluded_types:
                rec["excluded_types"] = excluded_types
            if excluded_libs:
                rec["excluded_libraries"] = excluded_libs
            if excluded_anime:
                rec["excluded_anime_only"] = excluded_anime
            if excluded_skips:
                rec["excluded_reasons"] = excluded_skips
            if excluded_skips.get("dropped"):
                rec["excluded_dropped"] = excluded_skips["dropped"]
            if excluded_skips.get("rewatch_reset"):
                rec["excluded_rewatch_reset"] = excluded_skips["rewatch_reset"]
            if excluded_skips.get("provider_skipped"):
                rec["excluded_provider_skipped"] = excluded_skips["provider_skipped"]
            if excluded_skips.get(IGNORED):
                rec["excluded_ignored"] = excluded_skips[IGNORED]
            if excluded_skips.get("already_watched"):
                rec["excluded_already_watched"] = excluded_skips["already_watched"]
            if excluded_skips.get("rewatch_window"):
                from cw_platform.orchestrator._same_watch import window_hours

                rec["excluded_rewatch_window"] = excluded_skips["rewatch_window"]
                rec["rewatch_window_hours"] = window_hours(_provider_base(dst), analysis.cfg)

            allowed_types = analysis.pair_types.get((prov, feat, dst))
            allowed_libs = analysis.pair_libs.get((prov, feat, dst))
            if allowed_types:
                rec["allowed_types"] = sorted(allowed_types)
            if allowed_libs:
                rec["allowed_libraries"] = sorted(allowed_libs)

            out.append(rec)

    return out

def _anime_mapping_diagnostics(ctx: _AnalysisContext) -> list[dict[str, Any]]:
    config = ctx.cfg if isinstance(ctx.cfg, Mapping) else {}
    history_pairs = [
        (src, dst)
        for (src, feat), targets in (ctx.pairs or {}).items()
        if str(feat or "").lower() == "history"
        for dst in targets
    ]
    if not history_pairs:
        return []

    block = config.get("anime_mapping")
    block = block if isinstance(block, Mapping) else {}
    enabled = bool(block.get("enabled", False))

    opted_in: list[str] = []
    for pr in config.get("pairs") or []:
        if not isinstance(pr, Mapping) or pr.get("enabled") is False:
            continue
        feats = pr.get("features")
        hist = feats.get("history") if isinstance(feats, Mapping) else None
        if not isinstance(hist, Mapping) or not bool(hist.get("use_anime_mapping")):
            continue
        src = str(pr.get("src") or pr.get("source") or "").upper().strip()
        dst = str(pr.get("dst") or pr.get("target") or "").upper().strip()
        if src and dst:
            opted_in.append(f"{src}>{dst}")

    probs: list[dict[str, Any]] = []
    if opted_in and not enabled:
        pair_list = sorted(set(opted_in))
        probs.append(
            {
                "severity": "warn",
                "type": "anime_mapping_disabled_globally",
                "feature": "history",
                "pairs": pair_list,
                "message": (
                    f"Anime episode mapping is enabled on {', '.join(pair_list)}, but the global Anime ID Mapping "
                    "switch is off, so no episode translation runs. Anime episodes numbered differently on each "
                    "side stay reported as missing until you enable it under Settings > Metadata > Anime ID Mapping."
                ),
            }
        )
        return probs

    if not enabled:
        return probs

    release_tag = str(block.get("release_tag") or "v3")
    try:
        ready = bool(anime_index_ready(release_tag))
    except Exception:
        ready = False
    if not ready:
        probs.append(
            {
                "severity": "warn",
                "type": "anime_mapping_index_not_ready",
                "feature": "history",
                "release_tag": release_tag,
                "message": (
                    "Anime ID Mapping is on, but the AniBridge episode index is not ready. Absolute-to-aired "
                    "episode translation is skipped, so anime episodes can still be reported as missing. "
                    "Run Update now or Rebuild index under Settings > Metadata > Anime ID Mapping."
                ),
            }
        )
    return probs


def _history_show_signatures(rec: Mapping[str, Any]) -> list[str]:
    typ = str(rec.get("type") or "").strip().lower()
    ids = (rec.get("ids") or {}) or {}
    show_ids = (rec.get("show_ids") or {}) or {}

    def pick_all(obj: Mapping[str, Any]) -> list[str]:
        out: list[str] = []
        for idk in ("tmdb", "imdb", "tvdb", "slug"):
            v = obj.get(idk)
            if v:
                out.append(f"{idk}:{str(v).lower()}")
        return out

    sigs: list[str] = []
    if typ == "show":
        sigs = pick_all(ids)
    elif typ == "episode" or show_ids or rec.get("series_title") or rec.get("show_title"):
        sigs = pick_all(show_ids)

    if not sigs:
        title = (
            rec.get("series_title")
            or rec.get("show_title")
            or rec.get("title")
            or rec.get("name")
        )
        if title:
            y = rec.get("series_year") or rec.get("year")
            sigs = [f"{str(title).strip().lower()}|year:{y}"]
    return sigs


def _history_show_signature(rec: dict[str, Any]) -> str | None:
    sigs = _history_show_signatures(rec)
    return sigs[0] if sigs else None


def _missing_peer_show_hints(
    feat: str,
    item: dict[str, Any],
    targets: list[str],
    show_index: dict[str, dict[str, dict[str, Any]]],
) -> list[dict[str, Any]]:
    if feat != "history":
        return []

    sig = _history_show_signature(item)
    if not sig:
        return []

    season = item.get("season")
    episode = item.get("episode")
    out: list[dict[str, Any]] = []

    for dst in targets:
        entry = (show_index.get(_norm_prov_token(dst)) or {}).get(sig)
        show_episodes = int(entry["episode_count"]) if entry else 0
        has_episode = bool(
            entry
            and season is not None
            and episode is not None
            and (season, episode) in entry["episodes"]
        )
        compat_hint = _target_id_compat_hint(dst, item)

        dst_name = str(dst or "").upper()
        if show_episodes == 0:
            msg = f"{dst_name} history snapshot has no entries for this item.{compat_hint}"
        elif has_episode:
            msg = (
                f"{dst_name} history snapshot already has this episode, "
                "but the saved history entry did not match."
            )
        else:
            if season is not None and episode is not None:
                msg = (
                    f"{dst_name} has this show and {show_episodes} other episodes, "
                    f"but S{int(season):02d}E{int(episode):02d} is not in the "
                    f"{dst_name} history snapshot.{compat_hint}"
                )
            else:
                msg = (
                    f"{dst_name} has this show and {show_episodes} other episodes, "
                    f"but this entry is not in the {dst_name} history snapshot.{compat_hint}"
                )

        out.append(
            {
                "target": dst_name,
                "feature": feat,
                "show_episodes": show_episodes,
                "has_episode": has_episode,
                "message": msg,
            }
        )

    return out


def _target_id_compat_hint(dst: str, item: Mapping[str, Any]) -> str:
    dst_name = str(dst or "").upper()
    dst_base = dst_name.split("@", 1)[0]
    ids = _id_view_for_item(item)
    fallback_ids = _fallback_ids_for_item(item)
    item_type = str(item.get("type") or "").strip().lower()

    has_tmdb = bool(ids.get("tmdb"))
    has_imdb = bool(ids.get("imdb"))
    has_trakt = bool(ids.get("trakt"))
    has_tvdb = bool(ids.get("tvdb") or fallback_ids.get("tvdb"))

    if dst_base == "TRAKT" and has_tvdb and not (has_tmdb or has_imdb or has_trakt):
        if item_type == "movie":
            return (
                " This item only has a TVDB ID. Trakt movie matching is much weaker "
                "with TVDB-only IDs and usually needs TMDB, IMDb, or Trakt IDs."
            )
        return (
            " This item only has a TVDB ID. Trakt matching is much weaker with "
            "TVDB-only IDs and usually needs TMDB, IMDb, or Trakt IDs."
        )

    return ""


def _item_label(item: Mapping[str, Any], fallback: str = "") -> str:
    return str(item.get("series_title") or item.get("title") or fallback or "").strip()


def _show_ids_of(item: Mapping[str, Any]) -> dict[str, Any]:
    raw = item.get("show_ids")
    return dict(raw) if isinstance(raw, dict) else {}


def _id_view_for_item(item: Mapping[str, Any], ids: Mapping[str, Any] | None = None) -> dict[str, Any]:
    item_ids = dict(ids or item.get("ids") or {})
    typ = str(item.get("type") or "").strip().lower()
    if typ in {"episode", "season"}:
        show_ids = _show_ids_of(item)
        if show_ids:
            return show_ids
    return item_ids


def _fallback_ids_for_item(item: Mapping[str, Any], ids: Mapping[str, Any] | None = None) -> dict[str, Any]:
    item_ids = dict(ids or item.get("ids") or {})
    primary_view = _id_view_for_item(item, item_ids)
    out: dict[str, Any] = {}
    for ns in ("imdb", "tvdb"):
        value = primary_view.get(ns) or item_ids.get(ns)
        if value:
            out[ns] = value
    return out


def _iter_unresolved_files(
    allowed_scopes: set[str] | None,
) -> Iterable[tuple[str, str, str, bool, str, list[tuple[str, dict[str, Any], dict[str, Any]]]]]:
    cw_state = _read_cw_state(allowed_scopes)
    endpoints = _endpoint_retry_scopes(_cfg())
    for name, body in (cw_state or {}).items():
        if not isinstance(body, dict):
            continue
        if not name.endswith(".json"):
            continue

        stem = name[:-5]
        meta = _cw_state_meta(Path(name))
        scope = str(meta.get("scope") or "").removeprefix("pending.")
        endpoint = endpoints.get(scope)
        if scope:
            stem = stem.replace(f".{scope}", "", 1)
        if allowed_scopes:
            for safe in sorted(allowed_scopes, key=len, reverse=True):
                suf = f".{safe}"
                if stem.endswith(suf):
                    stem = stem[: -len(suf)]
                    break

        kind: str | None = None
        pending = False
        for marker in (".unresolved.pending.", "_unresolved.pending."):
            if marker in stem:
                kind = "unresolved"
                pending = True
                stem = stem.split(marker, 1)[0]
                break
        for marker in (".unresolved.pending", "_unresolved.pending"):
            if kind is not None:
                break
            if stem.endswith(marker):
                kind = "unresolved"
                pending = True
                stem = stem[: -len(marker)]
                break
        for marker, knd in (
            (".blackbox.", "blackbox"),
            ("_blackbox.", "blackbox"),
            (".unresolved.", "unresolved"),
            ("_unresolved.", "unresolved"),
            (".shadow.", "shadow"),
            ("_shadow.", "shadow"),
        ):
            if kind is not None:
                break
            if marker in stem:
                kind = knd
                stem = stem.split(marker, 1)[0]
                break
        for knd in ("unresolved", "shadow", "blackbox"):
            if kind is not None:
                break
            if stem.endswith(f".{knd}"):
                kind = knd
                stem = stem[: -len(knd) - 1]
                break
            if stem.endswith(f"_{knd}"):
                kind = knd
                stem = stem[: -len(knd) - 1]
                break
        if kind is None:
            continue

        if "_" not in stem:
            continue
        prov_raw, feat_raw = stem.split("_", 1)

        rows: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
        if pending:
            items = body.get("items")
            hints = body.get("hints")
            raw_keys = body.get("keys")
            key_order: list[str] = []
            seen_keys: set[str] = set()
            if isinstance(raw_keys, list):
                for raw_key in raw_keys:
                    uk = str(raw_key or "").strip()
                    if uk and uk not in seen_keys:
                        seen_keys.add(uk)
                        key_order.append(uk)
            for source in (items, hints):
                if not isinstance(source, dict):
                    continue
                for raw_key in source.keys():
                    uk = str(raw_key or "").strip()
                    if uk and uk not in seen_keys:
                        seen_keys.add(uk)
                        key_order.append(uk)
            for uk in key_order:
                item = items.get(uk) if isinstance(items, dict) else None
                hint = hints.get(uk) if isinstance(hints, dict) else None
                rows.append(
                    (
                        uk,
                        item if isinstance(item, dict) else {},
                        hint if isinstance(hint, dict) else {},
                    )
                )
        else:
            for uk, raw_rec in body.items():
                if not isinstance(raw_rec, dict):
                    continue
                rec = cast(dict[str, Any], raw_rec)
                raw_item = rec.get("item")
                item = cast(dict[str, Any], raw_item) if isinstance(raw_item, dict) else {}
                rows.append((str(uk), item, rec))

        yield endpoint[1] if endpoint else prov_raw.upper(), feat_raw.lower(), kind, pending, name, rows


def _unresolved_index(allowed_scopes: set[str] | None) -> dict[tuple[str, str], dict[str, list[dict[str, Any]]]]:
    unresolved_index: dict[tuple[str, str], dict[str, list[dict[str, Any]]]] = {}
    for prov_key, feat_key, kind, pending, name, rows in _iter_unresolved_files(allowed_scopes):
        key = (_norm_prov_token(prov_key), feat_key)
        idx = unresolved_index.setdefault(key, {})

        for uk, item, rec in rows:
            vv = dict(item)
            alias_key = uk
            if "@" in alias_key:
                alias_key = alias_key.split("@", 1)[0]
            vv["_key"] = alias_key
            aks = _alias_keys(vv)
            if not aks:
                continue
            meta: dict[str, Any] = {"file": name, "kind": "unresolved_pending" if pending else kind,
                                    **_unresolved_diagnostics(rec, prov_key, feat_key)}
            if _split_prov_token_ex(prov_key)[2]:
                meta["instance"] = _split_prov_token(prov_key)[1]
            if kind == "blackbox":
                meta["blocked_key"] = uk
            reasons = rec.get("reasons")
            if isinstance(reasons, list):
                meta["reasons"] = [str(r) for r in reasons if str(r or "").strip()]
            reason = str(rec.get("reason") or rec.get("hint") or rec.get("error") or "").strip()
            if reason:
                meta["reason"] = reason
                meta.setdefault("reasons", [reason])
            for ak in aks:
                lst = idx.setdefault(ak, [])
                lst.append(meta)
    return unresolved_index


def _unresolved_records(allowed_scopes: set[str] | None) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    files = list(_iter_unresolved_files(allowed_scopes))
    blocked_keys = {(prov, feat, key) for prov, feat, kind, _, _, rows in files
                    if kind == "blackbox" for key, _, _ in rows}
    for prov_key, feat_key, kind, pending, name, rows in files:
        if kind != "unresolved":
            continue
        for uk, item, rec in rows:
            alias_key = uk.split("@", 1)[0] if "@" in uk else uk
            vv = dict(item)
            vv["_key"] = alias_key
            aks = _alias_keys(vv)
            if not aks:
                continue
            reason = str(rec.get("reason") or rec.get("hint") or rec.get("error") or "").strip()
            raw_reasons = rec.get("reasons")
            reasons = [str(r) for r in raw_reasons if str(r or "").strip()] if isinstance(raw_reasons, list) else []
            if reason and reason not in reasons:
                reasons.insert(0, reason)
            reason = reason or next(iter(reasons), "")
            records.append(
                {
                    "provider": _norm_prov_token(prov_key),
                    "instance": _split_prov_token(prov_key)[1] if _split_prov_token_ex(prov_key)[2] else None,
                    "feature": feat_key,
                    "key": alias_key,
                    "event_key": uk,
                    "alias_keys": aks,
                    "ids": dict(item.get("ids") or {}) if isinstance(item, dict) else {},
                    "item": item if isinstance(item, dict) else {},
                    "reason": reason,
                    "reason_label": friendly_reason(reason) if reason and friendly_reason(reason) != reason else "",
                    "reasons": reasons,
                    "action": str(rec.get("action") or "").strip().lower(),
                    "reason_message": _unresolved_reason_message(prov_key, feat_key, reasons),
                    **_unresolved_diagnostics(rec, prov_key, feat_key),
                    "pending": pending,
                    "retry_blocked": (prov_key, feat_key, uk) in blocked_keys,
                    "file": name,
                }
            )
    return records


def _cluster_by_alias(candidates: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    parent = list(range(len(candidates)))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[ra] = rb

    alias_to_idx: dict[str, int] = {}
    for i, cand in enumerate(candidates):
        for ak in cand.get("alias") or ():
            if ak in alias_to_idx:
                union(i, alias_to_idx[ak])
            else:
                alias_to_idx[ak] = i

    clusters: dict[int, list[dict[str, Any]]] = {}
    for i in range(len(candidates)):
        clusters.setdefault(find(i), []).append(candidates[i])
    return list(clusters.values())


def _attention_model(
    mismatch_rows: Iterable[Mapping[str, Any]],
    unresolved_records: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}

    def add_candidate(
        feature: Any,
        provider_base: Any,
        alias_keys: Iterable[str],
        *,
        current: bool = False,
        unresolved: bool = False,
        blocked: bool = False,
        data: Mapping[str, Any] | None = None,
    ) -> None:
        alias = {str(a) for a in (alias_keys or []) if a}
        if not alias:
            return
        feat = str(feature or "").lower()
        base = _norm_prov_token(provider_base)
        groups.setdefault((feat, base), []).append(
            {
                "alias": alias,
                "current_mismatch": bool(current),
                "unresolved": bool(unresolved),
                "blocked": bool(blocked),
                "data": dict(data or {}),
            }
        )

    for row in mismatch_rows:
        feat = row.get("feature")
        aliases = row.get("alias_keys") or []
        blocked = bool(row.get("blocked"))
        data = {
            "provider": row.get("provider"),
            "key": row.get("key"),
            "title": row.get("title"),
            "year": row.get("year"),
            "type": row.get("type"),
            "series_title": row.get("series_title"),
            "season": row.get("season"),
            "episode": row.get("episode"),
            "ids": row.get("ids") or {},
            "watch_time_differences": row.get("watch_time_differences") or [],
            "episode_groups": row.get("episode_groups") or [],
        }
        targets = row.get("targets") or []
        if not targets:
            add_candidate(feat, row.get("provider"), aliases, current=not blocked, blocked=blocked, data=data)
            continue
        for target in targets:
            add_candidate(
                feat,
                target,
                aliases,
                current=not blocked,
                blocked=blocked,
                data={**data, "target": target},
            )

    for rec in unresolved_records:
        add_candidate(
            rec.get("feature"),
            rec.get("provider"),
            rec.get("alias_keys") or [],
            unresolved=True,
            data={
                "provider": rec.get("provider"),
                "key": rec.get("key"),
                "ids": rec.get("ids") or {},
                "reason": rec.get("reason"),
                "reason_message": rec.get("reason_message"),
                "reason_label": rec.get("reason_label"),
                "hint": rec.get("hint"),
                "hint_message": rec.get("hint_message"),
                "match_details": rec.get("match_details"),
                "item": rec.get("item") or {},
                "retry_blocked": bool(rec.get("retry_blocked")),
                "episode_groups": rec.get("episode_groups") or [],
            },
        )

    rows: list[dict[str, Any]] = []
    counts = {"current_mismatch": 0, "pending_retry": 0, "blocked": 0, "total": 0}
    for (feat, base), cands in groups.items():
        for cluster in _cluster_by_alias(cands):
            cm = any(c["current_mismatch"] for c in cluster)
            un = any(c["unresolved"] for c in cluster)
            bl = any(c["blocked"] for c in cluster)
            alias_union = sorted(set().union(*[c["alias"] for c in cluster]))
            data: dict[str, Any] = {}
            for want_current in (True, False):
                for c in cluster:
                    if bool(c["current_mismatch"]) == want_current and c["data"]:
                        data = {**c["data"], **data}
                        break
                if data:
                    break
            rows.append(
                {
                    **data,
                    "feature": feat,
                    "provider": base,
                    "current_mismatch": cm,
                    "unresolved": un,
                    "blocked": bl,
                    "retry_blocked": any(c["data"].get("retry_blocked") for c in cluster),
                    "reason": next((c["data"]["reason"] for c in cluster if c["data"].get("reason")), data.get("reason")),
                    "reason_message": next((c["data"]["reason_message"] for c in cluster if c["data"].get("reason_message")), data.get("reason_message")),
                    "keys": alias_union,
                    **{field: next((c["data"][field] for c in cluster if c["data"].get(field)), None)
                       for field in ("hint", "hint_message", "match_details", "reason_label")},
                }
            )
            counts["total"] += 1
            if cm:
                counts["current_mismatch"] += 1
            if un:
                counts["pending_retry"] += 1
            if bl:
                counts["blocked"] += 1

    rows.sort(
        key=lambda r: (
            0 if r.get("current_mismatch") else 1,
            0 if r.get("unresolved") else 1,
            str(r.get("feature") or ""),
            str(r.get("provider") or ""),
            str((r.get("keys") or [""])[0]),
        )
    )
    return {"rows": rows, "counts": counts}


def _attention_mismatch_rows(problems: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for p in problems:
        t = str(p.get("type") or "")
        if t not in ("missing_peer", "blocked_manual") or p.get("ignored"):
            continue
        vv = {
            "ids": p.get("ids") or {},
            "type": p.get("item_type"),
            "season": p.get("season"),
            "episode": p.get("episode"),
            "series_title": p.get("series_title"),
            "title": p.get("title"),
            "year": p.get("year"),
            "_key": p.get("key"),
        }
        rows.append(
            {
                "provider": p.get("provider"),
                "feature": p.get("feature"),
                "key": p.get("key"),
                "targets": p.get("targets") or [],
                "alias_keys": _alias_keys(vv),
                "blocked": t == "blocked_manual",
                "title": p.get("title"),
                "year": p.get("year"),
                "type": p.get("item_type"),
                "series_title": p.get("series_title"),
                "season": p.get("season"),
                "episode": p.get("episode"),
                "ids": p.get("ids") or {},
                "watch_time_differences": p.get("watch_time_differences") or [],
                "episode_groups": p.get("episode_groups") or [],
            }
        )
    return rows


def _history_resolved_unresolved(ctx: _AnalysisContext | None, rec: Mapping[str, Any]) -> bool:
    if ctx is None or str(rec.get("feature") or "").lower() != "history":
        return False
    if is_remove_retry(rec):
        return False
    item = rec.get("item")
    if not isinstance(item, Mapping) or not item:
        return False
    # Legacy retry files identify the destination provider, not its account.
    # Only resolve them when this analysis has a single eligible route.
    routes = [(src, dst) for src, dst in ctx.history_rewatch_pairs
              if _provider_base(dst) == _provider_base(rec.get("provider"))
              and (rec.get("instance") is None or _split_prov_token(dst)[1] == rec["instance"])]
    if len(routes) != 1:
        return False
    src, dst = routes[0]
    key = str(rec.get("event_key") or rec.get("key") or "")
    if src not in ctx.history_events:
        ctx.history_events[src] = HistoryEventIndex(ctx.history_keys.get(src, {}), _history_event_tokens, tolerance_seconds=0)
    source_matches = ctx.history_events[src].match({key: item})
    return any(source_key in _history_peer_matches(ctx, src, dst) for source_key in source_matches.values())


def _anime_resolved_unresolved(ctx: _AnalysisContext | None, rec: Mapping[str, Any]) -> bool:
    if ctx is None:
        return False
    coords = getattr(ctx, "anime_coords", None)
    if coords is None or not coords.enabled:
        return False
    if str(rec.get("feature") or "").lower() != "history":
        return False
    item = rec.get("item")
    if not isinstance(item, Mapping) or not item:
        return False
    dst_base = _provider_base(rec.get("provider"))
    if not dst_base:
        return False
    for (src_tok, feat), targets in (ctx.pairs or {}).items():
        if str(feat or "").lower() != "history":
            continue
        for dst_tok in targets:
            if _provider_base(dst_tok) != dst_base:
                continue
            if rec.get("instance") is not None and _split_prov_token(dst_tok)[1] != rec["instance"]:
                continue
            if (src_tok, dst_tok) in ctx.history_rewatch_pairs:
                continue  # Rewatch retries use the shared one-to-one event match.
            if coords.match(src_tok, dst_tok, item):
                return True
    return False


def _ignored_unresolved(ctx: _AnalysisContext | None, rec: Mapping[str, Any]) -> bool:
    item = rec.get("item")
    if ctx is None or not getattr(ctx, "ignored", None) or not isinstance(item, Mapping) or not item:
        return False
    feature = str(rec.get("feature") or "").lower()
    routes = [(src, dst) for (src, feat), targets in ctx.pairs.items() if feat == feature for dst in targets
              if _provider_base(dst) == _provider_base(rec.get("provider"))
              and (rec.get("instance") is None or _split_prov_token(dst)[1] == rec["instance"])]
    return bool(routes) and all(ctx.ignored_rule(src, feature, dst, item) for src, dst in routes)


def _retry_episode_group(ctx, rec):
    if ctx is None or rec.get("feature") != "history" or is_remove_retry(rec):
        return None
    item = rec.get("item")
    if not isinstance(item, Mapping) or not item:
        return None
    routes = [(src, dst) for (src, feat), targets in ctx.pairs.items() if feat == "history" for dst in targets
              if _provider_base(dst) == _provider_base(rec.get("provider"))
              and (rec.get("instance") is None or _split_prov_token(dst)[1] == rec["instance"])]
    if len(routes) != 1:
        return None
    return ctx.groups().match(*routes[0], item)


def _without_reviewed(records: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    from cw_platform.orchestrator._reviewed import review_aliases, reviewed_keys

    def scope(rec: Mapping[str, Any]) -> tuple[str, str, str]:
        return str(rec.get("feature") or ""), _provider_base(rec.get("provider")), str(rec.get("instance") or "default")

    def aliases(rec: Mapping[str, Any]) -> set[str]:
        keys = {str(k) for k in (rec.get("key"), rec.get("event_key"), *(rec.get("alias_keys") or [])) if k}
        return keys | review_aliases(rec.get("feature"), rec.get("item"), rec.get("event_key") or rec.get("key"))

    rows = [(rec, scope(rec), aliases(rec)) for rec in records]
    scopes: dict[tuple[str, str, str], set[str]] = {}
    for _, where, keys in rows:
        scopes.setdefault(where, set()).update(keys)
    known = {where: reviewed_keys(*where, keys) for where, keys in scopes.items()}
    kept = [rec for rec, where, keys in rows if not known.get(where, set()) & keys]
    return kept, len(records) - len(kept)


def _attention_from_analysis(
    problems: Iterable[Mapping[str, Any]],
    allowed_scopes: set[str] | None,
    ctx: _AnalysisContext | None,
) -> dict[str, Any]:
    mismatch_rows = _attention_mismatch_rows(problems)
    records = _unresolved_records(allowed_scopes)

    scope_bases: set[tuple[str, str]] = set()
    if ctx is not None:
        for (src, feat), targets in ctx.pairs.items():
            scope_bases.add((_provider_base(src), str(feat).lower()))
            for target in targets:
                scope_bases.add((_provider_base(target), str(feat).lower()))
    if scope_bases:
        records = [
            rec
            for rec in records
            if (_provider_base(rec.get("provider")), str(rec.get("feature") or "").lower()) in scope_bases
        ]

    anime_resolved = 0
    history_resolved = 0
    group_resolved = 0
    kept: list[dict[str, Any]] = []
    for rec in records:
        if _ignored_unresolved(ctx, rec):
            continue
        group = _retry_episode_group(ctx, rec)
        if group:
            if group["status"] == "synced":
                group_resolved += 1
            else:
                kept.append({**rec, "episode_groups": [group]})
            continue
        if _history_resolved_unresolved(ctx, rec):
            history_resolved += 1
            continue
        if _anime_resolved_unresolved(ctx, rec):
            anime_resolved += 1
            continue
        kept.append(rec)

    kept, reviewed = _without_reviewed(kept)
    out = _attention_model(mismatch_rows, kept)
    if reviewed:
        out["counts"]["reviewed"] = reviewed
    if anime_resolved:
        out["counts"]["anime_resolved"] = anime_resolved
    if history_resolved:
        out["counts"]["history_resolved"] = history_resolved
    if group_resolved:
        out["counts"]["episode_group_resolved"] = group_resolved
    return out


def _unresolved_diagnostics(rec: Mapping[str, Any], provider: str, feature: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    hint = reason_hint(rec.get("hint"), rec.get("reason"))
    if hint:
        out["hint"] = hint
        out["hint_message"] = reason_message(hint, provider=provider, feature=feature) or ""
    details = match_details(rec.get("match_details"))
    if details:
        out["match_details"] = details
    return out


def _unresolved_reason_message(dst: str, feature: str, reasons: list[str]) -> str:
    for reason in reasons:
        if reason == "apply:add:no_confirmations_fallback":
            return "The previous write did not confirm that the requested item or watch event was added."
        message = reason_message(reason, provider=dst, feature=feature)
        if message:
            return message
    return ""


def _annotate_reason_message(rec: dict[str, Any], provider: str, feature: str) -> None:
    reason = str(rec.get("reason") or "").strip()
    if not reason:
        return
    message = _unresolved_reason_message(provider, feature, [reason])
    if message:
        rec["reason_message"] = message


def _anime_history_hint(ctx: _AnalysisContext, feat: str, item: Mapping[str, Any]) -> dict[str, Any] | None:
    coords = ctx.anime_coords
    if coords is None or not coords.enabled:
        return None
    if str(feat or "").lower() != "history":
        return None
    if native_anime_absolute(item) is None:
        return None
    return {
        "kind": "anime_episode_mapping",
        "message": (
            "This entry uses native anime episode numbering. Anime episode mapping is active, but none of the "
            "translated season/episode coordinates matched an entry on the destination."
        ),
    }


def _missing_peer_hints(
    unresolved_index: dict[tuple[str, str], dict[str, list[dict[str, Any]]]],
    feat: str,
    alias_keys: list[str],
    missing_targets: list[str],
    blocked: bool,
    item_key: str = "",
) -> list[dict[str, Any]]:
    hints: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str, str]] = set()
    if blocked:
        hints.append({"kind": "blocked_manual", "message": f"Blocked by {_MANUAL_POLICY_REF}.", "source": _MANUAL_POLICY_REF})
    for dst in missing_targets:
        dst_norm = _norm_prov_token(dst)
        dst_base = _provider_base(dst_norm)
        idx_keys = [(dst_norm, feat.lower())]
        if dst_base and dst_base != dst_norm:
            idx_keys.append((dst_base, feat.lower()))
        uidxs = [unresolved_index.get(idx_key) or {} for idx_key in idx_keys]
        for ak in alias_keys:
            rows: list[dict[str, Any]] = []
            for uidx in uidxs:
                rows = [meta for meta in uidx.get(ak, [])
                        if meta.get("instance") is None or meta["instance"] == _split_prov_token(dst_norm)[1]]
                if rows:
                    break
            for meta in rows:
                if meta.get("kind") == "blackbox" and meta.get("blocked_key") != item_key:
                    continue
                h: dict[str, Any] = {"provider": _norm_prov_token(dst), "feature": feat,
                                     **_unresolved_diagnostics(meta, dst, feat)}
                reasons = [str(r) for r in (meta.get("reasons") or []) if str(r or "").strip()] if isinstance(meta.get("reasons"), list) else []
                reason = str(meta.get("reason") or "").strip()
                if reason and reason not in reasons:
                    reasons.insert(0, reason)
                if reason:
                    h["reason"] = reason
                    if friendly_reason(reason) != reason:
                        h["label"] = friendly_reason(reason)
                if reasons:
                    h["reasons"] = reasons
                    msg = _unresolved_reason_message(dst, feat, reasons)
                    if msg:
                        h["message"] = msg
                if "file" in meta:
                    h["source"] = meta["file"]
                if "kind" in meta:
                    h["kind"] = meta["kind"]
                    if meta["kind"] == "blackbox":
                        h["message"] = "Automatic retries are blocked after repeated failures."
                dedupe = (
                    str(h.get("provider") or ""),
                    str(h.get("source") or ""),
                    str(h.get("kind") or ""),
                    str(h.get("reason") or ",".join(map(str, h.get("reasons") or []))),
                )
                if dedupe in seen:
                    continue
                seen.add(dedupe)
                hints.append(h)
    return hints


def _usable_anime_ids(ctx: _AnalysisContext, provider: str, feature: str, item: dict[str, Any]) -> bool:
    ids = _id_view_for_item(item)
    if not any(ids.get(ns) for ns in ("anilist", "mal", "kitsu", "anidb")):
        return False
    provider = _norm_prov_token(provider)
    routes = [
        (src, dst) for (src, feat), targets in ctx.pairs.items() if feat == feature
        for dst in targets if provider in (src, dst)
    ]
    if not routes:
        return False
    for src, dst in routes:
        anime = next((p for p in (dst, src) if _provider_base(p).lower() in ANIME_ONLY_TARGET_KEYS), None)
        if anime is None or not ctx.passes_anime_filter(provider, feature, anime, item):
            return False
    return True


def _problems(
    s: dict[str, Any],
    allowed_scopes: set[str] | None = None,
    *,
    cfg: dict[str, Any] | None = None,
    ctx: _AnalysisContext | None = None,
    include_system: bool = True,
    include_hints: bool = True,
    timings: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    probs: list[dict[str, Any]] = []
    core = ("tmdb", "imdb", "tvdb")

    analysis = ctx or _analysis_context(s, cfg)
    analysis_scope: set[tuple[str, str]] = set(analysis.pairs.keys())
    for (src, feature), route_targets in analysis.pairs.items():
        analysis_scope.add((_norm_prov_token(src), feature))
        analysis_scope.update((_norm_prov_token(dst), feature) for dst in route_targets)
    manual = _load_manual_state()
    manual_blocks = _manual_add_blocks(manual)
    unresolved_index = _unresolved_index(allowed_scopes) if include_hints else {}

    scan_start = time.perf_counter()
    hint_seconds = 0.0

    for (prov, feat), targets in analysis.pairs.items():
        src_items = _bucket(s, prov, feat) or {}
        if not targets:
            continue

        for k, v in src_items.items():
            if not isinstance(v, dict):
                continue
            if analysis.ignored:
                probs.extend(_ignored_problem(analysis, prov, feat, k, v))
            filtered_targets = _eligible_targets(analysis, prov, feat, v)
            if not filtered_targets:
                continue
            vv = dict(v)
            vv["_key"] = k
            alias_keys = _alias_keys(vv)
            missing_targets = _missing_targets(analysis, prov, feat, k, v)

            if missing_targets:
                blocks = _manual_blocks_for(manual_blocks, prov, feat)
                blocked = False
                blocked_key = ""
                if blocks:
                    for kk in [k, *alias_keys]:
                        if kk in blocks:
                            blocked = True
                            blocked_key = kk
                            break
                tracker_to_media = _is_tracker_to_media_server(prov, missing_targets)
                ptype = "blocked_manual" if blocked else "missing_peer"
                sev = "info" if (blocked or tracker_to_media) else "warn"
                prob: dict[str, Any] = {
                    "severity": sev,
                    "type": ptype,
                    "provider": prov,
                    "feature": feat,
                    "key": k,
                    "title": v.get("title"),
                    "year": v.get("year"),
                    "item_type": v.get("type"),
                    "series_title": v.get("series_title"),
                    "season": v.get("season"),
                    "episode": v.get("episode"),
                    "ids": v.get("ids") or {},
                    "targets": missing_targets,
                    **({"manual_ref": _MANUAL_POLICY_REF} if blocked else {}),
                }
                if blocked:
                    ref = block_ref(manual, prov, feat, blocked_key)
                    if ref:
                        prob["block"] = ref
                time_differences = _history_time_differences(analysis, prov, feat, v, missing_targets)
                group_details = [group for dst in missing_targets
                                 if feat == "history" and (group := analysis.groups().match(prov, dst, v))]
                if group_details:
                    prob["episode_groups"] = group_details
                    prob["message"] = " ".join(group["message"] for group in group_details)
                if time_differences:
                    prob["watch_time_differences"] = time_differences
                if tracker_to_media and not blocked:
                    prob["sync_context"] = "tracker_to_media_server"
                    prob["message"] = TRACKER_TO_MEDIA_SERVER_MESSAGE
                if include_hints:
                    hints = _missing_peer_hints(unresolved_index, feat, alias_keys, missing_targets, blocked, k)
                    anime_hint = _anime_history_hint(analysis, feat, v)
                    if anime_hint:
                        hints.append(anime_hint)
                    if tracker_to_media and not blocked:
                        hints.append(
                            {
                                "kind": "tracker_to_media_server_gap",
                                "message": TRACKER_TO_MEDIA_SERVER_MESSAGE,
                            }
                        )
                    if hints:
                        prob["hints"] = hints
                    _th = time.perf_counter()
                    details = _missing_peer_show_hints(feat, v, missing_targets, analysis.history_show_index)
                    time_targets = {entry["target"] for entry in time_differences}
                    group_targets = {group["target"] for group in group_details}
                    details = [entry for entry in details if entry["target"] not in time_targets | group_targets]
                    hint_seconds += time.perf_counter() - _th
                    if blocked:
                        details = ([{"target": "ALL", "feature": feat, "message": f"Blocked by {_MANUAL_POLICY_REF}."}] + (details or []))
                    if details:
                        prob["target_show_info"] = details
                if feat == "history" and v.get("_plex_cloud_history") is True:
                    prob["history_source"] = "plex_cloud"
                    source_message = "Source: Plex cloud history. This entry does not confirm presence in a Plex server library."
                    prob["message"] = " ".join(filter(None, [prob.get("message"), source_message]))
                    prob.setdefault("hints", []).append({"kind": "plex_cloud_history", "message": source_message})
                cloud_targets = [target for target in missing_targets if feat == "history" and analysis.cloud_confirmed(target, v)]
                if cloud_targets:
                    prob["cloud_confirmed_targets"] = cloud_targets
                    cloud_message = "Recently confirmed watched in Plex cloud; absent from the saved server snapshot. Cloud confirmation is retained for 24 hours."
                    prob["message"] = " ".join(filter(None, [prob.get("message"), cloud_message]))
                    prob.setdefault("hints", []).append({"kind": "plex_cloud_confirmed", "message": cloud_message, "targets": cloud_targets})
                    if len(cloud_targets) == len(missing_targets) and not blocked and not time_differences and not group_details:
                        prob["severity"] = "info"
                probs.append(prob)

    probs.extend(analysis.groups().problems)
    from services.analyzer_episode_groups import identity_problems

    probs.extend(identity_problems(analysis))

    for p, f, k, it in _iter_items(s):
        if (analysis_scope or analysis.cfg.get("_analyzer_pairs_selected")) and (_norm_prov_token(p), f) not in analysis_scope:
            continue
        ids = it.get("ids") or {}
        item_label = _item_label(it, k)
        before = len(probs)
        for ns in core:
            v = ids.get(ns)
            rx = _ID_RX.get(ns)
            if v and rx and not rx.match(str(v)):
                probs.append(
                    {
                        "severity": "warn",
                        "type": "invalid_id_format",
                        "provider": p,
                        "feature": f,
                        "key": k,
                        "item_title": item_label,
                        "id_name": ns,
                        "id_value": v,
                        "message": f"{item_label} has an invalid {ns.upper()} value.",
                    }
                )
        if ":" in k:
            ns, kid = k.split(":", 1)
            base = kid.split("@", 1)[0].split("#", 1)[0].strip()
            cmp_src = _id_view_for_item(it, ids) if "#" in kid else dict(ids)
            val = str((cmp_src.get(ns) or ids.get(ns) or "")).strip()
            if base and val and base != val:
                probs.append(
                    {
                        "severity": "info",
                        "type": "key_ids_mismatch",
                        "provider": p,
                        "feature": f,
                        "key": k,
                        "item_title": item_label,
                        "id_name": ns,
                        "id_value": val,
                        "key_base": base,
                        "message": f"Key says {ns.upper()} {base}, but the item stores {ns.upper()} {val}.",
                    }
                )
        id_view = _id_view_for_item(it, ids)
        if ids and not any((id_view.get(ns) or ids.get(ns)) for ns in core) and not _usable_anime_ids(analysis, p, f, it):
            probs.append(
                {
                    "severity": "info",
                    "type": "key_missing_ids",
                    "provider": p,
                    "feature": f,
                    "key": k,
                    "item_title": item_label,
                    "ids": ids,
                    "message": "Item has IDs, but none of the main cross-provider IDs (TMDB, IMDb, TVDB) are present.",
                }
            )
        if len(probs) > before and analysis.ignored_on_all_routes(p, f, it):
            del probs[before:]

    try:
        probs.extend(_anime_mapping_diagnostics(analysis))
    except Exception:
        pass
    scan_end = time.perf_counter()

    sys_seconds = 0.0
    if include_system:
        _sy = time.perf_counter()
        try:
            probs.extend(_system_diagnostics())
        except Exception as exc:
            probs.append(_problem("error", "analyzer_system_diagnostics_failed", "Analyzer system diagnostics failed.", error=f"{type(exc).__name__}: {exc}"))
        sys_seconds = time.perf_counter() - _sy

    if timings is not None:
        timings["missing_peer_scan"] = round((scan_end - scan_start - hint_seconds) * 1000, 1)
        timings["missing_peer_hints"] = round(hint_seconds * 1000, 1)
        timings["system_diagnostics"] = round(sys_seconds * 1000, 1)

    return sorted(probs, key=_problem_sort_key)

def _peer_ids(s: dict[str, Any], cur: dict[str, Any]) -> dict[str, str]:
    t = (cur.get("title") or "").strip().lower()
    y = cur.get("year")
    ty = (cur.get("type") or "").lower()
    out: dict[str, str] = {}
    for _, _, _, it in _iter_items(s):
        if (it.get("title") or "").strip().lower() != t:
            continue
        if it.get("year") != y:
            continue
        if (it.get("type") or "").lower() != ty:
            continue
        for k, v in (it.get("ids") or {}).items():
            if v and k not in out:
                out[k] = str(v)
    return out

def _norm(ns: str, v: Any) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    if ns == "imdb":
        m = re.search(r"(\d+)", s)
        return f"tt{m.group(1)}" if m else None
    if ns in ("tmdb", "tvdb", "trakt", "plex", "simkl", "mal", "anilist", "kitsu"):
        m = re.search(r"(\d+)", s)
        return m.group(1) if m else None
    return s or None

def _rekey(b: dict[str, Any], old_key: str, it: dict[str, Any]) -> str:
    ids = it.get("ids") or {}
    parts = old_key.split(":", 1)
    ns = parts[0]
    base = ids.get(ns) or ""
    if not base:
        for cand in ("tmdb", "imdb", "tvdb"):
            if ids.get(cand):
                ns = cand
                base = ids[cand]
                break
    base = str(base).strip()
    if not base:
        return old_key
    head, at, event = old_key.partition("@")
    suffix = ""
    if "#" in head:
        suffix = head.split("#", 1)[1]
    if suffix == "show" and ns != "tmdb":
        suffix = ""
    elif not suffix and ns == "tmdb" and _norm_type(it.get("type")) in ("show", "anime"):
        suffix = "show"
    new_key = f"{ns}:{base}"
    if suffix:
        new_key += f"#{suffix}"
    if at:
        new_key += f"@{event}"
    if new_key == old_key:
        return old_key
    if new_key in b:
        return old_key
    b[new_key] = it
    b.pop(old_key, None)
    return new_key

def _trakt(path: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    h = _trakt_headers()
    if not h.get("trakt-api-key"):
        raise HTTPException(400, "trakt.client_id missing in config.json")
    r = trakt_paced_request(
        requests.get,
        "GET",
        f"https://api.trakt.tv{path}",
        params=params,
        headers=h,
        timeout=8,
    )
    r.raise_for_status()
    return r.json()

def _tmdb_bulk(ids: list[int]) -> dict[int, dict[str, Any]]:
    if not ids:
        return {}
    key = _tmdb_key()
    if not key:
        return {}
    from providers.metadata._meta_TMDB import TmdbProvider

    provider = TmdbProvider(lambda: {"tmdb": {"api_key": key}}, lambda _: None)
    params = {"language": "en-US", "append_to_response": "release_dates"}
    out: dict[int, dict[str, Any]] = {}
    for mid in ids:
        try:
            data = provider.get_response(f"https://api.themoviedb.org/3/movie/{mid}", params,
                                         quiet_404=True, timeout=10, max_retries=1, copy=False).data
        except Exception:
            continue
        if isinstance(data, dict):
            out[mid] = data
    return out

def _tmdb_region_dates(meta: dict[int, dict[str, Any]]) -> dict[int, dict[str, Any]]:
    out: dict[int, dict[str, Any]] = {}
    for mid, data in (meta or {}).items():
        rels = (data.get("release_dates") or {}).get("results") or []
        best: dict[str, Any] | None = None
        for entry in rels:
            region = (entry.get("iso_3166_1") or "").upper()
            if region not in ("US", "GB", "NL", "DE", "FR", "CA", "AU", "NZ", "IE", "ES", "IT"):
                continue
            for rel in entry.get("release_dates") or []:
                if rel.get("type") not in (3, 4):
                    continue
                date = rel.get("release_date")
                if not date:
                    continue
                cand = {"region": region, "date": date}
                if not best or cand["date"] < best["date"]:
                    best = cand
        if best:
            out[mid] = best
    return out

def _ratings_audit(s: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    tmdb_ids: list[int] = []
    for prov, feat, k, it in _iter_items(s):
        if feat != "ratings":
            continue
        if (it.get("type") or "").lower() != "movie":
            continue
        ids = it.get("ids") or {}
        tmdb = ids.get("tmdb")
        if not tmdb:
            continue
        try:
            mid = int(str(tmdb).strip())
        except ValueError:
            continue
        tmdb_ids.append(mid)
    tmdb_ids = sorted(set(tmdb_ids))
    tmdb_map = _tmdb_region_dates(_tmdb_bulk(tmdb_ids))

    for prov, feat, k, it in _iter_items(s):
        if feat != "ratings":
            continue
        if (it.get("type") or "").lower() != "movie":
            continue
        ids = it.get("ids") or {}
        tmdb = ids.get("tmdb")
        if not tmdb:
            continue
        try:
            mid = int(str(tmdb).strip())
        except ValueError:
            continue
        rel = tmdb_map.get(mid) or {}
        out.setdefault(prov, {}).setdefault(feat, {})[k] = {
            "ids": ids,
            "tmdb_release": rel,
        }
    return out

def _apply_fix(s: dict[str, Any], body: dict[str, Any]) -> dict[str, Any]:
    t = body.get("type")

    prov_raw = body.get("provider")
    feat_raw = body.get("feature")
    key_raw = body.get("key")

    if not isinstance(prov_raw, str) or not isinstance(feat_raw, str) or not isinstance(key_raw, str):
        raise HTTPException(400, "provider/feature/key must be strings")

    prov = prov_raw
    feat = feat_raw
    key = key_raw

    b, it = _find_item(s, prov, feat, key)
    if b is None or it is None:
        raise HTTPException(404, "Item not found")

    ids = it.setdefault("ids", {})
    ch: list[str] = []

    if t in ("key_missing_ids", "key_ids_mismatch"):
        ns_raw = body.get("id_name")
        exp = body.get("expected")

        if not isinstance(ns_raw, str) or not isinstance(exp, str):
            raise HTTPException(400, "Missing id_name/expected")

        ns = ns_raw
        ids[ns] = exp
        ch.append(f"ids.{ns}={exp}")
        new = _rekey(b, key, it)

    elif t == "invalid_id_format":
        ns_raw = body.get("id_name")
        val = body.get("id_value")

        if not isinstance(ns_raw, str):
            raise HTTPException(400, "Missing id_name")

        ns = ns_raw
        nv = _norm(ns, val)
        if not nv:
            raise HTTPException(400, "Cannot normalize")
        ids[ns] = nv
        ch.append(f"ids.{ns}={nv}")
        new = _rekey(b, key, it)

    elif t in ("missing_ids", "missing_peer"):
        if ":" in key:
            nsb, kid = key.split(":", 1)
            base = kid.split("@", 1)[0].split("#", 1)[0].strip()
            if base:
                ids.setdefault(nsb, base)
        peer = _peer_ids(s, it)
        for ns, v in (peer or {}).items():
            if not ids.get(ns):
                ids[ns] = v
        new = _rekey(b, key, it)

    else:
        raise HTTPException(400, "Unsupported fix")

    cfg = _cfg()
    pairs = _pair_map(cfg, s)
    idx = _indices_for(s)
    pair_libs = _pair_lib_filters(cfg)
    pair_types = _pair_type_filters(cfg)
    it["_ignore_missing_peer"] = _has_peer_by_pairs(
        s,
        pairs,
        prov,
        feat,
        new,
        it,
        idx,
        pair_libs,
        pair_types,
        cfg,
    )
    return {"ok": True, "changes": ch or ["ids merged from peers"], "new_key": new}

def _suggest(s: dict[str, Any], prov: str, feat: str, key: str) -> dict[str, Any]:
    _, it = _find_item(s, prov, feat, key)
    if it is None:
        raise HTTPException(404, "Item not found")
    return {"suggestions": [], "needs": []}


def _path_stamp(path: Path) -> tuple[str, int, int]:
    try:
        stat = path.stat()
        return (str(path), int(stat.st_mtime_ns), int(stat.st_size))
    except OSError:
        return (str(path), 0, 0)


_SIGNATURE_TABLES = (
    "provider_feature_state",
    "pair_feature_state",
    "manual_policy_features",
    "manual_policy_blocks",
    "manual_policy_add_items",
    "manual_policy_pairs",
    "pair_analyzer_skips",
    "episode_group_state",
)


def _db_signature() -> tuple[Any, ...]:
    from cw_platform.local_db.db import get_conn

    conn = get_conn(CONFIG_DIR)
    if conn is None:
        return ("local-db-unavailable", time.monotonic_ns())
    out: list[tuple[Any, ...]] = []
    for table in _SIGNATURE_TABLES:
        columns = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if "updated_at" in columns:
            row = conn.execute(f"SELECT COUNT(*),MAX(rowid),MAX(updated_at) FROM {table}").fetchone()
            out.append((table, *(tuple(row) if row else ())))
            continue
        digest = hashlib.sha256()
        for row in conn.execute(f"SELECT * FROM {table} ORDER BY rowid"):
            digest.update(repr(tuple(row)).encode("utf-8"))
        out.append((table, digest.hexdigest()))
    out.append(("ignored_items", *ignored_store.fingerprint(CONFIG_DIR)))
    return tuple(out)


_SIGNATURE_BASE: ContextVar[tuple[Any, ...] | None] = ContextVar("analyzer_signature_base", default=None)


def _signature_base() -> tuple[Any, ...]:
    held = _SIGNATURE_BASE.get()
    if held is not None:
        return held
    artifacts = sorted(CWS_DIR.glob("*.json")) if CWS_DIR.exists() else []
    artifacts.extend(sorted(CONFIG_DIR.glob("state.*.json")))
    try:
        db_stamp = _db_signature()
    except Exception:
        db_stamp = ("local-db-unavailable", time.monotonic_ns())
    return (_path_stamp(CONFIG_DIR / "config.json"), db_stamp, tuple(_path_stamp(path) for path in artifacts), _cache_salt())


def _one_signature(fn: Any) -> Any:
    @functools.wraps(fn)
    def run(*args: Any, **kwargs: Any) -> Any:
        if _SIGNATURE_BASE.get() is not None:
            return fn(*args, **kwargs)
        token = _SIGNATURE_BASE.set(_signature_base())
        try:
            return fn(*args, **kwargs)
        finally:
            _SIGNATURE_BASE.reset(token)
    return run


def _state_signature(pairs_raw: str | None) -> tuple[Any, ...]:
    return (
        str(pairs_raw or "").startswith(_STRICT_PAIRS_PREFIX),
        tuple(_parse_pairs_raw(pairs_raw)),
        *_signature_base(),
    )


def _analysis_signature(pairs_raw: str | None, include_system: bool = False, include_hints: bool = False) -> tuple[Any, ...]:
    return _state_signature(pairs_raw) + (bool(include_system), bool(include_hints))


def _with_cache_hit(cached: dict[str, Any]) -> dict[str, Any]:
    out = dict(cached)
    timings = dict(out.get("timings_ms") or {})
    timings["cache_hit"] = True
    out["timings_ms"] = timings
    return out


@contextmanager
def _shared_state(pairs_raw: str | None) -> Iterator[None]:
    signature = _state_signature(pairs_raw)
    with _STATE_CACHE_LOCK:
        _STATE_USERS[signature] = _STATE_USERS.get(signature, 0) + 1
    try:
        yield
    finally:
        with _STATE_CACHE_LOCK:
            left = _STATE_USERS.get(signature, 1) - 1
            if left > 0:
                _STATE_USERS[signature] = left
            else:
                _STATE_USERS.pop(signature, None)
                _STATE_CACHE.pop(signature, None)


def _load_analysis_state(pairs_raw: str | None) -> tuple[dict[str, Any], _AnalysisContext, set[str] | None, dict[str, Any], dict[str, float]]:
    signature = _state_signature(pairs_raw)
    with _STATE_CACHE_LOCK:
        cached = _STATE_CACHE.get(signature)
        shared = signature in _STATE_USERS
    if cached is None and not shared:
        return _build_analysis_state(pairs_raw, signature)
    if cached is None:
        with _sig_lock(("state", *signature)):
            with _STATE_CACHE_LOCK:
                cached = _STATE_CACHE.get(signature)
            if cached is None:
                return _build_analysis_state(pairs_raw, signature)
    state, context, allowed, selected_cfg = cached
    return state, context, allowed, selected_cfg, {"state_load": 0.0, "index_build": 0.0}


def _build_analysis_state(pairs_raw: str | None, signature: tuple[Any, ...]) -> tuple[dict[str, Any], _AnalysisContext, set[str] | None, dict[str, Any], dict[str, float]]:
    t0 = time.perf_counter()
    handles = _load_state_handles(pairs_raw, _ANALYZER_FEATURES)
    state = _merge_states(handles, _ANALYZER_FEATURES)
    t1 = time.perf_counter()
    selected_cfg = _config_for_pairs(_cfg(), pairs_raw)
    context = _analysis_context(state, selected_cfg)
    t2 = time.perf_counter()
    selected = _analysis_pair_ids(pairs_raw)
    allowed = set() if selected or str(pairs_raw or "").startswith(_STRICT_PAIRS_PREFIX) else None
    if allowed is not None:
        allowed.update(str(handle["safe"]) for handle in handles if handle.get("safe"))
    entry = (state, context, allowed, selected_cfg)
    with _STATE_CACHE_LOCK:
        for key in [key for key in _STATE_CACHE if key[2:] != signature[2:]]:
            del _STATE_CACHE[key]
        if signature in _STATE_USERS:
            if len(_STATE_CACHE) >= _STATE_CACHE_MAX:
                _STATE_CACHE.clear()
            _STATE_CACHE[signature] = entry
    return state, context, allowed, selected_cfg, {"state_load": round((t1 - t0) * 1000, 1), "index_build": round((t2 - t1) * 1000, 1)}


def _scoped_rows(pairs_raw: str | None) -> list[dict[str, Any]]:
    ids = _analysis_pair_ids(pairs_raw)
    if len(ids) > 1:
        return [row for pid in ids for row in _scoped_rows(pid)]
    with _shared_state(pairs_raw):
        state, context, _allowed, selected_cfg, _timings = _load_analysis_state(pairs_raw)
        rows = _scoped_item_rows(state, selected_cfg)
        for row in rows:
            if row["feature"] != "history":
                continue
            item = (_bucket(state, row["provider"], "history") or {}).get(row["key"], {})
            groups = [group for dst in context.pairs.get((row["provider"], "history"), [])
                      if (group := context.groups().match(row["provider"], dst, item))]
            if groups:
                row["episode_groups"] = groups
    if ids:
        rows = [{**row, "pair_id": ids[0]} for row in rows]
    return rows


def _rows_scope(pairs_raw: str | None, ids: list[str]) -> str:
    return ids[0] if len(ids) == 1 else f"main:{pairs_raw or ''}"


def _row_sort_values(row: Mapping[str, Any]) -> tuple[str, str, str, str, str]:
    key = str(row.get("key") or "")
    ids = row.get("ids") or {}
    values = [row.get(k) for k in ("provider", "feature", "title", "series_title", "year", "type", "key")]
    values.extend(f"{name}:{value}" for name, value in (ids.items() if isinstance(ids, Mapping) else ()))
    label = _preview_item_label(row, key)
    values.append(label)
    return (
        label.casefold(),
        str(row.get("provider") or "").casefold(),
        str(row.get("feature") or "").casefold(),
        str(row.get("type") or "").casefold(),
        " ".join(str(value or "") for value in values).casefold(),
    )


def _cache_salt() -> tuple[Any, ...]:
    from cw_platform.anime_mapping.history_coords import alias_stamp
    from cw_platform.app_version import app_version

    try:
        mapping = alias_stamp(_cfg())
    except Exception:
        mapping = ("anime-mapping-unavailable", time.monotonic_ns())
    return app_version(), mapping


def _rows_target(pairs_raw: str | None) -> tuple[str | None, str, str]:
    ids = _analysis_pair_ids(pairs_raw)
    normalized = ids[0] if ids else pairs_raw
    sig = hashlib.sha256(repr(_state_signature(normalized)).encode("utf-8")).hexdigest()
    return normalized, _rows_scope(normalized, ids), sig


def _save_rows(pairs_raw: str | None, scope: str, sig: str) -> None:
    from services import analyzer_rows_store as rows_store

    with _sig_lock(("rows", scope)):
        if rows_store.signature(scope) == sig:
            return
        rows = _scoped_rows(pairs_raw)
        keep = [_rows_scope(None, [pid]) for pid in _analysis_pair_ids(None)]
        rows_store.save(scope, sig, rows, _counts_from_rows(rows), _row_sort_values, keep)


def _refresh_rows(pairs_raw: str | None) -> None:
    try:
        _normalized, scope, sig = _rows_target(pairs_raw)
        _save_rows(pairs_raw, scope, sig)
    except Exception as exc:
        _LOG.warning("analyzer item list cache not written; the item list is built when it is opened: %s", exc)


def _row_scopes(pairs_raw: str | None) -> list[str]:
    from services import analyzer_rows_store as rows_store

    ids = _analysis_pair_ids(pairs_raw)
    if len(ids) > 1:
        return [scope for pid in ids for scope in _row_scopes(pid)]
    normalized, scope, sig = _rows_target(pairs_raw)
    if rows_store.signature(scope) == sig:
        return [scope]
    try:
        _cached_analysis(pairs_raw, include_hints=True)
    except HTTPException:
        raise
    except Exception as exc:
        _LOG.warning("analyzer analysis failed while opening the item list: %s", exc)
    if rows_store.signature(scope) != sig:
        _save_rows(normalized, scope, sig)
    return [scope]


def _remember_analysis(signature: tuple[Any, ...], result: dict[str, Any]) -> None:
    with _ANALYSIS_CACHE_LOCK:
        for key in [key for key in _ANALYSIS_CACHE if key[2:-2] != signature[2:-2]]:
            del _ANALYSIS_CACHE[key]
        if len(_ANALYSIS_CACHE) > 8:
            _ANALYSIS_CACHE.clear()
        _ANALYSIS_CACHE[signature] = result


@_one_signature
def _cached_analysis(pairs_raw: str | None, *, include_system: bool = False, include_hints: bool = False) -> dict[str, Any]:
    signature = _analysis_signature(pairs_raw, include_system, include_hints)
    with _ANALYSIS_CACHE_LOCK:
        cached = _ANALYSIS_CACHE.get(signature)
        if cached is not None:
            return _with_cache_hit(cached)

    with _sig_lock(signature):
        with _ANALYSIS_CACHE_LOCK:
            cached = _ANALYSIS_CACHE.get(signature)
            if cached is not None:
                return _with_cache_hit(cached)

        ids = _analysis_pair_ids(pairs_raw)
        if len(ids) > 1:
            results = [_cached_analysis(pid, include_hints=include_hints) for pid in ids]
            problems = [row for result in results for row in result["problems"]]
            if include_system:
                problems.extend(_cached_system()["problems"])
            attention_rows = [row for result in results for row in result["attention"]["rows"]]
            counts = {key: sum(result["attention"]["counts"].get(key, 0) for result in results)
                      for key in ("current_mismatch", "pending_retry", "blocked", "total")}
            group_resolved = sum(result["attention"]["counts"].get("episode_group_resolved", 0) for result in results)
            if group_resolved:
                counts["episode_group_resolved"] = group_resolved
            result = {"problems": problems, "summary": _diagnostic_summary(problems),
                      "attention": {"rows": attention_rows, "counts": counts},
                      "timings_ms": {"cache_hit": False}}
            for key in ("pair_stats", "pair_exclusions", "snapshot_gaps"):
                result[key] = [row for part in results for row in part[key]]
            _remember_analysis(signature, result)
            return result

        started = time.perf_counter()
        details_key = _details_key(pairs_raw)
        with _shared_state(pairs_raw):
            state, context, allowed, selected_cfg, st_tim = _load_analysis_state(pairs_raw)
            inner: dict[str, Any] = {}
            problems = _problems(state, allowed, cfg=selected_cfg, ctx=context, include_system=include_system, include_hints=include_hints, timings=inner)
            t_after_problems = time.perf_counter()
            stats = _pair_stats(state, selected_cfg, context)
            t_after_stats = time.perf_counter()
            exclusions = _pair_exclusions(state, selected_cfg, context)
            try:
                attention = _attention_from_analysis(problems, allowed, context)
            except Exception:
                attention = {"rows": [], "counts": {"current_mismatch": 0, "pending_retry": 0, "blocked": 0, "total": 0}}
            if include_hints:
                _save_details(details_key, state, context, allowed, problems)
            _refresh_rows(pairs_raw)
            snapshot_gaps = _snapshot_gaps(context)
            scanned = sum(v.get("total", 0) for v in _counts(state).values())
            del state, context
        if ids:
            problems = [{**row, "pair_id": ids[0]} for row in problems]
            attention["rows"] = [{**row, "pair_id": ids[0]} for row in attention["rows"]]
        completed = time.perf_counter()
        timings = {
            "state_load": st_tim.get("state_load", 0.0),
            "index_build": st_tim.get("index_build", 0.0),
            "missing_peer_scan": inner.get("missing_peer_scan", 0.0),
            "missing_peer_hints": inner.get("missing_peer_hints", 0.0),
            "system_diagnostics": inner.get("system_diagnostics", 0.0),
            "pair_stats": round((t_after_stats - t_after_problems) * 1000, 1),
            "pair_exclusions": round((completed - t_after_stats) * 1000, 1),
            "total": round((completed - started) * 1000, 1),
            "cache_hit": False,
        }
        result = {
            "problems": problems,
            "summary": _diagnostic_summary(problems),
            "pair_stats": stats,
            "pair_exclusions": exclusions,
            "snapshot_gaps": snapshot_gaps,
            "attention": attention,
            "timings_ms": timings,
        }
        _LOG.info(
            "analyzer_complete pairs=%s scanned=%s problems=%s system=%s hints=%s cache_hit=False timings=%s",
            ",".join(_parse_pairs_raw(pairs_raw)) or "all",
            scanned,
            len(problems),
            include_system,
            include_hints,
            timings,
        )
        _remember_analysis(signature, result)
        return dict(result)


def _cached_system(refresh: bool = False) -> dict[str, Any]:
    signature = _state_signature(None)
    with _SYSTEM_CACHE_LOCK:
        cached = _SYSTEM_CACHE.get(signature)
        if cached is not None and not refresh:
            return _with_cache_hit(cached)

    with _sig_lock(("system",) + signature):
        with _SYSTEM_CACHE_LOCK:
            cached = _SYSTEM_CACHE.get(signature)
            if cached is not None and not refresh:
                return _with_cache_hit(cached)
        started = time.perf_counter()
        try:
            probs = _system_diagnostics()
        except Exception as exc:
            probs = [_problem("error", "analyzer_system_diagnostics_failed", "Analyzer system diagnostics failed.", error=f"{type(exc).__name__}: {exc}")]
        elapsed = round((time.perf_counter() - started) * 1000, 1)
        result = {
            "problems": sorted(probs, key=_problem_sort_key),
            "timings_ms": {"system_diagnostics": elapsed, "total": elapsed, "cache_hit": False},
        }
        _LOG.info("analyzer_system problems=%s total_ms=%s", len(result["problems"]), elapsed)
        with _SYSTEM_CACHE_LOCK:
            _SYSTEM_CACHE.clear()
            _SYSTEM_CACHE[signature] = result
        return dict(result)


def _details_key(pairs_raw: str | None) -> tuple[Any, ...]:
    signature = _state_signature(pairs_raw)
    return (tuple(_analysis_pair_ids(pairs_raw)),) + signature[2:]


_DETAIL_PRECOMPUTE_LIMIT = 500


def _page_title(row: Mapping[str, Any]) -> str:
    raw = row.get("item")
    item: Mapping[str, Any] = raw if isinstance(raw, Mapping) else row
    keys = row.get("keys")
    first = keys[0] if isinstance(keys, list) and keys else ""
    title = (row.get("title") or row.get("item_title") or item.get("title") or row.get("series_title")
             or item.get("series_title") or row.get("message") or row.get("key") or first or "")
    season = row.get("season") if row.get("season") is not None else item.get("season")
    episode = row.get("episode") if row.get("episode") is not None else item.get("episode")
    if (row.get("item_type") or item.get("type")) == "episode" and season is not None and episode is not None:
        series = row.get("series_title") or item.get("series_title") or title
        return f"{series} \u00b7 S{str(season).zfill(2)}E{str(episode).zfill(2)}".lower()
    return str(title).lower()


def _detail_ref(provider: str, feature: str, key: str) -> str:
    return "\x1f".join((_norm_prov_token(provider), str(feature or "").lower(), str(key)))


def _details_target(key: tuple[Any, ...]) -> tuple[str, str]:
    return repr(key[0]), hashlib.sha256(repr(key[1:]).encode("utf-8")).hexdigest()


def _problem_details(state: dict[str, Any], context: _AnalysisContext, allowed: set[str] | None,
                     problems: Iterable[Mapping[str, Any]]) -> list[tuple[str, str]]:
    rows = [row for row in problems if row.get("type") == "missing_peer" and row.get("provider") and row.get("key")]
    if not rows:
        return []
    rows.sort(key=_page_title)
    manual_blocks = _manual_add_blocks(_load_manual_state())
    unresolved = _unresolved_index(allowed)
    out: dict[str, str] = {}
    for row in rows:
        provider, feature, key = str(row["provider"]), str(row.get("feature") or ""), str(row["key"])
        ref = _detail_ref(provider, feature, key)
        if ref in out:
            continue
        if len(out) >= _DETAIL_PRECOMPUTE_LIMIT:
            break
        try:
            detail = _item_detail(state, context, allowed, provider, feature, key,
                                  manual_blocks=manual_blocks, unresolved=unresolved)
        except Exception as exc:
            _LOG.warning("analyzer detail for %s %s %s skipped: %s", provider, feature, key, exc)
            continue
        out[ref] = json.dumps(detail, separators=(",", ":"), default=str)
    return list(out.items())


def _save_details(key: tuple[Any, ...], state: dict[str, Any], context: _AnalysisContext, allowed: set[str] | None,
                  problems: Iterable[Mapping[str, Any]]) -> None:
    from services import analyzer_rows_store as rows_store

    try:
        scope, sig = _details_target(key)
        details = _problem_details(state, context, allowed, problems)
        keep = [repr((pid,)) for pid in _analysis_pair_ids(None)]
        rows_store.save_details(scope, sig, details, keep)
    except Exception as exc:
        _LOG.warning("analyzer detail cache not written; details are built when they are opened: %s", exc)


@_one_signature
def _detail_for_item(pairs_raw: str | None, provider: str, feature: str, key: str) -> dict[str, Any]:
    ids = _analysis_pair_ids(pairs_raw)
    if len(ids) > 1:
        parts = [(pid, _detail_for_item(pid, provider, feature, key)) for pid in ids]
        return {
            "targets": sorted({target for _, part in parts for target in part["targets"]}),
            "hints": [{**hint, "pair_id": pid} for pid, part in parts for hint in part["hints"]],
            "target_show_info": [{**hint, "pair_id": pid} for pid, part in parts for hint in part["target_show_info"]],
            "watch_time_differences": [{**hint, "pair_id": pid} for pid, part in parts for hint in part.get("watch_time_differences", [])],
            "episode_groups": [{**group, "pair_id": pid} for pid, part in parts for group in part.get("episode_groups", [])],
        }
    from services import analyzer_rows_store as rows_store

    scope, sig = _details_target(_details_key(pairs_raw))
    hit = rows_store.detail(scope, sig, _detail_ref(provider, feature, key))
    if hit is not None:
        return hit
    with _shared_state(pairs_raw):
        state, context, allowed, _cfg_sel, _tim = _load_analysis_state(pairs_raw)
        return _item_detail(state, context, allowed, provider, feature, key)


def _item_detail(state: dict[str, Any], context: _AnalysisContext, allowed: set[str] | None, provider: str,
                 feature: str, key: str, *, manual_blocks: Any = None, unresolved: Any = None) -> dict[str, Any]:
    prov_key = _norm_prov_token(provider)
    feat_key = str(feature or "").lower()
    b = _bucket(state, provider, feature)
    it = b.get(key) if isinstance(b, dict) else None
    if not isinstance(it, dict):
        return {"targets": [], "hints": [], "target_show_info": []}

    missing_targets = _missing_targets(context, prov_key, feat_key, key, it)
    vv = dict(it)
    vv["_key"] = key
    alias_keys = _alias_keys(vv)

    if manual_blocks is None:
        manual_blocks = _manual_add_blocks(_load_manual_state())
    blocks = _manual_blocks_for(manual_blocks, prov_key, feat_key)
    blocked = bool(blocks and any(kk in blocks for kk in [key, *alias_keys]))

    if unresolved is None:
        unresolved = _unresolved_index(allowed)
    hints = _missing_peer_hints(unresolved, feat_key, alias_keys, missing_targets, blocked, key)
    if feat_key == "history" and it.get("_plex_cloud_history") is True:
        hints.append({"kind": "plex_cloud_history", "message": "Source: Plex cloud history. This entry does not confirm presence in a Plex server library."})
    group_details = [group for dst in context.pairs.get((prov_key, feat_key), [])
                     if feat_key == "history" and (group := context.groups().match(prov_key, dst, it))]
    hints.extend(dict(kind="episode_group", **group) for group in group_details)
    if missing_targets:
        anime_hint = _anime_history_hint(context, feat_key, it)
        if anime_hint:
            hints.append(anime_hint)
    details = _missing_peer_show_hints(feat_key, it, missing_targets, context.history_show_index)
    time_differences = _history_time_differences(context, prov_key, feat_key, it, missing_targets)
    time_targets = {entry["target"] for entry in time_differences}
    group_targets = {group["target"] for group in group_details}
    details = [entry for entry in details if entry["target"] not in time_targets | group_targets]
    if blocked:
        details = ([{"target": "ALL", "feature": feat_key, "message": f"Blocked by {_MANUAL_POLICY_REF}."}] + details)
    return {"targets": missing_targets, "hints": hints, "target_show_info": details,
            "watch_time_differences": time_differences, "episode_groups": group_details}

_STREAM_GRACE_SECONDS = 5.0
_STREAM_HEARTBEAT_SECONDS = 10.0
_STREAM_HEADERS = {
    "Cache-Control": "no-store",
    "Content-Encoding": "identity",
    "X-Accel-Buffering": "no",
}


def _json_bytes(payload: Any) -> bytes:
    return json.dumps(payload, default=str).encode("utf-8")


async def _keepalive_json(build: Any) -> Any:
    """Hold the connection open with newline padding so proxies do not time out."""
    loop = asyncio.get_running_loop()
    pending = loop.run_in_executor(None, build)
    try:
        payload = await asyncio.wait_for(asyncio.shield(pending), _STREAM_GRACE_SECONDS)
    except asyncio.TimeoutError:
        pass
    else:
        return JSONResponse(payload)

    async def agen():
        while True:
            try:
                payload = await asyncio.wait_for(asyncio.shield(pending), _STREAM_HEARTBEAT_SECONDS)
            except asyncio.TimeoutError:
                yield b"\n"
                continue
            except HTTPException as exc:
                yield _json_bytes({"ok": False, "error": exc.detail, "status": exc.status_code})
                return
            except Exception:
                _LOG.exception("analyzer stream failed")
                yield _json_bytes({"ok": False, "error": "internal_error", "status": 500})
                return
            yield _json_bytes(payload)
            return

    return StreamingResponse(agen(), media_type="application/json", headers=dict(_STREAM_HEADERS))


@router.get("/analyzer/state")
async def api_state(
    pairs: str | None = None,
    offset: int = 0,
    limit: int = 250,
    request: Request = cast(Request, None),
    q: str = "",
    feature: str = "",
    sort: str = "",
    direction: str = "asc",
) -> Any:
    pairs = _scoped_pairs_arg(request, pairs)
    return await _keepalive_json(
        lambda: _build_state_page(pairs, offset=offset, limit=limit, q=q, feature=feature, sort=sort, direction=direction)
    )


def _with_saved_mappings(rows: list[dict[str, Any]], pairs: str | None) -> list[dict[str, Any]]:
    from services.saved_mappings import saved_corrections

    rules = list(saved_corrections(_load_manual_state()))
    if not rules or not rows:
        return rows
    selected = {part.strip() for part in str(pairs or "").split(",") if part.strip()}
    configured = [(_pair_id(pair), _norm_prov_token(_prov_token(pair.get("source"), pair.get("source_instance") or "default")),
                   _norm_prov_token(_prov_token(pair.get("target"), pair.get("target_instance") or "default")), pair.get("mode") == "two-way")
                  for pair in _cfg().get("pairs", []) if not selected or _pair_id(pair) in selected]
    lookup: dict[tuple[Any, str, str], dict[int, Any]] = defaultdict(dict)
    for order, rule in enumerate(rules):
        if not rule["excluded"]:
            owner = _norm_prov_token(_prov_token(rule["provider"], rule["instance"]))
            for key in (rule["original_key"], rule["key"]):
                if key:
                    lookup[(rule["feature"], owner, str(key).lower())][order] = rule
    out = []
    for row in rows:
        keys = {str(key).lower() for key in [row.get("key"), *(row.get("keys") or [])] if key}
        matches = []
        provider = _norm_prov_token(row.get("provider"))
        for pair_id, source, target, two_way in configured:
            if row.get("pair_id") and row["pair_id"] != pair_id:
                continue
            owner = provider
            if row.get("unresolved"):
                owner = source if provider == target else target if two_way and provider == source else None
            if owner is None:
                continue
            found: dict[int, Any] = {}
            for key in keys:
                found.update(lookup.get((row.get("feature"), owner, key), {}))
            for order in sorted(found):
                rule = found[order]
                if (not rule["pair_id"] or rule["pair_id"] == pair_id) and rule not in matches:
                    matches.append(rule)
        scoped = [rule for rule in matches if rule["pair_id"]]
        out.append({**row, "saved_mappings": scoped or matches} if matches else row)
    return out


def _analysis_with_saved_mappings(pairs: str | None, **kwargs: Any) -> dict[str, Any]:
    result = _cached_analysis(pairs, **kwargs)
    attention = result.get("attention") or {}
    try:
        guards = last_run_guards(_config_for_pairs(_cfg(), pairs).get("pairs") or [])
    except Exception:
        guards = []
    return {**result, "problems": _with_saved_mappings(result.get("problems") or [], pairs),
            "snapshot_gaps": _with_saved_mappings(result.get("snapshot_gaps") or [], pairs),
            "guards": guards,
            "attention": {**attention, "rows": _with_saved_mappings(attention.get("rows") or [], pairs),
                          "counts": {**(attention.get("counts") or {}), "guarded": len(guards)}}}


@_one_signature
def _build_state_page(
    pairs: str | None,
    *,
    offset: int,
    limit: int,
    q: str,
    feature: str,
    sort: str,
    direction: str,
) -> dict[str, Any]:
    terms = str(q or "")[:300].casefold().split()
    feature = str(feature or "").strip().lower()
    start = max(0, int(offset or 0))
    page_size = max(0, min(int(limit or 0), 500))
    empty = {"counts": {}, "items": [], "total": 0, "offset": start, "limit": page_size, "has_more": False}
    try:
        from services import analyzer_rows_store as rows_store

        scopes = _row_scopes(pairs)
        if not scopes:
            return empty
        page, total = rows_store.page(scopes, feature=feature, terms=terms, sort=sort, descending=direction == "desc",
                                      offset=start, limit=page_size)
        counts = rows_store.counts(scopes)
    except HTTPException as e:
        if e.status_code != 404:
            raise
        return empty
    except (sqlite3.Error, OSError):
        _LOG.warning("analyzer item list cache unavailable; building this page in memory")
        try:
            items = _scoped_rows(pairs)
        except HTTPException as e:
            if e.status_code != 404:
                raise
            return empty
        return _page_from_rows(items, _counts_from_rows(items), pairs, start=start, page_size=page_size,
                               terms=terms, feature=feature, sort=sort, direction=direction)
    return {
        "counts": counts,
        "items": _with_saved_mappings(page, pairs),
        "total": total,
        "offset": start,
        "limit": page_size,
        "has_more": start + len(page) < total,
    }


def _page_from_rows(items: list[dict[str, Any]], counts: dict[str, dict[str, int]], pairs: str | None, *, start: int,
                    page_size: int, terms: list[str], feature: str, sort: str, direction: str) -> dict[str, Any]:
    if feature:
        items = [item for item in items if item.get("feature") == feature]
    if terms:
        def matches(item: dict[str, Any]) -> bool:
            ids = item.get("ids") or {}
            values = [item.get(k) for k in ("provider", "feature", "title", "series_title", "year", "type", "key")]
            values.extend(f"{key}:{value}" for key, value in ids.items())
            values.append(_preview_item_label(item, str(item.get("key") or "")))
            haystack = " ".join(str(value or "") for value in values).casefold()
            return all(term in haystack for term in terms)
        items = [item for item in items if matches(item)]
    if sort in {"title", "provider", "feature", "type"}:
        def sort_key(item: dict[str, Any]) -> str:
            value = _preview_item_label(item, str(item.get("key") or "")) if sort == "title" else item.get(sort)
            return str(value or "").casefold()
        items = sorted(items, key=sort_key, reverse=direction == "desc")
    page = items[start : start + page_size] if page_size else []
    return {
        "counts": counts,
        "items": _with_saved_mappings(page, pairs),
        "total": len(items),
        "offset": start,
        "limit": page_size,
        "has_more": start + len(page) < len(items),
    }


@router.post("/analyzer/mapping", response_class=JSONResponse)
def api_mapping(payload: MappingRequest, request: Request):
    return handle_mapping(payload, request)


@router.post("/analyzer/release", response_class=JSONResponse)
def api_release(payload: ReleaseRequest, request: Request):
    return handle_release(payload, request)


@router.get("/analyzer/problems")
async def api_problems(pairs: str | None = None, include_system: bool = False, include_hints: bool = False, request: Request = cast(Request, None)) -> Any:
    pairs = _scoped_pairs_arg(request, pairs)
    user = request_user(request)
    if user and not bool(user.get("is_admin")):
        include_system = False
    return await _keepalive_json(
        lambda: _analysis_with_saved_mappings(pairs, include_system=include_system, include_hints=include_hints)
    )


@router.get("/analyzer/system", response_class=JSONResponse)
def api_system(pairs: str | None = None, request: Request = cast(Request, None), refresh: bool = False) -> dict[str, Any]:
    user = request_user(request)
    if user and not bool(user.get("is_admin")):
        return {"available": False, "problems": [], "summary": {"total": 0, "by_severity": {}, "by_category": {}, "by_type": {}}}
    return {**_cached_system(refresh=refresh), "available": True}


@router.get("/analyzer/pair-activity", response_class=JSONResponse)
def api_pair_activity(request: Request = cast(Request, None)) -> dict[str, Any]:
    cfg = _cfg()
    out: list[dict[str, Any]] = []
    pairs = filter_pairs_for_user(cfg, request_user(request), [pair for pair in cfg.get("pairs") or [] if isinstance(pair, dict)])
    for pair in pairs:
        if not isinstance(pair, dict):
            continue
        pid = str(pair.get("id") or "").strip()
        if not pid:
            continue
        out.append({"id": pid, "last_run_ns": _pair_last_run_ns(cfg, pid)})
    return {"pairs": out}


def _pair_last_run_ns(cfg: Mapping[str, Any], pid: str) -> int:
    selected = set(_analysis_pair_ids(pid))
    wanted = _feature_set(_ANALYZER_FEATURES)
    last = 0
    for index, pair in enumerate(cfg.get("pairs") or [], 1):
        if not isinstance(pair, Mapping) or _pair_id(pair) not in selected:
            continue
        for feature in wanted:
            updated = sqlite_state.pair_state_updated_at(CONFIG_DIR, pair_feature_scope(cfg, pair, feature, index), (feature,))
            last = max(last, int((updated / 1_000_000_000 or 0) * 1_000_000_000))
    return last


@router.get("/analyzer/detail")
async def api_detail(provider: str, feature: str, key: str, pairs: str | None = None, request: Request = cast(Request, None)) -> Any:
    pairs = _scoped_pairs_arg(request, pairs)
    return await _keepalive_json(lambda: _detail_for_item(pairs, provider, feature, key))


@router.get("/analyzer/ratings-audit", response_class=JSONResponse)
def api_ratings_audit(pairs: str | None = None, request: Request = cast(Request, None)) -> dict[str, Any]:
    pairs = _scoped_pairs_arg(request, pairs)
    s = _load_state(pairs, {"ratings"})
    return _ratings_audit(s)

@router.get("/analyzer/cw-state", response_class=JSONResponse)
def api_cw_state(pairs: str | None = None, request: Request = cast(Request, None)) -> dict[str, Any]:
    pairs = _scoped_pairs_arg(request, pairs)
    try:
        handles = _load_state_handles(pairs)
        scopes = {h.get("safe") for h in handles if h.get("safe")}
        allowed = set(x for x in scopes if isinstance(x, str) and x)
    except HTTPException:
        allowed = set()
    return _read_cw_state(allowed)

@router.post("/analyzer/suggest", response_class=JSONResponse)
def api_suggest(payload: dict[str, Any], pairs: str | None = None, request: Request = cast(Request, None)) -> dict[str, Any]:
    pairs = _scoped_pairs_arg(request, pairs)
    for f in ("provider", "feature", "key"):
        if f not in payload:
            raise HTTPException(400, f"Missing {f}")
    feature = str(payload["feature"]).strip().lower()
    s = _load_state(pairs, {feature})
    return _suggest(s, payload["provider"], feature, payload["key"])


@router.post("/analyzer/fix", response_class=JSONResponse)
def api_fix(payload: dict[str, Any], pairs: str | None = None, request: Request = cast(Request, None)) -> dict[str, Any]:
    pairs = _scoped_pairs_arg(request, pairs)
    for f in ("type", "provider", "feature", "key"):
        if f not in payload:
            raise HTTPException(400, f"Missing {f}")

    feature = str(payload["feature"]).strip().lower()
    handles = _load_state_handles(pairs, _ANALYZER_FEATURES)
    touched = 0
    out: dict[str, Any] | None = None

    for h in handles:
        s = h["state"]
        hits = _find_items(s, payload["provider"], feature, payload["key"])
        if not hits:
            continue
        provider_token = hits[0][0]
        try:
            r = _apply_fix(s, payload)
        except HTTPException:
            continue
        _save_state_handle(h, s, provider=provider_token, feature=feature)
        touched += 1
        if out is None:
            out = r

    if touched == 0:
        raise HTTPException(404, "Item not found")
    return out or {"ok": True}

@router.patch("/analyzer/item", response_class=JSONResponse)
def api_edit(payload: dict[str, Any], pairs: str | None = None, request: Request = cast(Request, None)) -> dict[str, Any]:
    pairs = _scoped_pairs_arg(request, pairs)
    for f in ("provider", "feature", "key", "updates"):
        if f not in payload:
            raise HTTPException(400, f"Missing {f}")

    feature = str(payload["feature"]).strip().lower()
    handles = _load_state_handles(pairs, _ANALYZER_FEATURES)
    new_key = str(payload["key"])
    touched = 0

    for h in handles:
        s = h["state"]
        hits = _find_items(s, payload["provider"], feature, payload["key"])
        if not hits:
            continue
        provider_token, b, it = hits[0]

        up = payload["updates"]

        if "title" in up:
            it["title"] = up["title"]
        if "year" in up:
            it["year"] = up["year"]
        if "ids" in up and isinstance(up["ids"], dict):
            ids = it.setdefault("ids", {})
            for k, v in up["ids"].items():
                if v is None:
                    ids.pop(k, None)
                elif v != "":
                    ids[k] = v

        new_key = _rekey(b, payload["key"], it)
        cfg = _cfg()
        pairs_map = _pair_map(cfg, s)
        idx = _indices_for(s)
        pair_libs = _pair_lib_filters(cfg)
        pair_types = _pair_type_filters(cfg)
        it["_ignore_missing_peer"] = _has_peer_by_pairs(
            s,
            pairs_map,
            payload["provider"],
            feature,
            new_key,
            it,
            idx,
            pair_libs,
            pair_types,
            cfg,
        )
        _save_state_handle(h, s, provider=provider_token, feature=feature)
        touched += 1

    if touched == 0:
        raise HTTPException(404, "Item not found")
    return {"ok": True, "new_key": new_key}

@router.delete("/analyzer/item", response_class=JSONResponse)
def api_delete(payload: dict[str, Any], pairs: str | None = None, request: Request = cast(Request, None)) -> dict[str, Any]:
    pairs = _scoped_pairs_arg(request, pairs)
    for f in ("provider", "feature", "key"):
        if f not in payload:
            raise HTTPException(400, f"Missing {f}")

    feature = str(payload["feature"]).strip().lower()
    handles = _load_state_handles(pairs, {feature})
    touched = 0

    for h in handles:
        s = h["state"]
        hits = _find_items(s, payload["provider"], feature, payload["key"])
        if not hits:
            continue
        provider_token, b, _it = hits[0]
        b.pop(payload["key"], None)
        _save_state_handle(h, s, provider=provider_token, feature=feature)
        touched += 1

    if touched == 0:
        raise HTTPException(404, "Item not found")
    return {"ok": True}
