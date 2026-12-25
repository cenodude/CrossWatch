# cw_platform/orchestration/_pairs.py
# CrossWatch - Main orchestration logic for data pair synchronization.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from ..path_matching import pair_enabled
from collections.abc import Generator, Mapping
from typing import Any
from contextlib import contextmanager
import copy
import os
import re
import traceback
from pathlib import Path

from ._pairs_utils import (
    inject_ctx_into_provider,
    pair_feature_libraries,
    health_status,
    health_feature_ok,
    supports_feature,
)
from ._pairs_metrics import ApiMetrics, persist_api_totals
from ._guards import GuardCollector
from ..provider_instances import (
    _config_key_for,
    build_pair_config_view,
    build_provider_config_view,
    is_sync_user_instance,
    normalize_instance_id,
    split_sync_user_id,
)
from ..identity_links import mapped_identities
from ._pairs_oneway import run_one_way_feature
from ._pairs_twoway import run_two_way_feature
from ._pairs_playlists import run_playlist_mappings
from ..run_control import SYNC_MEMORY_ERROR, SyncCancelled, cancel_requested
from ..value_coercion import coerce_bool
from ..pair_scope import adopt_legacy_scope, pair_feature_scope, scope_move_pending
from ..log_context import log_pair_id, log_run_id
from ._reviewed import issue_run_id
from ._snapshots import drop_scope_snapshots
from ..connection_status import identity as connection_identity, record_health
from ..interactive_reads import read_once, replaying

_SAFE_ERROR_REASON = re.compile(r"[a-z0-9][a-z0-9_.:-]{0,79}")
_SOURCE_ROOTS = ("providers", "cw_platform", "services", "api")
_REPO_ROOT = Path(__file__).resolve().parents[2]


def failure_attribution(exc: BaseException, src: str, dst: str, mode: str = "one-way") -> dict[str, str]:
    failed = str(getattr(exc, "_cw_failed_provider", "") or "").upper()
    if not failed:
        parts = str(type(exc).__module__).split(".")
        if len(parts) >= 3 and parts[:2] == ["providers", "sync"]:
            failed = parts[2].removeprefix("_mod_").upper()
    src_u, dst_u = str(src or "").upper(), str(dst or "").upper()
    if not failed or failed not in (src_u, dst_u):
        return {}
    side = ""
    if src_u != dst_u:
        side = ("side A" if failed == src_u else "side B") if mode == "two-way" else ("source" if failed == src_u else "destination")
    return {"provider": failed, "side": side} if side else {"provider": failed}


def error_detail(exc: BaseException) -> str:
    parts = [type(exc).__name__]
    try:
        if str(type(exc).__module__).split(".")[0] in _SOURCE_ROOTS:
            reason = getattr(exc, "reason", None)
            if isinstance(reason, str) and _SAFE_ERROR_REASON.fullmatch(reason):
                parts.append(reason)
            status = getattr(exc, "status_code", None)
            if isinstance(status, int) and not isinstance(status, bool) and 100 <= status <= 599:
                parts.append(f"HTTP {status}")
    except Exception:
        del parts[1:]
    try:
        frames = traceback.extract_tb(exc.__traceback__)
        if frames:
            path = Path(frames[-1].filename)
            name = path.name
            if path.is_absolute():
                try:
                    name = path.resolve().relative_to(_REPO_ROOT).as_posix()
                except (ValueError, OSError):
                    pass
            parts.append(f"{name}:{frames[-1].lineno}")
    except Exception:
        pass
    return " · ".join(parts)[:300]


def _deep_merge_provider_overrides(dst: dict[str, Any], src: Mapping[str, Any]) -> None:
    for k, v in (src or {}).items():
        kk = str(k)
        if kk == "strict_id_matching":
            dst["strict_id_matching"] = coerce_bool(v)
            continue
        if kk == "targeted_lookup":
            dst["targeted_lookup"] = coerce_bool(v, True)
            continue
        cur = dst.get(kk)
        if isinstance(cur, dict) and isinstance(v, Mapping):
            _deep_merge_provider_overrides(cur, v)
        else:
            dst[kk] = v


def _config_with_pair_feature_options(
    cfg: dict[str, Any],
    fcfg: Mapping[str, Any],
    providers: tuple[str, str],
    feature: str,
) -> dict[str, Any]:
    feature_key = str(feature or "").strip().lower()
    if feature_key == "collection" and any(str(p or "").upper().strip() == "WETRAKR" for p in providers):
        cfg = copy.deepcopy(cfg)
        block = cfg.get("wetrakr")
        if isinstance(block, dict):
            current = block.get("collection")
            block["collection"] = {**(current if isinstance(current, dict) else {}), "copy_details": coerce_bool((fcfg or {}).get("copy_details", False))}
    overrides: dict[str, list[str]] = {}
    provider_keys: list[str] = []
    for provider in providers:
        name = str(provider or "").upper().strip()
        if name not in {"PLEX", "EMBY", "JELLYFIN", "KODI", "SILO", "TOFA"}:
            continue
        provider_key = name.lower()
        if provider_key not in provider_keys:
            provider_keys.append(provider_key)
        values = pair_feature_libraries(fcfg, name, cfg.get("_cw_provider_instance"))
        if values:
            overrides[provider_key] = values

    has_replay = feature_key == "progress" and "replay_enabled" in fcfg
    has_tolerance = feature_key == "progress" and "timestamp_tolerance_seconds" in fcfg
    has_media_info = feature_key == "collection" and "media_info" in fcfg
    if not provider_keys or (not overrides and not has_replay and not has_tolerance and not has_media_info):
        return cfg

    out = copy.deepcopy(cfg)
    for provider_key in provider_keys:
        provider_cfg = out.setdefault(provider_key, {})
        if not isinstance(provider_cfg, dict):
            provider_cfg = {}
            out[provider_key] = provider_cfg
        feature_cfg = provider_cfg.setdefault(feature_key, {})
        if not isinstance(feature_cfg, dict):
            feature_cfg = {}
            provider_cfg[feature_key] = feature_cfg
        if provider_key in overrides:
            feature_cfg["libraries"] = overrides[provider_key]
        if has_replay:
            feature_cfg["replay_enabled"] = coerce_bool(fcfg.get("replay_enabled", False))
        if has_tolerance:
            try:
                tolerance = int(fcfg.get("timestamp_tolerance_seconds", 30))
            except (TypeError, ValueError):
                tolerance = 30
            feature_cfg["timestamp_tolerance_seconds"] = max(0, min(300, tolerance))
        if has_media_info:
            feature_cfg["media_info"] = coerce_bool(fcfg.get("media_info", False))
    return out


def _config_with_pair_progress_options(
    cfg: dict[str, Any],
    fcfg: Mapping[str, Any],
    providers: tuple[str, str],
) -> dict[str, Any]:
    return _config_with_pair_feature_options(cfg, fcfg, providers, "progress")


try:
    from ._blackbox import prune_once as _bb_prune_once  # type: ignore[attr-defined]
except Exception:
    try:
        from ._blackbox import prune_blackbox as _bb_prune  # type: ignore[attr-defined]

        def _bb_prune_once(cfg: Mapping[str, Any]) -> None:
            try:
                bb_cfg = ((cfg.get("sync") or {}).get("blackbox") or {})
                cooldown = int(bb_cfg.get("cooldown_days", 30))
                _bb_prune(cooldown_days=cooldown)
            except Exception:
                pass
    except Exception:  # last resort: no-op
        def _bb_prune_once(cfg: Mapping[str, Any]) -> None:  # type: ignore[unused-arg]
            return


def _health_instance(instance_id: Any) -> str:
    ref = split_sync_user_id(instance_id)
    return ref[0] if ref is not None else normalize_instance_id(instance_id)


def _collect_health_for_run(ctx, pairs: list[Mapping[str, Any]]) -> dict[str, Any]:
    emit = ctx.emit
    provs = ctx.providers or {}

    cfg: Mapping[str, Any] = ctx.config or {}
    needed: set[tuple[str, str]] = set()

    for p in pairs:
        s = str(p.get("source") or "").upper().strip()
        t = str(p.get("target") or "").upper().strip()
        si = _health_instance(p.get("source_instance"))
        ti = _health_instance(p.get("target_instance"))
        if s:
            needed.add((s, si))
        if t:
            needed.add((t, ti))

    health_map: dict[str, Any] = {}

    @contextmanager
    def _health_env(provider: str, instance_id: str) -> Generator[None, None, None]:
        suffix = f"{str(provider).upper()}#{normalize_instance_id(instance_id)}"
        key = f"health:{suffix}"
        new = {
            "CW_PAIR_KEY": key,
            "CW_PAIR_SCOPE": key,
            "CW_SYNC_PAIR": key,
            "CW_PAIR": key,
            "CW_PAIR_SRC": str(provider).upper(),
            "CW_PAIR_DST": str(provider).upper(),
            "CW_PAIR_SRC_INSTANCE": normalize_instance_id(instance_id),
            "CW_PAIR_DST_INSTANCE": normalize_instance_id(instance_id),
            "CW_PAIR_MODE": "health",
            "CW_PAIR_FEATURE": "health",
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

    for name, inst in sorted(needed):
        ops = provs.get(name)
        if not ops:
            continue

        cfg_view = build_provider_config_view(cfg, name, inst)

        with _health_env(name, inst):
            inject_ctx_into_provider(ops, ctx)
            try:
                h = ops.health(cfg_view, emit=emit) or {}
            except SyncCancelled:
                h = {"ok": False, "status": "cancelled", "details": "health cancelled"}
                health_map[f"{str(name).upper()}#{normalize_instance_id(inst)}"] = h
                emit(
                    "health",
                    provider=name,
                    instance=normalize_instance_id(inst),
                    status="cancelled",
                    ok=False,
                    latency_ms=None,
                    details=h.get("details"),
                    features={},
                    api={},
                )
                break
            except TypeError:
                try:
                    h = ops.health(cfg_view) or {}
                except SyncCancelled:
                    h = {"ok": False, "status": "cancelled", "details": "health cancelled"}
                    health_map[f"{str(name).upper()}#{normalize_instance_id(inst)}"] = h
                    emit(
                        "health",
                        provider=name,
                        instance=normalize_instance_id(inst),
                        status="cancelled",
                        ok=False,
                        latency_ms=None,
                        details=h.get("details"),
                        features={},
                        api={},
                    )
                    break
                except MemoryError:
                    raise
                except Exception as e:
                    h = {"ok": False, "status": "down", "details": f"health exception: {e}"}
            except MemoryError:
                raise
            except Exception as e:
                h = {"ok": False, "status": "down", "details": f"health exception: {e}"}

        health_key = f"{str(name).upper()}#{normalize_instance_id(inst)}"
        health_map[health_key] = h
        record_health(name, cfg_view, h)
        emit(
            "health",
            provider=name,
            instance=normalize_instance_id(inst),
            status=str(h.get("status") or "unknown").lower(),
            ok=bool(h.get("ok", True)),
            latency_ms=h.get("latency_ms"),
            details=h.get("details"),
            features=(h.get("features") or {}),
            api=(h.get("api") or {}),
        )

        try:
            api_map = (h.get("api") or {})
            if isinstance(api_map, Mapping):
                for ep, meta in api_map.items():
                    st = (meta or {}).get("status")
                    if st is not None:
                        emit("api:hit", provider=name, endpoint=f"health:{ep}", status=st)
        except Exception:
            pass

    return health_map


def _refresh_accounts_after_run(ctx, pairs: list[Mapping[str, Any]]) -> None:
    refreshed: set[str] = set()
    for pair in pairs:
        for side in ("source", "target"):
            name = str(pair.get(side) or "").upper().strip()
            refresh = getattr((ctx.providers or {}).get(name), "refresh_account", None)
            if not callable(refresh):
                continue
            instance = normalize_instance_id(pair.get(f"{side}_instance"))
            cfg = build_provider_config_view(ctx.config or {}, name, instance)
            key = connection_identity(name, cfg)
            if key in refreshed:
                continue
            refreshed.add(key)
            try:
                ok = bool(refresh(cfg))
                ctx.emit("account:refresh", provider=name, instance=instance, ok=ok)
            except Exception as exc:
                ctx.emit("account:refresh", provider=name, instance=instance, ok=False, error=type(exc).__name__)


def _feature_list_for_pair(pair: Mapping[str, Any]) -> list[str]:
    selector = str(pair.get("feature") or "").strip().lower()
    fmap = dict(pair.get("features") or {})
    if selector and selector != "multi":
        return [selector]
    if fmap:
        out: list[str] = []
        for fname, fcfg in fmap.items():
            if isinstance(fcfg, dict):
                if coerce_bool(fcfg.get("enable", True), True):
                    out.append(str(fname))
            elif isinstance(fcfg, (bool, str, int, float)):
                if coerce_bool(fcfg):
                    out.append(str(fname))
            else:
                out.append(str(fname))

        for later_feature in ("watchlist", "ratings"):
            if "history" in out and later_feature in out:
                hi, following = out.index("history"), out.index(later_feature)
                if hi > following:
                    out.remove("history")
                    out.insert(following, "history")
        return out
    return ["history", "watchlist", "ratings", "progress", "playlists"]


def _pair_scope_ids(ctx) -> set[str]:
    raw = getattr(ctx, "pair_scope_ids", None) or []
    if isinstance(raw, (str, bytes)):
        raw = [raw]
    return {str(x).strip() for x in raw if str(x).strip()}


_SYNC_USER_PROVIDERS = frozenset({"PLEX", "EMBY", "JELLYFIN", "SILO", "TOFA"})


def _expand_sync_user_pair(cfg: Mapping[str, Any], pair: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    if not coerce_bool(pair.get("match_users", False), False):
        return [pair]
    src = str(pair.get("source") or "").upper().strip()
    dst = str(pair.get("target") or "").upper().strip()
    src_parent = normalize_instance_id(pair.get("source_instance") or pair.get("src_instance"))
    dst_parent = normalize_instance_id(pair.get("target_instance") or pair.get("dst_instance"))
    if src not in _SYNC_USER_PROVIDERS or dst not in _SYNC_USER_PROVIDERS:
        return [pair]
    if is_sync_user_instance(src_parent) or is_sync_user_instance(dst_parent):
        return [pair]
    out: list[Mapping[str, Any]] = []
    for row in mapped_identities(cfg, src, src_parent, dst, dst_parent, pair.get("user_matches")):
        derived = {k: v for k, v in pair.items() if k not in ("src_instance", "dst_instance")}
        derived["source_instance"] = row["source_instance"]
        derived["target_instance"] = row["target_instance"]
        derived["_cw_sync_user"] = row["username"]
        out.append(derived)
    return out


def expand_sync_user_pairs(cfg: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    out: list[Mapping[str, Any]] = []
    for pair in cfg.get("pairs") or []:
        if isinstance(pair, Mapping):
            out.extend(_expand_sync_user_pair(cfg, pair))
    return out


def _pairs_for_run(ctx, cfg: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    scope = _pair_scope_ids(ctx)
    out: list[Mapping[str, Any]] = []
    for pair in cfg.get("pairs") or []:
        if not isinstance(pair, Mapping):
            continue
        if not coerce_bool(pair.get("enabled", True), True):
            continue
        if scope and str(pair.get("id") or "").strip() not in scope:
            continue
        expanded = _expand_sync_user_pair(cfg, pair)
        if not expanded:
            emit = getattr(ctx, "emit", None)
            if callable(emit):
                emit("run:pair:skip", pair_id=str(pair.get("id") or ""), src=str(pair.get("source") or "").upper(),
                     dst=str(pair.get("target") or "").upper(), reason="no_matched_users")
        out.extend(expanded)
    return out



def _pair_scope_key(pair: Mapping[str, Any], *, i: int, src: str, dst: str, mode: str) -> str:
    mode_norm = str(mode or "one-way").strip().lower()

    si = normalize_instance_id(pair.get("source_instance"))
    ti = normalize_instance_id(pair.get("target_instance"))
    a = f"{str(src).upper()}#{si}"
    b = f"{str(dst).upper()}#{ti}"

    if mode_norm == "two-way":
        base = "-".join(sorted([a, b]))
        mode_norm = "two-way"
    else:
        base = f"{a}-{b}"
        mode_norm = "one-way"

    raw_id = pair.get("id") or pair.get("pair_id") or pair.get("name") or pair.get("label") or ""
    pid = str(raw_id).strip() if raw_id else ""
    if not pid:
        pid = str(i)

    return f"{mode_norm}:{base}:{pid}"


@contextmanager
def _pair_env(pair: Mapping[str, Any], *, i: int, src: str, dst: str, mode: str, feature: str, scope: str | None = None) -> Generator[None, None, None]:
    key = scope or _pair_scope_key(pair, i=i, src=src, dst=dst, mode=mode)
    src_inst = normalize_instance_id(pair.get("source_instance"))
    dst_inst = normalize_instance_id(pair.get("target_instance"))
    new = {
        "CW_PAIR_KEY": key,
        "CW_PAIR_SCOPE": key,
        "CW_SYNC_PAIR": key,
        "CW_PAIR": key,
        "CW_PAIR_SRC": str(src).upper(),
        "CW_PAIR_DST": str(dst).upper(),
        "CW_PAIR_SRC_INSTANCE": src_inst,
        "CW_PAIR_DST_INSTANCE": dst_inst,
        "CW_PAIR_MODE": str(mode or "").strip().lower(),
        "CW_PAIR_FEATURE": str(feature or "").strip().lower(),
    }

    old = {k: os.environ.get(k) for k in new.keys()}
    log_token = log_pair_id.set(str(pair.get('id') or ''))
    try:
        for k, v in new.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = str(v)
        yield
    finally:
        log_pair_id.reset(log_token)
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

def run_pairs(ctx) -> dict[str, Any]:
    token = issue_run_id.set("")
    original_emit = ctx.emit
    try:
        return _run_pairs_body(ctx)
    except MemoryError:
        if issue_run_id.get():
            ctx.emit("run:failed", errors=1, error=SYNC_MEMORY_ERROR)
        raise MemoryError(SYNC_MEMORY_ERROR) from None
    finally:
        ctx.emit = original_emit
        issue_run_id.reset(token)


def _run_pairs_body(ctx) -> dict[str, Any]:
    review = getattr(ctx, "interactive", None)
    preview = review is not None and review.preview
    for k in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        if str(os.environ.get(k, "")).strip().lower() == "unscoped":
            os.environ.pop(k, None)
            
    cfg: dict[str, Any] = ctx.config or {}
    sync_cfg = (cfg.get("sync") or {})
    emit_info = ctx.emit_info
    emit_dbg = ctx.dbg

    metrics = ApiMetrics(ctx.emit)
    ctx.emit = metrics.emit
    emit = ctx.emit

    _event_rec = None
    if not preview:
        try:
            from ..event_archive import RunRecorder as _RunRecorder
            import time as _t
            _rid = str(log_run_id.get() or os.environ.get("CW_RUN_ID") or int(_t.time()))
            issue_run_id.set(_rid)
            _event_rec = _RunRecorder(ctx.emit, run_id=_rid)
            ctx.emit = _event_rec.emit
            emit = ctx.emit
        except Exception:
            _event_rec = None

    guards = GuardCollector(ctx.emit)
    ctx.emit = guards.emit
    emit = ctx.emit

    try:
        ttl_days = int(sync_cfg.get("tombstone_ttl_days", 30))
        if not preview:
            ctx.tomb_prune(max(1, ttl_days) * 24 * 3600)
    except Exception:
        pass

    pairs = _pairs_for_run(ctx, cfg)
    health_map = read_once("health", lambda: _collect_health_for_run(ctx, pairs), scoped=False)

    emit(
        "run:start",
        dry_run=coerce_bool(ctx.dry_run) or coerce_bool(sync_cfg.get("dry_run", False)),
        mode="v3",
    )

    added_total = 0
    added_provider_total = 0
    removed_total = 0
    updated_total = 0
    unresolved_total = 0
    skipped_total = 0
    skipped_exact_total = 0
    skipped_inferred_total = 0
    blocked_total = 0
    errors_total = 0
    attempted_add_duplicate_keys_total = 0

    provs = ctx.providers or {}

    features_ran: set[str] = set()
    status_pairs = []
    cancelled = False

    for i, pair in enumerate(pairs, 1):
        if cancel_requested():
            cancelled = True
            break
        if review is not None:
            review.history_scopes.clear()
            review.chosen.clear()
        src = str(pair.get("source") or "").upper().strip()
        dst = str(pair.get("target") or "").upper().strip()
        src_inst = normalize_instance_id(pair.get("source_instance"))
        dst_inst = normalize_instance_id(pair.get("target_instance"))
        if src == dst and src_inst == dst_inst:
            emit("pair:skip", pair_id=str(pair.get("id") or ""), src=src, dst=dst, reason="same_provider_instance")
            continue
        pair_cfg_view = build_pair_config_view(cfg, src, src_inst, dst, dst_inst)
        pair_cfg_view["_cw_path_matching"] = pair_enabled(pair)
        pair_prov = pair.get("providers") or {}
        if isinstance(pair_prov, dict) and pair_prov:
            for pk, pv in pair_prov.items():
                k = str(pk or "").strip().lower()
                if not k:
                    continue
                blk = pair_cfg_view.get(k)
                if not isinstance(blk, dict):
                    blk = {}
                    pair_cfg_view[k] = blk
                if isinstance(pv, Mapping):
                    _deep_merge_provider_overrides(blk, pv)
                elif pv is not None and k in {"plex", "jellyfin", "emby", "silo"}:
                    blk["strict_id_matching"] = coerce_bool(pv)

        feat_map = dict(pair.get("features") or {})
        mode = str(pair.get("mode") or "one-way").lower().strip()

        selector_raw = str(pair.get("feature") or "").strip().lower()
        used_defaults = (not selector_raw or selector_raw == "multi") and not feat_map

        features = _feature_list_for_pair(pair)
        if not features:
            emit(
                "run:pair:skip",
                pair_id=str(pair.get('id') or ''),
                src=src,
                dst=dst,
                mode=mode,
                reason="no-features",
            )
            continue

        if used_defaults:
            emit_info(f"No per-feature map set for {src}→{dst}; running defaults: {features}")

        emit(
            "run:pair",
            pair_id=str(pair.get('id') or ''),
            i=i,
            n=len(pairs),
            src=src,
            dst=dst,
            src_instance=src_inst,
            dst_instance=dst_inst,
            mode=mode,
            features=features,
            **({"sync_user": pair["_cw_sync_user"]} if pair.get("_cw_sync_user") else {}),
        )

        sops = provs.get(src)
        dops = provs.get(dst)
        if not sops or not dops:
            emit('pair:skip', pair_id=str(pair.get('id') or ''), src=src, dst=dst, reason='missing_provider_ops')
            emit_info(f"[!] Missing provider ops for {src}→{dst}")
            continue

        ss = health_status(health_map.get(f"{src}#{_health_instance(src_inst)}") or health_map.get(src) or {})
        sd = health_status(health_map.get(f"{dst}#{_health_instance(dst_inst)}") or health_map.get(dst) or {})
        if {"auth_failed", "down"} & {ss, sd}:
            reason = "auth_failed" if "auth_failed" in (ss, sd) else "provider_down"
            emit("pair:skip", pair_id=str(pair.get('id') or ''), src=src, dst=dst, reason=reason, src_status=ss, dst_status=sd)
            errors_total += 1
            continue

        injected = False

        for feature_index, feature in enumerate(features, 1):
            if review is not None and review.allowed_features is not None and feature not in review.allowed_features:
                continue
            if cancel_requested():
                cancelled = True
                break
            emit("run:feature", pair_id=str(pair.get('id') or ''), i=feature_index, n=len(features), feature=feature)
            fcfg = feat_map.get(feature) or {}
            if feature == "history" and pair.get("status_mapping") and isinstance(fcfg, dict):
                from ._status_mapping import validate_pair
                try:
                    validate_pair(pair)
                except ValueError as exc:
                    emit("feature:error", src=src, dst=dst, feature=feature, error=str(exc))
                    errors_total += 1
                    if review is not None:
                        review.failed_features.add(feature)
                    continue
                fcfg = {**fcfg, "use_source_status": False}
            if isinstance(fcfg, dict) and not coerce_bool(fcfg.get("enable", True), True):
                continue

            scope = pair_feature_scope(cfg, pair, feature, i)
            if not preview:
                adopt_legacy_scope(ctx.state_store.base_path, cfg, pair, feature, i)
                if scope_move_pending(ctx.state_store.base_path, scope):
                    emit("feature:error", src=src, dst=dst, feature=feature,
                         error="Pair state is still being moved to its new key; this feature runs again next sync.")
                    errors_total += 1
                    if review is not None:
                        review.failed_features.add(feature)
                    continue
            with _pair_env(pair, i=i, src=src, dst=dst, mode=mode, feature=feature, scope=scope):
                prev_cfg = ctx.config
                prev_store = ctx.state_store
                ctx.state_store = prev_store.for_pair(scope, pair_id=str(pair.get("id") or ""))
                ctx.config = {**_config_with_pair_feature_options(pair_cfg_view, fcfg, (src, dst), feature), "_cw_pair_scope": scope,
                              "_cw_path_matching": pair_enabled(pair) and feature in {"history", "ratings", "progress"}}
                if src == dst:
                    endpoint_blocks = {}
                    for instance in (src_inst, dst_inst):
                        endpoint_cfg = build_provider_config_view(cfg, src, instance)
                        endpoint_cfg["_cw_provider_instance"] = instance
                        config_key = _config_key_for(cfg, src)
                        block = endpoint_cfg.setdefault(config_key, {})
                        override = next((value for key, value in pair_prov.items() if str(key).strip().upper() == src), {}) if isinstance(pair_prov, Mapping) else {}
                        if isinstance(override, Mapping):
                            _deep_merge_provider_overrides(block, override)
                        elif override is not None and src in {"PLEX", "JELLYFIN", "EMBY", "SILO"}:
                            block["strict_id_matching"] = coerce_bool(override)
                        endpoint_cfg = _config_with_pair_feature_options(endpoint_cfg, fcfg, (src, dst), feature)
                        endpoint_blocks[instance] = endpoint_cfg[config_key]
                    ctx.config["_cw_pair_instance_blocks"] = {src: endpoint_blocks}
                try:
                    if not injected:
                        inject_ctx_into_provider(sops, ctx)
                        inject_ctx_into_provider(dops, ctx)
                        injected = True

                    src_ok = supports_feature(sops, feature) and health_feature_ok(health_map.get(f"{src}#{src_inst}") or health_map.get(src), feature)
                    dst_ok = supports_feature(dops, feature) and health_feature_ok(health_map.get(f"{dst}#{dst_inst}") or health_map.get(dst), feature)
                    if (not src_ok) or (not dst_ok):
                        emit(
                            "feature:unsupported",
                            src=src,
                            dst=dst,
                            feature=feature,
                            src_supported=src_ok,
                            dst_supported=dst_ok,
                        )
                        continue

                    features_ran.add(feature)
                    feature_errors_before = errors_total

                    try:
                        if feature == "playlists":
                            res = run_playlist_mappings(
                                ctx,
                                src,
                                dst,
                                fcfg=fcfg,
                                health_map=health_map,
                                full_cfg=cfg,
                                pair=pair,
                            )
                            added_total += int(res.get("added", 0))
                            removed_total += int(res.get("removed", 0))
                            updated_total += int(res.get("updated", 0))
                            unresolved_total += int(res.get("unresolved", 0))
                            skipped_total += int(res.get("skipped", 0))
                            blocked_total += int(res.get("blocked", 0))
                            errors_total += int(res.get("errors", 0))
                        elif mode == "two-way":
                            res = run_two_way_feature(ctx, src, dst, feature=feature, fcfg=fcfg, health_map=health_map)
                            updated_total += int(res.get("upd_to_A", 0)) + int(res.get("upd_to_B", 0))
                            added_total += int(res.get("adds_to_A", 0)) + int(res.get("adds_to_B", 0))
                            removed_total += int(res.get("rem_from_A", 0)) + int(res.get("rem_from_B", 0))
                            unresolved_total += int(
                                res.get(
                                    "unresolved",
                                    int(res.get("unresolved_to_A", 0)) + int(res.get("unresolved_to_B", 0)),
                                )
                                or 0
                            )
                            skipped_total += (
                                int(res.get("skipped", 0))
                                + int(res.get("skipped_to_A", 0))
                                + int(res.get("skipped_to_B", 0))
                            )
                            blocked_total += int(res.get("blocked", 0))
                            errors_total += (
                                int(res.get("errors", 0))
                                + int(res.get("errors_to_A", 0))
                                + int(res.get("errors_to_B", 0))
                            )
                        else:
                            res = run_one_way_feature(ctx, src, dst, feature=feature, fcfg=fcfg, health_map=health_map)
                            updated_total += int(res.get("updated", 0))
                            added_total += int(res.get("added", 0))
                            added_provider_total += int(res.get("added_provider_reported", res.get("added", 0)))
                            removed_total += int(res.get("removed", 0))
                            unresolved_total += int(res.get("unresolved", 0))
                            skipped_total += int(res.get("skipped", 0))
                            skipped_exact_total += int(res.get("skipped_exact", 0))
                            skipped_inferred_total += int(res.get("skipped_inferred", 0))
                            blocked_total += int(res.get("blocked", 0))
                            attempted_add_duplicate_keys_total += int(res.get("attempted_add_duplicate_keys", 0))
                            errors_total += int(res.get("errors", 0))

                        if review is not None and not preview and review.on_result is not None:
                            review.on_result(feature, src, dst, src_inst, dst_inst, mode, res)

                        if isinstance(res, Mapping) and coerce_bool(res.get("cancelled"), False):
                            emit("feature:cancelled", src=src, dst=dst, feature=feature)
                            cancelled = True
                            break

                        if errors_total == feature_errors_before and not (isinstance(res, Mapping) and res.get("ok") is False):
                            emit("feature:completed", pair_id=str(pair.get("id") or ""), src=src, dst=dst, feature=feature)

                        if review is not None:
                            if errors_total > feature_errors_before or res.get("ok") is False:
                                review.failed_features.add(feature)
                                if errors_total == feature_errors_before:
                                    errors_total += 1
                            else:
                                review.completed_features.add(feature)
                        if feature == "history" and errors_total == feature_errors_before and res.get("ok") is not False:
                            status_pairs.append(pair)

                    except SyncCancelled:
                        emit("feature:cancelled", src=src, dst=dst, feature=feature)
                        cancelled = True
                    except MemoryError:
                        emit("feature:error", src=src, dst=dst, feature=feature, error=SYNC_MEMORY_ERROR)
                        raise
                    except Exception as e:
                        if review is not None:
                            review.failed_features.add(feature)
                        emit("feature:error", src=src, dst=dst, feature=feature, error=str(e), detail=error_detail(e), **failure_attribution(e, src, dst, mode), traceback=traceback.format_exc())
                        errors_total += 1
                        continue
                finally:
                    ctx.config = prev_cfg
                    ctx.state_store = prev_store
                    drop_scope_snapshots(getattr(ctx, "snap_cache", None), scope)
                    if review is not None and feature == "history":
                        review.history_scopes.add(scope)
    if not cancelled:
        from ._status_mapping import report_skipped, run_status_mappings, skip_reason
        try:
            for pair in pairs:
                if pair not in status_pairs:
                    report_skipped(ctx, pair, skip_reason(pair) or "History did not complete successfully. Status mapping was not run.")
            status_result = run_status_mappings(ctx, status_pairs, cfg, health_map)
            updated_total += status_result["updated"]
            errors_total += status_result["errors"]
        except SyncCancelled:
            cancelled = True
    if not cancelled and cancel_requested():
        cancelled = True

    if preview:
        ctx.emit = metrics._orig_emit
        return {"ok": not errors_total and not cancelled, "errors": errors_total,
                "blocked": blocked_total, "cancelled": cancelled, "pairs": len(pairs), **guards.summary()}

    if not cancelled and not replaying():
        _refresh_accounts_after_run(ctx, pairs)

    if "watchlist" in features_ran:
        try:
            from ._tombstones import cascade_removals
            cascade_removals(ctx.state_store, emit_dbg, feature="watchlist", removed_keys=[])
        except Exception:
            pass

        try:
            if hasattr(ctx, "hidefile_clear"):
                ctx.hidefile_clear("watchlist")
        except Exception:
            pass

    try:
        ctx.stats.record_summary(added=added_total, removed=removed_total)
        ctx.emit_rate_warnings()
    except Exception:
        pass

    try:
        overview = ctx.stats.http_overview()
        if overview:
            emit("http:overview", overview=overview)
    except Exception:
        pass

    try:
        import time as _t

        now = int(_t.time())
        ctx.state_store.save_last(
            {
                "started_at": now,
                "finished_at": now,
                "result": {
                    "updated": updated_total,
                    "added": added_total,
                    "added_provider_reported": added_provider_total,
                    "removed": removed_total,
                    "skipped": skipped_total,
                    "skipped_exact": skipped_exact_total,
                    "skipped_inferred": skipped_inferred_total,
                    "attempted_add_duplicate_keys": attempted_add_duplicate_keys_total,
                    "unresolved": unresolved_total,
                    "blocked": blocked_total,
                    "errors": errors_total,
                    "guarded": len(guards.records),
                },
            }
        )

        try:
            wall = ctx.stats.overview() or {}
        except Exception:
            wall = {}
        wall["now"] = int(wall.get("now") or 0)
        wall["unresolved"] = int(unresolved_total)

        if getattr(ctx, "write_state_json", True):
            ctx.state_store.set_last_sync_epoch(now)

        emit("stats:overview", overview=wall)
        emit(
            "debug",
            msg="state.persisted",
            loaded_adapters=len((ctx.providers or {})),
            wall=(len(wall) if isinstance(wall, dict) else 0),
        )
    except Exception:
        pass

    try:
        totals = metrics.totals()
        emit("api:totals", totals=totals)
        persist_api_totals(ctx, totals)
    except Exception:
        pass

    try:
        _bb_prune_once(cfg)
    except Exception:
        pass

    # restore original emitter
    try:
        ctx.emit = metrics._orig_emit  # type: ignore[attr-defined]
    except Exception:
        pass

    emit(
        "run:done",
        updated=updated_total,
        added=added_total,
        added_provider_reported=added_provider_total,
        removed=removed_total,
        skipped=skipped_total,
        skipped_exact=skipped_exact_total,
        skipped_inferred=skipped_inferred_total,
        attempted_add_duplicate_keys=attempted_add_duplicate_keys_total,
        unresolved=unresolved_total,
        blocked=blocked_total,
        errors=errors_total,
        pairs=len(pairs),
        cancelled=cancelled,
        mode="v3",
        guarded=len(guards.records),
    )
    if cancelled:
        emit("run:cancelled", pairs=len(pairs), added=added_total, removed=removed_total, updated=updated_total)
    if _event_rec is not None:
        try:
            _event_rec.close()
        except Exception:
            pass
    return {
        "ok": True,
        "updated": updated_total,
        "added": added_total,
        "removed": removed_total,
        "skipped": skipped_total,
        "unresolved": unresolved_total,
        "blocked": blocked_total,
        "errors": errors_total,
        "pairs": len(pairs),
        "cancelled": cancelled,
        **guards.summary(),
    }
