# cw_platform/orchestration/_pairs_utils.py
# Utility functions for data pair synchronization.
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations
from collections.abc import Mapping, Callable
from typing import Any
import copy
import importlib
import threading
from collections.abc import Mapping as _Mapping
from ..id_map import canonical_key as _ck, keys_for_item, migrate_media_key, _norm_type, ID_KEYS
from ..history_events import has_history_watch, history_event_key, is_history_event_key
from ._history_redates import REDATE_FIELD
from ._planner import _rating_step
from ..provider_instances import _config_key_for, normalize_instance_id


def pair_endpoint_config(cfg: Mapping[str, Any], provider: str, instance: str) -> dict[str, Any]:
    blocks = cfg.get("_cw_pair_instance_blocks") or {}
    block = (blocks.get(provider) or {}).get(normalize_instance_id(instance))
    if block is None:
        return {**cfg, "_cw_endpoint_instance": instance}
    return {**cfg, _config_key_for(cfg, provider): block, "_cw_provider_instance": normalize_instance_id(instance), "_cw_endpoint_instance": instance}

_POSITION_FIELDS = ("progress_ms", "progress_percent")
LIBRARY_SCOPED_FEATURES = frozenset({"history", "ratings", "progress", "collection"})

LIBRARY_PROVIDER_KEYS = {
    "PLEX": "plex",
    "JELLYFIN": "jellyfin",
    "EMBY": "emby",
    "KODI": "kodi",
    "SILO": "silo",
    "TOFA": "tofa",
}

LIBRARIES_APPLIED_BY_ADAPTER = frozenset({"SILO", "TOFA"})


def pair_feature_libraries(fcfg: Any, provider: str, instance: str | None = None) -> list[str]:
    lib_cfg = (fcfg or {}).get("libraries") if isinstance(fcfg, Mapping) else None
    if not isinstance(lib_cfg, Mapping):
        return []
    name = str(provider or "").strip()
    endpoint_key = f"{name.upper()}#{normalize_instance_id(instance)}"
    if instance is not None and endpoint_key in lib_cfg:
        per = lib_cfg[endpoint_key]
    else:
        per = lib_cfg.get(name.upper(), lib_cfg.get(name.lower()))
    if not isinstance(per, (list, tuple)):
        return []
    return [str(x).strip() for x in per if str(x).strip()]


def config_with_pair_libraries(
    cfg: Mapping[str, Any],
    fcfg: Any,
    feature: str,
    providers: Any,
) -> dict[str, Any]:
    base = dict(cfg or {})
    if str(feature or "").strip().lower() not in LIBRARY_SCOPED_FEATURES:
        return base

    out: dict[str, Any] | None = None
    for provider in providers or ():
        key = LIBRARY_PROVIDER_KEYS.get(str(provider or "").strip().upper())
        if not key:
            continue
        libs = pair_feature_libraries(fcfg, provider, cfg.get("_cw_provider_instance"))
        if not libs:
            continue
        if out is None:
            out = dict(base)
        block = dict(out.get(key) or {})
        feat = dict(block.get(feature) or {})
        feat["libraries"] = list(libs)
        block[feature] = feat
        out[key] = block

    return out if out is not None else base


def library_id_of(item: Any) -> str | None:
    if not isinstance(item, Mapping):
        return None
    for field in ("library_id", "libraryId", "library", "section_id", "sectionId"):
        value = str(item.get(field) or "").strip()
        if value:
            return value
    return None


def library_ids_by_key(index: Mapping[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for key, item in index.items():
        lib_id = library_id_of(item)
        if not lib_id:
            continue
        base = str(key).split("@", 1)[0]
        out[base] = lib_id
        if "|title:" in base:
            out.setdefault(_ck(item), lib_id)
    return out


def server_library_ids(provider: str, cfg: Mapping[str, Any]) -> set[str]:
    key = LIBRARY_PROVIDER_KEYS.get(str(provider or "").upper())
    if not key:
        return set()
    try:
        module = importlib.import_module(f"providers.sync.{key}._utils")
        instance = None if cfg.get("_cw_provider_instance") else cfg.get("_cw_endpoint_instance")
        own = {**cfg, key: copy.deepcopy(dict(cfg.get(key) or {}))}
        options = {"persist": False} if key == "plex" else {}
        return {str(row.get("key") or "") for row in module.fetch_libraries_from_cfg(own, instance, **options) or []} - {""}
    except Exception:
        return set()


def missing_libraries(libraries: set[str], selected: Mapping[str, Any], provider: str, cfg: Mapping[str, Any]) -> set[str]:
    silent = libraries - {library_id_of(item) for item in selected.values()}
    return silent - server_library_ids(provider, cfg) if silent else set()


def library_baseline(
    previous: dict[str, Any],
    snapshot: Mapping[str, Any],
    selected: Mapping[str, Any],
    *,
    provider: str,
    cfg: Mapping[str, Any],
    feature: str,
    emit: Callable[..., Any],
) -> dict[str, Any]:
    unknown = {str(key).split("@", 1)[0] for key, item in snapshot.items()
               if key not in selected and (feature != "history" or has_history_watch(item))}
    rows = {key: item for key, item in previous.items() if str(key).split("@", 1)[0] not in unknown} if unknown else previous
    missing = missing_libraries({lib_id for item in rows.values() if (lib_id := library_id_of(item))}, selected, provider, cfg)
    if not missing:
        return rows
    kept = {key: item for key, item in rows.items() if library_id_of(item) not in missing}
    emit("debug", msg="library.missing", provider=provider, feature=feature, libraries=len(missing), kept=len(rows) - len(kept))
    return kept


def ratings_step_for(ops) -> float:
    try:
        caps = ops.capabilities() or {}
        per = caps.get("ratings") if isinstance(caps, Mapping) else None
        if isinstance(per, Mapping):
            return _rating_step(per.get("step"))
    except Exception:
        pass
    return 1.0


def ratings_zero_for(ops) -> bool:
    try:
        return (ops.capabilities().get("ratings") or {}).get("zero_is_rating") is True
    except Exception:
        return False


_DECLARED_TYPE_ALIASES = {
    "movies": "movie", "movie": "movie", "shows": "show", "show": "show", "series": "show", "tv": "show", "anime": "show",
    "seasons": "season", "season": "season", "episodes": "episode", "episode": "episode",
}


def declared_types_for(ops, feature: str) -> set[str] | None:
    try:
        per = (ops.capabilities() or {}).get(feature)
    except Exception:
        return None
    raw = per.get("types") if isinstance(per, Mapping) else None
    if isinstance(raw, Mapping):
        names = [name for name, enabled in raw.items() if enabled]
    elif isinstance(raw, (list, tuple, set)):
        names = list(raw)
    else:
        return None
    return {_DECLARED_TYPE_ALIASES.get(str(name).strip().lower(), str(name).strip().lower()) for name in names}


def collection_media_updates_for(ops) -> bool:
    try:
        return (ops.capabilities().get("collection") or {}).get("media_updates") is True
    except Exception:
        return False


def collection_copies_for(ops) -> bool:
    try:
        return (ops.capabilities().get("collection") or {}).get("copies") is True
    except Exception:
        return False


def collection_copy_details_for(ops, fcfg: Mapping[str, Any] | None) -> bool:
    try:
        mode = (ops.capabilities().get("collection") or {}).get("copy_details")
    except Exception:
        return False
    return mode is True or (mode == "option" and bool((fcfg or {}).get("copy_details")))


def supports_feature(ops, feature: str) -> bool:
    try:
        feats = (ops.capabilities() or {}).get("features", {})
        val = feats.get(feature)
        return True if val is None else bool(val)
    except Exception:
        return True

def resolve_flags(fcfg: Any, sync_cfg: Mapping[str, Any] | None) -> dict[str, bool]:
    fcfg = fcfg if isinstance(fcfg, dict) else {}
    cfg = sync_cfg or {}
    allow_adds = fcfg.get("add")
    if allow_adds is None:
        allow_adds = bool(cfg.get("enable_add", True))
    allow_removals = fcfg.get("remove")
    if allow_removals is None:
        allow_removals = bool(cfg.get("enable_remove", False))
    return {"allow_adds": bool(allow_adds), "allow_removals": bool(allow_removals)}

def apply_verify_supported(ops) -> bool:
    try:
        caps = ops.capabilities() or {}
        return bool(caps.get("verify_after_write", False))
    except Exception:
        return False

def apply_verify_after_write_supported(ops) -> bool:
    return apply_verify_supported(ops)

def health_status(h: Mapping[str, Any] | None) -> str:
    try:
        return str((h or {}).get("status") or "").lower()
    except Exception:
        return ""

def health_feature_ok(h: Mapping[str, Any] | None, feature: str) -> bool:
    try:
        feats = (h or {}).get("features") or {}
        val = feats.get(feature)
        return True if val is None else bool(val)
    except Exception:
        return True

def rate_remaining(h: Mapping[str, Any] | None) -> int | None:
    try:
        api = (h or {}).get("api") or {}
        if not isinstance(api, Mapping):
            return None
        rate = api.get("rate_limit") or {}
        if not isinstance(rate, Mapping):
            return None
        val = rate.get("remaining")
        if val is None:
            return None
        return int(val)
    except Exception:
        return None

_CTX_MISSING = object()
_CTX_TARGETS: dict[int, tuple[Any, Any]] = {}
_CTX_TARGETS_LOCK = threading.Lock()


def _set_ctx(target: Any, ctx: Any) -> None:
    with _CTX_TARGETS_LOCK:
        if id(target) not in _CTX_TARGETS:
            _CTX_TARGETS[id(target)] = (target, getattr(target, "ctx", _CTX_MISSING))
    setattr(target, "ctx", ctx)


def inject_ctx_into_provider(ops, ctx) -> None:
    try:
        try:
            _set_ctx(ops, ctx)
        except Exception:
            pass

        modname = getattr(ops, "__module__", None) or ops.__class__.__module__
        if not modname:
            return

        try:
            mod = importlib.import_module(modname)
            _set_ctx(mod, ctx)
        except Exception:
            pass

        try:
            base = modname.rsplit(".", 1)[0]
            common_guess = modname
            if "_mod_" in modname:
                common_guess = modname.rsplit("_mod_", 1)[0] + "_mod_common"

            candidates = {f"{base}._mod_common", common_guess}
            for cname in candidates:
                if not cname or cname == modname:
                    continue
                try:
                    cmod = importlib.import_module(cname)
                    _set_ctx(cmod, ctx)
                except Exception:
                    continue
        except Exception:
            pass
    except Exception:
        pass


def release_ctx_from_providers(ctx) -> None:
    with _CTX_TARGETS_LOCK:
        for key, (target, original) in list(_CTX_TARGETS.items()):
            try:
                if getattr(target, "ctx", None) is not ctx:
                    continue
                if original is _CTX_MISSING:
                    delattr(target, "ctx")
                else:
                    setattr(target, "ctx", original)
                _CTX_TARGETS.pop(key, None)
            except Exception:
                continue

def pair_key(a: str, b: str, *, mode: str = "two-way", src: str | None = None, dst: str | None = None) -> str:
    try:
        mode = (mode or "two-way").lower()
    except Exception:
        mode = "two-way"

    if mode == "one-way" and src and dst:
        return f"{str(src).upper()}-{str(dst).upper()}"

    A, B = str(a).upper(), str(b).upper()
    return "-".join(sorted([A, B]))

def manual_policy(state: _Mapping[str, Any] | None, provider: str, feature: str, instance: str = "default") -> tuple[dict[str, Any], set[str]]:
    st = state or {}
    provs = st.get("providers") or {}
    p = provs.get(str(provider).upper()) or provs.get(str(provider).lower()) or {}
    if instance != "default":
        p = (p.get("instances") or {}).get(instance) or {}
    feat_key = str(feature).lower()

    f: Any = {}
    manual = p.get("manual")
    if isinstance(manual, _Mapping):
        f = manual.get(feat_key) or manual.get(str(feature)) or {}
    if not isinstance(f, _Mapping) or not f:
        direct = p.get(feat_key) or p.get(str(feature)) or {}
        if isinstance(direct, _Mapping):
            f = direct

    blocks_raw = f.get("blocks") or []
    adds_raw = ((f.get("adds") or {}).get("items")) or {}

    blocks: set[str] = set()
    if isinstance(blocks_raw, (list, tuple, set)):
        for x in blocks_raw:
            s = str(x).strip()
            if s:
                blocks.add(s.lower())
    elif isinstance(blocks_raw, dict):
        for k in blocks_raw.keys():
            s = str(k).strip()
            if s:
                blocks.add(s.lower())

    adds: dict[str, Any] = {}
    if isinstance(adds_raw, dict):
        for k, v in adds_raw.items():
            kk = str(k).strip()
            if not kk:
                continue
            current = migrate_media_key(kk, v) if isinstance(v, _Mapping) else kk
            if current not in adds or current == kk:
                adds[current] = v

    return adds, blocks


def _manual_block(state: _Mapping[str, Any] | None, provider: str, feature: str, instance: str) -> _Mapping[str, Any]:
    provs = (state or {}).get("providers") or {}
    node = provs.get(str(provider).upper()) or provs.get(str(provider).lower()) or {}
    if instance != "default":
        node = (node.get("instances") or {}).get(instance) or {}
    feat_key = str(feature).lower()
    manual = node.get("manual")
    block = manual.get(feat_key) if isinstance(manual, _Mapping) else None
    if not isinstance(block, _Mapping) or not block:
        block = node.get(feat_key)
    return block if isinstance(block, _Mapping) else {}


def own_manual_blocks(state: _Mapping[str, Any] | None, provider: str, feature: str, instance: str = "default") -> set[str]:
    block = _manual_block(state, provider, feature, instance)
    records = block.get("mappings")
    items = (block.get("adds") or {}).get("items") or {}
    found = records.items() if isinstance(records, _Mapping) else ()
    owned = {str(record["original_key"]).lower() for key, record in found
             if key in items and isinstance(record, _Mapping) and record.get("original_key") and record["original_key"] != key}
    for key, item in items.items():
        event = str(item.get("_cw_event_key") or "").lower() if isinstance(item, _Mapping) else ""
        if event:
            own = str(key).lower()
            owned |= {event, event.rsplit("@", 1)[0]} - {own, own.rsplit("@", 1)[0]}
    owned -= {str(key).lower() for key, record in found if isinstance(record, _Mapping) and record.get("blocked")}
    return manual_policy(state, provider, feature, instance)[1] - owned


def manual_corrections(state: _Mapping[str, Any] | None, provider: str, feature: str, instance: str = "default") -> set[str]:
    block = _manual_block(state, provider, feature, instance)
    records = block.get("mappings")
    items = (block.get("adds") or {}).get("items") or {}
    out: set[str] = set()
    for key, record in (records.items() if isinstance(records, _Mapping) else ()):
        original = record.get("original_key") if isinstance(record, _Mapping) else None
        if original and str(original) != str(key):
            item = items.get(key)
            out.add(migrate_media_key(str(key), item) if isinstance(item, _Mapping) else str(key))
    return out


def carried_fields(prev: _Mapping[str, Any], cur: _Mapping[str, Any], feature: str) -> dict[str, Any]:
    out = dict(prev)
    if feature == "progress" and any(cur.get(name) is not None for name in _POSITION_FIELDS):
        for name in _POSITION_FIELDS:
            out.pop(name, None)
    return out


def merge_manual_adds(idx: dict[str, Any], adds: _Mapping[str, Any] | None) -> dict[str, Any]:
    if not adds:
        return dict(idx or {})
    out = dict(idx or {})
    for k, v in adds.items():
        kk = str(k).strip()
        if not kk:
            continue
        if isinstance(v, _Mapping):
            for alias in keys_for_item(v):
                existing = out.get(alias)
                if alias != kk and isinstance(existing, _Mapping) and existing.get("type") == v.get("type"):
                    out.pop(alias, None)
        out[kk] = v
    return out


def filter_manual_block(items: list[dict[str, Any]] | None, blocked: set[str] | None) -> list[dict[str, Any]]:
    if not items:
        return []
    if not blocked:
        return list(items)

    blk = set(blocked)

    def _hit(it: _Mapping[str, Any]) -> bool:
        try:
            if _ck(it).lower() in blk:
                return True
        except Exception:
            pass

        ids = it.get("ids") or {}
        kind = _norm_type(it.get("type"))
        tmdb_suffix = "show" if kind in ("show", "anime") else kind if kind in ("episode", "season") else ""
        if isinstance(ids, _Mapping):
            for k in ID_KEYS:
                v = ids.get(k)
                if v is None or str(v) == "":
                    continue
                token = f"{str(k).lower()}:{str(v).lower()}"
                if tmdb_suffix and k == "tmdb":
                    token = f"{token}#{tmdb_suffix}"
                if token in blk:
                    return True

        t = str(it.get("title") or "").strip().lower()
        y = it.get("year")
        if t and y is not None:
            tok = f"title:{t}|year:{str(y).strip()}"
            if tok in blk:
                return True

        return False

    return [it for it in items if not _hit(it)]


def viewing_blocks(blocked: set[str] | None, *adds: _Mapping[str, Any] | None) -> set[str]:
    viewings = {key for key in blocked or () if is_history_event_key(str(key).replace("@-", "@", 1))}
    if viewings:
        for extra in adds:
            for key, item in (extra or {}).items():
                if isinstance(item, _Mapping):
                    viewings.discard(history_event_key(item, key).lower())
    return viewings


def filter_viewing_blocks(items: list[dict[str, Any]] | None, viewings: set[str]) -> list[dict[str, Any]]:
    if not items or not viewings:
        return list(items or [])

    def _hit(it: _Mapping[str, Any]) -> bool:
        old = it.get(REDATE_FIELD)
        keys = (it.get("_cw_event_key"), old.get("_cw_event_key") if isinstance(old, _Mapping) else None)
        return any(str(key or "").lower() in viewings for key in keys)

    return [it for it in items if not _hit(it)]

_supports_feature = supports_feature
_resolve_flags = resolve_flags
_apply_verify_after_write_supported = apply_verify_after_write_supported
_health_status = health_status
_health_feature_ok = health_feature_ok
_rate_remaining = rate_remaining
_inject_ctx_into_provider = inject_ctx_into_provider
