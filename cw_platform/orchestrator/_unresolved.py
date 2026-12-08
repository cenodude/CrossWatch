# cw_platform/orchestrator/_unresolved.py
# unresolved item management for orchestrator.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from pathlib import Path
from collections.abc import Iterable, Mapping
from typing import Any
import json
import logging
import time

from cw_platform.config_base import state_dir as cw_state_dir
from ..history_events import history_epoch_from_item, history_event_key, is_history_event_key
from ..id_map import migrate_media_key, migrate_media_records
from ..matching_details import match_details
from ..reason_labels import reason_hint

__all__ = [
    "load_unresolved_keys",
    "load_unresolved_map",
    "load_unresolved_items",
    "load_unresolved_pending",
    "record_unresolved",
    "clear_unresolved",
    "clear_superseded_keys",
    "clear_matched_history_retries",
    "is_remove_retry_reason",
    "is_remove_retry",
]

STATE_DIR: Path | None = None


def _state_dir() -> Path:
    if STATE_DIR is None:
        return cw_state_dir()
    return STATE_DIR


_LOG = logging.getLogger("crosswatch.orchestrator.unresolved")
_GENERIC_FAILURE_HINTS = {
    "apply:add:failed",
    "two:apply:add:failed",
    "apply:add:no_confirmations_fallback",
}

from ._scope import scoped_file, scope_safe

try:
    from ..id_map import canonical_key as _ck, minimal as _minimal  # type: ignore[attr-defined]
except Exception:
    _ck = None  # type: ignore[assignment]
    _minimal = None  # type: ignore[assignment]


# Helpers
def _read_json(path: Path) -> dict[str, Any]:
    try:
        if not path.exists():
            return {}
        data = json.loads(path.read_text("utf-8"))
        return _migrate_media_keys(data) if isinstance(data, dict) else {}
    except Exception:
        return {}


def _migrate_media_keys(data: dict[str, Any]) -> dict[str, Any]:
    if isinstance(data.get("keys"), list) or isinstance(data.get("items"), Mapping):
        items = data.get("items")
        items = items if isinstance(items, Mapping) else {}
        aliases = {str(key): migrate_media_key(str(key), item)
                   for key, item in items.items() if isinstance(item, Mapping)}
        out = dict(data)
        if isinstance(data.get("keys"), list):
            out["keys"] = list(dict.fromkeys(aliases.get(str(key), str(key)) for key in data["keys"]))
        for bucket in ("items", "hints"):
            rows = data.get(bucket)
            if not isinstance(rows, Mapping):
                continue
            migrated: dict[str, Any] = {}
            for key, value in rows.items():
                current = aliases.get(str(key), str(key))
                if current not in migrated or current == str(key):
                    migrated[current] = value
            out[bucket] = migrated
        return out
    return migrate_media_records(data, "item", "hint")


def _atomic_write(path: Path, data: Mapping[str, Any]) -> tuple[bool, str | None]:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(
            json.dumps(data, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        tmp.replace(path)
        return True, None
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        _LOG.error("unresolved_state_write_failed path=%s error=%s", path, error)
        return False, error


def _blocking_path(dst: str, feature: str, instance: str | None = None) -> Path:
    dst_lower = str(dst).strip().lower()
    feat_lower = str(feature).strip().lower()
    return scoped_file(_state_dir(), f"{dst_lower}_{feat_lower}.unresolved.json", instance=instance)


def _pending_path(dst: str, feature: str, instance: str | None = None) -> Path:
    dst_lower = str(dst).strip().lower()
    feat_lower = str(feature).strip().lower()
    return scoped_file(_state_dir(), f"{dst_lower}_{feat_lower}.unresolved.pending.json", instance=instance)


# Blocking
def load_unresolved_keys(
    dst: str,
    feature: str | None = None,
    *,
    cross_features: bool = True,
    instance: str | None = None,
) -> set[str]:
    keys: set[str] = set()
    if not dst:
        return keys

    dst_lower = str(dst).strip().lower()
    scope = scope_safe(instance=instance)

    if feature and not cross_features:
        p = _blocking_path(dst_lower, feature, instance=instance)
        if p.exists():
            keys |= set(_read_json(p).keys())
        return keys

    if not _state_dir().exists():
        return keys

    prefix = f"{dst_lower}_"
    suffix = ".unresolved.json"
    pending_suffix = ".unresolved.pending.json"
    scoped1 = f".unresolved.{scope}.json"
    scoped2 = f".{scope}.unresolved.json"
    scopedp1 = f".unresolved.pending.{scope}.json"
    scopedp2 = f".{scope}.unresolved.pending.json"
    for p in _state_dir().iterdir():
        if p.is_file():
            name = p.name
            if not name.startswith(prefix):
                continue
            is_blocking = (name.endswith(scoped1) or name.endswith(scoped2) or (instance is None and name.endswith(suffix)))
            is_pending = (name.endswith(scopedp1) or name.endswith(scopedp2) or (instance is None and name.endswith(pending_suffix)))
            if not (is_blocking or is_pending):
                continue

            # Migrate legacy (unscoped) files to scoped when needed.
            rp = p
            if (name.endswith(suffix) or (instance is None and name.endswith(pending_suffix))) and not (
                name.endswith(scoped1) or name.endswith(scoped2) or name.endswith(scopedp1) or name.endswith(scopedp2)
            ):
                rp = scoped_file(_state_dir(), name, instance=instance)

            data = _read_json(rp)

            if is_pending and isinstance(data, dict):
                lst = data.get("keys")
                if isinstance(lst, list):
                    keys |= {str(x) for x in lst if x}
                else:
                    im = data.get("items")
                    if isinstance(im, dict):
                        keys |= {str(k) for k in im.keys()}
            else:
                keys |= {str(k) for k in (data or {}).keys()}
    return keys


def load_unresolved_map(
    dst: str,
    feature: str | None = None,
    *,
    cross_features: bool = True,
    instance: str | None = None,
) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    if not dst:
        return out

    dst_lower = str(dst).strip().lower()
    scope = scope_safe(instance=instance)

    if feature and not cross_features:
        blocking = _read_json(_blocking_path(dst_lower, feature, instance=instance))
        for k, v in blocking.items():
            out[str(k)] = v if isinstance(v, dict) else {}

        pending = _read_json(_pending_path(dst_lower, feature, instance=instance))
        raw_hints = pending.get("hints") if isinstance(pending, dict) else None
        hints = raw_hints if isinstance(raw_hints, dict) else {}
        raw_keys = pending.get("keys") if isinstance(pending, dict) else None
        keys = raw_keys if isinstance(raw_keys, list) else []
        for k in keys:
            if not k:
                continue
            v = hints.get(k) or {}
            out[str(k)] = v if isinstance(v, dict) else {}
        return out

    if not _state_dir().exists():
        return out

    prefix = f"{dst_lower}_"
    suffix = ".unresolved.json"
    pending_suffix = ".unresolved.pending.json"
    scoped1 = f".unresolved.{scope}.json"
    scoped2 = f".{scope}.unresolved.json"
    scopedp1 = f".unresolved.pending.{scope}.json"
    scopedp2 = f".{scope}.unresolved.pending.json"
    for p in _state_dir().iterdir():
        if p.is_file():
            name = p.name
            if not name.startswith(prefix):
                continue
            is_blocking = (name.endswith(scoped1) or name.endswith(scoped2) or (instance is None and name.endswith(suffix)))
            is_pending = (name.endswith(scopedp1) or name.endswith(scopedp2) or (instance is None and name.endswith(pending_suffix)))
            if not (is_blocking or is_pending):
                continue

            rp = p
            if (name.endswith(suffix) or (instance is None and name.endswith(pending_suffix))) and not (
                name.endswith(scoped1) or name.endswith(scoped2) or name.endswith(scopedp1) or name.endswith(scopedp2)
            ):
                rp = scoped_file(_state_dir(), name, instance=instance)

            data = _read_json(rp)
            if is_pending and isinstance(data, dict):
                raw_hints = data.get("hints")
                hints = raw_hints if isinstance(raw_hints, dict) else {}
                raw_keys = data.get("keys")
                keys = raw_keys if isinstance(raw_keys, list) else []
                for k in keys:
                    if not k:
                        continue
                    v = (hints or {}).get(k) or {}
                    out[str(k)] = v if isinstance(v, dict) else {}
            else:
                for k, v in (data or {}).items():
                    out[str(k)] = v if isinstance(v, dict) else {}
    return out


def _hint_ts(hint: Any) -> float:
    try:
        return float(hint.get("ts") or 0) if isinstance(hint, Mapping) else 0.0
    except (TypeError, ValueError):
        return 0.0


def load_unresolved_items(dst: str | None = None, *, since: float | None = None) -> list[dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    if not _state_dir().exists():
        return []
    dst_lower = str(dst or "").strip().lower()
    for p in sorted(_state_dir().iterdir()):
        if not p.is_file():
            continue
        name = p.name
        if ".unresolved" not in name or not name.endswith(".json"):
            continue
        if dst_lower and not name.startswith(f"{dst_lower}_"):
            continue

        data = _read_json(p)
        if not isinstance(data, dict):
            continue
        raw_items = data.get("items")
        items: dict[str, Any] = raw_items if isinstance(raw_items, dict) else {}
        raw_hints = data.get("hints")
        hints: dict[str, Any] = raw_hints if isinstance(raw_hints, dict) else {}
        keys = data.get("keys")
        key_iter = keys if isinstance(keys, list) else list(items.keys())

        feature = ""
        try:
            base = name.split(".unresolved", 1)[0]
            if "_" in base:
                feature = base.split("_", 1)[1]
        except Exception:
            feature = ""

        for raw_ck in key_iter:
            ck = str(raw_ck or "").strip()
            if not ck or ck in out:
                continue
            hint = hints.get(ck) if isinstance(hints, dict) else None
            if since is not None and _hint_ts(hint) < since:
                continue
            reason = str(hint.get("reason") or "").strip() if isinstance(hint, Mapping) else ""
            rec: dict[str, Any] = {"key": ck, "reason": reason, "feature": feature}
            provider_hint = reason_hint(hint.get("hint"), reason) if isinstance(hint, Mapping) else ""
            if provider_hint:
                rec["hint"] = provider_hint
            item = items.get(ck) if isinstance(items, dict) else None
            if isinstance(item, Mapping):
                rec["item"] = dict(item)
            out[ck] = rec
    return list(out.values())


def load_unresolved_pending(dst: str, feature: str, instance: str | None = None) -> list[dict[str, Any]]:
    if not dst or not feature:
        return []
    data = _read_json(_pending_path(dst, feature, instance=instance))
    if not isinstance(data, dict):
        return []
    raw_items = data.get("items")
    items: dict[str, Any] = raw_items if isinstance(raw_items, dict) else {}
    raw_hints = data.get("hints")
    hints: dict[str, Any] = raw_hints if isinstance(raw_hints, dict) else {}
    keys = data.get("keys")
    key_iter = keys if isinstance(keys, list) else list(items.keys())

    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw_ck in key_iter:
        ck = str(raw_ck or "").strip()
        if not ck or ck in seen:
            continue
        seen.add(ck)
        hint = hints.get(ck)
        reason = str(hint.get("reason") or "").strip() if isinstance(hint, Mapping) else ""
        rec: dict[str, Any] = {"key": ck, "reason": reason, "feature": str(feature).strip().lower()}
        provider_hint = reason_hint(hint.get("hint"), reason) if isinstance(hint, Mapping) else ""
        if provider_hint:
            rec["hint"] = provider_hint
        item = items.get(ck)
        if isinstance(item, Mapping):
            rec["item"] = dict(item)
        out.append(rec)
    return out


# Write helpers
def _to_ck_and_min(
    item: str | Mapping[str, Any],
) -> tuple[str, dict[str, Any] | None]:
    if isinstance(item, str):
        return item, None
    if not isinstance(item, Mapping):
        return "", None

    d: dict[str, Any] = dict(item)
    ck = ""

    if _ck:
        try:
            ck = _ck(d) or ""
        except Exception:
            ck = ""

    if not ck:
        ids = d.get("ids") or {}
        for k in ("tmdb", "imdb", "tvdb", "trakt", "ani", "mal", "anilist", "kitsu", "anidb"):
            v = ids.get(k)
            if v:
                ck = f"{k}:{str(v).lower()}"
                break
        if not ck:
            ck = str(d.get("id") or d.get("title") or "").strip().lower()

    min_item: dict[str, Any] | None
    if _minimal:
        try:
            min_item = _minimal(d)  # type: ignore[assignment]
        except Exception:
            min_item = d
    else:
        min_item = d

    return ck, min_item


def record_unresolved(
    dst: str,
    feature: str,
    items: Iterable[str | Mapping[str, Any]],
    *,
    hint: str = "provider_down",
    instance: str | None = None,
) -> dict[str, Any]:
    path = _pending_path(dst, feature, instance=instance)
    now = int(time.time())

    data: dict[str, Any] = {"keys": [], "items": {}, "hints": {}}
    cur = _read_json(path)
    if cur:
        try:
            data["keys"] = list(set(cur.get("keys") or []))
            data["items"] = dict(cur.get("items") or {})
            data["hints"] = dict(cur.get("hints") or {})
        except Exception:
            pass

    existing: set[str] = set(data["keys"])
    added = 0

    for it in (items or []):
        item_hint = None
        if isinstance(it, Mapping):
            raw_hint = it.get("_cw_unresolved_hint") or it.get("hint") or it.get("reason")
            item_hint = str(raw_hint).strip() if raw_hint is not None else None
        ck, min_item = _to_ck_and_min(it)
        if not ck:
            continue
        if ck not in existing:
            data["keys"].append(ck)
            existing.add(ck)
            added += 1
        if min_item is not None:
            data["items"][ck] = min_item

        effective_hint = item_hint or hint
        if effective_hint:
            hints = data.setdefault("hints", {})
            existing_hint = hints.get(ck) if isinstance(hints, dict) else None
            existing_reason = ""
            if isinstance(existing_hint, Mapping):
                existing_reason = str(existing_hint.get("reason") or "").strip()
            new_reason = str(effective_hint).strip()
            if (
                existing_reason
                and existing_reason not in _GENERIC_FAILURE_HINTS
                and new_reason in _GENERIC_FAILURE_HINTS
            ):
                continue
            hints[ck] = {"reason": new_reason, "ts": now}
            provider_hint = reason_hint(it.get("_cw_provider_hint"), new_reason) if isinstance(it, Mapping) else ""
            if provider_hint:
                hints[ck]["hint"] = provider_hint
            details = match_details(it.get("_cw_match_details")) if isinstance(it, Mapping) else {}
            if details:
                hints[ck]["match_details"] = details

    ok, error = _atomic_write(path, data)
    return {"ok": ok, "count": added if ok else 0, "path": str(path), **({"error": error} if error else {})}


def is_remove_retry_reason(reason: Any) -> bool:
    r = str(reason or "").strip().lower()
    return r.startswith("apply:remove") or r.startswith("two:apply:remove") or r.startswith("provider_down:remove")


def is_remove_retry(record: Mapping[str, Any] | None) -> bool:
    if not isinstance(record, Mapping):
        return False
    if str(record.get("action") or "").strip().lower() == "remove":
        return True
    reasons = [record.get(field) for field in ("reason", "hint", "error")]
    if isinstance(record.get("reasons"), list):
        reasons.extend(record["reasons"])
    for reason in reasons:
        if is_remove_retry_reason(reason):
            return True
        # Providers also emit codes such as simkl_remove_not_confirmed and
        # trakt_history_remove_unconfirmed instead of orchestrator prefixes.
        if "remove" in str(reason or "").strip().lower().replace(":", "_").split("_"):
            return True
    return False


def clear_matched_history_retries(dst: str, matched_keys: Iterable[str], instance: str | None = None) -> dict[str, str]:
    """Clear add failures already confirmed by a pair's history comparison.

    A present watch does not confirm a pending deletion. Keep those failures,
    and never broaden an event key into a title-wide retry cleanup.
    Return retry keys mapped to confirmed event keys so callers can retain
    the correct item metadata when recording resolutions.
    """
    records = load_unresolved_map(dst, "history", cross_features=False, instance=instance)
    # Pending hints can shadow a provider's blocking row in the merged map.
    blocking = _read_json(_blocking_path(dst, "history", instance=instance))
    matched = set(matched_keys)
    pending_items = {row["key"]: row.get("item") for row in load_unresolved_pending(dst, "history", instance=instance)}
    resolved: dict[str, str] = {}
    for key, record in records.items():
        if not isinstance(record, Mapping):
            continue
        if is_remove_retry(record) or is_remove_retry(blocking.get(key)):
            continue
        event_key = str(key)
        if not is_history_event_key(event_key):
            # Base-keyed retries retain the watch timestamp in the payload.
            # Resolve only that specific viewing.
            item = record.get("item") or pending_items.get(key)
            if not isinstance(item, Mapping) or history_epoch_from_item(item) is None:
                continue
            event_key = history_event_key(item, key)
        if event_key not in matched:
            continue
        resolved[str(key)] = event_key
    if resolved:
        clear_unresolved(dst, "history", resolved, instance=instance)
    return resolved


def clear_unresolved(
    dst: str,
    feature: str,
    keys: Iterable[str],
    instance: str | None = None,
) -> dict[str, Any]:
    key_set = {str(k) for k in (keys or []) if k}
    if not dst or not key_set:
        return {"ok": True, "count": 0}

    removed = 0

    pend = _pending_path(dst, feature, instance=instance)
    pdata = _read_json(pend)
    if pdata:
        pchanged = False
        klist = pdata.get("keys")
        if isinstance(klist, list):
            kept = [k for k in klist if str(k) not in key_set]
            if len(kept) != len(klist):
                removed += len(klist) - len(kept)
                pdata["keys"] = kept
                pchanged = True
        for bucket in ("items", "hints"):
            sub = pdata.get(bucket)
            if isinstance(sub, dict):
                for k in [k for k in sub.keys() if str(k) in key_set]:
                    sub.pop(k, None)
                    pchanged = True
        if pchanged:
            _atomic_write(pend, pdata)

    blk = _blocking_path(dst, feature, instance=instance)
    bdata = _read_json(blk)
    if bdata:
        bchanged = False
        for k in [k for k in bdata.keys() if str(k) in key_set]:
            bdata.pop(k, None)
            removed += 1
            bchanged = True
        if bchanged:
            _atomic_write(blk, bdata)

    return {"ok": True, "count": removed}


def _alias_keys(item: Mapping[str, Any]) -> set[str]:
    if _ck is None:
        return set()
    show_scoped = str(item.get("type") or "").strip().lower() in ("episode", "season") and bool(item.get("show_ids"))
    field = "show_ids" if show_scoped else "ids"
    ids = item.get(field)
    base = {key: item[key] for key in ("type", "season", "episode", "season_number", "episode_number", "part") if key in item}
    aliases = {_ck({**base, field: {key: value}}) for key, value in ids.items()} if isinstance(ids, Mapping) else set()
    return aliases - {_ck(item), "unknown:"}


def clear_superseded_keys(
    dst: str,
    feature: str,
    items: Iterable[Mapping[str, Any]],
    instance: str | None = None,
) -> dict[str, Any]:
    records = load_unresolved_map(dst, feature, cross_features=False, instance=instance)
    if not records:
        return {"ok": True, "count": 0}
    blocking = _read_json(_blocking_path(dst, feature, instance=instance))
    aliases = {alias for item in items or [] for alias in _alias_keys(item)}
    stale = [key for key in aliases if key in records and not (is_remove_retry(records[key]) or is_remove_retry(blocking.get(key)))]
    return clear_unresolved(dst, feature, stale, instance=instance)


def clear_library_skipped(
    dst: str,
    feature: str,
    items: Iterable[Mapping[str, Any]],
    instance: str | None = None,
) -> dict[str, Any]:
    records = load_unresolved_map(dst, feature, cross_features=False, instance=instance)
    if not records:
        return {"ok": True, "count": 0}
    blocking = _read_json(_blocking_path(dst, feature, instance=instance))
    keys: set[str] = set()
    for item in items or []:
        ck, _min = _to_ck_and_min(item)
        keys.update(k for k in ({ck} | _alias_keys(item)) if k)
    stale = [key for key in keys if key in records and not (is_remove_retry(records[key]) or is_remove_retry(blocking.get(key)))]
    return clear_unresolved(dst, feature, stale, instance=instance)


def clear_unresolved_all_scopes(dst: str, feature: str, keys: Iterable[str]) -> dict[str, Any]:
    key_set = {str(k) for k in (keys or []) if k}
    if not dst or not feature or not key_set or not _state_dir().exists():
        return {"ok": True, "count": 0}
    prefix = f"{str(dst).strip().lower()}_{str(feature).strip().lower()}."
    removed = 0
    for path in _state_dir().iterdir():
        name = path.name
        if not (path.is_file() and name.startswith(prefix) and ".unresolved" in name and name.endswith(".json")):
            continue
        data = _read_json(path)
        if not data:
            continue
        changed = False
        if isinstance(data.get("keys"), list):
            kept = [k for k in data["keys"] if str(k) not in key_set]
            if len(kept) != len(data["keys"]):
                removed += len(data["keys"]) - len(kept)
                data["keys"] = kept
                changed = True
            for bucket in ("items", "hints"):
                sub = data.get(bucket)
                if isinstance(sub, dict):
                    for k in [k for k in sub if str(k) in key_set]:
                        sub.pop(k, None)
                        changed = True
        else:
            for k in [k for k in data if str(k) in key_set]:
                data.pop(k, None)
                removed += 1
                changed = True
        if changed:
            _atomic_write(path, data)
    return {"ok": True, "count": removed}
