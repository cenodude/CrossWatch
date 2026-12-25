# cw_platform/orchestration/_applier.py
# Applier logic for adding/removing items in destination services.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations
import re
from collections.abc import Sequence, Mapping
from typing import Any, Callable, cast
from ._scope import provider_call
from . import _unresolved as _unresolved_mod
from ._reviewed import reviewed_keys
from ..run_control import SyncCancelled, cancel_requested
from ..interactive_reads import replaying
from ..matching_details import match_details
from ..reason_labels import reason_hint, reason_message
record_unresolved = cast(Callable[..., dict[str, Any]], getattr(_unresolved_mod, "record_unresolved"))

_UNRESOLVED_EXAMPLE_CAP = 25
_SPOTLIGHT_FIELDS = ("type", "title", "name", "year", "season", "episode", "series_title", "show_title")
_ARCHIVE_SUCCESS_FIELDS = (*_SPOTLIGHT_FIELDS, "rating")

_PASSTHROUGH_KEY_LISTS = (
    "cloud_confirmed_keys",
    "deferred_keys",
    "presence_confirmed_keys",
    "accepted_keys",
    "live_confirmed_keys",
    "accepted_not_seen_live_keys",
    "date_confirmed_keys",
    "date_mismatch_keys",
    "removed_destination_keys",
)

_PASSTHROUGH_KEY_MAPS = ("confirmed_destinations", "cloud_outcomes", "failure_details", "skipped_reasons")

def _retry(fn: Callable[[], Any], *, attempts: int = 3, base_sleep: float = 0.5, on_retry: Callable[[int, Exception], None] | None = None) -> Any:
    from providers.sync._mod_common import single_write_active

    last = None
    for i in range(1 if single_write_active() else attempts):
        try: return fn()
        except (SyncCancelled, MemoryError):
            raise
        except Exception as e:
            last = e
            if on_retry is not None:
                try:
                    on_retry(i + 1, e)
                except Exception:
                    pass
            __import__("time").sleep(base_sleep * (2 ** i))
    raise last  # type: ignore


_MAX_FAILED_CHUNKS = 3
_PROVIDER_DOWN_STATUS = {401, 403, 429, 502, 503, 504}
_PROVIDER_DOWN_TEXT = re.compile(
    r"(?:\bhttp[ _]?|_http_|\bstatus[ _:=]*)(?:401|403|429|502|503|504)\b|^(?:401|403|429|502|503|504) (?:client|server) error",
    re.IGNORECASE,
)


def _provider_down(exc: BaseException | None) -> bool:
    try:
        import requests
        network = (ConnectionError, TimeoutError, requests.ConnectionError, requests.Timeout)
    except ImportError:
        network = (ConnectionError, TimeoutError)
    seen: set[int] = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, network):
            return True
        status = getattr(exc, "status_code", None) or getattr(getattr(exc, "response", None), "status_code", None)
        if status in _PROVIDER_DOWN_STATUS or _PROVIDER_DOWN_TEXT.search(str(exc)):
            return True
        exc = exc.__cause__ or exc.__context__
    return False


def _spotlight_fields(feature: str) -> tuple[str, ...]:
    return _ARCHIVE_SUCCESS_FIELDS if feature == "ratings" else _SPOTLIGHT_FIELDS


def _ui_spotlight_items(
    items: Sequence[Mapping[str, Any]],
    confirmed_keys: Sequence[str],
    *,
    limit: int = 25,
    fallback_count: int = 0,
    fields: Sequence[str] = _SPOTLIGHT_FIELDS,
) -> list[dict[str, Any]]:
    try:
        from ..id_map import canonical_key as _ckey  # type: ignore
    except Exception:
        _ckey = None  # type: ignore

    by_alias: dict[str, Mapping[str, Any]] = {}
    if _ckey:
        for item in items or []:
            aliases: list[str] = []
            try:
                key = str(_ckey(item) or "").strip()
            except Exception:
                key = ""
            if key:
                aliases.append(key)
            for ids_field in ("show_ids", "ids"):
                raw_ids = item.get(ids_field)
                ids = raw_ids if isinstance(raw_ids, Mapping) else {}
                for idk in ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mdblist", "slug"):
                    v = ids.get(idk)
                    if v not in (None, ""):
                        aliases.append(f"{str(idk).lower()}:{str(v).strip().lower()}")
            for alias in aliases:
                if alias and alias not in by_alias:
                    by_alias[alias] = item

    order = [str(k) for k in (confirmed_keys or []) if k]
    selected: list[Mapping[str, Any]] = []
    seen_ids: set[int] = set()

    for key in order:
        item = by_alias.get(key)
        if not isinstance(item, Mapping):
            continue
        ident = id(item)
        if ident in seen_ids:
            continue
        selected.append(item)
        seen_ids.add(ident)
        if len(selected) >= int(limit):
            break

    if not selected and int(fallback_count or 0) > 0:
        for item in list(items or [])[: max(0, int(fallback_count))]:
            ident = id(item)
            if ident in seen_ids:
                continue
            selected.append(item)
            seen_ids.add(ident)
            if len(selected) >= int(limit):
                break

    out: list[dict[str, Any]] = []
    for item in selected:
        slim: dict[str, Any] = {}
        try:
            if _ckey:
                key = str(_ckey(item) or "").strip()
                if key:
                    slim["key"] = key
        except Exception:
            pass
        for field in fields:
            val = item.get(field)
            if val not in (None, ""):
                slim[field] = val
        raw_ids = item.get("ids")
        if isinstance(raw_ids, Mapping) and raw_ids:
            slim["ids"] = dict(raw_ids)
        raw_show_ids = item.get("show_ids")
        if isinstance(raw_show_ids, Mapping) and raw_show_ids:
            slim["show_ids"] = dict(raw_show_ids)
        if slim:
            out.append(slim)
        if len(out) >= int(limit):
            break
    return out


def _emit_archive_successes(
    emit,
    *,
    dst_name: str,
    cfg: Any,
    feature: str,
    op: str,
    items: Sequence[Mapping[str, Any]],
    res: Mapping[str, Any],
    dry_run: bool,
) -> None:
    if dry_run:
        return
    keys: list[str] = []
    for raw in res.get("confirmed_keys") or []:
        key = str(raw or "").strip()
        if not key:
            continue
        keys.append(key)
        base = key.split("@", 1)[0]
        if base != key:
            keys.append(base)
    attempted = int(res.get("attempted", 0) or 0)
    clean = not any(int(res.get(k, 0) or 0) for k in ("unresolved", "errors", "skipped")) and not res.get("cancelled")
    fallback = attempted if clean and attempted == len(items) and int(res.get("confirmed", 0) or 0) == attempted else 0
    if not keys and not fallback:
        return
    try:
        from ..event_archive.titles import SUCCESS_CAP

        rows = _ui_spotlight_items(items, keys, limit=SUCCESS_CAP, fallback_count=fallback, fields=_ARCHIVE_SUCCESS_FIELDS)
        if rows:
            emit(
                "archive:item_successes",
                dst=dst_name,
                destination_instance=(cfg or {}).get("_cw_provider_instance"),
                feature=feature,
                op=op,
                items=rows,
                total=int(res.get("confirmed", 0) or 0),
            )
    except Exception:
        pass


def _dedupe_unresolved_rows(rows: Sequence[Any], *, feature: str) -> list[Mapping[str, Any]]:
    out: dict[str, Mapping[str, Any]] = {}
    priority: dict[str, int] = {}

    def _unwrap(row: Mapping[str, Any]) -> Mapping[str, Any]:
        item = row.get("item")
        return item if isinstance(item, Mapping) else row

    def _key(row: Mapping[str, Any]) -> str:
        explicit = str(row.get("key") or "").strip()
        if explicit:
            return explicit
        item = _unwrap(row)
        if str(feature or "").lower() == "history":
            try:
                from ..history_events import history_sync_key as _hkey  # type: ignore

                event_mode = item.get("_cw_rewatch_sync") is True
                key = str(_hkey(item, item.get("_cw_event_key") or row.get("_cw_event_key"), event_mode=event_mode) or "").strip()
                if key:
                    return key
            except Exception:
                pass
        try:
            from ..id_map import canonical_key as _ckey  # type: ignore

            key = str(_ckey(item) or "").strip()
            if key:
                return key
        except Exception:
            pass
        return repr(sorted((str(k), repr(v)) for k, v in item.items()))

    def _score(row: Mapping[str, Any]) -> int:
        item = _unwrap(row)
        typ = str(item.get("type") or "").strip().lower()
        reason = str(row.get("hint") or row.get("reason") or row.get("error") or "").strip().lower()
        if typ and typ in reason:
            return 3
        if typ == "episode" and "episodes" in reason:
            return 3
        if typ == "show" and "shows" in reason:
            return 3
        if reason:
            return 2
        return 1

    for raw in rows or []:
        if not isinstance(raw, Mapping):
            continue
        key = _key(raw)
        score = _score(raw)
        if key not in out or score >= priority.get(key, 0):
            out[key] = raw
            priority[key] = score
    return list(out.values())


def _normalize(
    res: dict[str, Any] | None,
    items: Sequence[Mapping[str, Any]],
    tag: str,
    *,
    dst: str,
    feature: str,
    emit,
    instance: str | None = None,
    persist: bool = True,
) -> dict[str, Any]:
    res = dict(res or {})
    attempted = len(items)
    ok = bool(res.get("ok", True))
    ckeys = [str(x) for x in (res.get("confirmed_keys") or []) if x]
    skeys = [str(x) for x in (res.get("skipped_keys") or []) if x]
    confirmed = res.get("confirmed")
    if confirmed is None:
        if ckeys:
            confirmed = len(ckeys)
        elif ok:
            confirmed = int(res.get("count") or res.get("added") or res.get("removed") or 0)
        else:
            confirmed = 0

    unresolved_list = res.get("unresolved") or []
    failure_details: dict[str, dict[str, Any]] = {}
    if isinstance(unresolved_list, list) and unresolved_list:
        unresolved_list = _dedupe_unresolved_rows(unresolved_list, feature=feature)
    unresolved_keys: list[str] = []

    try:
        from ..id_map import canonical_key as _ckey  # type: ignore
    except Exception:  # pragma: no cover
        _ckey = None  # type: ignore

    try:
        from ..history_events import history_event_key as _history_event_key  # type: ignore
    except Exception:  # pragma: no cover
        _history_event_key = None  # type: ignore

    def _accounting_keys(item: Mapping[str, Any]) -> list[str]:
        keys: list[str] = []

        def _add(value: Any) -> None:
            raw = str(value or "").strip()
            if raw and raw not in keys:
                keys.append(raw)

        if str(feature or "").lower() == "history":
            _add(item.get("_cw_event_key"))
            if _history_event_key:
                try:
                    _add(_history_event_key(item, item.get("_cw_event_key")))
                except Exception:
                    pass
        if _ckey:
            try:
                _add(_ckey(item) or "")
            except Exception:
                pass
        return keys

    if isinstance(unresolved_list, list) and unresolved_list:
        def _unwrap(x: Mapping[str, Any]) -> tuple[Mapping[str, Any], str | None]:
            inner = x.get("item")
            status = str(x.get("status") or "").strip()
            status_reason = status if reason_message(status, provider=dst, feature=feature) else None
            hint = x.get("reason") or x.get("hint") or status_reason or x.get("error")
            return inner if isinstance(inner, Mapping) else x, (str(hint).strip() or None) if hint is not None else None

        unresolved_details: list[dict[str, Any]] = []
        reason_counts: dict[str, int] = {}
        row_keys = {id(raw): [k for k in [str(raw.get("key") or ""), *_accounting_keys(_unwrap(raw)[0])] if k and k != "unknown:"]
                    for raw in unresolved_list if isinstance(raw, Mapping) and isinstance(_unwrap(raw)[0], Mapping)}
        known = reviewed_keys(feature, dst, instance, {k for keys in row_keys.values() for k in keys})
        reviewed_total = 0
        for raw in unresolved_list:
            if not isinstance(raw, Mapping):
                continue
            item_u, hint_u = _unwrap(raw)
            if not isinstance(item_u, Mapping):
                continue
            reviewed = bool(known) and any(k in known for k in row_keys.get(id(raw), []))
            reason_key = str(hint_u) if hint_u else "unknown"
            if reviewed:
                reviewed_total += 1
            else:
                reason_counts[reason_key] = reason_counts.get(reason_key, 0) + 1
            details = match_details(raw.get("match_details"))
            failure: dict[str, Any] = {"reason": str(hint_u or f"{tag}:provider_unresolved")}
            provider_hint = reason_hint(raw.get("hint"), hint_u)
            if provider_hint:
                failure["hint"] = provider_hint
            if details:
                failure["match_details"] = details
            for failure_key in [str(raw.get("key") or ""), *_accounting_keys(item_u)]:
                if failure_key and failure_key != "unknown:":
                    failure_details[failure_key] = failure
            if reviewed or len(unresolved_details) >= _UNRESOLVED_EXAMPLE_CAP:
                continue
            detail: dict[str, Any] = {}
            for field in ("type", "title", "name", "year", "season", "episode", "series_title", "show_title", "ids", "show_ids"):
                val = item_u.get(field)
                if val not in (None, ""):
                    detail[field] = val
            if hint_u:
                detail["reason"] = str(hint_u)
                detail["explanation"] = reason_message(hint_u, provider=dst, feature=feature)
            if provider_hint:
                detail["hint"] = provider_hint
                detail["explanation"] = reason_message(provider_hint, provider=dst, feature=feature) or detail.get("explanation", "")
            if details:
                detail["match_details"] = details
            unresolved_details.append(detail)

        _total = len(unresolved_list) - reviewed_total
        if reviewed_total:
            emit("debug", msg="unresolved.reviewed", feature=feature, dst=dst, destination_instance=instance, count=reviewed_total)
        if _total > 0:
            emit(
                "apply:unresolved",
                provider=dst,
                destination_instance=instance,
                feature=feature,
                count=_total,
                items=unresolved_details,
                total=_total,
                shown=len(unresolved_details),
                omitted=max(0, _total - len(unresolved_details)),
                reason_counts=reason_counts,
            )

        def _has_ids(x: Mapping[str, Any] | None) -> bool:
            _id_keys = ("tmdb", "imdb", "tvdb", "trakt", "slug")
            ids = (x or {}).get("ids") or {}
            if any(ids.get(k) for k in _id_keys):
                return True
            # Episode/season items carry show IDs in show_ids, not ids
            show_ids = (x or {}).get("show_ids") or {}
            return any(show_ids.get(k) for k in _id_keys)

        # Extract unresolved canonical keys for the orchestrator (used for blackbox/flap decisions).
        provider_ukeys = res.get("unresolved_keys")
        if isinstance(provider_ukeys, list) and provider_ukeys:
            unresolved_keys.extend(str(k) for k in provider_ukeys if k)
        else:
            try:
                for raw in unresolved_list:
                    if not isinstance(raw, Mapping):
                        continue
                    explicit = raw.get("key")
                    if isinstance(explicit, str) and explicit.strip():
                        unresolved_keys.append(explicit.strip())
                        continue
                    item_u, _ = _unwrap(raw)
                    if not isinstance(item_u, Mapping):
                        continue
                    if feature == "history" and item_u.get("_cw_rewatch_sync") is True and _history_event_key:
                        key = _history_event_key(item_u, item_u.get("_cw_event_key"))
                        if key:
                            unresolved_keys.append(key)
                            continue
                    if _ckey:
                        try:
                            k = _ckey(item_u) or ""
                        except Exception:
                            k = ""
                        if k:
                            unresolved_keys.append(str(k))
            except Exception:
                pass

        # Persist unresolved items so the operator can inspect them.
        try:
            to_store: list[dict[str, Any]] = []
            for raw in unresolved_list:
                if not isinstance(raw, Mapping):
                    continue
                item_u, hint_u = _unwrap(raw)
                if not isinstance(item_u, Mapping):
                    continue
                if not _has_ids(item_u):
                    continue
                d = dict(item_u)
                if hint_u:
                    d["_cw_unresolved_hint"] = hint_u
                provider_hint = reason_hint(raw.get("hint"), hint_u)
                if provider_hint:
                    d["_cw_provider_hint"] = provider_hint
                details = match_details(raw.get("match_details"))
                if details:
                    d["_cw_match_details"] = details
                to_store.append(d)

            if persist and to_store:
                record_unresolved(dst, feature, to_store, hint=f"{tag}:provider_unresolved", instance=instance)
            elif persist and int(confirmed or 0) == 0 and items:
                record_unresolved(dst, feature, [dict(it) for it in items], hint=f"{tag}:fallback_unresolved", instance=instance)
        except Exception:
            pass

    if unresolved_keys:
        seen: set[str] = set()
        unresolved_keys = [k for k in unresolved_keys if k and (k not in seen and not seen.add(k))]

    unresolved = len(unresolved_list) if isinstance(unresolved_list, list) else int(unresolved_list or 0)
    if unresolved_keys:
        unresolved_key_set = set(unresolved_keys)
        if ckeys:
            ckeys = [k for k in ckeys if k not in unresolved_key_set]
            confirmed = len(ckeys)
        elif unresolved > 0:
            confirmed = min(int(confirmed), max(0, attempted - unresolved))
    elif unresolved > 0 and not ckeys:
        confirmed = min(int(confirmed), max(0, attempted - unresolved))

    errors = int(res.get("errors") or 0)
    skipped_reported_raw = res.get("skipped")
    skipped_exact = len(skeys)
    inferred_remainder = max(0, attempted - int(confirmed) - unresolved - errors)
    exact_basis = bool(res.get("ambiguous")) or (tag == "apply:add" and bool(ckeys or skeys))
    if exact_basis:
        skipped = skipped_exact
        skipped_inferred = 0
        skip_basis = "provider_keys_exact"
        accounted = set(ckeys) | set(skeys) | set(unresolved_keys)
        leftover: list[Mapping[str, Any]] = []
        for it in items:
            if not isinstance(it, Mapping):
                continue
            item_keys = _accounting_keys(it)
            if any(k in accounted for k in item_keys):
                continue
            leftover.append(it)
            if item_keys:
                unresolved_keys.append(item_keys[0])
        if leftover:
            unresolved += len(leftover)
            for item in leftover:
                for key in _accounting_keys(item):
                    failure_details[key] = {"reason": f"{tag}:unaccounted"}
            try:
                record_unresolved(
                    dst,
                    feature,
                    [dict(it) for it in leftover],
                    hint=f"{tag}:unaccounted", instance=instance,
                )
            except Exception:
                pass
    elif skipped_reported_raw is not None:
        skipped = max(0, int(skipped_reported_raw or 0))
        skipped_inferred = 0
        skip_basis = "provider_keys+count" if skeys else "provider_count"
    else:
        skipped = inferred_remainder
        skipped_inferred = max(0, skipped - skipped_exact)
        skip_basis = "provider_keys+inferred_remainder" if skeys else "inferred_remainder"
    if unresolved_keys:
        _seen: set[str] = set()
        unresolved_keys = [k for k in unresolved_keys if k and (k not in _seen and not _seen.add(k))]
    out = {
        "ok": ok,
        "attempted": attempted,
        "confirmed": int(confirmed),
        "confirmed_keys": ckeys,
        "skipped": int(skipped),
        "skipped_keys": skeys,
        "skipped_exact": int(skipped_exact),
        "skipped_inferred": int(skipped_inferred),
        "skipped_reported": None if skipped_reported_raw is None else int(skipped_reported_raw or 0),
        "skip_basis": skip_basis,
        "unresolved_keys": list(unresolved_keys),
        "unresolved": int(unresolved),
        "errors": int(errors),
    }
    for f in _PASSTHROUGH_KEY_LISTS:
        v = res.get(f)
        if isinstance(v, list):
            out[f] = [str(x) for x in v if x]
    for f in _PASSTHROUGH_KEY_MAPS:
        v = res.get(f)
        if isinstance(v, Mapping):
            out[f] = {str(k): dict(vv) if isinstance(vv, Mapping) else vv for k, vv in v.items()}
    out["failure_details"] = failure_details
    rc = res.get("reason_counts")
    if isinstance(rc, Mapping):
        out["reason_counts"] = dict(rc)
    out["count"] = out["confirmed"]
    return out

def _apply_chunked(
    tag: str,
    *,
    dst: str,
    feature: str,
    items: Sequence[Mapping[str, Any]],
    call: Callable[[Sequence[Mapping[str, Any]]], dict[str, Any] | None],
    emit,
    dbg,
    chunk_size: int,
    chunk_pause_ms: int,
    instance: str | None = None,
    finalize: Callable[[list[dict[str, Any]]], None] | None = None,
) -> dict[str, Any]:
    total = len(items)
    if total == 0:
        return {"ok": True, "attempted": 0, "confirmed": 0, "skipped": 0, "unresolved": 0, "errors": 0, "count": 0}
    if cancel_requested():
        emit(f"{tag}:cancelled", dst=dst, feature=feature, done=0, total=total)
        return {"ok": True, "attempted": 0, "confirmed": 0, "skipped": 0, "unresolved": 0, "errors": 0, "count": 0, "cancelled": True}
    csize = int(chunk_size or 0)

    def send(batch):
        if feature != "progress" or tag not in {"apply:add", "apply:update"}:
            return call(batch)
        from ._playing_now import playing_tokens, split_playing
        from ..id_map import canonical_key

        active = playing_tokens()
        if not active:
            return call(batch)
        ready, held = split_playing(batch, active)
        if not held:
            return call(batch)
        raw = dict(call(ready) or {}) if ready else {}
        keys = [canonical_key(item) for item, _ in held]
        raw["_cw_playing"] = ready, keys
        emit("debug", msg="progress.playing_now_skipped", feature=feature, dst=dst, skipped=len(held))
        return raw

    def normalize(batch, raw, persist=True):
        ready, held = (raw or {}).get("_cw_playing", (batch, ()))
        result = _normalize(raw, ready, tag, dst=dst, feature=feature, emit=emit, instance=instance, persist=persist)
        if held:
            result["attempted"] += len(held)
            result["skipped"] += len(held)
            result["skipped_exact"] += len(held)
            result["skipped_keys"].extend(held)
            result.setdefault("deferred_keys", []).extend(held)
            result.setdefault("skipped_reasons", {}).update(dict.fromkeys(held, "playing_now"))
        return result

    def _on_retry(attempt: int, exc: Exception) -> None:
        emit(f"{tag}:retry", dst=dst, feature=feature, attempt=attempt, error=f"{type(exc).__name__}: {str(exc)[:160]}")

    if csize <= 0 or total <= csize:
        try:
            raw = _retry(lambda: send(items), on_retry=_on_retry)
        except SyncCancelled:
            emit(f"{tag}:cancelled", dst=dst, feature=feature, done=0, total=total)
            return {"ok": True, "attempted": 0, "confirmed": 0, "skipped": 0, "unresolved": 0, "errors": 0, "count": 0, "cancelled": True}
        if finalize is not None:
            raw = dict(raw or {})
            finalize([raw])
        return normalize(items, raw)

    done = 0
    agg: dict[str, Any] = {
        "ok": True,
        "attempted": 0,
        "confirmed": 0,
        "confirmed_keys": [],
        "skipped": 0,
        "skipped_keys": [],
        "skipped_exact": 0,
        "skipped_inferred": 0,
        "skipped_reported": 0,
        "skip_basis": "provider_keys",
        "unresolved": 0,
        "unresolved_keys": [],
        "errors": 0,
    }
    def merge(chunk, raw, persist=True):
        res = normalize(chunk, raw, persist)
        agg["ok"] = agg["ok"] and res["ok"]
        agg["attempted"] += res["attempted"]
        agg["confirmed"] += res["confirmed"]
        agg["skipped"] += res["skipped"]
        agg["skipped_exact"] += int(res.get("skipped_exact", 0) or 0)
        agg["skipped_inferred"] += int(res.get("skipped_inferred", 0) or 0)
        agg["skipped_reported"] += int(res.get("skipped_reported", 0) or 0)
        agg["unresolved"] += res["unresolved"]
        agg["errors"] += res["errors"]
        if res.get("confirmed_keys"):
            agg["confirmed_keys"].extend(res["confirmed_keys"])
        if res.get("skipped_keys"):
            agg["skipped_keys"].extend(res["skipped_keys"])
        if res.get("unresolved_keys"):
            agg["unresolved_keys"].extend(res["unresolved_keys"])
        for f in _PASSTHROUGH_KEY_LISTS:
            v = res.get(f)
            if isinstance(v, list):
                agg.setdefault(f, []).extend(v)
        for f in _PASSTHROUGH_KEY_MAPS:
            v = res.get(f)
            if isinstance(v, Mapping):
                agg.setdefault(f, {}).update(v)
        rc = res.get("reason_counts")
        if isinstance(rc, Mapping):
            agg_rc = agg.setdefault("reason_counts", {})
            for rk, rv in rc.items():
                agg_rc[rk] = int(agg_rc.get(rk, 0)) + int(rv or 0)
        basis = str(res.get("skip_basis") or "provider_keys")
        if agg.get("skip_basis") != basis:
            agg["skip_basis"] = "mixed"
        return res

    pending: list[tuple[Sequence[Mapping[str, Any]], dict[str, Any]]] = []
    failed_in_row = 0
    for i in range(0, total, csize):
        if cancel_requested():
            agg["cancelled"] = True
            emit(f"{tag}:cancelled", dst=dst, feature=feature, done=done, total=total)
            break
        chunk = items[i : i + csize]
        try:
            raw = _retry(lambda: send(chunk), on_retry=_on_retry)
        except SyncCancelled:
            agg["cancelled"] = True
            emit(f"{tag}:cancelled", dst=dst, feature=feature, done=done, total=total)
            break
        except MemoryError:
            raise
        except Exception as exc:
            failed_in_row += 1
            if _provider_down(exc) or failed_in_row >= _MAX_FAILED_CHUNKS:
                raise
            emit(f"{tag}:chunk_failed", dst=dst, feature=feature, done=done, total=total, count=len(chunk),
                 error=f"{type(exc).__name__}: {str(exc)[:160]}")
            failed = merge(chunk, {"ok": False, "confirmed": 0, "errors": 1,
                          "unresolved": [{"item": dict(item), "reason": f"{tag}:failed"} for item in chunk if isinstance(item, Mapping)]},
                  persist=False)
            agg.setdefault("uncertain_keys", []).extend(failed.get("unresolved_keys") or [])
            done += len(chunk)
            emit(f"{tag}:progress", dst=dst, feature=feature, done=done, total=total, ok=False)
            continue
        failed_in_row = 0
        if finalize is not None:
            res = dict(raw or {})
            pending.append((chunk, res))
        else:
            res = merge(chunk, raw)
        done += len(chunk)
        emit(f"{tag}:progress", dst=dst, feature=feature, done=done, total=total, ok=bool(res.get("ok", True)))
        pause = int(chunk_pause_ms or 0)
        if pause and not cancel_requested():
            try:
                __import__("time").sleep(pause / 1000.0)
            except Exception:
                pass
    if finalize is not None and pending:
        finalize([raw for _, raw in pending])
        for chunk, raw in pending:
            merge(chunk, raw)
    agg["count"] = agg["confirmed"]
    return agg

def _mark_dry_run(res: dict[str, Any]) -> dict[str, Any]:
    res["dry_run"] = True
    res["confirmed"] = 0
    res["confirmed_keys"] = []
    res["count"] = 0
    return res


def _accepted_unverified(res: Mapping[str, Any], dry_run: bool) -> int:
    if dry_run:
        return 0
    if "accepted_not_seen_live_keys" in res:
        cloud = set(res.get("cloud_confirmed_keys") or [])
        return sum(key not in cloud for key in (res.get("accepted_not_seen_live_keys") or []))
    if replaying():
        observed = set(res.get("presence_confirmed_keys") or []) | set(res.get("live_confirmed_keys") or [])
        return max(0, int(res.get("confirmed", 0)) - len(observed))
    return 0

def _add_batch_finalizer(
    dst_ops: Any, cfg: Mapping[str, Any] | None, *, feature: str, dry_run: bool,
) -> tuple[Mapping[str, Any] | None, Callable[[list[dict[str, Any]]], None] | None]:
    hook = getattr(dst_ops, "finalize_add", None)
    if dry_run or feature != "history" or not callable(hook):
        return cfg, None
    config = {**(cfg or {}), "_cw_defer_add_verification": True}

    def finalize(results: list[dict[str, Any]]) -> None:
        provider_call(hook, config, results, feature=feature)

    return config, finalize


_COLLECTION_WRITE_RANK = {"season": 1, "show": 2, "series": 2, "tv": 2}


def _collection_write_order(items: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    def rank(item: Mapping[str, Any]) -> int:
        typ = str(item.get("type") or "").strip().lower() if isinstance(item, Mapping) else ""
        return _COLLECTION_WRITE_RANK.get(typ, 0)

    return sorted(items, key=rank)


def apply_add(
    *,
    dst_ops,
    cfg,
    dst_name: str,
    feature: str,
    items: Sequence[Mapping[str, Any]],
    dry_run: bool,
    emit,
    dbg,
    chunk_size: int,
    chunk_pause_ms: int,
) -> dict[str, Any]:
    if feature == "collection":
        items = _collection_write_order(items)
    emit("apply:add:start", dst=dst_name, feature=feature, count=len(items))
    apply_cfg, finalize = _add_batch_finalizer(dst_ops, cfg, feature=feature, dry_run=dry_run)
    res = _apply_chunked(
        "apply:add",
        dst=dst_name,
        instance=(cfg or {}).get("_cw_provider_instance"),
        feature=feature,
        items=items,
        call=lambda ch: provider_call(dst_ops.add, apply_cfg, ch, feature=feature, dry_run=dry_run),
        emit=emit,
        dbg=dbg,
        chunk_size=chunk_size,
        chunk_pause_ms=chunk_pause_ms,
        finalize=finalize,
    )
    if dry_run:
        _mark_dry_run(res)
    else:
        try:
            from ..id_map import canonical_key

            written = {*(res.get("confirmed_keys") or []), *(res.get("skipped_keys") or [])}
            outcomes = res.get("cloud_outcomes") or {}
            written.difference_update(key for key in res.get("deferred_keys") or () if outcomes.get(key) != "queued")
            if written:
                _unresolved_mod.clear_superseded_keys(dst_name, feature, [item for item in items if canonical_key(item) in written], instance=(cfg or {}).get("_cw_provider_instance"))
        except Exception:
            pass
    _conf = int(res.get("confirmed", 0))
    payload: dict[str, Any] = {
        "dst": dst_name,
        "destination_instance": (cfg or {}).get("_cw_provider_instance"),
        "feature": feature,
        "count": _conf,
        "attempted": int(res.get("attempted", 0)),
        "added": _conf,
        "accepted_unverified": _accepted_unverified(res, dry_run),
        "dry_run": bool(dry_run),
        "skipped": int(res.get("skipped", 0)),
        "skipped_exact": int(res.get("skipped_exact", 0)),
        "skipped_inferred": int(res.get("skipped_inferred", 0)),
        "skip_basis": str(res.get("skip_basis") or "provider_keys"),
        "unresolved": int(res.get("unresolved", 0)),
        "errors": int(res.get("errors", 0)),
    }
    if not dry_run and res.get("cloud_outcomes"):
        from ..id_map import canonical_key
        from ..reason_labels import reason_message

        by_key = {canonical_key(item): item for item in items}
        payload["cloud_results"] = [
            {"key": key, "title": str((by_key.get(key) or {}).get("title") or key), "outcome": outcome, "reason": reason_message(outcome, provider=dst_name, feature=feature)}
            for key, outcome in res["cloud_outcomes"].items()
        ]
    if "cloud_results" in payload:
        res["cloud_results"] = payload["cloud_results"]
    emit("apply:add:done", **payload)
    try:
        spotlight = _ui_spotlight_items(
            items,
            cast(Sequence[str], res.get("confirmed_keys") or []),
            fallback_count=_conf,
            fields=_spotlight_fields(feature),
        )
        if spotlight:
            emit("ui:spotlight", feature=feature, action="add", items=spotlight, count=len(spotlight))
    except Exception:
        pass
    _emit_archive_successes(emit, dst_name=dst_name, cfg=cfg, feature=feature, op="add", items=items, res=res, dry_run=dry_run)
    return res

def apply_update(
    *,
    dst_ops,
    cfg,
    dst_name: str,
    feature: str,
    items: Sequence[Mapping[str, Any]],
    dry_run: bool,
    emit,
    dbg,
    chunk_size: int,
    chunk_pause_ms: int,
) -> dict[str, Any]:
    emit("apply:update:start", dst=dst_name, feature=feature, count=len(items))
    apply_cfg, finalize = _add_batch_finalizer(dst_ops, cfg, feature=feature, dry_run=dry_run)
    res = _apply_chunked(
        "apply:update",
        dst=dst_name,
        instance=(cfg or {}).get("_cw_provider_instance"),
        feature=feature,
        items=items,
        call=lambda ch: provider_call(dst_ops.add, apply_cfg, ch, feature=feature, dry_run=dry_run),
        emit=emit,
        dbg=dbg,
        chunk_size=chunk_size,
        chunk_pause_ms=chunk_pause_ms,
        finalize=finalize,
    )
    if dry_run:
        _mark_dry_run(res)
    _conf = int(res.get("confirmed", 0))
    payload: dict[str, Any] = {
        "dst": dst_name,
        "destination_instance": (cfg or {}).get("_cw_provider_instance"),
        "feature": feature,
        "count": _conf,
        "attempted": int(res.get("attempted", 0)),
        "updated": _conf,
        "accepted_unverified": _accepted_unverified(res, dry_run),
        "dry_run": bool(dry_run),
        "skipped": int(res.get("skipped", 0)),
        "skipped_exact": int(res.get("skipped_exact", 0)),
        "skipped_inferred": int(res.get("skipped_inferred", 0)),
        "skip_basis": str(res.get("skip_basis") or "provider_keys"),
        "unresolved": int(res.get("unresolved", 0)),
        "errors": int(res.get("errors", 0)),
    }
    emit("apply:update:done", **payload)
    try:
        spotlight = _ui_spotlight_items(
            items,
            cast(Sequence[str], res.get("confirmed_keys") or []),
            fallback_count=_conf,
            fields=_spotlight_fields(feature),
        )
        if spotlight:
            emit("ui:spotlight", feature=feature, action="update", items=spotlight, count=len(spotlight))
    except Exception:
        pass
    _emit_archive_successes(emit, dst_name=dst_name, cfg=cfg, feature=feature, op="update", items=items, res=res, dry_run=dry_run)
    return res

def apply_remove(
    *,
    dst_ops,
    cfg,
    dst_name: str,
    feature: str,
    items: Sequence[Mapping[str, Any]],
    dry_run: bool,
    emit,
    dbg,
    chunk_size: int,
    chunk_pause_ms: int,
) -> dict[str, Any]:
    emit("apply:remove:start", dst=dst_name, feature=feature, count=len(items))
    order_items = getattr(dst_ops, "order_remove_items", None)
    if callable(order_items) and not dry_run:
        items = cast(Sequence[Mapping[str, Any]], provider_call(order_items, cfg, items, feature=feature))
    res = _apply_chunked(
        "apply:remove",
        dst=dst_name,
        instance=(cfg or {}).get("_cw_provider_instance"),
        feature=feature,
        items=items,
        call=lambda ch: provider_call(dst_ops.remove, cfg, ch, feature=feature, dry_run=dry_run),
        emit=emit,
        dbg=dbg,
        chunk_size=chunk_size,
        chunk_pause_ms=chunk_pause_ms,
    )
    if dry_run:
        _mark_dry_run(res)
    _conf = int(res.get("confirmed", 0))
    payload: dict[str, Any] = {
        "dst": dst_name,
        "destination_instance": (cfg or {}).get("_cw_provider_instance"),
        "feature": feature,
        "count": _conf,
        "attempted": int(res.get("attempted", 0)),
        "removed": _conf,
        "accepted_unverified": _accepted_unverified(res, dry_run),
        "dry_run": bool(dry_run),
        "skipped": int(res.get("skipped", 0)),
        "skipped_exact": int(res.get("skipped_exact", 0)),
        "skipped_inferred": int(res.get("skipped_inferred", 0)),
        "skip_basis": str(res.get("skip_basis") or "provider_keys"),
        "unresolved": int(res.get("unresolved", 0)),
        "errors": int(res.get("errors", 0)),
    }
    emit("apply:remove:done", **payload)
    try:
        spotlight = _ui_spotlight_items(
            items,
            cast(Sequence[str], res.get("confirmed_keys") or []),
            fallback_count=_conf,
        )
        if spotlight:
            emit("ui:spotlight", feature=feature, action="remove", items=spotlight, count=len(spotlight))
    except Exception:
        pass
    _emit_archive_successes(emit, dst_name=dst_name, cfg=cfg, feature=feature, op="remove", items=items, res=res, dry_run=dry_run)
    return res
