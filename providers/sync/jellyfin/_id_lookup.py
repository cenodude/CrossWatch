"""Pair-scoped movie/series identity catalogue for targeted Jellyfin writes."""
from __future__ import annotations

import json
import os
import tempfile
import time
from datetime import datetime, timezone
from hashlib import sha256
from math import isfinite
from pathlib import Path
from typing import Any, Mapping

from . import _common as common

_VERSION = 2
_OVERLAP_SECONDS = 120
_PROBE_SECONDS = 86400
_LIBS = "_cw_libraries"
_PAGE_SIZE = 500
_FIELDS = "ProviderIds,Type,Name,ProductionYear,ParentId,CollectionFolderId,AncestorIds,LibraryId"
_REQUEST_FIELDS = "ProviderIds,ParentId"


def _cache_path(adapter: Any, feature: str) -> Path | None:
    cfg = adapter.cfg
    config = getattr(adapter, "config", None)
    scope = config.get("_cw_pair_scope") if isinstance(config, Mapping) else None
    scope = str(scope or common._pair_scope() or "")
    server = str(getattr(cfg, "server", "") or "")
    user = str(getattr(cfg, "user_id", "") or "")
    token = str(getattr(cfg, "access_token", "") or "")
    if not server or not user or not token or not scope or scope.lower() in {"none", "default", "unscoped"}:
        return None
    identity = [scope, server, user, token, feature, sorted(common.jf_selected_library_ids(cfg, feature))]
    digest = sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
    return common._state_dir() / f"jellyfin_identity.{digest}.json"


def _compact(row: Mapping[str, Any]) -> dict[str, Any]:
    return {key: row[key] for key in ("Id", *_FIELDS.split(",")) if key in row}


def _parents(adapter: Any, feature: str) -> list[str | None]:
    return list(sorted(common.jf_selected_library_ids(adapter.cfg, feature))) or [None]


def _fetch(
    adapter: Any,
    feature: str,
    *,
    after: float | None = None,
    parents: list[str | None] | None = None,
) -> dict[str, dict[str, Any]]:
    selected = common.jf_selected_library_ids(adapter.cfg, feature)
    out: dict[str, dict[str, Any]] = {}
    for parent in _parents(adapter, feature) if parents is None else parents:
        start = 0
        seen: set[tuple[str, ...]] = set()
        while True:
            params = {
                "userId": adapter.cfg.user_id, "Recursive": True,
                "IncludeItemTypes": "Movie,Series", "Fields": _REQUEST_FIELDS,
                "EnableImages": False, "EnableUserData": False, "CollapseBoxSetItems": False,
                "EnableTotalRecordCount": False, "StartIndex": start, "Limit": _PAGE_SIZE,
            }
            if parent:
                params["ParentId"] = parent
            if after is not None:
                params["MinDateLastSaved"] = datetime.fromtimestamp(after, timezone.utc).isoformat()
            response = adapter.client.get("/Items", params=params)
            if response.status_code != 200:
                raise RuntimeError(f"identity_index_http_{response.status_code}")
            body = response.json()
            if not isinstance(body, dict) or not isinstance(body.get("Items"), list):
                raise ValueError("invalid_identity_index_response")
            rows = body["Items"]
            if any(not isinstance(row, dict) or not common._valid_item_id(row.get("Id")) for row in rows):
                raise ValueError("invalid_identity_index_row")
            signature = tuple(str(row["Id"]) for row in rows)
            if rows and signature in seen:
                raise ValueError("identity_index_repeated_page")
            seen.add(signature)
            scoped = common.jf_filter_library_candidates(rows, selected, trust_query_scope=True)
            for row in scoped:
                if row.get("Type") in {"Movie", "Series"}:
                    iid = str(row["Id"])
                    libraries = set((out.get(iid) or {}).get(_LIBS) or ())
                    compact = _compact(row)
                    if parent:
                        compact[_LIBS] = sorted(libraries | {parent})
                    out[iid] = compact
            common._dbg("identity_index_page", lookup_feature=feature, count=len(rows), start=start,
                        refresh="delta" if after is not None else "full")
            if len(rows) < _PAGE_SIZE:
                break
            start += len(rows)
    return out


def _load(path: Path | None) -> dict[str, Any] | None:
    if path is None:
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("version") != _VERSION or not isinstance(data.get("rows"), dict):
            return None
        if any(not isinstance(row, dict) or str(row.get("Id")) != iid for iid, row in data["rows"].items()):
            return None
        data["refreshed"] = float(data["refreshed"])
        if not isfinite(data["refreshed"]):
            return None
        return data
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return None


def _save(path: Path | None, data: dict[str, Any]) -> None:
    if path is None:
        return
    temporary = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=path.name, suffix=".tmp", delete=False) as fh:
            temporary = Path(fh.name)
            json.dump(data, fh, separators=(",", ":"), ensure_ascii=False)
        os.replace(temporary, path)
    except OSError as exc:
        common._dbg("identity_index_cache_write_failed", error_type=type(exc).__name__)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _count(adapter: Any, parent: str | None) -> int:
    params = {
        "userId": adapter.cfg.user_id, "Recursive": True, "IncludeItemTypes": "Movie,Series",
        "EnableImages": False, "EnableUserData": False, "CollapseBoxSetItems": False,
        "EnableTotalRecordCount": True, "Limit": 0,
    }
    if parent:
        params["ParentId"] = parent
    response = adapter.client.get("/Items", params=params)
    if response.status_code != 200:
        raise RuntimeError(f"identity_count_http_{response.status_code}")
    body = response.json()
    total = body.get("TotalRecordCount") if isinstance(body, dict) else None
    if not isinstance(total, int) or total < 0:
        raise ValueError("invalid_identity_count_response")
    return total


def _changed_libraries(adapter: Any, feature: str, rows: Mapping[str, Mapping[str, Any]]) -> list[str | None]:
    out: list[str | None] = []
    for parent in _parents(adapter, feature):
        stored = len(rows) if parent is None else sum(parent in (row.get(_LIBS) or ()) for row in rows.values())
        if _count(adapter, parent) != stored:
            out.append(parent)
    return out


def _replace_libraries(
    rows: Mapping[str, dict[str, Any]],
    parents: list[str | None],
    fetched: Mapping[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    if None in parents:
        return dict(fetched)
    out: dict[str, dict[str, Any]] = {}
    for iid, row in rows.items():
        libraries = set(row.get(_LIBS) or ()) - set(parents)
        if libraries:
            out[iid] = {**row, _LIBS: sorted(libraries)}
    for iid, row in fetched.items():
        libraries = set((out.get(iid) or {}).get(_LIBS) or ()) | set(row.get(_LIBS) or ())
        out[iid] = {**row, _LIBS: sorted(libraries)}
    return out


def _catalogue(adapter: Any, feature: str) -> dict[str, Any] | None:
    cache = common._targeted_cache(adapter, feature)
    key = ("identity_catalogue",)
    if key in cache:
        return cache[key]
    # A failed refresh is not retried for every unresolved source item.
    cache[key] = None
    path = _cache_path(adapter, feature)
    previous = _load(path)
    now = time.time()
    full = (previous is None or now < previous["refreshed"]
            or previous.get("delta_supported") is False)
    try:
        refetched: list[str | None] = []
        if full or previous is None:
            changed = _fetch(adapter, feature)
            rows = dict(changed)
        else:
            changed = _fetch(adapter, feature, after=previous["refreshed"] - _OVERLAP_SECONDS)
            rows = {**previous["rows"], **changed}
            refetched = _changed_libraries(adapter, feature, rows)
            if refetched:
                fetched = _fetch(adapter, feature, parents=refetched)
                rows = _replace_libraries(rows, refetched, fetched)
                changed.update(fetched)
        delta_supported = previous.get("delta_supported", True) if previous else True
        if previous is None:
            # Unsupported query parameters can be silently ignored by Jellyfin.
            # A future-date probe must return no rows before enabling deltas.
            delta_supported = not _fetch(adapter, feature, after=now + _PROBE_SECONDS)
        data = {"version": _VERSION, "rows": rows, "refreshed": now, "delta_supported": delta_supported}
        _save(path, data)
        index: dict[str, list[dict[str, Any]]] = {}
        for row in rows.values():
            common._index_row_provider_ids(index, row)
        result = {"index": index, "fresh": set(changed), "validated": {}}
        cache[key] = result
        common._dbg("identity_index_ready", lookup_feature=feature, refresh="full" if full else "delta",
                    items=len(rows), changed=len(changed), refetched_libraries=len(refetched),
                    delta_supported=delta_supported)
        return result
    except Exception as exc:
        common._dbg("identity_index_failed", lookup_feature=feature, error_type=type(exc).__name__)
        return None


def find(adapter: Any, feature: str, kind: str, pairs: list[str], *, strict: bool = False) -> list[Mapping[str, Any]]:
    if not pairs:
        return []
    catalogue = _catalogue(adapter, feature)
    if catalogue is None:
        return []
    candidates = {str(row["Id"]): row for pair in pairs for row in catalogue["index"].get(pair, [])
                  if row.get("Type") == kind}
    found = []
    for iid, row in sorted(candidates.items()):
        if iid not in catalogue["fresh"]:
            if iid not in catalogue["validated"]:
                current: dict[str, Any] | None
                try:
                    response = adapter.client.get(f"/Items/{iid}", params={"userId": adapter.cfg.user_id, "Fields": _REQUEST_FIELDS})
                    if response.status_code in (400, 404):
                        current = {}
                    elif response.status_code != 200:
                        current = None
                    else:
                        current = response.json()
                        if not isinstance(current, dict) or str(current.get("Id") or "") != iid:
                            current = None
                except Exception:
                    current = None
                catalogue["validated"][iid] = current
            row = catalogue["validated"][iid]
            if row is None:
                if strict:
                    raise LookupError(f"identity_validation_failed:{iid}")
                row = {}
        if row.get("Type") == kind and common._row_matches_pair(row, pairs):
            found.append(row)
    common._dbg("identity_index_match", lookup_feature=feature, kind=kind, candidates=len(candidates), matched=len(found))
    return found


def prepare(adapter: Any, feature: str, items: Any) -> None:
    """Validate cached targets together before a history write batch resolves them."""
    if not common._targeted_enabled(adapter):
        return
    requested = []
    priority = common._merged_guid_priority(adapter)
    for source in items:
        kind = common._lookup_type(source)
        ids = source.get("show_ids") if kind == "episode" else source.get("ids")
        pairs = common.all_ext_pairs(ids or {}, priority)
        if pairs:
            requested.append(("Movie" if kind == "movie" else "Series", pairs))
    if not requested:
        return
    catalogue = _catalogue(adapter, feature)
    if catalogue is None:
        return
    pending = sorted({str(row["Id"]) for kind, pairs in requested for pair in pairs
                      for row in catalogue["index"].get(pair, []) if row.get("Type") == kind
                      and str(row["Id"]) not in catalogue["fresh"]
                      and str(row["Id"]) not in catalogue["validated"]})
    for offset in range(0, len(pending), 100):
        batch = pending[offset:offset + 100]
        try:
            response = adapter.client.get("/Items", params={
                "userId": adapter.cfg.user_id, "Ids": ",".join(batch), "Fields": _REQUEST_FIELDS,
                "EnableImages": False, "EnableUserData": False, "Limit": len(batch),
            })
            if response.status_code != 200:
                continue
            body = response.json()
            rows = body.get("Items") if isinstance(body, dict) else None
            if not isinstance(rows, list):
                continue
            if any(not isinstance(row, dict) or str(row.get("Id")) not in batch for row in rows):
                continue
            validated = {iid: {} for iid in batch}
            for row in rows:
                validated[str(row["Id"])] = row
            catalogue["validated"].update(validated)
        except Exception as exc:
            common._dbg("identity_validation_failed", lookup_feature=feature, error_type=type(exc).__name__)
