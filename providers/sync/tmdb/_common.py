# /providers/sync/tmdb/_common.py
# TMDb shared helpers (watchlist + ratings)
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any, Mapping

from cw_platform.anime_mapping.service import mapped_or_default_media_type
from cw_platform.id_map import canonical_key, ids_from, minimal as id_minimal

from .._log import log as cw_log


def as_int(v: Any) -> int | None:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v)
    s = str(v).strip()
    if not s:
        return None
    try:
        return int(float(s)) if ("." in s or "e" in s.lower()) else int(s)
    except Exception:
        return None


def half_point(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        num = float(v)
    except Exception:
        return None
    if not math.isfinite(num) or num <= 0:
        return None
    return max(0.5, min(10.0, math.floor(num * 2.0 + 0.5) / 2.0))


def _norm_kind(t: Any) -> str:
    s = str(t or "").strip().lower()
    if s in ("tv", "show", "shows", "series"):
        return "tv"
    if s in ("movie", "movies"):
        return "movie"
    if s in ("episode", "episodes"):
        return "episode"
    if s in ("season", "seasons"):
        return "season"
    return s or "movie"


def key_of(item: Mapping[str, Any]) -> str:
    return str(canonical_key(id_minimal(item)) or "").strip()


def year_from_date(s: Any) -> int | None:
    txt = str(s or "").strip()
    if len(txt) >= 4 and txt[:4].isdigit():
        try:
            return int(txt[:4])
        except Exception:
            return None
    return None


def iso_z_from_tmdb(s: Any) -> str | None:
    txt = str(s or "").strip()
    if not txt:
        return None
    if txt.endswith("Z") and "T" in txt:
        return txt
    if txt.endswith(" UTC"):
        try:
            dt = datetime.strptime(txt, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        except Exception:
            return None
    try:
        dt = datetime.fromisoformat(txt.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return None


def tmdb_id_from_item(item: Mapping[str, Any]) -> int | None:
    ids = ids_from(item)
    return as_int(ids.get("tmdb"))


def pick_media_type(item: Mapping[str, Any]) -> str:
    raw = _norm_kind(item.get("type"))
    if raw in ("season", "episode"):
        return raw
    return "tv" if mapped_or_default_media_type(item) == "show" else "movie"


def pick_watchlist_media_type(item: Mapping[str, Any]) -> str:
    raw = _norm_kind(item.get("type"))
    if raw in ("season", "episode"):
        return "tv"
    return "tv" if mapped_or_default_media_type(item) == "show" else "movie"


def unresolved_item(item: Mapping[str, Any], reason: str) -> dict[str, Any]:
    try:
        k = key_of(item)
    except Exception:
        k = ""
    return {"key": k, "reason": str(reason), "item": id_minimal(item)}


def _memo(adapter: Any, name: str) -> dict[str, Any]:
    memo = getattr(adapter, name, None)
    if not isinstance(memo, dict):
        memo = {}
        setattr(adapter, name, memo)
    return memo


def _metadata_provider(adapter: Any) -> Any | None:
    cached = getattr(adapter, "_tmdb_metadata_provider", None)
    if cached is not None:
        return cached or None
    provider: Any = False
    raw = getattr(adapter, "raw_cfg", None)
    view = dict(raw) if isinstance(raw, Mapping) else {}
    tmdb_raw = view.get("tmdb")
    tmdb = dict(tmdb_raw) if isinstance(tmdb_raw, Mapping) else {}
    metadata = view.get("metadata")
    key = str(tmdb.get("api_key") or (metadata.get("tmdb_api_key") if isinstance(metadata, Mapping) else "") or "").strip()
    if not key:
        key = str(getattr(getattr(adapter, "cfg", None), "api_key", "") or "").strip()
        tmdb["api_key"] = key
    view["tmdb"] = tmdb
    if key:
        try:
            from providers.metadata._meta_TMDB import TmdbProvider

            provider = TmdbProvider(lambda: view, lambda _cfg: None)
        except Exception:
            provider = False
    try:
        setattr(adapter, "_tmdb_metadata_provider", provider)
    except Exception:
        pass
    return provider or None


def _metadata_get(adapter: Any, path: str, params: Mapping[str, Any] | None = None) -> Mapping[str, Any] | None:
    provider = _metadata_provider(adapter)
    if provider is None:
        return None
    try:
        data = provider.get_response(f"https://api.themoviedb.org/3/{path}", dict(params or {}), quiet_404=True).data
    except Exception:
        return None
    return data if isinstance(data, Mapping) else None


def external_ids(adapter: Any, tmdb_id: int, *, media_type: str) -> dict[str, Any]:
    mkey = f"{media_type}:{int(tmdb_id)}"
    memo = _memo(adapter, "_tmdb_external_ids_memo")
    if mkey in memo and isinstance(memo[mkey], dict):
        return dict(memo[mkey])
    data = _metadata_get(adapter, f"{media_type}/{int(tmdb_id)}/external_ids")
    if data is None:
        return {}

    out: dict[str, Any] = {}
    imdb_id = data.get("imdb_id")
    if isinstance(imdb_id, str) and imdb_id.strip():
        out["imdb"] = imdb_id.strip()
    tvdb_id = as_int(data.get("tvdb_id"))
    if tvdb_id is not None:
        out["tvdb"] = str(tvdb_id)

    memo[mkey] = dict(out)
    return out


def enrich_ids_dict(adapter: Any, ids: dict[str, Any], *, media_type: str, tmdb_id: int) -> None:
    ext = external_ids(adapter, tmdb_id, media_type=media_type)
    imdb = ext.get("imdb")
    if isinstance(imdb, str) and imdb.strip():
        ids["imdb"] = imdb.strip()
    tvdb = ext.get("tvdb")
    if isinstance(tvdb, str) and tvdb.strip():
        ids["tvdb"] = tvdb.strip()


def resolve_tmdb_id(adapter: Any, item: Mapping[str, Any], *, want: str) -> int | None:
    want = _norm_kind(want)
    kind = _norm_kind(item.get("type"))

    if want == "tv" and kind in ("season", "episode"):
        show_ids = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else None
        if show_ids:
            tid = tmdb_id_from_item(show_ids)
            if tid is not None:
                return tid

    tid = tmdb_id_from_item(item)
    if tid is not None:
        return tid

    ids_src: Mapping[str, Any] = item
    if want == "tv" and kind in ("season", "episode"):
        show_ids = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else None
        if show_ids:
            ids_src = show_ids

    ids = ids_from(ids_src)
    imdb = ids.get("imdb")
    tvdb = ids.get("tvdb")
    if not imdb and not tvdb:
        return None

    memo = _memo(adapter, "_tmdb_find_memo")
    source, value = ("imdb_id", str(imdb)) if imdb else ("tvdb_id", str(tvdb))
    mkey = f"{source}:{value}|{want}"
    if mkey not in memo:
        memo[mkey] = _find_by_external(adapter, value, external_source=source, want=want)
    return memo[mkey]


def _find_by_external(adapter: Any, external_id: str, *, external_source: str, want: str) -> int | None:
    data = _metadata_get(adapter, f"find/{external_id}", {"external_source": external_source})
    if data is None:
        return None
    want = _norm_kind(want)
    results = data.get("movie_results") if want == "movie" else data.get("tv_results")
    if not isinstance(results, list) or not results:
        return None
    first = results[0] if isinstance(results[0], Mapping) else None
    if not first:
        return None
    return as_int(first.get("id"))


def _read_pages(client: Any, url: str, *, feature: str, source: str) -> tuple[int, list[Mapping[str, Any]]]:
    label = f"{feature} ({source})"
    page = 1
    total_pages = 1
    total: int | None = None
    rows: list[Mapping[str, Any]] = []
    while page <= total_pages:
        r = client.get(url, params=client._user_params({"page": page, "sort_by": "created_at.asc"}))
        if not (200 <= r.status_code < 300):
            cw_log("TMDB", feature, "warn", "http_failed", op="build_index", source=source, page=page, status=r.status_code)
            raise RuntimeError(f"TMDb {label} fetch failed ({r.status_code})")
        data = r.json() if (r.text or "").strip() else {}
        results = data.get("results") if isinstance(data, Mapping) else None
        if not isinstance(results, list) or any(not isinstance(row, Mapping) for row in results):
            cw_log("TMDB", feature, "warn", "invalid_response", op="build_index", source=source, page=page)
            raise RuntimeError(f"TMDb {label} fetch returned an invalid page")
        found = as_int(data.get("total_results"))
        if found is None or found < 0 or (total is not None and found != total):
            raise RuntimeError(f"TMDb {label} changed during the read")
        total = found
        total_pages = as_int(data.get("total_pages")) or 0
        rows.extend(results)
        cw_log("TMDB", feature, "debug", "index_fetch_counts", source=source, page=page, total_pages=total_pages, batch=len(results))
        page += 1
    return total or 0, rows


def _row_ids(rows: list[Mapping[str, Any]]) -> list[Any] | None:
    ids = [row.get("id") for row in rows]
    return ids if len(set(map(str, ids))) == len(ids) else None


def account_rows(client: Any, account_id: Any, path: str, *, feature: str, source: str) -> list[Mapping[str, Any]]:
    url = f"{client.BASE}/account/{account_id}/{path}"
    total, rows = _read_pages(client, url, feature=feature, source=source)
    if len(rows) == total and _row_ids(rows) is not None:
        return rows
    again_total, again = _read_pages(client, url, feature=feature, source=source)
    ids = _row_ids(again)
    if ids is not None and len(again) == again_total:
        return again
    if ids is None or again_total != total or len(again) > total or ids != _row_ids(rows):
        raise RuntimeError(f"TMDb {feature} ({source}) read incomplete ({len(again)}/{again_total})")
    cw_log("TMDB", feature, "info", "count_gap", source=source, total=total, rows=len(again))
    return again


__all__ = [
    "as_int",
    "key_of",
    "year_from_date",
    "iso_z_from_tmdb",
    "tmdb_id_from_item",
    "pick_media_type",
    "pick_watchlist_media_type",
    "unresolved_item",
    "external_ids",
    "enrich_ids_dict",
    "resolve_tmdb_id",
    "account_rows",
]
