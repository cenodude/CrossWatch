# cw_platform/id_map.py
# ID Mapping and Canonical Keys
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from itertools import chain
from typing import Any

from cw_platform import capture_mode

# Policy
ID_KEYS: tuple[str, ...] = (
    "tmdb",
    "imdb",
    "tvdb",
    "trakt",
    "simkl",
    "mal",
    "anilist",
    "kitsu",
    "anidb",
    "plex",
    "jellyfin",
    "mdblist",
    "wetrakr",
    "emby",
    "guid",
    "slug",
)
KIND_SCOPED_ID_KEYS: tuple[str, ...] = ("tmdb", "tvdb", "trakt", "wetrakr", "slug")
KEY_PRIORITY: tuple[str, ...] = (
    "tmdb",
    "imdb",
    "tvdb",
    "trakt",
    "mal",
    "anilist",
    "kitsu",
    "anidb",
    "simkl",
    "wetrakr",
    "plex",
    "guid",
    "slug",
)

_CAPTURE_PROVIDER_TO_IDKEY: dict[str, str] = {
    "TRAKT": "trakt",
    "SIMKL": "simkl",
    "MDBLIST": "mdblist",
    "TMDB": "tmdb",
    "PLEX": "plex",
    "JELLYFIN": "jellyfin",
    "EMBY": "emby",
    "ANILIST": "anilist",
    "WETRAKR": "wetrakr",
}

def _capture_prefer_id_key() -> str | None:
    prov = capture_mode.provider()
    if not prov:
        return None
    return _CAPTURE_PROVIDER_TO_IDKEY.get(prov)

__all__ = [
    "ID_KEYS",
    "KIND_SCOPED_ID_KEYS",
    "KEY_PRIORITY",
    "ids_from",
    "ids_from_guid",
    "ids_from_jellyfin_providerids",
    "merge_ids",
    "coalesce_ids",
    "canonical_key",
    "migrate_media_key",
    "migrate_media_index",
    "migrate_media_records",
    "keys_for_item",
    "typed_keys_for_item",
    "unified_keys_from_ids",
    "any_key_overlap",
    "minimal",
    "movie_part",
    "part_fragment",
    "has_external_ids",
    "preferred_id_key",
]

# utils
_CLEAN_SENTINELS = {"none", "null", "nan", "undefined", "unknown", "0", ""}


def _norm_str(v: Any) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return s or None


def _norm_type(t: Any) -> str:
    x = (str(t or "")).strip().lower()
    if x in ("movies", "movie"):
        return "movie"
    if x in ("shows", "show", "series", "tv"):
        return "show"
    if x in ("seasons", "season"):
        return "season"
    if x in ("episodes", "episode"):
        return "episode"
    return x or "movie"


_MINIMAL_FIELDS: tuple[str, ...] = (
    "watched",
    "watched_at",
    "rating",
    "rated_at",
    "season",
    "episode",
    "series_title",
    "progress_ms",
    "progress_percent",
    "duration_ms",
    "progress_at",
    "progress_at_source",
    "collected_at",
    "format",
    "media_info",
    "copies",
    "media_paths",
)
REVIEW_FIELD = "_cw_review"
_MINIMAL_ID_FIELDS: tuple[str, ...] = (
    "_trakt_history_id",
    "trakt_history_id",
    "history_id",
    "provider_event_id",
    "_publicmetadb_history_id",
    "_simkl_history_id",
    "_simkl_rewatch_id",
    "rewatch_id",
    "is_rewatch",
    "rewatch_status",
    "simkl_bucket",
    "anime_type",
    "watch_status",
    "_cw_watched_state",
    "_simkl_episode_number",
    "_cw_episode_order",
    "_floppy_consumption_id",
    "consumption_id",
    "_history_id",
    "_floppy_list_item_id",
    "_scrob_history_id",
    "_scrob_media_id",
    "_scrob_list_id",
    "_scrob_list_item_id",
    "_flicklist_fldb",
    "_flicklist_history_id",
    "_wetrakr_history_id",
    "_wetrakr_watched_at_unknown",
    "_movieparadise_media_id",
    "_movieparadise_play_id",
    "_bingebase_id",
    "_bingebase_play_id",
    "_flicklist_playback_id",
    "_flicklist_list_id",
    "_stremio_record_id",
    "_stremio_record_namespace",
    "_stremio_drop_reason",
    "_stremio_watched_at_fallback",
    "_stremio_watched_at_source",
    "_floppy_season",
    "_floppy_episode",
    "_floppy_tmdb_id",
    "_cw_event_key",
    "_cw_rewatch_sync",
    "_cw_anime_map",
    "_cw_anime_aliases",
    REVIEW_FIELD,
)
_MINIMAL_NAMES = _MINIMAL_FIELDS + _MINIMAL_ID_FIELDS
_MINIMAL_RANK = {name: rank for rank, name in enumerate(_MINIMAL_NAMES)}
_ID_RANK = {name: rank for rank, name in enumerate(ID_KEYS)}
_NUMERIC_ID_KEYS = frozenset({"tmdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu", "anidb", "plex", "jellyfin", "emby"})


def _normalize_id(key: str, val: Any) -> str | None:
    if val is None:
        return None
    if type(val) is not str and isinstance(val, (Mapping, list, tuple, set)):
        return None
    k = (key or "").lower().strip()
    s = _norm_str(val)
    if not s:
        return None
    if s.lower() in _CLEAN_SENTINELS:
        return None

    if k == "mdblist":
        return s.lower()

    if k in _NUMERIC_ID_KEYS:
        if s.isdigit():
            return s
        digits = re.sub(r"\D+", "", s)
        return digits or None

    if k == "imdb":
        s = s.lower()
        if s.startswith("tt") and s[2:].isdigit():
            return s
        m = re.search(r"(tt\d+)", s)
        if m:
            return m.group(1)
        digits = re.sub(r"\D+", "", s)
        return f"tt{digits}" if digits else None

    if k == "slug":
        return s.lower()

    if k == "guid":
        return s

    return s


# GUID to ID
_GUID_PATTERNS: tuple[tuple[re.Pattern, str], ...] = (
    # com.plexapp agents
    (re.compile(r"com\.plexapp\.agents\.imdb://(?P<imdb>tt\d+)", re.I), "imdb"),
    (re.compile(r"com\.plexapp\.agents\.themoviedb://(?P<tmdb>\d+)", re.I), "tmdb"),
    (re.compile(r"com\.plexapp\.agents\.thetvdb://(?P<tvdb>\d+)", re.I), "tvdb"),
    # generic schemes
    (re.compile(r"imdb://(?:title/)?(?P<imdb>tt\d+)", re.I), "imdb"),
    (re.compile(r"tmdb://(?:(?:movie|show|tv)/)?(?P<tmdb>\d+)", re.I), "tmdb"),
    (re.compile(r"tvdb://(?:(?:series|show|tv)/)?(?P<tvdb>\d+)", re.I), "tvdb"),
    (re.compile(r"^plex://", re.I), "guid"),
)


def ids_from_guid(guid: str | None) -> dict[str, str]:
    out: dict[str, str] = {}
    g = _norm_str(guid)
    if not g:
        return out
    for rx, label in _GUID_PATTERNS:
        m = rx.search(g)
        if not m:
            continue
        if label in ("tmdb", "imdb", "tvdb"):
            raw = m.groupdict().get(label)
            norm = _normalize_id(label, raw)
            if norm:
                out[label] = norm
        elif label == "guid":
            out["guid"] = g
    return out


def ids_from_jellyfin_providerids(provider_ids: Mapping[str, Any] | None) -> dict[str, str]:
    """Normalize Jellyfin ProviderIds into CrossWatch id keys."""
    if not isinstance(provider_ids, Mapping):
        return {}
    remapped = {
        "imdb": provider_ids.get("Imdb") or provider_ids.get("IMDb") or provider_ids.get("imdb"),
        "tmdb": provider_ids.get("Tmdb") or provider_ids.get("TMDb") or provider_ids.get("tmdb"),
        "tvdb": provider_ids.get("Tvdb") or provider_ids.get("TVDb") or provider_ids.get("tvdb"),
    }
    return coalesce_ids(remapped)


# Collect and merge
def coalesce_ids(*many: Mapping[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for ids in many:
        if not ids:
            continue
        if type(ids) is dict:
            if len(ids) < 8:
                ranks = [_ID_RANK[k] for k in ids if k in _ID_RANK]
                if len(ranks) > 1:
                    ranks.sort()
                for rank in ranks:
                    k = ID_KEYS[rank]
                    v = ids[k]
                    if v is None or v == "":
                        continue
                    n = _normalize_id(k, v)
                    if n:
                        out[k] = n
                continue
        elif not isinstance(ids, Mapping):
            continue
        for k in ID_KEYS:
            v = ids.get(k)
            if v is None or v == "":
                continue
            n = _normalize_id(k, v)
            if n:
                out[k] = n
    return out


def _in_id_order(ids: dict[str, str]) -> dict[str, str]:
    if len(ids) < 2:
        return ids
    last = -1
    for k in ids:
        rank = _ID_RANK[k]
        if rank < last:
            return {k: ids[k] for k in ID_KEYS if k in ids}
        last = rank
    return ids


def ids_from(item: Mapping[str, Any]) -> dict[str, str]:
    base = item.get("ids")
    if type(base) is not dict and not isinstance(base, Mapping):
        base = {}
    top: dict[str, Any] = {}
    if type(item) is dict and len(item) < 16:
        for name in item:
            if name in _ID_RANK:
                v = item[name]
                if v is not None:
                    top[ID_KEYS[_ID_RANK[name]]] = v
    else:
        for k in ID_KEYS:
            v = item.get(k)
            if v is not None:
                top[k] = v
    guid_val = item.get("guid") or base.get("guid")
    from_guid = ids_from_guid(str(guid_val)) if guid_val else {}
    return coalesce_ids(top, base, from_guid)


def merge_ids(old: Mapping[str, Any] | None, new: Mapping[str, Any] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    old = dict(old or {})
    new = dict(new or {})

    for k in KEY_PRIORITY:
        ov = old.get(k)
        v = _normalize_id(k, ov) if ov is not None else None
        if not v:
            nv = new.get(k)
            v = _normalize_id(k, nv) if nv is not None else None
        if v:
            out[k] = v

    for k, v in chain(old.items(), new.items()):
        if k not in out or not out[k]:
            n = _normalize_id(k, v)
            if n:
                out[k] = n

    return {k: v for k, v in out.items() if v}


# C-keys
def _title_year_key(item: Mapping[str, Any]) -> str | None:
    t = _norm_str(item.get("title"))
    y = _norm_str(item.get("year")) or ""
    typ = _norm_type(item.get("type"))
    if not t:
        return None
    # Prefer stable cross-provider matching when we only have title/year.
    # Most providers treat anime as "show", so we do the same for this fallback key.
    typ_key = "show" if typ == "anime" else typ
    return f"{typ_key}|title:{t.lower()}|year:{y}"


def _best_id_key(idmap: Mapping[str, str]) -> str | None:
    prefer = _capture_prefer_id_key()
    if prefer:
        v_pref = idmap.get(prefer)
        if v_pref:
            return f"{prefer}:{v_pref}".lower()
    for k in KEY_PRIORITY:
        v = idmap.get(k)
        if v:
            return f"{k}:{v}".lower()
    return None


def _show_id_from(item: Mapping[str, Any]) -> str | None:
    show_ids = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else None
    if show_ids:
        kid = _best_id_key(coalesce_ids(show_ids))
        if kid:
            return kid
    return _best_id_key(ids_from(item))


def _se_fragment(item: Mapping[str, Any]) -> str | None:
    s = item.get("season") if item.get("season") is not None else item.get("season_number")
    e = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
    try:
        s = int(s) if s is not None else None
        e = int(e) if e is not None else None
    except Exception:
        return None
    if s is None:
        return None
    if item and _norm_type(item.get("type")) == "season":
        return f"#season:{s}"
    if e is None:
        return None
    return f"#s{str(s).zfill(2)}e{str(e).zfill(2)}"


def movie_part(item: Mapping[str, Any]) -> int | None:
    if _norm_type(item.get("type")) != "movie":
        return None
    part = item.get("part")
    if isinstance(part, bool) or not isinstance(part, int) or part < 1:
        return None
    return part


def kind_suffixes(id_key: Any, typ: str) -> tuple[str, ...]:
    key = str(id_key).lower()
    if typ not in ("show", "anime") or key not in KIND_SCOPED_ID_KEYS:
        return ("",)
    return ("#show",) if typ == "show" or key == "tmdb" else ("", "#show")


def match_order(tokens: set[str], typ: str) -> Iterable[str]:
    if typ != "anime":
        return tokens
    return sorted(tokens, key=lambda token: (token.partition(":")[0] in KIND_SCOPED_ID_KEYS, not token.endswith("#show"), token))


def part_fragment(item: Mapping[str, Any]) -> str:
    part = movie_part(item)
    return f"#part:{part}" if part else ""


def canonical_key(item: Mapping[str, Any]) -> str:
    typ = _norm_type(item.get("type"))
    if typ in ("season", "episode"):
        show_id = _show_id_from(item)
        frag = _se_fragment(item)
        if show_id and frag:
            return f"{show_id}{frag}".lower()
    idkey = _best_id_key(ids_from(item))
    if idkey:
        if typ in ("show", "anime") and idkey.startswith("tmdb:"):
            return f"{idkey}#show"
        return f"{idkey}{part_fragment(item)}"
    ty = _title_year_key(item)
    return f"{ty}{part_fragment(item)}" if ty else "unknown:"


def migrate_media_key(key: str, item: Mapping[str, Any]) -> str:
    base, sep, event = str(key or "").partition("@")
    if _norm_type(item.get("type")) in ("show", "anime"):
        tmdb = ids_from(item).get("tmdb")
        if tmdb and base.lower() == f"tmdb:{tmdb}":
            return f"{base}#show{sep}{event}"
    return str(key or "") or canonical_key(item)


def migrate_media_index(index: Any) -> dict[str, Any]:
    if not isinstance(index, Mapping):
        return {}
    out: dict[str, Any] = {}
    for key, value in index.items():
        previous = str(key)
        current = migrate_media_key(previous, value) if isinstance(value, Mapping) else previous
        if current not in out or current == previous:
            out[current] = value
    return out


def migrate_media_records(records: Any, *fields: str) -> dict[str, Any]:
    if not isinstance(records, Mapping):
        return {}
    out: dict[str, Any] = {}
    for key, record in records.items():
        previous = str(key)
        item = next((record[f] for f in fields if isinstance(record, Mapping) and isinstance(record.get(f), Mapping)), None)
        current = migrate_media_key(previous, item) if item is not None else previous
        if current not in out or current == previous:
            out[current] = record
    return out


def unified_keys_from_ids(idmap: Mapping[str, Any]) -> set[str]:
    out: set[str] = set()
    for k in ID_KEYS:
        n = _normalize_id(k, idmap.get(k))
        if n:
            out.add(f"{k}:{n}".lower())
    return out


def keys_for_item(item: Mapping[str, Any]) -> set[str]:
    out = unified_keys_from_ids(ids_from(item))
    ty = _title_year_key(item)
    if ty:
        out.add(ty)
    typ = _norm_type(item.get("type"))
    if typ in ("season", "episode"):
        sid = _show_id_from(item)
        frag = _se_fragment(item)
        if sid and frag:
            out.add(f"{sid}{frag}".lower())
    frag = part_fragment(item)
    return {f"{key}{frag}" for key in out} if frag else out


def typed_keys_for_item(item: Mapping[str, Any]) -> set[str]:
    keys = keys_for_item(item)
    if _norm_type(item.get("type")) not in ("show", "anime"):
        return keys
    return {f"{key}#show" if key.startswith("tmdb:") and "#" not in key else key for key in keys}


def episode_own_ids(ids: Mapping[str, Any] | None, show_ids: Mapping[str, Any] | None) -> dict[str, Any]:
    show = {str(k).lower(): str(v).strip().lower() for k, v in (show_ids or {}).items() if v not in (None, "")}
    return {
        k: v for k, v in (ids or {}).items()
        if v not in (None, "") and show.get(str(k).lower()) != str(v).strip().lower()
    }


def any_key_overlap(a: Iterable[str], b: Iterable[str]) -> bool:
    sa, sb = set(a or []), set(b or [])
    return bool(sa and sb and not sa.isdisjoint(sb))


def minimal(item: Mapping[str, Any]) -> dict[str, Any]:
    ids = ids_from(item)
    typ = _norm_type(item.get("type"))
    out: dict[str, Any] = {
        "type": typ,
        "title": item.get("title"),
        "year": item.get("year"),
        "ids": _in_id_order(ids),
    }
    known: list[int] | None = None
    if type(item) is dict and len(item) < 40:
        known = [_MINIMAL_RANK[name] for name in item if name in _MINIMAL_RANK]
        if len(known) > 1:
            known.sort()
        for rank in known:
            if rank >= len(_MINIMAL_FIELDS):
                break
            name = _MINIMAL_NAMES[rank]
            out[name] = item[name]
    else:
        for opt in _MINIMAL_FIELDS:
            if opt in item:
                out[opt] = item.get(opt)
    part = movie_part(item)
    if part:
        out["part"] = part

    if known is not None:
        for rank in known:
            if rank < len(_MINIMAL_FIELDS):
                continue
            name = _MINIMAL_NAMES[rank]
            value = item[name]
            if value not in (None, ""):
                out[name] = value
    else:
        for opt in _MINIMAL_ID_FIELDS:
            if opt in item and item.get(opt) not in (None, ""):
                out[opt] = item.get(opt)

    abs_raw = item.get("_trakt_number_abs")
    if isinstance(abs_raw, (int, str)) and str(abs_raw).strip():
        try:
            abs_no = int(abs_raw)
            if abs_no > 0:
                out["_trakt_number_abs"] = abs_no
        except Exception:
            pass

    # Preserve internal flags needed by orchestrator blocklist logic.
    try:
        if bool(item.get("_cw_marked")):
            out["_cw_marked"] = True
    except Exception:
        pass

    if typ in ("season", "episode"):
        sids_raw = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else None
        if sids_raw:
            sids = coalesce_ids(sids_raw)
            if sids:
                out["show_ids"] = _in_id_order(sids)
    return out


# Helpers
def has_external_ids(obj: Mapping[str, Any]) -> bool:
    ids = ids_from(obj) if "ids" in obj or "guid" in obj else obj
    return any(ids.get(k) for k in ("tmdb", "imdb", "tvdb"))


def preferred_id_key(obj: Mapping[str, Any]) -> str | None:
    ids = ids_from(obj) if "ids" in obj or "guid" in obj else obj
    return _best_id_key(ids)  # type: ignore[arg-type]
