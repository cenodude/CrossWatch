# services/dashboard_widgets.py
# CrossWatch - Main dashboard media widgets
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from datetime import datetime, timezone
import heapq
import re
from collections.abc import Iterable, Mapping
from typing import Any

from services.activity import DEFAULT_LIMIT as ACTIVITY_DEFAULT_LIMIT
from services.activity import list_events
from cw_platform.provider_instances import normalize_instance_id, provider_display_key

try:
    from _logging import log as _cw_log
except Exception:  # pragma: no cover
    _cw_log = None


_DEFAULT_INSTANCE = "default"
_BUILD_CONFIG: ContextVar[Mapping[str, Any] | None] = ContextVar("dashboard_widgets_config", default=None)
_HISTORY_BUCKET_SECONDS = 300
_METADATA_MANAGER: Any | None = None
_METADATA_MANAGER_FAILED = False
_ID_KEYS = (
    "tmdb",
    "imdb",
    "tvdb",
    "trakt",
    "simkl",
    "anilist",
    "mal",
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
_SERVER_SCOPED_ID_KEYS = frozenset({"plex", "jellyfin", "emby", "guid"})

_SHOW_ID_ALIASES = {
    "tmdb_show": "tmdb",
    "imdb_show": "imdb",
    "tvdb_show": "tvdb",
    "trakt_show": "trakt",
}
_EPISODE_CODE_RE = re.compile(r"^S\d{1,3}E\d{1,4}$", re.IGNORECASE)


def _as_dict(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def _as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(float(text))
    except Exception:
        return None


def _as_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except Exception:
        return None
    return number if number == number else None


def _nested_dict(item: Mapping[str, Any], key: str) -> dict[str, Any]:
    return _as_dict(item.get(key))


def _merge_ids(*values: Mapping[str, Any]) -> dict[str, Any]:
    ids: dict[str, Any] = {}
    for value in values:
        for key, raw in value.items():
            if raw not in (None, "", 0, False):
                ids.setdefault(str(key), raw)
    return ids


def _iso_epoch(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    text = str(value or "").strip()
    if not text:
        return 0
    if text.isdigit():
        try:
            n = int(text)
            return n // 1000 if len(text) >= 13 else n
        except Exception:
            return 0
    try:
        return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp())
    except Exception:
        return 0


def _ids(item: Mapping[str, Any]) -> dict[str, Any]:
    ids = _as_dict(item.get("ids"))
    typ = _media_type(item)
    if typ == "movie":
        ids = _merge_ids(ids, _as_dict(_nested_dict(item, "movie").get("ids")))
    elif typ == "show":
        ids = _merge_ids(ids, _as_dict(_nested_dict(item, "show").get("ids")), _as_dict(_nested_dict(item, "series").get("ids")))
    elif typ == "episode":
        ids = _merge_ids(ids, _as_dict(_nested_dict(item, "episode").get("ids")))
    elif typ == "season":
        ids = _merge_ids(ids, _as_dict(_nested_dict(item, "season").get("ids")))

    for key in _ID_KEYS:
        value = item.get(key)
        if value not in (None, "", 0, False):
            ids.setdefault(key, value)
    show_ids = _merge_ids(_as_dict(ids.get("show_ids")), _as_dict(item.get("show_ids")))
    for source in (ids, item):
        for alias, key in _SHOW_ID_ALIASES.items():
            value = source.get(alias)
            if value not in (None, "", 0, False):
                show_ids.setdefault(key, value)
    for nested_key in ("show", "series"):
        nested_ids = _as_dict(_nested_dict(item, nested_key).get("ids"))
        show_ids = _merge_ids(show_ids, nested_ids)
    if typ == "episode" and item.get("kind") == "history_sync" and not show_ids and ids.get("cw_scope") != "episode":
        show_ids = {key: ids[key] for key in _ID_KEYS if ids.get(key)}
    if show_ids:
        ids["show_ids"] = show_ids
    return ids


def _tmdb_id(item: Mapping[str, Any], ids: Mapping[str, Any] | None = None) -> Any:
    ids = _ids(item) if ids is None else ids
    raw_show_ids = ids.get("show_ids")
    show_ids: Mapping[str, Any] = raw_show_ids if isinstance(raw_show_ids, Mapping) else {}
    if _media_type(item) in {"episode", "season"}:
        return show_ids.get("tmdb")
    return ids.get("tmdb") or show_ids.get("tmdb") or item.get("tmdb") or item.get("tmdb_id")


def _media_type(item: Mapping[str, Any]) -> str:
    raw = str(item.get("type") or item.get("media_type") or item.get("entity") or "").strip().lower()
    if raw in {"episode", "season"}:
        return raw
    if raw in {"tv", "show", "shows", "series", "anime"}:
        return "show"
    if isinstance(item.get("episode"), Mapping):
        return "episode"
    if isinstance(item.get("season"), Mapping):
        return "season"
    if isinstance(item.get("show"), Mapping) or isinstance(item.get("series"), Mapping):
        return "show"
    return "movie"


def _art_type(item: Mapping[str, Any]) -> str:
    return "movie" if _media_type(item) == "movie" else "tv"


def _rating_value(item: Mapping[str, Any]) -> int | float | None:
    raw = item.get("rating")
    if raw in (None, ""):
        raw = item.get("user_rating")
    if raw in (None, ""):
        return None
    try:
        n = float(raw)
    except Exception:
        return None
    if isinstance(raw, bool) or not 0 < n <= 10:
        return None
    return int(n) if n.is_integer() else n


def _text(value: Any) -> str:
    return str(value or "").strip()


def _norm_text(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", " ", str(value or "").strip().lower()).strip()


def _show_title(item: Mapping[str, Any]) -> str:
    for key in ("series_title", "show_title", "series_name", "show_name"):
        value = _text(item.get(key))
        if value:
            return value
    show = item.get("show") or item.get("series")
    if isinstance(show, Mapping):
        for key in ("title", "name", "series_title", "show_title"):
            value = _text(show.get(key))
            if value:
                return value
    return _text(show) if isinstance(show, str) else ""


def _movie_title(item: Mapping[str, Any]) -> str:
    movie = item.get("movie")
    if isinstance(movie, Mapping):
        for key in ("title", "name"):
            value = _text(movie.get(key))
            if value:
                return value
    return ""


def _season_title(item: Mapping[str, Any]) -> str:
    season = item.get("season")
    if isinstance(season, Mapping):
        return _text(season.get("title") or season.get("name"))
    return ""


def _episode_title(item: Mapping[str, Any]) -> str:
    episode = item.get("episode")
    if isinstance(episode, Mapping):
        return _text(episode.get("title") or episode.get("name"))
    return ""


def _title(item: Mapping[str, Any]) -> str:
    typ = _media_type(item)
    if typ in {"episode", "season"}:
        show = _show_title(item)
        if show:
            return show
    if typ == "movie":
        return _text(item.get("title") or item.get("name") or _movie_title(item) or "Untitled")
    if typ == "show":
        return _text(item.get("title") or item.get("name") or _show_title(item) or "Untitled")
    return _text(item.get("title") or item.get("name") or _season_title(item) or _episode_title(item) or "Untitled")


def _year(item: Mapping[str, Any]) -> int | None:
    year = _as_int(item.get("year") or item.get("release_year") or item.get("series_year"))
    if year is not None:
        return year
    for nested_key in ("movie", "show", "series"):
        nested = _nested_dict(item, nested_key)
        year = _as_int(nested.get("year") or nested.get("release_year") or nested.get("series_year"))
        if year is not None:
            return year
    return None


def _season_number(item: Mapping[str, Any]) -> int | None:
    season = item.get("season")
    if isinstance(season, Mapping):
        season = season.get("number")
    if season in (None, ""):
        season = _nested_dict(item, "episode").get("season")
    return _as_int(season)


def _episode_number(item: Mapping[str, Any]) -> int | None:
    episode = item.get("episode")
    if isinstance(episode, Mapping):
        episode = episode.get("number")
    if episode in (None, ""):
        episode = item.get("number")
    return _as_int(episode)


def _episode_label(item: Mapping[str, Any]) -> str:
    season = _season_number(item)
    episode = _episode_number(item)
    if season is None or episode is None:
        return ""
    return f"S{season:02d}E{episode:02d}"


def _provider_blocks(state: Mapping[str, Any], provider: str) -> Iterable[tuple[str, Mapping[str, Any]]]:
    providers = state.get("providers") if isinstance(state.get("providers"), Mapping) else {}
    block = providers.get(provider) if isinstance(providers, Mapping) else None
    if block is None and isinstance(providers, Mapping):
        wanted = str(provider or "").strip().upper()
        for key, value in providers.items():
            if str(key or "").strip().upper() == wanted:
                block = value
                break
    if not isinstance(block, Mapping):
        return
    yield _DEFAULT_INSTANCE, block
    instances = block.get("instances")
    if isinstance(instances, Mapping):
        for instance_id, instance_block in instances.items():
            if isinstance(instance_block, Mapping):
                yield str(instance_id or _DEFAULT_INSTANCE), instance_block


def _feature_items(block: Mapping[str, Any], feature: str) -> dict[str, Any]:
    try:
        items = block[feature]["baseline"]["items"]  # type: ignore[index]
    except Exception:
        return {}
    return dict(items) if isinstance(items, Mapping) else {}

_RATING_TIME_KEYS = ("rated_at", "ratedAt", "user_rated_at", "user_ratedAt")
_UPDATE_TIME_KEYS = ("updated_at", "updatedAt")

def _rating_time(item: Mapping[str, Any]) -> Any:
    for key in _RATING_TIME_KEYS:
        value = item.get(key)
        if _iso_epoch(value):
            return value
    return ""


def _rating_epoch(item: Mapping[str, Any]) -> int:
    value = _rating_time(item)
    return _iso_epoch(value) if value else 0



def _update_epoch(item: Mapping[str, Any]) -> int:
    for key in _UPDATE_TIME_KEYS:
        value = item.get(key)
        ts = _iso_epoch(value)
        if ts:
            return ts
    return 0

def _unwrap_rating_item(value: Any) -> dict[str, Any]:
    item = _as_dict(value)
    nested = _as_dict(item.get("item"))
    if nested:
        merged = dict(nested)
        for key in ("rating", "user_rating", *_RATING_TIME_KEYS, *_UPDATE_TIME_KEYS):
            if item.get(key) not in (None, ""):
                merged[key] = item[key]
        return merged
    return item


def _unwrap_history_item(value: Any) -> dict[str, Any]:
    item = _as_dict(value)
    nested = _as_dict(item.get("item"))
    if nested:
        merged = dict(nested)
        for key in ("watched_at", "watchedAt", "viewed_at", "captured_at"):
            if item.get(key) not in (None, ""):
                merged[key] = item[key]
        return merged
    return item


def _canonical_key(raw_key: str, item: Mapping[str, Any]) -> str:
    ids = _ids(item)
    for key in ("tmdb", "imdb", "tvdb", "trakt", "simkl", "anilist", "mal", "wetrakr"):
        value = ids.get(key)
        if value not in (None, "", 0, False):
            if key == "tmdb" and _media_type(item) == "show":
                return f"{key}:{value}#show"
            return f"{key}:{value}"
    return str(raw_key or _title(item)).strip().lower()


def _history_key(raw_key: str, item: Mapping[str, Any], ids: Mapping[str, Any] | None = None) -> str:
    ids = _ids(item) if ids is None else ids
    raw_show_ids = ids.get("show_ids")
    show_ids: Mapping[str, Any] = raw_show_ids if isinstance(raw_show_ids, Mapping) else {}
    identity_ids = show_ids if _media_type(item) in {"episode", "season"} and show_ids else ids
    base = ""
    for key in _ID_KEYS:
        value = identity_ids.get(key)
        if value not in (None, "", 0, False):
            base = f"{key}:{value}"
            break
    if not base:
        base = str(raw_key or _title(item)).strip().lower()
    return ":".join(
        [
            _media_type(item),
            base,
            "" if _season_number(item) is None else str(_season_number(item)),
            "" if _episode_number(item) is None else str(_episode_number(item)),
            str(_history_sort_epoch(item) or _history_key_epoch(raw_key)),
        ]
    )



def _history_sort_epoch(item: Mapping[str, Any]) -> int:
    for key in ("captured_at", "watched_at", "watchedAt", "viewed_at"):
        ts = _iso_epoch(item.get(key))
        if ts:
            return ts
    return 0


def _history_key_epoch(raw_key: str) -> int:
    suffix = str(raw_key or "").rsplit("@", 1)[-1]
    return _iso_epoch(suffix) if suffix != raw_key else 0


def _time_bucket(value: Any) -> int:
    epoch = _as_int(value) or 0
    return int(epoch // _HISTORY_BUCKET_SECONDS) if epoch > 0 else 0


def _episode_still_url(item: Mapping[str, Any], *, size: str) -> str:
    if _media_type(item) != "episode":
        return ""
    tmdb = _tmdb_id(item)
    season = _season_number(item)
    episode = _episode_number(item)
    if tmdb in (None, "", 0, False) or season is None or episode is None:
        return ""
    return f"/art/tmdb/tv/{tmdb}?fallback=2&kind=still&season={season}&episode={episode}&size={size}&artv=2"


def _resolved_art_type(item: Mapping[str, Any], tmdb: Any) -> str:
    requested = _art_type(item)
    if _media_type(item) == "episode":
        return requested
    try:
        from api.metaAPI import _resolve_entity

        ids = _ids(item)
        resolved = _resolve_entity(
            "movie" if requested == "movie" else "show",
            tmdb,
            title=_title(item),
            year=_year(item),
            imdb_id=ids.get("imdb"),
            tvdb_id=ids.get("tvdb"),
        )
    except Exception:
        return requested
    return "movie" if resolved == "movie" else "tv"


def _poster_url(item: Mapping[str, Any], *, size: str = "w342", episode_still: bool = False) -> str:
    if episode_still:
        still = _episode_still_url(item, size=size)
        if still:
            return still
    tmdb = _tmdb_id(item)
    if tmdb in (None, "", 0, False):
        return ""
    kind = _resolved_art_type(item, tmdb)
    return f"/art/tmdb/{kind}/{tmdb}?fallback=2&size={size}{_art_choice(kind, tmdb)}"


def _config() -> Mapping[str, Any]:
    config = _BUILD_CONFIG.get()
    if config is not None:
        return config
    from cw_platform.config_base import load_config

    return load_config() or {}


def _art_version() -> str:
    try:
        from providers.metadata._meta_FANART import art_version

        return art_version(_config())
    except Exception:
        return "t"


def _art_choice(kind: str, tmdb: Any) -> str:
    try:
        from services.artwork_choices import revision

        rev = revision(kind, tmdb)
    except Exception:
        rev = ""
    return f"&ov={rev}" if rev else ""


def _grid_art_url(item: Mapping[str, Any], *, size: str = "w300") -> str:
    still = _episode_still_url(item, size=size)
    if still:
        return still
    tmdb = _tmdb_id(item)
    if tmdb in (None, "", 0, False):
        return ""
    kind = _resolved_art_type(item, tmdb)
    return f"/art/tmdb/{kind}/{tmdb}?fallback=2&kind=backdrop&av={_art_version()}&size={size}{_art_choice(kind, tmdb)}"


def _cover_url(item: Mapping[str, Any], *, size: str = "w342") -> str:
    return _poster_url(item, size=size, episode_still=False)


def _metadata_manager() -> Any | None:
    global _METADATA_MANAGER, _METADATA_MANAGER_FAILED
    if _METADATA_MANAGER is not None:
        return _METADATA_MANAGER
    if _METADATA_MANAGER_FAILED:
        return None
    try:
        import crosswatch as CW  # type: ignore

        manager = getattr(CW, "_METADATA", None)
        if manager is not None:
            _METADATA_MANAGER = manager
            return manager
    except Exception:
        pass
    try:
        from cw_platform.config_base import load_config, save_config
        from cw_platform.metadata import MetadataManager

        _METADATA_MANAGER = MetadataManager(load_config, save_config)
        return _METADATA_MANAGER
    except Exception:
        _METADATA_MANAGER_FAILED = True
        return None


def _metadata_lookup_ids(row: Mapping[str, Any]) -> dict[str, Any]:
    ids = _ids(row)
    out: dict[str, Any] = {}
    is_movie = _art_type(row) == "movie"
    show_ids = ids.get("show_ids") if isinstance(ids.get("show_ids"), Mapping) else {}
    child = _media_type(row) in {"episode", "season"}
    source = show_ids if child or (not is_movie and show_ids) else ids
    for key in _ID_KEYS:
        value = source.get(key) if isinstance(source, Mapping) else None
        if value not in (None, "", 0, False):
            out[key] = value
    title = _show_title(row) if child else _text(row.get("title"))
    if title and not (child and _looks_like_episode_code(title)):
        out["title"] = title
    year = _as_int(row.get("year"))
    if is_movie and year is not None:
        out["year"] = str(year)
    return out


def _resolve_show_art_ids(row: dict[str, Any]) -> None:
    typ = _media_type(row)
    if typ not in {"episode", "season"} or _tmdb_id(row):
        return
    ids = _ids(row)
    show_ids = dict(ids.get("show_ids") or {})
    try:
        from providers.scrobble._show_tmdb import show_tmdb_id

        tmdb = show_tmdb_id(_config(), show_ids, ids if typ == "episode" else {})
    except Exception:
        return
    if tmdb:
        show_ids["tmdb"] = tmdb
        row["ids"] = {**ids, "show_ids": show_ids}
        row["tmdb"] = tmdb


def _looks_like_episode_code(value: Any) -> bool:
    return bool(_EPISODE_CODE_RE.match(str(value or "").strip()))


def _resolve_episode_show_title(row: dict[str, Any]) -> None:
    if _media_type(row) != "episode":
        return
    if not _looks_like_episode_code(row.get("title")):
        return
    ids = _metadata_lookup_ids(row)
    ids.pop("title", None)
    if not any(ids.get(key) for key in ("tmdb", "imdb", "tvdb", "trakt")):
        return
    manager = _metadata_manager()
    if manager is None:
        return
    try:
        res = manager.resolve(
            entity="show",
            ids=ids,
            need={"title": True, "ids": True},
            strategy="first_success",
        ) or {}
    except Exception:
        return
    title = _text(res.get("title") or res.get("name"))
    if not title or _looks_like_episode_code(title):
        return
    row["title"] = title
    row["series_title"] = title


def _art_debug(row: dict[str, Any], reason: str, **fields: Any) -> None:
    row["art_reason"] = reason
    try:
        if _cw_log is None:
            return
        _cw_log(
            f"dashboard art {reason}",
            level="DEBUG",
            module="DASH",
            extra={
                "title": row.get("title"),
                "type": row.get("type"),
                "reason": reason,
                **{k: v for k, v in fields.items() if v not in (None, "", [], {})},
            },
        )
    except Exception:
        return


def _anime_art_ids(row: Mapping[str, Any], ids: Mapping[str, Any]) -> dict[str, str]:
    if _art_type(row) != "movie":
        show_ids = _ids(row).get("show_ids")
        ids = {**dict(show_ids), "tmdb": ids.get("tmdb")} if isinstance(show_ids, Mapping) else {}
    if ids.get("tmdb") or not any(ids.get(key) for key in ("anidb", "mal", "anilist", "simkl", "kitsu")):
        return {}
    try:
        from cw_platform.anime_mapping import artwork_ids

        return artwork_ids(_config(), ids, media_type=_art_type(row))
    except Exception:
        return {}


def _apply_resolved_tmdb(
    row: dict[str, Any], tmdb: Any, *, size: str, episode_still: bool, backdrop_fallback: bool
) -> None:
    row["tmdb"] = tmdb
    current_ids = dict(row.get("ids") or {}) if isinstance(row.get("ids"), Mapping) else {}
    if _art_type(row) == "movie":
        current_ids.setdefault("tmdb", tmdb)
    else:
        show_ids = dict(current_ids.get("show_ids") or {}) if isinstance(current_ids.get("show_ids"), Mapping) else {}
        show_ids.setdefault("tmdb", tmdb)
        current_ids["show_ids"] = show_ids
    row["ids"] = current_ids
    row["poster"] = _grid_art_url(row, size=size) if backdrop_fallback else _poster_url(row, size=size, episode_still=episode_still)


def _resolve_missing_art(
    row: dict[str, Any], *, size: str, episode_still: bool = False, backdrop_fallback: bool = False
) -> None:
    if row.get("poster") or row.get("tmdb"):
        row["art_reason"] = "existing_tmdb"
        return
    ids = _metadata_lookup_ids(row)
    mapped = _anime_art_ids(row, ids)
    if mapped.get("tmdb"):
        _apply_resolved_tmdb(row, mapped["tmdb"], size=size, episode_still=episode_still, backdrop_fallback=backdrop_fallback)
        _art_debug(row, "anime_mapping_resolved", tmdb=mapped["tmdb"])
        return
    for key, value in mapped.items():
        ids.setdefault(key, value)
    if not ids.get("title") and not any(ids.get(key) for key in ("imdb", "tmdb")):
        _art_debug(row, "missing_lookup_identity")
        return
    manager = _metadata_manager()
    if manager is None:
        _art_debug(row, "metadata_unavailable", lookup_keys=sorted(ids.keys()))
        return
    try:
        res = manager.resolve(
            entity="movie" if _art_type(row) == "movie" else "show",
            ids=ids,
            need={"poster": True, "backdrop": False, "overview": False, "ids": True},
            strategy="first_success",
        ) or {}
    except Exception as exc:
        _art_debug(row, "metadata_error", error=str(exc), lookup_keys=sorted(ids.keys()))
        return
    resolved_ids = res.get("ids") if isinstance(res.get("ids"), Mapping) else {}
    tmdb = resolved_ids.get("tmdb") if isinstance(resolved_ids, Mapping) else None
    if tmdb in (None, "", 0, False):
        _art_debug(row, "metadata_no_tmdb", lookup_keys=sorted(ids.keys()))
        return
    _apply_resolved_tmdb(row, tmdb, size=size, episode_still=episode_still, backdrop_fallback=backdrop_fallback)
    _art_debug(row, "metadata_resolved", tmdb=tmdb)


def _ensure_art_urls(
    row: dict[str, Any], *, size: str, episode_still: bool, cover_size: str, backdrop_fallback: bool
) -> None:
    if not row.get("poster"):
        row["poster"] = (
            _grid_art_url(row, size=size) if backdrop_fallback else _poster_url(row, size=size, episode_still=episode_still)
        )
    if not row.get("cover"):
        row["cover"] = _cover_url(row, size=cover_size)


_ART_RESOLVE_WORKERS = 8
_ROW_WINDOW = 400


def _window_per_source(entries: list, window: int | None, *, rank, source_of) -> list:
    if window is None or window <= 0 or len(entries) <= window:
        return list(entries)
    buckets: dict[Any, list] = {}
    for entry in entries:
        buckets.setdefault(source_of(entry), []).append(entry)
    out: list = []
    for bucket in buckets.values():
        out.extend(heapq.nlargest(window, bucket, key=rank) if len(bucket) > window else bucket)
    return out


def _needs_metadata_lookup(row: Mapping[str, Any]) -> bool:
    if not (row.get("poster") or row.get("tmdb")):
        return True
    return _media_type(row) == "episode" and _looks_like_episode_code(row.get("title"))


def _resolve_missing_art_rows(
    rows: list[dict[str, Any]],
    *,
    size: str,
    episode_still: bool = False,
    cover_size: str = "w342",
    backdrop_fallback: bool = False,
    resolve_art_type: bool = False,
) -> list[dict[str, Any]]:
    def _resolve_row(row: dict[str, Any]) -> None:
        _resolve_show_art_ids(row)
        _resolve_episode_show_title(row)
        _resolve_missing_art(row, size=size, episode_still=episode_still, backdrop_fallback=backdrop_fallback)
        if resolve_art_type:
            row["art_type"] = _resolved_art_type(row, _tmdb_id(row))
        _ensure_art_urls(
            row, size=size, episode_still=episode_still, cover_size=cover_size, backdrop_fallback=backdrop_fallback
        )

    pending = sum(1 for row in rows if _needs_metadata_lookup(row))
    if pending > 1:
        _metadata_manager()
        config = _BUILD_CONFIG.get()

        def _resolve_in_build(row: dict[str, Any]) -> None:
            token = _BUILD_CONFIG.set(config)
            try:
                _resolve_row(row)
            finally:
                _BUILD_CONFIG.reset(token)

        with ThreadPoolExecutor(max_workers=min(_ART_RESOLVE_WORKERS, pending)) as pool:
            list(pool.map(_resolve_in_build, rows))
        return rows

    for row in rows:
        _resolve_row(row)
    return rows


def _provider_ref(provider: str, instance: str) -> dict[str, str]:
    return {"provider": provider_display_key(provider), "instance": normalize_instance_id(instance)}


def _normalize_user_filter(user_filter: Mapping[str, Any] | None) -> dict[str, set[str]]:
    if not isinstance(user_filter, Mapping):
        return {}
    out: dict[str, set[str]] = {}
    for provider, raw_instances in user_filter.items():
        prov = provider_display_key(provider)
        if not prov:
            continue
        values = raw_instances if isinstance(raw_instances, list) else [raw_instances]
        instances = {normalize_instance_id(instance) for instance in values if str(instance or "").strip()}
        if instances:
            out[prov] = instances
    return out


def _endpoint_matches_user(provider: Any, instance: Any, user_filter: Mapping[str, Any] | None) -> bool:
    filt = _normalize_user_filter(user_filter)
    if not filt:
        return True
    prov = provider_display_key(provider)
    return bool(prov) and normalize_instance_id(instance) in filt.get(prov, set())


def _sources_match_user(sources: Any, user_filter: Mapping[str, Any] | None) -> bool:
    filt = _normalize_user_filter(user_filter)
    if not filt:
        return True
    if not isinstance(sources, list):
        return False
    for source in sources:
        if not isinstance(source, Mapping):
            continue
        prov = provider_display_key(source.get("provider"))
        if prov and normalize_instance_id(source.get("instance")) in filt.get(prov, set()):
            return True
    return False


def _sources_from_item(item: Mapping[str, Any], *, default_provider: str = "CROSSWATCH") -> list[dict[str, str]]:
    out: list[dict[str, str]] = []

    direct = item.get("sources")
    if isinstance(direct, list):
        for value in direct:
            provider = str(value or "").strip().upper()
            if provider:
                out.append(_provider_ref(provider, _DEFAULT_INSTANCE))

    by_provider = item.get("sources_by_provider") or item.get("sourcesByProvider")
    if isinstance(by_provider, Mapping):
        for provider, instances in by_provider.items():
            provider_key = str(provider or "").strip().upper()
            if not provider_key:
                continue
            if isinstance(instances, list) and instances:
                for instance in instances:
                    out.append(_provider_ref(provider_key, str(instance or _DEFAULT_INSTANCE)))
            else:
                out.append(_provider_ref(provider_key, _DEFAULT_INSTANCE))

    for key in ("provider", "source", "target"):
        provider = str(item.get(key) or "").strip().upper()
        if provider:
            out.append(_provider_ref(provider, str(item.get(f"{key}_instance") or _DEFAULT_INSTANCE)))

    if not out and default_provider:
        out.append(_provider_ref(default_provider, _DEFAULT_INSTANCE))

    seen: set[tuple[str, str]] = set()
    clean: list[dict[str, str]] = []
    for source in out:
        key = (source["provider"], source["instance"])
        if not key[0] or key in seen:
            continue
        seen.add(key)
        clean.append(source)
    return clean


def _rating_row(raw_key: str, item: Mapping[str, Any], sources: list[dict[str, str]]) -> dict[str, Any] | None:
    rating = _rating_value(item)
    if rating is None:
        return None
    typ = _media_type(item)
    ids = _ids(item)
    return {
        "key": _canonical_key(raw_key, item),
        "type": typ,
        "art_type": _art_type(item),
        "title": _title(item),
        "series_title": _show_title(item),
        "year": _year(item),
        "season": _season_number(item),
        "episode": _episode_number(item),
        "episode_label": _episode_label(item),
        "rating": rating,
        "rated_at": str(_rating_time(item) or ""),
        "sort_epoch": _rating_epoch(item),
        "updated_epoch": _update_epoch(item),
        "ids": ids,
        "tmdb": _tmdb_id(item, ids),
        "sources": sources,
    }


def _rating_aliases(row: Mapping[str, Any]) -> list[str]:
    title = _norm_text(row.get("title"))
    typ = str(row.get("type") or "").strip().lower() or "movie"
    season = _as_int(row.get("season"))
    episode = _as_int(row.get("episode"))
    year = _as_int(row.get("year"))
    aliases = _media_id_aliases("rating", row)
    if not title:
        return aliases
    if typ == "episode" and season is not None and episode is not None:
        aliases.append(f"rating|episode|{title}|s{season}|e{episode}")
    elif typ == "season" and season is not None:
        aliases.append(f"rating|season|{title}|s{season}")
    else:
        aliases.append(f"rating|{typ}|{title}|y{year or ''}")
    return aliases


def _id_alias_value(value: Any) -> str:
    return str(value or "").strip().lower()


def _media_id_aliases(prefix: str, row: Mapping[str, Any], *, bucket: int | None = None) -> list[str]:
    ids = _ids(row)
    typ = str(row.get("type") or "").strip().lower() or "movie"
    season = _as_int(row.get("season"))
    episode = _as_int(row.get("episode"))
    source = ids
    suffix = ""
    if typ == "episode":
        show_ids = ids.get("show_ids") if isinstance(ids.get("show_ids"), Mapping) else {}
        source = show_ids or ids
        if season is None or episode is None:
            return []
        suffix = f"|s{season}|e{episode}"
    elif typ == "season":
        show_ids = ids.get("show_ids") if isinstance(ids.get("show_ids"), Mapping) else {}
        source = show_ids or ids
        if season is None:
            return []
        suffix = f"|s{season}"
    aliases: list[str] = []
    local: list[str] = []
    show_scope = typ in {"episode", "season", "show"}
    if isinstance(source, Mapping):
        for key in _ID_KEYS:
            if key == "slug":
                continue
            value = _id_alias_value(source.get(key))
            if not value:
                continue
            base = f"{prefix}|id|{typ}|{key}:{value}{suffix}"
            target = local if show_scope and key in _SERVER_SCOPED_ID_KEYS else aliases
            if bucket is not None:
                target.append(f"{base}|b{bucket}")
            target.append(base)
    return aliases or local


def _history_id_aliases(row: Mapping[str, Any], *, bucket: int) -> list[str]:
    return _media_id_aliases("history", row, bucket=bucket)


def _merged_row_ids(dst: Mapping[str, Any], src: Mapping[str, Any]) -> dict[str, Any]:
    dst_ids = _as_dict(dst.get("ids"))
    src_ids = _as_dict(src.get("ids"))
    merged = _merge_ids(dst_ids, src_ids)
    dst_show = dst_ids.get("show_ids") if isinstance(dst_ids.get("show_ids"), Mapping) else {}
    src_show = src_ids.get("show_ids") if isinstance(src_ids.get("show_ids"), Mapping) else {}
    show_ids = _merge_ids(_as_dict(dst_show), _as_dict(src_show))
    if show_ids:
        merged["show_ids"] = show_ids
    return merged


def _copy_richer_media_fields(dst: dict[str, Any], src: Mapping[str, Any]) -> None:
    merged_ids = _merged_row_ids(dst, src)
    if merged_ids:
        dst["ids"] = merged_ids
    for key in ("tmdb", "poster", "cover", "ids", "series_title"):
        if not dst.get(key) and src.get(key):
            dst[key] = src[key]
    if not dst.get("art_type") and src.get("art_type"):
        dst["art_type"] = src["art_type"]
    if not dst.get("year") and src.get("year"):
        dst["year"] = src["year"]


def _merge_sources(dst: dict[str, Any], src: Mapping[str, Any]) -> None:
    dst_sources = dst.setdefault("sources", [])
    for source in src.get("sources") or []:
        if source not in dst_sources:
            dst_sources.append(source)


def _merge_media_row(prev: Mapping[str, Any], row: Mapping[str, Any], *, sort_key: str) -> dict[str, Any]:
    prev_row = dict(prev)
    next_row = dict(row)
    _merge_sources(prev_row, next_row)
    _merge_sources(next_row, prev_row)
    if int(next_row.get(sort_key) or 0) >= int(prev_row.get(sort_key) or 0):
        chosen = next_row
        other = prev_row
    else:
        chosen = prev_row
        other = next_row
    _copy_richer_media_fields(chosen, other)
    return chosen


def _keep_media_row(kept: Mapping[str, Any], other: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(kept)
    _merge_sources(out, other)
    _copy_richer_media_fields(out, other)
    return out


_RATING_TRACKER_FLAG = "_tracker_rating"


def _merge_rating_row(prev: Mapping[str, Any], row: Mapping[str, Any]) -> dict[str, Any]:
    prev_row = dict(prev)
    next_row = dict(row)
    prev_tracker = bool(prev_row.get(_RATING_TRACKER_FLAG))
    next_tracker = bool(next_row.get(_RATING_TRACKER_FLAG))
    if prev_tracker == next_tracker:
        if _rating_value(prev_row) == _rating_value(next_row):
            prev_epoch = int(prev_row.get("sort_epoch") or 0)
            next_epoch = int(next_row.get("sort_epoch") or 0)
            if prev_epoch > 0 and next_epoch > 0 and prev_epoch != next_epoch:
                chosen, other = (prev_row, next_row) if prev_epoch < next_epoch else (next_row, prev_row)
                _merge_sources(chosen, other)
                _copy_richer_media_fields(chosen, other)
                return chosen
        return _merge_media_row(prev_row, next_row, sort_key="sort_epoch")
    chosen, other = (prev_row, next_row) if prev_tracker else (next_row, prev_row)
    _merge_sources(chosen, other)
    _copy_richer_media_fields(chosen, other)
    if not chosen.get("type") and other.get("type"):
        chosen["type"] = other["type"]
    return chosen


def _tracker_feature_items(kind: str) -> dict[str, Any]:
    try:
        from services.editor import load_state

        data = load_state(kind)  # type: ignore[arg-type]
    except Exception:
        return {}
    items = data.get("items") if isinstance(data, Mapping) else {}
    return dict(items) if isinstance(items, Mapping) else {}


def latest_ratings_widget(
    state: Mapping[str, Any],
    *,
    limit: int = 12,
    tracker_items: Mapping[str, Any] | None = None,
    user_filter: Mapping[str, Any] | None = None,
    window: int | None = None,
) -> dict[str, Any]:
    window = window if window is not None else max(_ROW_WINDOW, min(int(limit or 12), 24) * 8)
    rows: dict[str, dict[str, Any]] = {}
    aliases: dict[str, str] = {}

    def put(row: dict[str, Any]) -> None:
        key = str(row["key"])
        match_key = key
        for alias in _rating_aliases(row):
            if alias in aliases:
                match_key = aliases[alias]
                break
        prev = rows.get(match_key)
        if prev:
            rows[match_key] = _merge_rating_row(prev, row)
        else:
            rows[match_key] = row
        for alias in _rating_aliases(rows[match_key]):
            aliases[alias] = match_key

    entries: list[tuple[tuple[int, int, str], int, str, dict[str, Any], list[dict[str, str]], bool]] = []

    def _rank(item: Mapping[str, Any]) -> tuple[int, int, str]:
        return (int(_rating_epoch(item) or 0), int(_update_epoch(item) or 0), str(_title(item) or ""))

    for raw_key, raw_item in (tracker_items or {}).items():
        item = _unwrap_rating_item(raw_item)
        if _rating_value(item) is None:
            continue
        sources = _sources_from_item(item)
        if not _sources_match_user(sources, user_filter):
            continue
        entries.append((_rank(item), len(entries), str(raw_key), item, sources, True))

    providers = state.get("providers") if isinstance(state.get("providers"), Mapping) else {}
    provider_keys = sorted({str(p).upper() for p in providers.keys()}) if isinstance(providers, Mapping) else []
    for provider in provider_keys:
        for instance, block in _provider_blocks(state, provider):
            if not _endpoint_matches_user(provider, instance, user_filter):
                continue
            ref = _provider_ref(provider, instance)
            for raw_key, raw_item in _feature_items(block, "ratings").items():
                item = _unwrap_rating_item(raw_item)
                if _rating_value(item) is None:
                    continue
                entries.append((_rank(item), len(entries), str(raw_key), item, [ref], False))

    cap = max(1, min(int(limit or 12), 24))

    def _build(selected: list) -> list[dict[str, Any]]:
        rows.clear()
        aliases.clear()
        for _rank_key, _ordinal, raw_key, item, sources, from_tracker in selected:
            row = _rating_row(raw_key, item, sources)
            if not row:
                continue
            if from_tracker:
                row[_RATING_TRACKER_FLAG] = True
            put(row)
        return sorted(
            rows.values(),
            key=lambda x: (
                int(x.get("sort_epoch") or 0),
                int(x.get("updated_epoch") or 0),
                str(x.get("title") or ""),
            ),
            reverse=True,
        )

    windowed = _window_per_source(
        entries,
        window,
        rank=lambda entry: entry[0],
        source_of=lambda entry: tuple(
            (ref.get("provider"), ref.get("instance")) for ref in (entry[4] or [])
        ),
    )
    windowed.sort(key=lambda entry: entry[1])

    items = _build(windowed)
    if len(items) < cap and len(windowed) < len(entries):
        items = _build(entries)
    selected = _resolve_missing_art_rows(
        items[:cap], size="w300", episode_still=True, backdrop_fallback=True, resolve_art_type=True
    )
    for row in selected:
        row.pop(_RATING_TRACKER_FLAG, None)
    return {"ok": True, "items": selected, "total": len(items)}


def _activity_row(event: Mapping[str, Any]) -> dict[str, Any]:
    typ = _media_type(event)
    raw_targets = event.get("targets")
    targets: list[Any] = raw_targets if isinstance(raw_targets, list) else []
    source = _provider_ref(str(event.get("source") or ""), str(event.get("source_instance") or _DEFAULT_INSTANCE))
    target_refs: list[dict[str, str]] = []
    for target in targets:
        if isinstance(target, Mapping):
            target_refs.append(_provider_ref(str(target.get("target") or ""), str(target.get("target_instance") or _DEFAULT_INSTANCE)))
    if not targets and event.get("target"):
        target_refs.append(_provider_ref(str(event.get("target") or ""), str(event.get("target_instance") or _DEFAULT_INSTANCE)))

    seen: set[tuple[str, str]] = set()
    clean_sources: list[dict[str, str]] = []
    clean_targets: list[dict[str, str]] = []
    for endpoint in [source, *target_refs]:
        key = (endpoint["provider"], endpoint["instance"])
        if not key[0] or key in seen:
            continue
        seen.add(key)
        clean_sources.append(endpoint)
        if endpoint is not source:
            clean_targets.append(endpoint)

    ids = _ids(event)
    return {
        "id": str(event.get("id") or ""),
        "key": _history_key(str(event.get("id") or ""), event, ids),
        "type": typ,
        "art_type": _art_type(event),
        "title": _title(event),
        "series_title": _show_title(event),
        "year": _year(event),
        "season": _season_number(event),
        "episode": _episode_number(event),
        "episode_label": _episode_label(event),
        "watched_at": _as_int(event.get("watched_at")) or _as_int(event.get("captured_at")) or 0,
        "captured_at": _as_int(event.get("captured_at")) or 0,
        "sort_epoch": _history_sort_epoch(event),
        "status": str(event.get("status") or "").lower(),
        "event": str(event.get("event") or "").lower(),
        "method": str(event.get("method") or "").lower(),
        "runtime_minutes": _as_float(event.get("runtime_minutes")),
        "duration_minutes": _as_float(event.get("duration_minutes")),
        "duration_ms": _as_float(event.get("duration_ms")),
        "duration": _as_float(event.get("duration")),
        "runtime": _as_float(event.get("runtime")),
        "ids": ids,
        "tmdb": _tmdb_id(event, ids),
        "source": source,
        "targets": clean_targets,
        "sources": clean_sources,
    }


def _history_state_row(raw_key: str, item: Mapping[str, Any], sources: list[dict[str, str]]) -> dict[str, Any] | None:
    fallback_watched_at = str(item.get("_stremio_watched_at_fallback") or "").strip()
    sort_epoch = 0 if fallback_watched_at else (_history_sort_epoch(item) or _history_key_epoch(raw_key))
    ids = _ids(item)
    return {
        "id": str(raw_key or ""),
        "key": _history_key(raw_key, item, ids),
        "type": _media_type(item),
        "art_type": _art_type(item),
        "title": _title(item),
        "series_title": _show_title(item),
        "year": _year(item),
        "season": _season_number(item),
        "episode": _episode_number(item),
        "episode_label": _episode_label(item),
        "watched_at": sort_epoch,
        "captured_at": 0,
        "sort_epoch": sort_epoch,
        "status": "ok",
        "event": "history_state",
        "method": "sync_state",
        "ids": ids,
        "tmdb": _tmdb_id(item, ids),
        "sources": sources,
    }


def _pair_rule_aliases(cfg: Mapping[str, Any]) -> dict[str, str]:
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.local_db import manual_policy

        policy = manual_policy.load_policy(CONFIG)
    except Exception:
        return {}
    live = {str(pair.get("id")) for pair in cfg.get("pairs") or [] if isinstance(pair, Mapping) and pair.get("id") and pair.get("enabled") is not False}
    out: dict[str, str] = {}
    for pair_id, scoped in (policy.get("pairs") or {}).items():
        if str(pair_id) not in live or not isinstance(scoped, Mapping):
            continue
        for provider, node in (scoped.get("providers") or {}).items():
            if not isinstance(node, Mapping):
                continue
            nodes = [("default", node), *[(name, value) for name, value in (node.get("instances") or {}).items() if isinstance(value, Mapping)]]
            for instance, feature_node in ((name, item.get("history")) for name, item in nodes):
                records = feature_node.get("mappings") if isinstance(feature_node, Mapping) else None
                for key, record in (records.items() if isinstance(records, Mapping) else ()):
                    src = str((record or {}).get("original_key") or "").split("@", 1)[0] if isinstance(record, Mapping) else ""
                    dest = str(key or "").split("@", 1)[0]
                    if src and dest and src != dest:
                        out.setdefault(f"{str(provider).upper()}:{normalize_instance_id(instance)}|{src}", dest)
                        out[dest] = dest
    return out


def _history_alias_representatives() -> dict[str, str]:
    try:
        import json

        from services.analyzer import CWS_DIR, _alias_destination_key, _expected_alias_scopes
    except Exception:
        return {}
    try:
        cfg = _config()
    except Exception:
        return {}
    out: dict[str, str] = _pair_rule_aliases(cfg)
    if not CWS_DIR.exists() or not CWS_DIR.is_dir():
        return out
    try:
        expected = _expected_alias_scopes(cfg)
    except Exception:
        return out
    if not expected:
        return out

    for path in sorted(CWS_DIR.glob("*history.pair_alias*.json")):
        try:
            doc = json.loads(path.read_text("utf-8"))
        except Exception:
            continue
        if not isinstance(doc, Mapping):
            continue
        if str(doc.get("scope") or "").strip() not in expected:
            continue
        items = doc.get("items")
        if not isinstance(items, Mapping):
            continue
        for src_event_key, rec in items.items():
            if not isinstance(rec, Mapping):
                continue
            dest = _alias_destination_key(rec)
            src_base = str(src_event_key or "").split("@", 1)[0]
            if not dest or not src_base or dest == src_base:
                continue
            out[src_base] = dest
            out[dest] = dest
    return out


def _history_aliases(row: Mapping[str, Any], alias_map: Mapping[str, str] | None = None, *, id_aliases: list[str] | None = None) -> list[str]:
    base = str(row.get("id") or "").split("@", 1)[0]
    mapping = alias_map or {}
    rep = mapping.get(base) or next((mapping[scoped] for src in row.get("sources") or [] if isinstance(src, Mapping)
                                     and (scoped := f"{str(src.get('provider') or '').upper()}:{normalize_instance_id(src.get('instance'))}|{base}") in mapping), None)
    title = _norm_text(row.get("title"))
    typ = str(row.get("type") or "").strip().lower() or "movie"
    bucket = _time_bucket(row.get("sort_epoch") or row.get("watched_at"))
    year = _as_int(row.get("year"))
    season = _as_int(row.get("season"))
    episode = _as_int(row.get("episode"))
    aliases: list[str] = []
    if rep:
        aliases.append(f"history|xalias|{rep}")
    aliases.extend(_history_id_aliases(row, bucket=bucket) if id_aliases is None else id_aliases)
    if not title:
        return aliases
    if typ == "episode" and season is not None and episode is not None:
        aliases.append(f"history|episode|{title}|s{season}|e{episode}|b{bucket}")
        aliases.append(f"history|episode|{title}|s{season}|e{episode}")
    elif typ == "season" and season is not None:
        aliases.append(f"history|season|{title}|s{season}|b{bucket}")
        aliases.append(f"history|season|{title}|s{season}")
    else:
        aliases.append(f"history|{typ}|{title}|y{year or ''}|b{bucket}")
        if year:
            aliases.append(f"history|{typ}|{title}|y{year}")
    return aliases


def _latest_history_state_rows(
    state: Mapping[str, Any],
    *,
    user_filter: Mapping[str, Any] | None = None,
    window: int | None = None,
    raw_keys: bool = False,
) -> list[dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    entries: list[tuple[int, int, str, dict[str, Any], dict[str, str]]] = []
    for provider, instance, block in _history_provider_blocks(state, user_filter):
        ref = _provider_ref(provider, instance)
        for raw_key, raw_item in _feature_items(block, "history").items():
            item = _unwrap_history_item(raw_item)
            key = str(raw_key)
            epoch = int(_history_sort_epoch(item) or _history_key_epoch(key) or 0)
            entries.append((epoch, len(entries), key, item, ref))
    entries = _window_per_source(
        entries,
        window,
        rank=lambda entry: entry[0],
        source_of=lambda entry: (entry[4]["provider"], entry[4]["instance"]),
    )
    entries.sort(key=lambda entry: entry[1])
    for _epoch, _ordinal, raw_key, item, ref in entries:
        row = _history_state_row(raw_key, item, [ref])
        if not row:
            continue
        if raw_keys:
            row["_raw_keys"] = [str(raw_key)]
        key = str(row["key"])
        prev = rows.get(key)
        if not prev:
            rows[key] = row
            continue
        if raw_keys:
            prev["_raw_keys"] = row["_raw_keys"] = _union_raw_keys(prev, row)
        prev_sources = prev.setdefault("sources", [])
        for src in row.get("sources") or []:
            if src not in prev_sources:
                prev_sources.append(src)
        if int(row.get("sort_epoch") or 0) >= int(prev.get("sort_epoch") or 0):
            row["sources"] = prev_sources
            rows[key] = row
    return sorted(rows.values(), key=lambda x: int(x.get("sort_epoch") or 0), reverse=True)


def _history_provider_blocks(state: Mapping[str, Any], user_filter: Mapping[str, Any] | None):
    providers = state.get("providers") if isinstance(state.get("providers"), Mapping) else {}
    provider_keys = sorted({str(p).upper() for p in providers.keys()}) if isinstance(providers, Mapping) else []
    for provider in provider_keys:
        for instance, block in _provider_blocks(state, provider):
            if not _endpoint_matches_user(provider, instance, user_filter):
                continue
            yield provider, instance, block


def _latest_history_tracker_rows(
    items: Mapping[str, Any],
    *,
    user_filter: Mapping[str, Any] | None = None,
    window: int | None = None,
    raw_keys: bool = False,
) -> list[dict[str, Any]]:
    entries: list[tuple[int, int, str, dict[str, Any], list[dict[str, str]]]] = []
    for ordinal, (raw_key, raw_item) in enumerate((items or {}).items()):
        item = _unwrap_history_item(raw_item)
        sources = _sources_from_item(item)
        if not _sources_match_user(sources, user_filter):
            continue
        key = str(raw_key)
        epoch = int(_history_sort_epoch(item) or _history_key_epoch(key) or 0)
        entries.append((epoch, ordinal, key, item, sources))
    if window is not None and window > 0 and len(entries) > window:
        entries = heapq.nlargest(window, entries, key=lambda entry: entry[0])
        entries.sort(key=lambda entry: entry[1])
    rows: dict[str, dict[str, Any]] = {}
    for _epoch, _ordinal, raw_key, item, sources in entries:
        row = _history_state_row(raw_key, item, sources)
        if not row:
            continue
        if raw_keys:
            prev = rows.get(str(row["key"]))
            row["_raw_keys"] = _union_raw_keys(prev, {"_raw_keys": [str(raw_key)]}) if prev else [str(raw_key)]
        rows[str(row["key"])] = row
    return sorted(rows.values(), key=lambda x: int(x.get("sort_epoch") or 0), reverse=True)


_HISTORY_TRUSTED_ALIAS_PREFIXES = ("history|id|", "history|xalias|")


def _union_raw_keys(*rows: Mapping[str, Any] | None) -> list[str]:
    return list(dict.fromkeys(key for row in rows if row for key in row.get("_raw_keys") or []))


def _history_identity_ids(row: Mapping[str, Any]) -> dict[str, str]:
    ids = _ids(row)
    source: Any = ids
    if str(row.get("type") or "").strip().lower() in {"episode", "season"}:
        source = ids.get("show_ids")
    if not isinstance(source, Mapping):
        return {}
    out: dict[str, str] = {}
    for key in _ID_KEYS:
        if key == "slug" or key in _SERVER_SCOPED_ID_KEYS:
            continue
        value = _id_alias_value(source.get(key))
        if value:
            out[key] = value
    return out


def _history_identity_conflict(prev: Mapping[str, Any], row: Mapping[str, Any]) -> bool:
    prev_ids = _history_identity_ids(prev)
    row_ids = _history_identity_ids(row)
    return any(prev_ids[key] != value for key, value in row_ids.items() if key in prev_ids)


def estimated_watch(row: Mapping[str, Any]) -> bool:
    sources = row.get("sources") or []
    return (str(row.get("type") or "").strip().lower() == "episode" and bool(sources)
            and all(str(source.get("provider") or "").strip().upper() == "STREMIO" for source in sources))


def _merge_history_rows(
    *groups: Iterable[Mapping[str, Any]],
    alias_map: Mapping[str, str] | None = None,
    per_account: bool = False,
) -> list[dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    aliases: dict[str, str] = {}
    epochs: dict[str, list[int]] = {}
    guesses: dict[str, list[int]] = {}
    guessed: set[str] = set()
    held: dict[str, list[tuple[list[Any], int, bool]]] = {}
    for group in groups:
        for raw in group:
            row = dict(raw)
            key = str(row.get("key") or row.get("id") or "")
            if not key:
                continue
            own_ids = _history_id_aliases(row, bucket=_time_bucket(row.get("sort_epoch") or row.get("watched_at")))
            match_key = key
            for alias in _history_aliases(row, alias_map, id_aliases=own_ids):
                if alias not in aliases:
                    continue
                if not alias.startswith(_HISTORY_TRUSTED_ALIAS_PREFIXES) and _history_identity_conflict(rows[aliases[alias]], row):
                    continue
                match_key = aliases[alias]
                break
            prev = rows.get(match_key)
            epoch = int(row.get("sort_epoch") or row.get("watched_at") or 0)
            guess = estimated_watch(row)
            if per_account:
                held.setdefault(match_key, []).append((list(row.get("sources") or []), epoch, guess))
            if not prev:
                rows[match_key] = row
                if guess:
                    guessed.add(match_key)
            else:
                prev_epoch = int(prev.get("sort_epoch") or 0)
                if epoch > 0 and prev_epoch > 0 and guess != (match_key in guessed):
                    rows[match_key] = _keep_media_row(prev, row) if guess else _keep_media_row(row, prev)
                    guessed.discard(match_key)
                else:
                    rows[match_key] = _merge_media_row(prev, row, sort_key="sort_epoch")
                    if epoch > 0 and prev_epoch <= 0:
                        (guessed.add if guess else guessed.discard)(match_key)
                if prev.get("_raw_keys") or row.get("_raw_keys"):
                    rows[match_key]["_raw_keys"] = _union_raw_keys(prev, row)
            if epoch > 0:
                (guesses if guess else epochs).setdefault(match_key, []).append(epoch)
            merged = rows[match_key]
            for alias in _history_aliases(merged, alias_map, id_aliases=own_ids if merged is row else None):
                aliases[alias] = match_key
            for alias in _history_aliases(row, alias_map, id_aliases=own_ids):
                aliases.setdefault(alias, match_key)
    dated_rows = []
    for match_key, row in rows.items():
        if int(row.get("sort_epoch") or row.get("watched_at") or 0) <= 0:
            continue
        known = epochs.get(match_key) or []
        watches = _distinct_watches(known or guesses.get(match_key) or [])
        row["watch_count"] = len(watches)
        if len(watches) > 1:
            row["watch_epochs"] = watches
        if per_account:
            accounts = _account_watches((sources, max(known) if guess and known and epoch > 0 else epoch)
                                        for sources, epoch, guess in held.get(match_key) or [])
            if any(found != [int(row.get("sort_epoch") or 0)] for found in accounts.values()):
                row["_watches"] = accounts
        dated_rows.append(row)
    return sorted(dated_rows, key=lambda x: int(x.get("sort_epoch") or 0), reverse=True)


def _account_watches(entries: Iterable[tuple[list[Any], int]]) -> dict[tuple[str, str], list[int]]:
    found: dict[tuple[str, str], list[int]] = {}
    for sources, epoch in entries:
        for source in sources:
            provider = str(source.get("provider") or "").strip().upper()
            if not provider:
                continue
            watches = found.setdefault((provider, str(source.get("instance") or "default").strip() or "default"), [])
            if epoch > 0:
                watches.append(epoch)
    return {account: _distinct_watches(watches) for account, watches in found.items()}


def _distinct_watches(epochs: Iterable[int]) -> list[int]:
    watches: list[int] = []
    for epoch in sorted(set(epochs), reverse=True):
        if not watches or watches[-1] - epoch > _HISTORY_BUCKET_SECONDS:
            watches.append(epoch)
    return watches


def _plex_history_identity_aliases(item: Mapping[str, Any]) -> list[str]:
    row = {"type": _media_type(item), "season": _season_number(item), "episode": _episode_number(item), "ids": _ids(item)}
    return [alias for alias in _media_id_aliases("history", row)
            if any(f"|{key}:" in alias for key in ("tmdb", "imdb", "tvdb")) or "|guid:plex://" in alias]


def _complete_plex_history_sources(
    rows: list[dict[str, Any]], state: Mapping[str, Any], user_filter: Mapping[str, Any] | None,
) -> None:
    if not any(source.get("provider") == "PLEX" for row in rows for source in row.get("sources") or []):
        return
    try:
        cfg = _config()
    except Exception:
        return
    partners: dict[str, set[str]] = {}
    for pair in cfg.get("pairs") or []:
        if not isinstance(pair, Mapping) or pair.get("enabled") is False:
            continue
        if str(pair.get("source") or "").upper() != "PLEX" or str(pair.get("target") or "").upper() != "PLEX":
            continue
        feature = (pair.get("features") or {}).get("history")
        if not isinstance(feature, Mapping) or feature.get("enable") is False:
            continue
        src = normalize_instance_id(pair.get("source_instance"))
        dst = normalize_instance_id(pair.get("target_instance"))
        if src == dst or not all(_endpoint_matches_user("PLEX", instance, user_filter) for instance in (src, dst)):
            continue
        partners.setdefault(src, set()).add(dst)
        partners.setdefault(dst, set()).add(src)
    if not partners:
        return
    matches: dict[tuple[str, str], set[int]] = {}
    for index, row in enumerate(rows):
        existing = {normalize_instance_id(source.get("instance")) for source in row.get("sources") or []
                    if source.get("provider") == "PLEX"}
        candidates = {partner for instance in existing for partner in partners.get(instance, set())} - existing
        for instance in candidates:
            for alias in _plex_history_identity_aliases(row):
                matches.setdefault((instance, alias), set()).add(index)
    instances = {instance for instance, _alias in matches}
    for provider, instance, block in _history_provider_blocks(state, user_filter):
        if provider != "PLEX" or instance not in instances:
            continue
        source = {"sources": [_provider_ref("PLEX", instance)]}
        for raw_item in _feature_items(block, "history").values():
            for alias in _plex_history_identity_aliases(_unwrap_history_item(raw_item)):
                for index in matches.get((instance, alias), ()):
                    _merge_sources(rows[index], source)


def _without_older_watches(
    rows: list[dict[str, Any]], state: Mapping[str, Any], tracker_items: Mapping[str, Any], user_filter: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    aliases = {id(row): _media_id_aliases("history", row) for row in rows if estimated_watch(row)}
    endpoints = [(provider, instance) for provider, instance, _block in _history_provider_blocks(state, user_filter) if provider != "STREMIO"]
    if not aliases or not (endpoints or tracker_items):
        return rows
    from cw_platform.config_base import CONFIG
    from cw_platform.local_db.state import history_watch_rows

    guessed = [row for row in rows if id(row) in aliases]
    numbers = {int(row["episode"]) for row in guessed if row.get("episode") is not None}
    ids = {str(value) for row in guessed for value in _history_identity_ids(row).values()}
    known: set[str] = set()
    for raw in tracker_items.values():
        item = _unwrap_history_item(raw)
        if _episode_number(item) not in numbers or _media_type(item) != "episode" or not _history_sort_epoch(item):
            continue
        sources = _sources_from_item(item)
        row = {"type": "episode", "season": _season_number(item), "episode": _episode_number(item), "ids": _ids(item), "sources": sources}
        if _sources_match_user(sources, user_filter) and not estimated_watch(row):
            known.update(_media_id_aliases("history", row))
    try:
        for item in history_watch_rows(CONFIG, endpoints, numbers, movies=False, ids=ids):
            if _history_sort_epoch(item):
                known.update(_media_id_aliases("history", {**item, "ids": _ids(item)}))
    except Exception as exc:
        if _cw_log is not None:
            _cw_log(f"Older watches could not be read: {exc.__class__.__name__}", level="WARN", module="DASH")
    return [row for row in rows if known.isdisjoint(aliases.get(id(row), ()))]


def recent_history_widget(
    state: Mapping[str, Any] | None = None,
    *,
    limit: int = 8,
    tracker_items: Mapping[str, Any] | None = None,
    user_filter: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    cap = max(1, min(int(limit or 8), 24))
    window = max(_ROW_WINDOW, cap * 8)
    alias_map = _history_alias_representatives()
    state_rows = _latest_history_state_rows(state or {}, user_filter=user_filter, window=window)
    tracker_rows = _latest_history_tracker_rows(tracker_items or {}, user_filter=user_filter, window=window)
    rows = _merge_history_rows(state_rows, tracker_rows, alias_map=alias_map)
    if len(rows) < cap and (len(state_rows) >= window or len(tracker_rows) >= window):
        state_rows = _latest_history_state_rows(state or {}, user_filter=user_filter, window=None)
        tracker_rows = _latest_history_tracker_rows(tracker_items or {}, user_filter=user_filter, window=None)
        rows = _merge_history_rows(state_rows, tracker_rows, alias_map=alias_map)
    rows = _without_older_watches(rows, state or {}, tracker_items or {}, user_filter)
    selected = rows[:cap]
    _complete_plex_history_sources(selected, state or {}, user_filter)
    selected = _resolve_missing_art_rows(selected, size="w300", episode_still=True)
    return {"ok": True, "items": selected, "total": len(rows)}


def recent_scrobble_widget(*, limit: int = 8, user_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
    cap = max(1, min(int(limit or 8), 24))
    payload = list_events(limit=ACTIVITY_DEFAULT_LIMIT, offset=0, status="ok", kind="all", group_routes=True)
    rows = [
        row
        for item in payload.get("items") or []
        if isinstance(item, Mapping) and str(item.get("kind") or "").strip().lower() in {"scrobble", "history_sync"}
        for row in [_activity_row(item)]
        if _sources_match_user(row.get("sources"), user_filter)
    ]
    selected = _resolve_missing_art_rows(rows[:cap], size="w300", episode_still=True)
    scrobble = _scrobble_summary(user_filter=user_filter)
    return {
        "ok": True,
        "items": selected,
        "total": len(rows),
        "scrobble_total": scrobble["total"],
        "scrobble_hours": scrobble["hours"],
    }


def _scrobble_total(*, user_filter: Mapping[str, Any] | None = None) -> int:
    return int(_scrobble_summary(user_filter=user_filter).get("total") or 0)


def _duration_minutes(item: Mapping[str, Any]) -> float:
    direct = _as_float(item.get("runtime_minutes") or item.get("duration_minutes"))
    if direct and direct > 0:
        return direct
    duration_ms = _as_float(item.get("duration_ms"))
    if duration_ms and duration_ms > 0:
        return duration_ms / 60000.0
    raw = _as_float(item.get("duration") or item.get("runtime"))
    if raw and raw > 0:
        return raw / 60.0 if raw > 300 else raw
    return 115.0 if _media_type(item) == "movie" else 45.0


def _scrobble_summary(*, user_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
    try:
        payload = list_events(
            limit=1000,
            offset=0,
            status="ok",
            kind="scrobble",
            group_routes=True,
        )
    except Exception:
        return {"total": 0, "hours": 0.0}
    rows = [
        row
        for item in payload.get("items") or []
        for row in [_activity_row(item)]
        if isinstance(item, Mapping) and _sources_match_user(row.get("sources"), user_filter)
    ]
    total = len(rows) if _normalize_user_filter(user_filter) else max(0, int(payload.get("total") or 0))
    minutes = sum(_duration_minutes(row) for row in rows)
    if total > len(rows) and rows:
        minutes = (minutes / len(rows)) * total
    return {"total": total, "hours": round(minutes / 60.0, 1)}


def dashboard_widgets_payload(
    state: Mapping[str, Any],
    *,
    history_limit: int = 8,
    ratings_limit: int = 12,
    scrobble_limit: int = 8,
    include: set[str] | None = None,
    user_filter: Mapping[str, Any] | None = None,
    media_scope: Any = None,
    config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    requested = {str(key).strip().lower() for key in include} if include is not None else {
        "history",
        "ratings",
        "scrobble",
    }

    def tracker(feature: str) -> dict[str, Any]:
        items = _tracker_feature_items(feature)
        return media_scope.tracker(items, feature) if media_scope else items

    token = _BUILD_CONFIG.set(config) if config is not None else None
    try:
        payload: dict[str, Any] = {"ok": True}
        if "history" in requested:
            payload["recent_history"] = recent_history_widget(
                state,
                limit=history_limit,
                tracker_items=tracker("history"),
                user_filter=user_filter,
            )
        if "scrobble" in requested:
            payload["recent_scrobble"] = recent_scrobble_widget(limit=scrobble_limit, user_filter=user_filter)
        if "ratings" in requested:
            payload["latest_ratings"] = latest_ratings_widget(
                state,
                limit=ratings_limit,
                tracker_items=tracker("ratings"),
                user_filter=user_filter,
            )
        return payload
    finally:
        if token is not None:
            _BUILD_CONFIG.reset(token)
