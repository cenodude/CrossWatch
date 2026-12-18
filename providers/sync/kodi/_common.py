# providers/sync/kodi/_common.py
# CrossWatch Kodi sync helpers
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import os
import re
import time
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cw_platform import capture_mode
from cw_platform.config_base import load_config, save_config
from cw_platform.id_map import canonical_key, ids_from, keys_for_item, minimal as id_minimal
from cw_platform.provider_instances import ensure_instance_block, normalize_instance_id, resolve_provider_block
from providers.auth._auth_KODI import KodiAuthError, jsonrpc_batch_call, jsonrpc_call, verify_connection
from providers.sync._log import log as cw_log

MOVIE_BASE_PROPERTIES = ["uniqueid", "title", "year"]
EPISODE_BASE_PROPERTIES = ["uniqueid", "title", "showtitle", "season", "episode", "tvshowid"]
MOVIE_PROPERTIES = [*MOVIE_BASE_PROPERTIES, "playcount", "lastplayed", "userrating", "resume"]
EPISODE_PROPERTIES = [*EPISODE_BASE_PROPERTIES, "playcount", "lastplayed", "userrating", "resume"]
SHOW_PROPERTIES = ["uniqueid", "title", "year"]
WHITELIST_FEATURES = ("history", "ratings", "progress", "collection", "scrobble")


def properties_for_feature(feature: str) -> tuple[list[str], list[str], list[str]]:
    name = str(feature or "").strip().lower()
    if name == "collection":
        return (
            [*MOVIE_BASE_PROPERTIES, "dateadded"],
            [*EPISODE_BASE_PROPERTIES, "dateadded"],
            list(SHOW_PROPERTIES),
        )
    if name == "history":
        return (
            [*MOVIE_BASE_PROPERTIES, "playcount", "lastplayed"],
            [*EPISODE_BASE_PROPERTIES, "playcount", "lastplayed"],
            list(SHOW_PROPERTIES),
        )
    if name == "ratings":
        return (
            [*MOVIE_BASE_PROPERTIES, "userrating"],
            [*EPISODE_BASE_PROPERTIES, "userrating"],
            list(SHOW_PROPERTIES),
        )
    if name == "progress":
        return (
            [*MOVIE_BASE_PROPERTIES, "resume"],
            [*EPISODE_BASE_PROPERTIES, "resume"],
            list(SHOW_PROPERTIES),
        )
    return list(MOVIE_PROPERTIES), list(EPISODE_PROPERTIES), list(SHOW_PROPERTIES)


@dataclass(frozen=True)
class KodiConfig:
    server: str
    username: str = ""
    password: str = ""
    verify_ssl: bool = False
    timeout: float = 12.0
    connection_verified: bool = False


def log(feature: str, level: str, event: str, **fields: Any) -> None:
    cw_log("KODI", feature, level, event, **fields)


def pick_instance_id(cfg: Mapping[str, Any] | None = None) -> str:
    explicit_instance = (cfg or {}).get("_cw_provider_instance")
    if explicit_instance is not None:
        return normalize_instance_id(explicit_instance)
    for key in ("CW_SNAPSHOT_INSTANCE", "CW_INSTANCE_ID", "CW_PROVIDER_INSTANCE", "CW_INSTANCE"):
        value = str(os.getenv(key) or "").strip()
        if value:
            return normalize_instance_id(value)
    for side in ("SRC", "DST"):
        if str(os.getenv(f"CW_PAIR_{side}") or "").upper().strip() == "KODI":
            value = str(os.getenv(f"CW_PAIR_{side}_INSTANCE") or "").strip()
            if value:
                return normalize_instance_id(value)
    return "default"


def configured_block(cfg: Mapping[str, Any] | None, instance_id: Any = "default") -> dict[str, Any]:
    return resolve_provider_block(dict(cfg or {}), "kodi", normalize_instance_id(instance_id))


def is_configured(cfg: Mapping[str, Any] | None, instance_id: Any = "default") -> bool:
    block = configured_block(cfg, instance_id)
    if str(block.get("server") or "").strip() and block.get("connection_verified") is True:
        return True
    from providers.sync.kodi._addon_sync import addon_ready

    inst = normalize_instance_id(instance_id)
    return addon_ready(cfg, pick_instance_id(cfg) if inst == "default" else inst)


def make_config(cfg: Mapping[str, Any], instance_id: Any = "default") -> KodiConfig:
    block = configured_block(cfg, instance_id)
    return KodiConfig(
        server=str(block.get("server") or "").strip(),
        username=str(block.get("username") or "").strip(),
        password=str(block.get("password") or ""),
        verify_ssl=bool(block.get("verify_ssl", False)),
        timeout=float(block.get("timeout", 12.0) or 12.0),
        connection_verified=block.get("connection_verified") is True,
    )


def _as_list_str(value: Any) -> list[str]:
    if isinstance(value, (list, tuple, set)):
        raw = value
    elif value in (None, ""):
        raw = []
    else:
        raw = [value]
    out: list[str] = []
    seen: set[str] = set()
    for item in raw:
        text = str(item or "").strip()
        if text and text not in seen:
            out.append(text)
            seen.add(text)
    return out


def _feature_block(cfg: Mapping[str, Any], feature: str, instance_id: Any = "default") -> Mapping[str, Any]:
    kodi = configured_block(cfg, instance_id)
    block = kodi.get(str(feature or "").strip().lower())
    return block if isinstance(block, Mapping) else {}


def selected_library_paths(cfg: Mapping[str, Any], feature: str, instance_id: Any = "default") -> list[str]:
    return _as_list_str(_feature_block(cfg, feature, instance_id).get("libraries"))


def blocked_library_paths(cfg: Mapping[str, Any], feature: str, instance_id: Any = "default") -> list[str]:
    block = _feature_block(cfg, feature, instance_id)
    values: list[str] = []
    for key in ("blocked_libraries", "excluded_libraries", "blacklist"):
        values.extend(_as_list_str(block.get(key)))
    return sorted(set(values))


def ensure_whitelist_defaults(cfg: dict[str, Any] | None = None, instance_id: Any = None) -> None:
    cfg2 = cfg or load_config()
    kodi = ensure_instance_block(cfg2, "kodi", normalize_instance_id(instance_id))
    changed = False
    for feature in WHITELIST_FEATURES:
        if not isinstance(kodi.get(feature), dict):
            kodi[feature] = {}
            changed = True
        block = kodi[feature]
        if not isinstance(block.get("libraries"), list):
            block["libraries"] = _as_list_str(block.get("libraries"))
            changed = True
    if changed:
        save_config(cfg2)


def _normalize_path(value: Any) -> str:
    text = str(value or "").strip().replace("\\", "/")
    while text.endswith("/") and len(text) > 1:
        text = text[:-1]
    return text.lower()


def _path_matches(path: Any, roots: Iterable[Any]) -> bool:
    target = _normalize_path(path)
    if not target:
        return False
    for root in roots:
        base = _normalize_path(root)
        if not base:
            continue
        if target == base or target.startswith(base + "/"):
            return True
    return False


def path_allowed(cfg: Mapping[str, Any], feature: str, path: Any, instance_id: Any = "default") -> bool:
    allowed, _, _, _ = path_scope_status(cfg, feature, path, instance_id)
    return allowed


def path_scope_status(
    cfg: Mapping[str, Any],
    feature: str,
    path: Any,
    instance_id: Any = "default",
) -> tuple[bool, str, list[str], list[str]]:
    allowed = selected_library_paths(cfg, feature, instance_id)
    blocked = blocked_library_paths(cfg, feature, instance_id)
    if blocked and _path_matches(path, blocked):
        return False, "blocked_library_scope", allowed, blocked
    if allowed and not _path_matches(path, allowed):
        return False, "outside_library_scope", allowed, blocked
    return True, "", allowed, blocked


def path_filter_for(allowed: Iterable[Any] = (), blocked: Iterable[Any] = ()) -> Mapping[str, Any] | None:
    allow_rules = [{"field": "path", "operator": "startswith", "value": str(path)} for path in _as_list_str(list(allowed))]
    block_rules = [{"field": "path", "operator": "doesnotcontain", "value": str(path)} for path in _as_list_str(list(blocked))]
    rules: list[Mapping[str, Any]] = []
    if len(allow_rules) == 1:
        rules.append(allow_rules[0])
    elif allow_rules:
        rules.append({"or": allow_rules})
    rules.extend(block_rules)
    if not rules:
        return None
    return rules[0] if len(rules) == 1 else {"and": rules}


def to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(float(str(value).strip()))
    except Exception:
        return None


def to_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(str(value).strip())
        return number if number == number else None
    except Exception:
        return None


EXTERNAL_ID_KEYS: tuple[str, ...] = ("tmdb", "imdb", "tvdb", "anidb", "anilist", "mal", "kitsu")

UNIQUEID_NAMESPACES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("anidb", ("anidb",)),
    ("anilist", ("anilist",)),
    ("kitsu", ("kitsu",)),
    ("mal", ("myanimelist", "mal")),
    ("imdb", ("imdb",)),
    ("tmdb", ("tmdb", "themoviedb")),
    ("tvdb", ("tvdb", "thetvdb")),
)


def uniqueid_name(key: Any) -> str:
    return "".join(ch for ch in str(key or "").strip().lower() if ch.isalnum())


def uniqueid_namespace(name: str, text: str) -> str | None:
    if text.lower().startswith("tt"):
        return "imdb"
    for namespace, needles in UNIQUEID_NAMESPACES:
        if any(needle in name for needle in needles):
            return namespace
    return None


PLACEHOLDER_IDS: frozenset[str] = frozenset({"none", "null", "nan", "unknown", "0", "-1"})

_PATH_USERINFO = re.compile(r"^([a-z][a-z0-9+.\-]*://)[^/]*@", re.IGNORECASE)


def is_placeholder_id(value: Any) -> bool:
    text = str(value if value is not None else "").strip().lower()
    return not text or text in PLACEHOLDER_IDS


def strip_path_userinfo(path: Any) -> str:
    text = str(path or "")
    return _PATH_USERINFO.sub(r"\1", text, count=1)


def normalize_uniqueids(uniqueid: Any) -> dict[str, str]:
    raw = uniqueid if isinstance(uniqueid, Mapping) else {}
    out: dict[str, str] = {}
    for key, value in raw.items():
        text = str(value or "").strip()
        if is_placeholder_id(text):
            continue
        namespace = uniqueid_namespace(uniqueid_name(key), text)
        if namespace:
            out.setdefault(namespace, text)
    return out


def kodi_item_id(row: Mapping[str, Any], media_type: str) -> int | None:
    field = "movieid" if media_type == "movie" else "episodeid"
    return to_int(row.get(field) or row.get("id"))


def resume_ms(row: Mapping[str, Any]) -> tuple[int | None, int | None, float | None]:
    resume = row.get("resume")
    resume = resume if isinstance(resume, Mapping) else {}
    pos = to_float(resume.get("position"))
    total = to_float(resume.get("total"))
    pos_ms = int(round(pos * 1000)) if pos and pos > 0 else None
    total_ms = int(round(total * 1000)) if total and total > 0 else None
    pct = (max(0.0, min(100.0, (pos / total) * 100.0)) if pos and total and total > 0 else None)
    return pos_ms, total_ms, pct


def kodi_datetime_to_iso(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text or text.startswith("0000-00-00"):
        return None
    try:
        return _local_datetime(text).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return text if "T" in text else None


def movie_item(row: Mapping[str, Any]) -> dict[str, Any] | None:
    kid = kodi_item_id(row, "movie")
    if kid is None:
        return None
    ids = normalize_uniqueids(row.get("uniqueid"))
    item: dict[str, Any] = {"type": "movie", "ids": ids, "title": row.get("title"), "year": to_int(row.get("year")), "_kodi_id": kid, "_kodi_type": "movie"}
    collected_at = kodi_datetime_to_iso(row.get("dateadded"))
    if collected_at:
        item["collected_at"] = collected_at
    item["_kodi_keys"] = sorted(keys_for_item(item))
    return item


def episode_item(row: Mapping[str, Any], show_ids_by_id: Mapping[int, Mapping[str, str]] | None = None, show_year_by_id: Mapping[int, int] | None = None) -> dict[str, Any] | None:
    kid = kodi_item_id(row, "episode")
    if kid is None:
        return None
    tvshow_id = to_int(row.get("tvshowid")) or -1
    show_ids = dict((show_ids_by_id or {}).get(tvshow_id) or {})
    if not show_ids:
        return None
    ep_ids = normalize_uniqueids(row.get("uniqueid"))
    item: dict[str, Any] = {
        "type": "episode",
        "ids": ep_ids,
        "show_ids": show_ids,
        "title": row.get("title") or row.get("showtitle"),
        "series_title": row.get("showtitle"),
        "year": to_int(row.get("year")) or (show_year_by_id or {}).get(tvshow_id),
        "season": to_int(row.get("season")),
        "episode": to_int(row.get("episode")),
        "_kodi_id": kid,
        "_kodi_type": "episode",
    }
    collected_at = kodi_datetime_to_iso(row.get("dateadded"))
    if collected_at:
        item["collected_at"] = collected_at
    item["_kodi_keys"] = sorted(keys_for_item(item))
    return item


def item_key(item: Mapping[str, Any]) -> str:
    return canonical_key(id_minimal(item))


def _has_external_identifiers(item: Mapping[str, Any]) -> bool:
    ids = ids_from(item)
    sources: list[Mapping[str, Any]] = [ids]
    show_ids = item.get("show_ids")
    if isinstance(show_ids, Mapping):
        sources.append(show_ids)
    for src in sources:
        if any(str(src.get(k) or "").strip() for k in EXTERNAL_ID_KEYS):
            return True
    return False


def resolution_keys(item: Mapping[str, Any]) -> set[str]:
    normalized = id_minimal(item)
    keys = {k for k in keys_for_item(item) | {canonical_key(normalized)} if k and k != "unknown:"}
    if normalized.get("type") == "episode" and normalized.get("season") is not None and normalized.get("episode") is not None:
        for namespace, value in (normalized.get("show_ids") or {}).items():
            keys.add(canonical_key({**normalized, "show_ids": {namespace: value}}))
    kodi_id = to_int(item.get("_kodi_id"))
    kodi_type = str(item.get("_kodi_type") or item.get("type") or "").strip().lower()
    if kodi_id is not None and kodi_type in {"movie", "episode"}:
        keys.add(f"kodi:{kodi_type}:{kodi_id}")
    if _has_external_identifiers(item):
        return {k for k in keys if "|title:" not in k}
    return {k for k in keys if "|title:" in k} or keys


def _offset_label(dt: datetime) -> str:
    offset = dt.utcoffset()
    if offset is None:
        return "local"
    total = int(offset.total_seconds())
    sign = "+" if total >= 0 else "-"
    total = abs(total)
    hours, rem = divmod(total, 3600)
    minutes = rem // 60
    return f"UTC{sign}{hours:02d}:{minutes:02d}"


def _local_datetime(value: Any) -> datetime:
    raw = str(value or "").strip()
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00")) if raw else datetime.now(timezone.utc)
    return dt.astimezone() if dt.tzinfo is None else dt.astimezone()


def _timezone_label_used(value: Any) -> str:
    try:
        return _offset_label(_local_datetime(value))
    except Exception:
        return "local"


def _minimal_log_fields(item: Mapping[str, Any] | None = None) -> dict[str, Any]:
    if not isinstance(item, Mapping):
        return {}
    return {
        "media_type": str(item.get("_kodi_type") or item.get("type") or ""),
        "kodi_id": item.get("_kodi_id"),
        "title": str(item.get("title") or item.get("series_title") or "")[:120],
        "year": item.get("year"),
        "season": item.get("season"),
        "episode": item.get("episode"),
    }


def watched_at_to_kodi(value: Any, *, item: Mapping[str, Any] | None = None) -> str:
    text = str(value or "").strip()
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00")) if text else datetime.now(timezone.utc)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone().strftime("%Y-%m-%d %H:%M:%S")
    except Exception as exc:
        log(
            "history",
            "warning",
            "timestamp_write_normalize_failed",
            raw_watched_at=text[:80],
            error_type=type(exc).__name__,
            **_minimal_log_fields(item),
        )
        return text


def kodi_lastplayed_to_iso(value: Any, *, item: Mapping[str, Any] | None = None) -> str | None:
    text = str(value or "").strip()
    if not text or text.startswith("0000-00-00"):
        return None
    try:
        return _local_datetime(text).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception as exc:
        log(
            "history",
            "warning",
            "timestamp_normalize_failed",
            raw_lastplayed=text[:80],
            error_type=type(exc).__name__,
            **_minimal_log_fields(item),
        )
        return text if "T" in text else None


def rating_for_write(item: Mapping[str, Any]) -> int | None:
    number = to_float(item.get("rating") or item.get("userrating"))
    if number is None or number <= 0:
        return None
    return max(1, min(10, int(round(number))))


def progress_ms_for_write(item: Mapping[str, Any], target_duration_ms: int | None = None) -> tuple[int | None, int | None]:
    pos = to_int(item.get("progress_ms") or item.get("progress") or item.get("viewOffset"))
    duration = to_int(item.get("duration_ms")) or target_duration_ms
    if pos is None:
        pct = to_float(item.get("progress_percent") or item.get("percent"))
        if pct is not None and duration and duration > 0:
            pos = int(round((pct / 100.0) * duration))
    if pos is None or pos < 0:
        return None, duration
    return pos, duration


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _progress_signature(item: Mapping[str, Any]) -> tuple[int | None, int | None, float | None]:
    pct = to_float(item.get("progress_percent") or item.get("percent"))
    return (
        to_int(item.get("progress_ms") or item.get("progress") or item.get("viewOffset")),
        to_int(item.get("duration_ms")),
        round(pct, 3) if pct is not None else None,
    )


def _is_capture_mode() -> bool:
    return capture_mode.active("KODI")


def _load_kodi_feature_baseline(adapter: Any, feature: str) -> Mapping[str, Mapping[str, Any]]:
    if _is_capture_mode():
        return {}
    name = str(feature or "").strip().lower()
    injected = getattr(adapter, f"_kodi_{name}_baseline", None)
    if isinstance(injected, Mapping):
        return {str(k): dict(v) for k, v in injected.items() if isinstance(v, Mapping)}
    try:
        from cw_platform.config_base import CONFIG_BASE
        from cw_platform.orchestrator._state_store import StateStore

        config = getattr(adapter, "config", None) or {}
        scope = config.get("_cw_pair_scope") if isinstance(config, Mapping) else None
        state = StateStore(Path(CONFIG_BASE()), pair_scope=scope).load_state_features({name})
        providers = state.get("providers") if isinstance(state, Mapping) else None
        providers = providers if isinstance(providers, Mapping) else {}
        kodi = providers.get("KODI") or providers.get("kodi")
        if not isinstance(kodi, Mapping):
            return {}
        instance_id = normalize_instance_id(getattr(adapter, "instance_id", "default"))
        nodes: list[Mapping[str, Any]] = []
        instances = kodi.get("instances")
        if isinstance(instances, Mapping):
            inst_node = instances.get(instance_id) or instances.get(str(instance_id))
            if isinstance(inst_node, Mapping):
                nodes.append(inst_node)
        if instance_id == "default":
            nodes.append(kodi)
        for node in nodes:
            block = node.get(name)
            block = block if isinstance(block, Mapping) else {}
            baseline = block.get("baseline")
            baseline = baseline if isinstance(baseline, Mapping) else {}
            items = baseline.get("items")
            if isinstance(items, Mapping):
                return {str(k): dict(v) for k, v in items.items() if isinstance(v, Mapping)}
    except Exception:
        return {}
    return {}


def _load_kodi_progress_baseline(adapter: Any) -> Mapping[str, Mapping[str, Any]]:
    return _load_kodi_feature_baseline(adapter, "progress")


def _load_kodi_ratings_baseline(adapter: Any) -> Mapping[str, Mapping[str, Any]]:
    return _load_kodi_feature_baseline(adapter, "ratings")


def _managed_rating_metadata(prior: Mapping[str, Any] | None, rating: int, now_iso: str) -> tuple[str, str]:
    if isinstance(prior, Mapping):
        previous = str(prior.get("rated_at") or prior.get("updated_at") or "").strip()
        previous_rating = rating_for_write(prior)
        if previous and previous_rating == rating:
            source = str(prior.get("rated_at_source") or "kodi_first_observed").strip()
            return previous, source
        if previous:
            return now_iso, "kodi_rating_changed"
    return now_iso, "kodi_first_observed"


def _utc_epoch(value: Any) -> float | None:
    try:
        return datetime.fromisoformat(str(value or "").strip().replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _managed_progress_metadata(prior: Mapping[str, Any] | None, item: Mapping[str, Any], now_iso: str,
                               played: str | None = None) -> tuple[str, str]:
    played_at, now_at = _utc_epoch(played), _utc_epoch(now_iso)
    if played_at is not None and now_at is not None and played_at > now_at:
        played, played_at = now_iso, now_at
    if isinstance(prior, Mapping):
        previous = str(prior.get("progress_at") or prior.get("updated_at") or "").strip()
        if previous and _progress_signature(prior) == _progress_signature(item):
            source = str(prior.get("progress_at_source") or "kodi_first_observed").strip()
            return previous, source
        if previous:
            before = _utc_epoch(previous)
            if played and played_at is not None and before is not None and played_at > before:
                return played, "kodi_lastplayed"
            return now_iso, "kodi_resume_changed"
    if played and played_at is not None:
        return played, "kodi_lastplayed"
    return now_iso, "kodi_first_observed"


def fetch_libraries_from_cfg(cfg: dict[str, Any] | None = None, instance_id: Any = None) -> list[dict[str, Any]]:
    cfg2 = cfg or load_config()
    ensure_whitelist_defaults(cfg2, instance_id=instance_id)
    kcfg = make_config(cfg2, normalize_instance_id(instance_id))
    from providers.sync.kodi._addon_sync import addon_client

    addon = addon_client(cfg2, normalize_instance_id(instance_id))
    if addon is None and not (kcfg.server and kcfg.connection_verified):
        return []
    try:
        sources = (addon or KodiClient(kcfg)).get_sources("video")
    except Exception:
        return []

    libs: list[dict[str, Any]] = []
    seen: set[str] = set()
    for source in sources:
        label = str(source.get("label") or "").strip()
        paths = _as_list_str(source.get("paths"))
        file_path = str(source.get("file") or "").strip()
        if file_path:
            paths.insert(0, file_path)
        for path in paths:
            key = str(path).strip()
            if not key or key in seen:
                continue
            seen.add(key)
            title = label or key
            if label and len(paths) > 1:
                title = f"{label} - {key}"
            libs.append({"id": key, "key": key, "title": title, "name": title, "path": key, "type": "source", "sourceid": source.get("sourceid")})
    libs.sort(key=lambda row: str(row.get("title") or row.get("key") or "").lower())
    return libs


class KodiClient:
    def __init__(self, cfg: KodiConfig):
        if not cfg.server:
            raise RuntimeError("Kodi config requires server")
        self.cfg = cfg

    def rpc(self, method: str, params: Mapping[str, Any] | None = None) -> Any:
        return jsonrpc_call(
            self.cfg.server,
            method,
            params=params,
            username=self.cfg.username,
            password=self.cfg.password,
            verify_ssl=self.cfg.verify_ssl,
            timeout=self.cfg.timeout,
        )

    def verify(self) -> dict[str, Any]:
        return verify_connection(
            self.cfg.server,
            username=self.cfg.username,
            password=self.cfg.password,
            verify_ssl=self.cfg.verify_ssl,
            timeout=self.cfg.timeout,
        )

    @staticmethod
    def _library_params(properties: list[str], path_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {"properties": properties}
        if path_filter:
            params["filter"] = dict(path_filter)
        return params

    def get_sources(self, media: str = "video") -> list[Mapping[str, Any]]:
        result = self.rpc("Files.GetSources", {"media": media})
        rows = (result or {}).get("sources") if isinstance(result, Mapping) else None
        return [row for row in rows or [] if isinstance(row, Mapping)]

    def get_movies(self, properties: list[str] | None = None, path_filter: Mapping[str, Any] | None = None) -> list[Mapping[str, Any]]:
        result = self.rpc("VideoLibrary.GetMovies", self._library_params(properties or MOVIE_PROPERTIES, path_filter))
        return library_result_rows(result, "movies")

    def get_tvshows(self, properties: list[str] | None = None, path_filter: Mapping[str, Any] | None = None) -> list[Mapping[str, Any]]:
        result = self.rpc("VideoLibrary.GetTVShows", self._library_params(properties or SHOW_PROPERTIES, path_filter))
        return library_result_rows(result, "tvshows")

    def get_episodes(self, properties: list[str] | None = None, path_filter: Mapping[str, Any] | None = None) -> list[Mapping[str, Any]]:
        result = self.rpc("VideoLibrary.GetEpisodes", self._library_params(properties or EPISODE_PROPERTIES, path_filter))
        return library_result_rows(result, "episodes")

    def library_rows(
        self,
        feature: str = "",
        path_filter: Mapping[str, Any] | None = None,
    ) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]], list[Mapping[str, Any]]]:
        movie_props, episode_props, show_props = properties_for_feature(feature)
        calls: list[tuple[str, Mapping[str, Any] | None]] = [
            ("VideoLibrary.GetMovies", self._library_params(movie_props, path_filter)),
            ("VideoLibrary.GetEpisodes", self._library_params(episode_props, path_filter)),
            ("VideoLibrary.GetTVShows", self._library_params(show_props, path_filter)),
        ]
        try:
            results = jsonrpc_batch_call(
                self.cfg.server,
                calls,
                username=self.cfg.username,
                password=self.cfg.password,
                verify_ssl=self.cfg.verify_ssl,
                timeout=self.cfg.timeout,
            )
            return (
                library_result_rows(results.get("0:VideoLibrary.GetMovies"), "movies"),
                library_result_rows(results.get("1:VideoLibrary.GetEpisodes"), "episodes"),
                library_result_rows(results.get("2:VideoLibrary.GetTVShows"), "tvshows"),
            )
        except KodiAuthError as exc:
            log(str(feature or "library"), "warning", "batch_read_failed", reason=exc.reason, error=str(exc))
        return (
            self.get_movies(movie_props, path_filter),
            self.get_episodes(episode_props, path_filter),
            self.get_tvshows(show_props, path_filter),
        )

    def set_movie(self, movieid: int, payload: Mapping[str, Any]) -> Any:
        params = {"movieid": int(movieid), **dict(payload)}
        return self.rpc("VideoLibrary.SetMovieDetails", params)

    def set_episode(self, episodeid: int, payload: Mapping[str, Any]) -> Any:
        params = {"episodeid": int(episodeid), **dict(payload)}
        return self.rpc("VideoLibrary.SetEpisodeDetails", params)


def library_result_rows(result: Any, key: str) -> list[Mapping[str, Any]]:
    if not isinstance(result, Mapping):
        raise KodiAuthError(f"Kodi returned an invalid {key} result", reason="invalid_response")
    rows = result.get(key)
    if rows is None:
        limits = result.get("limits")
        if not isinstance(limits, Mapping) or to_int(limits.get("total")) != 0:
            raise KodiAuthError(f"Kodi {key} result is missing rows", reason="invalid_response")
        return []
    if not isinstance(rows, list):
        raise KodiAuthError(f"Kodi returned invalid {key} rows", reason="invalid_response")
    limits = result.get("limits")
    total = to_int(limits.get("total")) if isinstance(limits, Mapping) else None
    if total is not None and total != len(rows):
        raise KodiAuthError(f"Kodi {key} result is incomplete ({len(rows)}/{total})", reason="invalid_response")
    return [row for row in rows if isinstance(row, Mapping)]


def _own_episode_ids(item: Mapping[str, Any]) -> dict[str, str]:
    ids = item.get("ids") if isinstance(item.get("ids"), Mapping) else {}
    show_ids = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else {}
    out: dict[str, str] = {}
    for key in ("tmdb", "tvdb", "imdb"):
        value = str(ids.get(key) or "").strip().lower()
        show_value = str(show_ids.get(key) or "").strip().lower()
        if value and show_value and value != show_value:
            out[key] = value
    return out


def _episode_id_candidates(item: Mapping[str, Any], candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if id_minimal(item).get("type") != "episode" or not candidates:
        return candidates
    wanted = _own_episode_ids(item)
    if not wanted:
        return candidates
    owns = [(candidate, _own_episode_ids(candidate)) for candidate in candidates]
    matched = [candidate for candidate, own in owns if any(own.get(k) == v for k, v in wanted.items())]
    if matched:
        return matched
    return [candidate for candidate, own in owns if not set(own) & set(wanted)]


def _addon_ref(item: Mapping[str, Any]) -> tuple[str, str] | None:
    from providers.sync.kodi._addon_sync import REF_KEY

    raw = item.get("_kodi_raw")
    ref = raw.get(REF_KEY) if isinstance(raw, Mapping) else None
    if isinstance(ref, list) and len(ref) == 2 and ref[0] and ref[1]:
        return str(ref[0]), str(ref[1])
    return None


class LibraryIndex:
    def __init__(self, movies: Iterable[Mapping[str, Any]], episodes: Iterable[Mapping[str, Any]], tvshows: Iterable[Mapping[str, Any]]):
        self.items: list[dict[str, Any]] = []
        self.unidentified_shows: Counter[str] = Counter()
        show_ids_by_id: dict[int, dict[str, str]] = {}
        show_year_by_id: dict[int, int] = {}
        for row in tvshows:
            show_id = to_int(row.get("tvshowid"))
            ids = normalize_uniqueids(row.get("uniqueid"))
            if show_id is not None and ids:
                show_ids_by_id[show_id] = ids
            year = to_int(row.get("year"))
            if show_id is not None and year:
                show_year_by_id[show_id] = year
        for row in movies:
            item = movie_item(row)
            if item:
                item["_kodi_raw"] = dict(row)
                self.items.append(item)
        for row in episodes:
            if kodi_item_id(row, "episode") is not None and (to_int(row.get("tvshowid")) or -1) not in show_ids_by_id:
                self.unidentified_shows[str(row.get("showtitle") or "").strip() or "Unknown show"] += 1
                continue
            item = episode_item(row, show_ids_by_id, show_year_by_id)
            if item:
                item["_kodi_raw"] = dict(row)
                self.items.append(item)
        self.by_key: dict[str, list[dict[str, Any]]] = {}
        for item in self.items:
            kodi_id = to_int(item.get("_kodi_id"))
            kodi_type = str(item.get("_kodi_type") or item.get("type") or "").strip().lower()
            kodi_key = f"kodi:{kodi_type}:{kodi_id}" if kodi_id is not None and kodi_type in {"movie", "episode"} else ""
            for key in sorted(set(keys_for_item(item)) | resolution_keys(item) | {item_key(item), kodi_key}):
                if key and key != "unknown:":
                    self.by_key.setdefault(key, []).append(item)

    def candidates(self, item: Mapping[str, Any]) -> list[dict[str, Any]]:
        candidates: list[dict[str, Any]] = []
        seen_ids: set[tuple[str, int]] = set()
        media_type = id_minimal(item).get("type")
        for key in sorted(resolution_keys(item)):
            for candidate in self.by_key.get(key, []):
                if candidate.get("_kodi_type") != media_type:
                    continue
                ident = (str(candidate.get("_kodi_type") or ""), int(candidate.get("_kodi_id") or 0))
                if ident not in seen_ids:
                    seen_ids.add(ident)
                    candidates.append(candidate)
        return candidates

    def resolve(self, item: Mapping[str, Any]) -> tuple[dict[str, Any] | None, str]:
        candidates = [c for c in self.candidates(item) if (to_int(c.get("_kodi_id")) or 0) > 0]
        candidates = _episode_id_candidates(item, candidates)
        if len(candidates) == 1:
            return candidates[0], "ok"
        if not candidates:
            return None, "not_found"
        refs = {_addon_ref(c) for c in candidates}
        if len(refs) == 1 and None not in refs:
            return min(candidates, key=lambda c: to_int(c.get("_kodi_id")) or 0), "ok"
        return None, "ambiguous"


def library_index(adapter: Any, feature: str = "") -> LibraryIndex:
    cache_name = f"_kodi_library_index_{str(feature or 'all').strip().lower() or 'all'}"
    cached = getattr(adapter, cache_name, None)
    if isinstance(cached, LibraryIndex):
        return cached
    client = getattr(adapter, "client", None)
    if client is None:
        raise RuntimeError("missing_kodi_client")
    movie_props, episode_props, show_props = properties_for_feature(feature)
    cfg = getattr(adapter, "config", None)
    cfg_map: Mapping[str, Any] = cfg if isinstance(cfg, Mapping) else {}
    instance_id = getattr(adapter, "instance_id", "default")
    selected_paths = selected_library_paths(cfg_map, feature, instance_id)
    blocked_paths = blocked_library_paths(cfg_map, feature, instance_id)
    pfilter = path_filter_for(selected_paths, blocked_paths)
    if callable(getattr(client, "library_rows", None)):
        try:
            movies, episodes, tvshows = client.library_rows(feature, path_filter=pfilter)
        except TypeError:
            movies, episodes, tvshows = client.library_rows(feature)
    else:
        try:
            movies = client.get_movies(movie_props, pfilter) if pfilter else client.get_movies(movie_props)
        except TypeError:
            movies = client.get_movies()
        try:
            episodes = client.get_episodes(episode_props, pfilter) if pfilter else client.get_episodes(episode_props)
        except TypeError:
            episodes = client.get_episodes()
        try:
            tvshows = client.get_tvshows(show_props, pfilter) if pfilter else client.get_tvshows(show_props)
        except TypeError:
            tvshows = client.get_tvshows()
    if selected_paths or blocked_paths:
        movie_count = len(movies or [])
        episode_count = len(episodes or [])
        tvshow_count = len(tvshows or [])
        log(
            str(feature or "library"),
            "debug",
            "index_fetch_counts",
            source="selected_libraries",
            count=movie_count + episode_count,
            libraries=len(selected_paths),
            blocked_libraries=len(blocked_paths),
            allowed_library_paths=selected_paths,
            blocked_library_paths=blocked_paths,
            movies=movie_count,
            episodes=episode_count,
            tvshows=tvshow_count,
        )
    idx = LibraryIndex(movies, episodes, tvshows)
    if idx.unidentified_shows:
        log(
            str(feature or "library"),
            "warning",
            "show_ids_missing",
            episodes=sum(idx.unidentified_shows.values()),
            shows=sorted(idx.unidentified_shows)[:20],
            hint="Refresh these shows in Kodi so they get TMDb, TVDb or IMDb IDs; their episodes are skipped until then.",
        )
    setattr(adapter, cache_name, idx)
    return idx


def feature_index(adapter: Any, feature: str) -> dict[str, dict[str, Any]]:
    from providers.sync._mod_common import observation_time

    idx = library_index(adapter, feature)
    out: dict[str, dict[str, Any]] = {}
    prior_ratings = _load_kodi_ratings_baseline(adapter) if feature == "ratings" else {}
    prior_progress = _load_kodi_progress_baseline(adapter) if feature == "progress" else {}
    now_iso = observation_time(adapter, _utc_now_iso) if feature in {"ratings", "progress"} else ""
    for base in idx.items:
        item = dict(base)
        raw_obj = item.get("_kodi_raw")
        raw: Mapping[str, Any] = raw_obj if isinstance(raw_obj, Mapping) else {}
        if feature == "history":
            playcount = to_int(raw.get("playcount")) or 0
            if playcount <= 0:
                continue
            item["watched"] = True
            item["watched_at"] = kodi_lastplayed_to_iso(raw.get("lastplayed"), item=item)
            if not item.get("watched_at"):
                log(
                    "history",
                    "warning",
                    "timestamp_missing_after_normalize",
                    raw_lastplayed=str(raw.get("lastplayed") or "")[:80],
                    **_minimal_log_fields(item),
                )
            item["kodi_lastplayed_raw"] = str(raw.get("lastplayed") or "").strip()
            item["kodi_timezone"] = _timezone_label_used(raw.get("lastplayed"))
            item["watched_at_source"] = "kodi_lastplayed"
            item["playcount"] = playcount
        elif feature == "ratings":
            rating = rating_for_write(raw)
            if rating is None:
                continue
            item["rating"] = rating
        elif feature == "progress":
            progress_ms, duration_ms, pct = resume_ms(raw)
            if not progress_ms:
                continue
            item["progress_ms"] = progress_ms
            item["duration_ms"] = duration_ms
            if pct is not None:
                item["progress_percent"] = pct
        else:
            continue
        key = item_key(item)
        if feature == "ratings":
            rated_at, rated_at_source = _managed_rating_metadata(prior_ratings.get(key), int(item["rating"]), now_iso)
            item["rated_at"] = rated_at
            item["rated_at_source"] = rated_at_source
        if feature == "progress":
            played = kodi_lastplayed_to_iso(raw.get("lastplayed"), item=item)
            progress_at, progress_at_source = _managed_progress_metadata(prior_progress.get(key), item, now_iso, played)
            item["progress_at"] = progress_at
            item["progress_at_source"] = progress_at_source
        out[key] = item
    log(feature, "info", "index_done", count=len(out))
    return out


def apply_set_details(adapter: Any, target: Mapping[str, Any], payload: Mapping[str, Any]) -> None:
    client = getattr(adapter, "client", None)
    if client is None:
        raise RuntimeError("missing_kodi_client")
    media_type = str(target.get("_kodi_type") or target.get("type") or "").lower()
    kodi_id = int(target.get("_kodi_id") or 0)
    set_target = getattr(client, "set_target", None)
    if callable(set_target):
        set_target(media_type, kodi_id, payload, target)
        return
    if media_type == "movie":
        client.set_movie(kodi_id, payload)
    elif media_type == "episode":
        client.set_episode(kodi_id, payload)
    else:
        raise RuntimeError("unsupported_media_type")


def operation_result(adapter: Any, feature: str, op: str, items: Iterable[Mapping[str, Any]], payload_for: Any, *, dry_run: bool = False) -> dict[str, Any]:
    from providers.sync._mod_common import build_op_result
    from cw_platform.matching_details import CANDIDATE_LIMIT, match_details

    rows = list(items or [])
    if dry_run:
        return build_op_result(ok=True, count=len(rows), dry_run=True)
    idx = library_index(adapter, feature)
    applied = 0
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    reasons: Counter[str] = Counter()

    for source in rows:
        key = item_key(source)
        target, reason = idx.resolve(source)
        if target is None:
            reasons[reason] += 1
            candidates = idx.candidates(source)
            details = match_details({"candidate_count": len(candidates), "candidates": [
                {**{field: candidate[field] for field in ("type", "title", "year", "season", "episode", "ids", "show_ids") if field in candidate},
                 "local_id": candidate.get("_kodi_id")}
                for candidate in candidates[:CANDIDATE_LIMIT]
            ]})
            unresolved.append({"key": key, "item": dict(source), "reason": reason, "match_details": details})
            results.append({"status": "unresolved", "key": key, "reason": reason})
            continue
        try:
            payload, skip_reason = payload_for(source, target)
            if skip_reason:
                reasons[skip_reason] += 1
                unresolved.append({"key": key, "item": dict(source), "reason": skip_reason})
                results.append({"status": "unresolved", "key": key, "reason": skip_reason})
                continue
            apply_set_details(adapter, target, payload)
            applied += 1
            confirmed.append(key)
            results.append({"status": "applied", "key": key, "remote_item_id": target.get("_kodi_id")})
        except Exception as exc:
            reasons["write_failed"] += 1
            unresolved.append({"key": key, "item": dict(source), "reason": "write_failed", "hint": str(exc)})
            results.append({"status": "failed", "key": key, "reason": "write_failed", "hint": str(exc)})

    log(feature, "info", "write_done", op=op, applied=applied, unresolved=len(unresolved), failed=reasons.get("write_failed", 0))
    return build_op_result(
        ok=not bool(reasons.get("write_failed")),
        count=applied,
        confirmed_keys=confirmed,
        unresolved_keys=[u["key"] for u in unresolved if u.get("key")],
        unresolved=unresolved,
        results=results,
        reason_counts=dict(reasons),
    )


def health_payload(adapter: Any) -> dict[str, Any]:
    start = time.perf_counter()
    try:
        detected = adapter.client.verify()
        version = str(detected.get("jsonrpc_version") or "")
        major = to_int(version.split(".", 1)[0]) if version else None
        details: dict[str, Any] = {"kodi_version": detected.get("kodi_version"), "jsonrpc_version": version}
        status = "ok"
        if major is not None and major > 13:
            status = "compat_warning"
            details["warning"] = "Kodi JSON-RPC major version is newer than the tested v13 API family."
        return {"ok": True, "status": status, "latency_ms": int((time.perf_counter() - start) * 1000), "details": details}
    except KodiAuthError as exc:
        return {"ok": False, "status": exc.reason, "latency_ms": int((time.perf_counter() - start) * 1000), "details": {"reason": exc.reason}}
    except Exception as exc:
        return {"ok": False, "status": "service_unavailable", "latency_ms": int((time.perf_counter() - start) * 1000), "details": {"reason": str(exc)}}
