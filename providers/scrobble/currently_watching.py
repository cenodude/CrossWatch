# providers/scrobble/currently_watching.py
# CrossWatch - Currently Watching State Management for Scrobbling Providers
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
import time
from typing import Any, Optional

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None  # type: ignore

from cw_platform.local_db.currently_watching import clear_source_streams as _db_clear_source_streams
from cw_platform.local_db.currently_watching import clear_streams as _db_clear_streams
from cw_platform.local_db.currently_watching import load_state as _db_load_state
from cw_platform.local_db.currently_watching import replace_state as _db_replace_state
from providers.scrobble.scrobble import ScrobbleEvent


def _instance_label(cfg: Any, source: Any, provider_instance: Any) -> str:
    inst = str(provider_instance or "").strip() or "default"
    try:
        from cw_platform.provider_instances import get_instance_block, sanitize_instance_label

        return sanitize_instance_label(get_instance_block(cfg, str(source or ""), inst).get("label"))
    except Exception:
        return ""


def _with_instance_labels(state: Any) -> Any:
    if not isinstance(state, dict):
        return state
    streams = state.get("streams")
    if not isinstance(streams, dict) or not streams:
        return state
    try:
        from cw_platform.config_base import load_config

        cfg = load_config() or {}
    except Exception:
        return state
    seen: dict[tuple[str, str], str] = {}
    for payload in streams.values():
        if not isinstance(payload, dict):
            continue
        source = str(payload.get("source") or "")
        inst = str(payload.get("provider_instance") or "")
        key = (source, inst)
        if key not in seen:
            seen[key] = _instance_label(cfg, source, inst)
        payload["provider_instance_label"] = seen[key]
    return state

STATE_VERSION = 2
PRUNE_AFTER_SEC = 10 * 60
ACTIVE_STATES = {"playing", "paused", "buffering"}
WATCHER_SOURCES = ("plex", "jellyfin", "emby", "kodi", "silo", "tofa", "scrob")
KODI_ADDON_SESSION_LIKE = "kodi:%:addon:%"
_STATE_LOCK = threading.RLock()


def _log(msg: str, lvl: str = "DEBUG") -> None:
    if BASE_LOG:
        try:
            BASE_LOG(str(msg), level=lvl, module="SCROBBLE")
            return
        except Exception:
            pass
    try:
        print(f"[{lvl}] currently_watching: {msg}")
    except Exception:
        pass


def load_state() -> dict[str, Any]:
    return _with_instance_labels(_db_load_state())


def clear_state() -> int:
    return _db_clear_streams()


def clear_watcher_streams() -> int:
    with _STATE_LOCK:
        return _db_clear_source_streams(WATCHER_SOURCES, keep_session_like=KODI_ADDON_SESSION_LIKE)


def _extract_tmdb_ids(ev: ScrobbleEvent) -> dict[str, Any]:
    ids = dict(getattr(ev, "ids", {}) or {})
    for key in ("tmdb", "tmdb_show"):
        v = ids.get(key)
        if v is None:
            continue
        s = str(v).strip()
        if s.isdigit():
            ids[key] = int(s)
    return ids


def _coerce_int(v: Any) -> Optional[int]:
    try:
        if v is None or isinstance(v, bool):
            return None
        s = str(v).strip()
        if not s:
            return None
        return int(float(s))
    except Exception:
        return None


def _iter_dicts(value: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            out.append(node)
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(value)
    return out


def _duration_from_raw(raw: Any) -> int | None:
    for node in _iter_dicts(raw):
        ticks = _coerce_int(node.get("RunTimeTicks") or node.get("runtime_ticks"))
        if ticks and ticks > 0:
            return int(ticks / 10_000)
        duration = _coerce_int(node.get("duration") or node.get("Duration") or node.get("duration_ms"))
        if duration and duration > 0:
            return duration * 1000 if duration < 10_000 else duration
    return None


def _cover_from_raw(raw: Any) -> str | None:
    for node in _iter_dicts(raw):
        for key in ("cover", "poster", "thumb", "grandparentThumb"):
            value = str(node.get(key) or "").strip()
            if value and (value.startswith("http://") or value.startswith("https://") or value.startswith("/art/") or value.startswith("/api/")):
                return value
    return None


def _payload_key(source: str, payload: dict[str, Any]) -> str:
    pk = str(payload.get("_key") or "").strip()
    if pk:
        return pk

    provider_instance = str(payload.get("provider_instance") or "").strip()
    sk = str(payload.get("session_key") or "").strip()
    if sk:
        return f"{source}:{provider_instance}:{sk}" if provider_instance else f"{source}:{sk}"

    #  Fallback construction for backward compatibility and non-session cases.
    raw_ids = payload.get("ids")
    ids: dict[str, Any] = raw_ids if isinstance(raw_ids, dict) else {}
    mt = str(payload.get("media_type") or payload.get("type") or "").lower()
    season = "" if payload.get("season") is None else str(payload.get("season")).strip()
    episode = str(payload.get("episode") or "").strip()

    def _id(*keys: str) -> str:
        for k in keys:
            v = ids.get(k)
            if v is None:
                continue
            s = str(v).strip()
            if s:
                return s
        return ""

    if mt == "episode":
        base = _id("tmdb_show", "tvdb_show", "imdb_show", "tmdb")
        if base and season and episode:
            return f"{source}:{mt}:{base}:s{season}:e{episode}"
    else:
        base = _id("tmdb", "imdb", "tvdb")
        if base:
            return f"{source}:{mt or 'movie'}:{base}"

    mt = str(payload.get("media_type") or payload.get("type") or "").lower()
    title = str(payload.get("title") or "")
    year = str(payload.get("year") or "")
    season = "" if payload.get("season") is None else str(payload.get("season"))
    episode = str(payload.get("episode") or "")
    pi = f":{provider_instance}" if provider_instance else ""
    return f"{source}{pi}:{mt}:{title}:{year}:{season}:{episode}"


def _payload_alias_keys(source: str, payload: dict[str, Any]) -> set[str]:
    keys: set[str] = set()
    primary = _payload_key(source, payload)
    if primary:
        keys.add(primary)

    provider_instance = str(payload.get("provider_instance") or "").strip()
    session_key = str(payload.get("session_key") or "").strip()
    if session_key:
        keys.add(f"{source}:{session_key}")
        if provider_instance:
            keys.add(f"{source}:{provider_instance}:{session_key}")
        return {k for k in keys if k}

    if provider_instance:
        legacy_payload = dict(payload)
        legacy_payload["provider_instance"] = ""
        legacy_key = _payload_key(source, legacy_payload)
        if legacy_key:
            keys.add(legacy_key)

    return {k for k in keys if k}


def _as_v2(raw: Any, source_hint: str | None = None) -> dict[str, Any]:
    if isinstance(raw, dict) and raw.get("v") == STATE_VERSION and isinstance(raw.get("streams"), dict):
        return {"v": STATE_VERSION, "streams": dict(raw.get("streams") or {})}

    if isinstance(raw, dict) and raw.get("title"):
        src = str(raw.get("source") or source_hint or "").strip() or "unknown"
        k = _payload_key(src, raw)
        return {"v": STATE_VERSION, "streams": {k: dict(raw)}}

    return {"v": STATE_VERSION, "streams": {}}


def _prune(streams: dict[str, Any], now: int) -> None:
    try:
        for k, v in list(streams.items()):
            ts = int(v.get("updated") or 0) if isinstance(v, dict) else 0
            if ts and (now - ts) > PRUNE_AFTER_SEC:
                streams.pop(k, None)
    except Exception:
        pass


def _update_stream(source: str, payload: dict[str, Any], clear_on_stop: bool) -> None:
    with _STATE_LOCK:
        now = int(time.time())
        raw = _db_load_state()
        state = _as_v2(raw, source_hint=source)
        streams = state.get("streams") or {}
        if not isinstance(streams, dict):
            streams = {}

        _prune(streams, now)

        key = _payload_key(source, payload)
        alias_keys = _payload_alias_keys(source, payload)
        st = str(payload.get("state") or "").lower()

        existing_started = 0
        existing_duration_ms: Optional[int] = None
        existing_cover: Optional[str] = None
        for alias_key in alias_keys:
            existing = streams.get(alias_key)
            if not isinstance(existing, dict):
                continue
            try:
                existing_started = max(existing_started, int(existing.get("started") or 0))
            except Exception:
                pass
            if existing_duration_ms is None:
                ed = _coerce_int(existing.get("duration_ms"))
                if ed and ed > 0:
                    existing_duration_ms = ed
            if not existing_cover:
                ec = str(existing.get("cover") or "").strip()
                if ec:
                    existing_cover = ec
            if alias_key != key:
                streams.pop(alias_key, None)

        if st == "stopped":
            for alias_key in alias_keys:
                streams.pop(alias_key, None)
        else:
            if not existing_started:
                existing_started = now
            payload["started"] = existing_started
            # Preserve stable auxiliary fields when the incoming payload lacks them.
            incoming_duration = _coerce_int(payload.get("duration_ms"))
            if (incoming_duration is None or incoming_duration <= 0) and existing_duration_ms:
                payload["duration_ms"] = existing_duration_ms
            if not str(payload.get("cover") or "").strip() and existing_cover:
                payload["cover"] = existing_cover
            streams[key] = payload

        if not streams:
            _db_clear_streams()
            return

        if not _db_replace_state({"v": STATE_VERSION, "streams": streams}):
            _log("write failed: database unavailable", "ERROR")


def update_from_event(
    source: str,
    ev: ScrobbleEvent,
    duration_ms: int | None = None,
    cover: str | None = None,
    clear_on_stop: bool = False,
    provider_instance: str | None = None,
) -> None:
    try:
        action = (ev.action or "").lower()
        state_map = {"start": "playing", "pause": "paused", "stop": "stopped"}
        state = state_map.get(action, "unknown")

        media_type = (ev.media_type or "").lower()
        if media_type not in ("movie", "episode"):
            media_type = "movie"

        season = ev.season if media_type == "episode" else None
        episode = ev.number if media_type == "episode" else None

        ids = _extract_tmdb_ids(ev)

        raw = ev.raw if isinstance(ev.raw, dict) else {}
        eff_duration_ms = int(duration_ms) if isinstance(duration_ms, int) else _duration_from_raw(raw)
        eff_cover = cover or _cover_from_raw(raw)

        payload: dict[str, Any] = {
            "source": str(source),
            "provider_instance": str(provider_instance or "").strip(),
            "media_type": media_type,
            "title": ev.title or "",
            "year": ev.year,
            "season": season,
            "episode": episode,
            "progress": int(ev.progress),
            "duration_ms": eff_duration_ms,
            "cover": eff_cover,
            "state": state,
            "updated": int(time.time()),
            "ids": ids,
            "account": ev.account,
            "server_uuid": ev.server_uuid,
            "session_key": ev.session_key,
        }
        _update_stream(str(source), payload, clear_on_stop=clear_on_stop)
    except Exception as e:
        _log(f"update_from_event failed: {e}", "ERROR")


def update_from_payload(
    source: str,
    media_type: str,
    title: str,
    year: Any,
    season: Any,
    episode: Any,
    progress: Any,
    stop: bool,
    duration_ms: Any = None,
    cover: str | None = None,
    state: str | None = None,
    clear_on_stop: bool = False,
    ids: dict[str, Any] | None = None,
    session_key: str | None = None,
    provider_instance: str | None = None,
    account: str | None = None,
) -> None:
    try:
        mt = (media_type or "").lower()
        if mt not in ("movie", "episode"):
            mt = "movie"

        prog_int = _coerce_int(progress) or 0

        if state is None:
            st_val = "stopped" if stop else ("playing" if prog_int > 0 else "unknown")
        else:
            st_val = str(state)

        payload: dict[str, Any] = {
            "source": str(source),
            "provider_instance": str(provider_instance or "").strip(),
            "media_type": mt,
            "title": title or "",
            "year": _coerce_int(year),
            "season": _coerce_int(season) if mt == "episode" else None,
            "episode": _coerce_int(episode) if mt == "episode" else None,
            "progress": prog_int,
            "duration_ms": _coerce_int(duration_ms),
            "cover": cover,
            "state": st_val,
            "updated": int(time.time()),
            "session_key": session_key,
            "account": account,
        }
        if isinstance(ids, dict) and ids:
            payload["ids"] = dict(ids)

        _update_stream(str(source), payload, clear_on_stop=clear_on_stop)
    except Exception as e:
        _log(f"update_from_payload failed: {e}", "ERROR")
