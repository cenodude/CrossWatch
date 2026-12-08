# providers/scrobble/movieparadise/sink.py
# CrossWatch - Movie Paradise playback scrobbles, resume points and completed watches (Premium)
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from typing import Any

import requests

from cw_platform import movieparadise_http as mp_http
from cw_platform.config_base import load_config
from cw_platform.event_archive import record_watch
from cw_platform.provider_instances import normalize_instance_id
from providers.auth import _auth_MOVIEPARADISE as auth
from providers.scrobble._auto_remove_watchlist import remove_across_providers_by_ids
from providers.scrobble._play_window import account_lock, note_play, recent_play
from providers.scrobble._watched_gate import resolve_stop_action, scrobble_watch_policy
from providers.scrobble.routes import REWATCH_WINDOW_HOURS, progress_step
from providers.scrobble.scrobble import ScrobbleEvent, mask_account
from services.activity import record_scrobble_event

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

SCROBBLE_URL = f"{auth.API_BASE}/v1/scrobble"
PREMIUM_CACHE_S = 3600.0
PROCESSED_RETRIES = 2
PROCESSED_WAIT_S = 2.0
MAX_DURATION_MS = 86_400_000
PLAY_TAIL_PROGRESS = 80
RETRYABLE_CODES = {"rate_limited", "busy", "in_progress", "unavailable"}


def _log(msg: str, lvl: str = "INFO") -> None:
    level = str(lvl or "INFO").upper()
    if level == "DEBUG":
        try:
            if not (load_config().get("runtime") or {}).get("debug"):
                return
        except Exception:
            return
    if BASE_LOG is not None:
        try:
            BASE_LOG(msg, level=level, module="MOVIEPARADISE-SINK")
            return
        except Exception:
            pass
    print(f"[MOVIEPARADISE-SINK:{level}] {msg}")


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed == parsed else None


def _setting(cfg: Mapping[str, Any], key: str, default: float, *, watch: bool = False) -> float:
    sc = cfg.get("scrobble") or {}
    parsed = _number((sc.get("watch" if watch else "trakt") or {}).get(key, default))
    return parsed if parsed is not None else default


def _media_name(event: ScrobbleEvent) -> str:
    title = event.title or "?"
    if event.media_type == "episode":
        return f"{title} S{int(event.season or 0):02d}E{int(event.number or 0):02d}"
    return f"{title} ({event.year})" if event.year else title


def _clean(value: Any) -> str:
    text = str(value or "").strip()
    return text if text and text not in ("0", "None") else ""


def media_payload(event: ScrobbleEvent) -> dict[str, Any]:
    ids = event.ids or {}
    if event.media_type == "movie":
        tmdb, imdb = _clean(ids.get("tmdb")), _clean(ids.get("imdb"))
        movie: dict[str, Any] = {}
        if tmdb.isdigit():
            movie["tmdb"] = int(tmdb)
        elif imdb.startswith("tt"):
            movie["imdb"] = imdb
        if not movie:
            raise ValueError("missing_supported_id")
        return {"movie": {"ids": movie}}
    if event.media_type != "episode":
        raise ValueError("unsupported_media_type")
    show = {key[:-5]: _clean(value) for key, value in ids.items() if key.endswith("_show") and _clean(value)}
    for source in ("tvdb", "tmdb"):
        own = _clean(ids.get(source))
        if own.isdigit() and show.get(source) and own != show[source]:
            show_ref = (f"tmdb:show:{show['tmdb']}" if show.get("tmdb", "").isdigit()
                        else f"imdb:{show['imdb']}" if show.get("imdb", "").startswith("tt") else "")
            if show_ref:
                return {"target": {"showRef": show_ref, "episodeRef": f"{source}:{own}"}}
    show_ids: dict[str, Any] = {}
    if show.get("tmdb", "").isdigit():
        show_ids["tmdb"] = int(show["tmdb"])
    elif show.get("imdb", "").startswith("tt"):
        show_ids["imdb"] = show["imdb"]
    season, number = event.season, event.number
    if not show_ids or season is None or number is None or int(season) < 0 or int(number) < 1:
        raise ValueError("missing_supported_id")
    return {"show": {"ids": show_ids}, "episode": {"season": int(season), "number": int(number)}}


def _duration_ms(event: ScrobbleEvent) -> int:
    raw = event.raw if isinstance(event.raw, Mapping) else {}
    metadata, item = raw.get("Metadata"), raw.get("Item")
    candidates = [_number(event.duration_ms)]
    if isinstance(metadata, Mapping):
        candidates.append(_number(metadata.get("duration")))
    for block in (item, raw):
        ticks = _number(block.get("RunTimeTicks")) if isinstance(block, Mapping) else None
        candidates.append(ticks / 10_000 if ticks is not None else None)
    value = next((v for v in candidates if v is not None and 0 < v <= MAX_DURATION_MS), 0)
    return int(value)


def _timing(event: ScrobbleEvent, progress: float) -> dict[str, Any]:
    duration = _duration_ms(event)
    if duration < 1:
        return {"progress": round(progress, 1)}
    position = _number(event.position_ms)
    if position is None or not 0 <= position <= duration or abs(position * 100 / duration - progress) >= 1:
        position = duration * progress / 100
    return {"positionMs": min(duration, round(position)), "durationMs": duration}


def _tokens(event: ScrobbleEvent) -> set[str]:
    ids = event.ids or {}
    if event.media_type == "episode":
        suffix = f":s{event.season}e{event.number}"
        return ({f"show:{k[:-5]}:{_clean(v)}{suffix}" for k, v in ids.items() if k.endswith("_show") and _clean(v)}
                | {f"episode:{k}:{_clean(v)}{suffix}" for k, v in ids.items() if k in ("tmdb", "tvdb") and _clean(v)})
    return {f"movie:{k}:{_clean(v)}" for k, v in ids.items() if k in ("tmdb", "imdb", "tvdb") and _clean(v)}


def _problem(response: Any) -> str:
    try:
        body = response.json()
    except Exception:
        return ""
    return str(body.get("code") or "") if isinstance(body, Mapping) else ""


class MovieParadiseSink:
    name = "movieparadise"

    def __init__(self, cfg_provider: Callable[[], dict[str, Any]] | None = None, instance_id: Any = None) -> None:
        self._cfg_provider = cfg_provider or load_config
        self.instance_id = normalize_instance_id(instance_id)
        self._lock = threading.RLock()
        self._sessions: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._premium_refused: dict[str, float] = {}

    def _post(self, config: Mapping[str, Any], body: Mapping[str, Any], key: str) -> dict[str, Any]:
        with requests.Session() as session:
            response = auth.request_with_auth(session, "POST", SCROBBLE_URL, cfg=config, instance_id=self.instance_id,
                                              json=dict(body), headers={"Idempotency-Key": key}, timeout=15, max_retries=1)
        return {"status": int(response.status_code), "code": _problem(response),
                "processed": mp_http.header(response.headers, "X-MP-Event-Processed").lower() == "true",
                "retry_after": mp_http.retry_after_seconds(response.headers),
                "watch_status": mp_http.header(response.headers, "X-MP-Watch-Status").lower(),
                "watch_reason": mp_http.header(response.headers, "X-MP-Watch-Reason")}

    def _deliver(self, config: Mapping[str, Any], body: Mapping[str, Any], key: str, *, final: bool) -> dict[str, Any]:
        attempts = PROCESSED_RETRIES + 1 if final else 1
        answer: dict[str, Any] = {}
        for attempt in range(attempts):
            answer = self._post(config, body, key)
            if answer["status"] != 202 or answer["processed"] or attempt == attempts - 1:
                break
            time.sleep(min(PROCESSED_WAIT_S, answer["retry_after"] or PROCESSED_WAIT_S))
        return answer

    def _player(self, event: ScrobbleEvent, source: str, source_instance: str) -> str:
        seed = json.dumps([source, source_instance, event.server_uuid or "", event.account or ""])
        return f"crosswatch-{source}-{hashlib.sha256(seed.encode()).hexdigest()[:16]}"[:128]

    def send(self, event: ScrobbleEvent, cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
        config = dict(cfg if cfg is not None else self._cfg_provider() or {})
        block = auth.provider_block(config, self.instance_id)
        if not block.get("access_token"):
            return {"ok": False, "error": "not_configured", "retryable": False}
        if event.action not in ("start", "pause", "stop"):
            return {"ok": False, "error": "invalid_action", "retryable": False}
        progress = _number(event.progress)
        if progress is None or not 0 <= progress <= 100:
            return {"ok": False, "error": "invalid_progress", "retryable": False}
        account = mp_http.account_key(block, self.instance_id)
        refused_at = self._premium_refused.get(account, 0.0)
        if refused_at and time.time() - refused_at < PREMIUM_CACHE_S:
            return {"ok": True, "skipped": True, "reason": "premium_required", "retryable": False}
        try:
            media = media_payload(event)
        except ValueError as exc:
            self._archive(event, config, event.action, progress, "fail", str(exc))
            return {"ok": False, "error": str(exc), "retryable": False}
        watch = (config.get("scrobble") or {}).get("watch") or {}
        source = str(watch.get("route_provider") or "watcher")
        source_instance = str(watch.get("route_provider_instance") or "default")
        scope = json.dumps([account, source, source_instance, event.server_uuid, event.account, event.session_key])
        tokens = _tokens(event)
        key = scope + json.dumps(media, sort_keys=True)
        name = _media_name(event)
        user = mask_account(event.account)
        with account_lock(self.name, account), self._lock:
            now = time.time()
            for stale in [k for k, v in self._sessions.items() if now - v["seen"] > 21600]:
                self._sessions.pop(stale)
            key = next((k for k, v in self._sessions.items() if v.get("scope") == scope and v.get("tokens", set()) & tokens), key)
            state = self._sessions.setdefault(key, {"seen": now})
            state["seen"] = now
            self._sessions.move_to_end(key)
            while len(self._sessions) > 512:
                self._sessions.popitem(last=False)
            if event.action == "start" and progress <= 2 and (state.get("completed") or state.get("pending")):
                state.clear()
                state["seen"] = now
            state.update(scope=scope, tokens=state.get("tokens", set()) | tokens)
            if state.get("completed"):
                return {"ok": True, "skipped": True, "reason": "session_completed"}
            requested = event.action
            if requested == "stop":
                policy = scrobble_watch_policy(self.name)
                requested = resolve_stop_action(progress, max(policy["minimum"], _setting(config, "watched_at", 90)))
                previous_progress = state.get("progress")
                if (not event.raw.get("_cw_preserve_stop") and not event.raw.get("_cw_seek")
                        and progress >= 98 and previous_progress is not None
                        and previous_progress < _setting(config, "stop_pause_threshold", 85) and progress - previous_progress >= 30):
                    requested = "pause"
                    progress = previous_progress
                if requested == "pause" and progress < (policy["provider_min"] or 0):
                    requested = "end"
                if requested == "end" and state.get("action") == "stop":
                    return {"ok": True, "skipped": True, "reason": "already_stopped"}
            recent = recent_play(self.name, account, state["tokens"])
            if recent and requested == "stop":
                return self._end_repeat(event, config, state, media, source, source_instance, progress)
            if requested == "start":
                if progress >= _setting(config, "suppress_start_at", 99, watch=True):
                    return {"ok": True, "skipped": True, "reason": "start_suppressed"}
                if recent and progress >= PLAY_TAIL_PROGRESS and not state.get("action"):
                    return {"ok": True, "skipped": True, "reason": "play_just_finished"}
                previous = state.get("action")
                step = progress_step(_setting(config, "progress_step", 25))
                if previous in ("start", "progress", "resume") and not event.raw.get("_cw_seek") and abs(progress - state.get("progress", 0)) < step:
                    return {"ok": True, "skipped": True, "reason": "progress_step",
                            "previous_progress": state.get("progress", 0), "progress_step": step}
                action = "resume" if previous == "pause" else "progress" if previous in ("start", "progress", "resume") else "start"
            elif requested == "pause":
                if (state.get("action") == "pause" and state.get("progress") == progress
                        and now - state.get("sent_at", 0) < _setting(config, "pause_debounce_seconds", 5, watch=True)):
                    return {"ok": True, "skipped": True, "reason": "debounced"}
                action = "pause"
            else:
                action = "stop"
            completed = requested == "stop"
            session_id = state.setdefault("session_id", f"cw-{uuid.uuid4().hex}")
            body: dict[str, Any] = {"action": action, "occurredAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                                    "playerId": self._player(event, source, source_instance), "sessionId": session_id, **media,
                                    **({"progress": round(progress, 1)} if recent else _timing(event, progress))}
            if completed:
                body["completed"] = True
            idempotency_key = f"cw-{uuid.uuid4().hex}"
            if completed:
                body, idempotency_key = state.setdefault("pending", (body, idempotency_key))
            _log(f"intent action={action} media={json.dumps(media, sort_keys=True)} p={progress:.1f}", "DEBUG")
            try:
                answer = self._deliver(config, body, idempotency_key, final=completed)
            except mp_http.LimitReached as exc:
                self._archive(event, config, action, progress, "fail", "rate_limited")
                _log(f"{action} for {name} waits for the Movie Paradise {exc.policy} limit ({int(exc.retry_after)}s)", "WARN")
                return {"ok": False, "error": "rate_limited", "retryable": True, "retry_after": exc.retry_after}
            except (requests.RequestException, auth.MovieParadiseAuthError) as exc:
                self._archive(event, config, action, progress, "fail", "request_failed")
                _log(f"{action} for {name} failed: {type(exc).__name__}", "WARN")
                return {"ok": False, "error": "request_failed", "retryable": not isinstance(exc, auth.MovieParadiseAuthError)}
            status, code = answer["status"], answer["code"]
            _log(f"send action={action} status={status} processed={answer['processed']}", "DEBUG")
            if status == 403 and code == "premium_required":
                state.pop("pending", None)
                self._premium_refused[account] = time.time()
                self._archive(event, config, action, progress, "fail", "premium_required")
                _log("Movie Paradise scrobbling needs a Premium account; events are skipped for an hour before checking again", "WARN")
                return {"ok": False, "error": "premium_required", "retryable": False}
            if status != 202:
                retryable = status in (408, 429) or status >= 500 or code in RETRYABLE_CODES
                if completed and not retryable:
                    state.pop("pending", None)
                self._archive(event, config, action, progress, "fail", code or f"http_{status}")
                _log(f"{action} for {name} refused: status={status} code={code or '-'}", "WARN")
                return {"ok": False, "error": code or f"http_{status}", "retryable": retryable, "retry_after": answer["retry_after"]}
            state.update(action=action, progress=progress, sent_at=now, completed=completed)
            if action == "stop":
                state.pop("session_id", None)
            if completed:
                state.pop("pending", None)
                if answer["watch_status"] != "not_recorded":
                    note_play(self.name, account, state["tokens"])
                if answer["watch_status"] in ("already", "not_recorded"):
                    reason = "already_recorded" if answer["watch_status"] == "already" else answer["watch_reason"] or "not_recorded"
                    self._archive(event, config, action, progress, "skipped", reason)
                    if answer["watch_status"] == "already":
                        self._auto_remove(event, config)
                    _log(f"play not added by Movie Paradise ({reason}) media='{name}'")
                    return {"ok": True, "log_status": "skipped", "reason": reason, "processed": answer["processed"]}
            if completed or action != "stop":
                self._archive(event, config, action, progress, "ok")
            if completed:
                try:
                    record_scrobble_event(event, source=source, source_instance=source_instance, target="movieparadise",
                                          target_instance=self.instance_id, progress=progress)
                except Exception:
                    pass
                self._auto_remove(event, config)
            _log(f"scrobble {action} user='{user}' p={progress:.1f}% media='{name}'")
            return {"ok": True, "action": action, "processed": answer["processed"], "completed": completed}

    def _end_repeat(self, event: ScrobbleEvent, config: Mapping[str, Any], state: dict[str, Any], media: Mapping[str, Any],
                    source: str, source_instance: str, progress: float) -> dict[str, Any]:
        state.pop("pending", None)
        session_id = state.pop("session_id", None)
        if session_id and state.get("action"):
            body = {"action": "stop", "occurredAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                    "playerId": self._player(event, source, source_instance), "sessionId": session_id, **media, "progress": 0}
            try:
                self._deliver(config, body, f"cw-{uuid.uuid4().hex}", final=False)
            except (mp_http.LimitReached, requests.RequestException, auth.MovieParadiseAuthError) as exc:
                _log(f"ending the repeated play of {_media_name(event)} failed: {type(exc).__name__}", "DEBUG")
        state.update(action="stop", progress=progress, sent_at=time.time(), completed=True)
        self._archive(event, config, "stop", progress, "skipped", "rewatch_window")
        _log(f"play skipped, another one within {REWATCH_WINDOW_HOURS}h media='{_media_name(event)}'")
        return {"ok": True, "log_status": "skipped", "reason": "rewatch_window", "rewatch_window_hours": REWATCH_WINDOW_HOURS}

    def _archive(self, event: ScrobbleEvent, cfg: Mapping[str, Any], action: str, progress: float, status: str, reason: str = "") -> None:
        if event.action not in ("start", "stop") or (status == "ok" and action not in ("start", "stop")):
            return
        watch = (cfg.get("scrobble") or {}).get("watch") or {}
        try:
            record_watch(event, action=action, source_provider=str(watch.get("route_provider") or "watcher"),
                         source_instance=str(watch.get("route_provider_instance") or "default"), destination_provider="movieparadise",
                         destination_instance=self.instance_id, progress=progress, status=status, reason=reason)
        except Exception:
            pass

    def _auto_remove(self, event: ScrobbleEvent, cfg: Mapping[str, Any]) -> None:
        sc = cfg.get("scrobble") or {}
        options = (sc.get("watch") or {}).get("route_options") or {}
        mode = options.get("auto_remove_watchlist", "inherit")
        types = sc.get("delete_plex_types") or []
        if isinstance(types, str):
            types = [types]
        if mode == "off" or (mode != "on" and not sc.get("delete_plex")) or event.media_type not in {str(t).rstrip("s") for t in types}:
            return
        try:
            remove_across_providers_by_ids(event.ids, event.media_type, scope=f"movieparadise:{self.instance_id}")
        except Exception:
            pass
