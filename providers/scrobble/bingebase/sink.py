# providers/scrobble/bingebase/sink.py
# CrossWatch - BingeBase live scrobbles through the v1 scrobble endpoints
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable, Mapping
from types import SimpleNamespace
from typing import Any

import requests

from cw_platform.config_base import load_config
from cw_platform.event_archive import record_watch
from cw_platform.provider_instances import normalize_instance_id
from providers.auth import _auth_BINGEBASE as auth
from providers.scrobble._auto_remove_watchlist import remove_across_providers_by_ids
from providers.scrobble._episode_ids import episode_ids
from providers.scrobble._watched_gate import resolve_stop_action
from providers.scrobble.routes import REWATCH_WINDOW_HOURS, progress_step
from providers.scrobble.scrobble import ScrobbleEvent, mask_account
from providers.sync.bingebase._common import BingeBaseSyncError, account_key, body_of, request, target_payload
from services.activity import record_scrobble_event

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

SESSION_TTL_S = 21600
MAX_SESSIONS = 512
MAX_DURATION_MS = 86_400_000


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
            BASE_LOG(msg, level=level, module="BINGEBASE-SINK")
            return
        except Exception:
            pass
    print(f"[BINGEBASE-SINK:{level}] {msg}")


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


def _item(event: ScrobbleEvent) -> dict[str, Any]:
    ids = dict(event.ids or {})
    item: dict[str, Any] = {"type": event.media_type, "title": event.title,
                            "ids": {k: v for k, v in ids.items() if not k.endswith("_show")}}
    if event.media_type == "episode":
        show_ids = {k[:-5]: v for k, v in ids.items() if k.endswith("_show")}
        item.update(ids=episode_ids(ids, show_ids), show_ids=show_ids, season=event.season, episode=event.number)
    elif event.media_type != "movie":
        raise BingeBaseSyncError("unsupported_media_type")
    return item


def media_payload(event: ScrobbleEvent) -> dict[str, Any]:
    payload = target_payload(_item(event), kinds=("movie", "episode"))
    if (event.raw or {}).get("_cw_episode_group") and payload["type"] == "episode":
        payload["numbering"] = "tvdb"
    return payload


def _duration_seconds(event: ScrobbleEvent) -> int:
    value = _number(event.duration_ms)
    return int(round(value / 1000)) if value is not None and 0 < value <= MAX_DURATION_MS else 0


def _tokens(media: Mapping[str, Any]) -> set[str]:
    out = {f"ids:{source}:{value}" for source, value in (media.get("ids") or {}).items()}
    show = (media.get("show") or {}).get("ids") or {}
    if media.get("season") is not None and media.get("number") is not None:
        out |= {f"show:{source}:{value}:{media['season']}:{media['number']}" for source, value in show.items()}
    return out


class BingeBaseSink:
    name = "bingebase"

    def __init__(self, cfg_provider: Callable[[], dict[str, Any]] | None = None, instance_id: Any = None) -> None:
        self._cfg_provider = cfg_provider or load_config
        self.instance_id = normalize_instance_id(instance_id)
        self._lock = threading.RLock()
        self._http = requests.Session()
        self._sessions: OrderedDict[str, dict[str, Any]] = OrderedDict()

    def _session(self, scope: str, media: Mapping[str, Any], now: float) -> dict[str, Any]:
        tokens = _tokens(media)
        for stale in [k for k, v in self._sessions.items() if now - v["seen"] > SESSION_TTL_S]:
            self._sessions.pop(stale)
        key = next((k for k, v in self._sessions.items() if v.get("scope") == scope and v.get("tokens", set()) & tokens),
                   scope + json.dumps(media, sort_keys=True))
        state = self._sessions.setdefault(key, {"seen": now})
        state["seen"] = now
        state.update(scope=scope, tokens=state.get("tokens", set()) | tokens)
        self._sessions.move_to_end(key)
        while len(self._sessions) > MAX_SESSIONS:
            self._sessions.popitem(last=False)
        return state

    def send(self, event: ScrobbleEvent, cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
        config = dict(cfg if cfg is not None else self._cfg_provider() or {})
        block = auth.provider_block(config, self.instance_id)
        if not block.get("access_token") or auth.needs_reconnect(block):
            return {"ok": True, "log_status": "skipped", "reason": "not_configured"}
        if event.action not in ("start", "pause", "stop"):
            return {"ok": False, "error": "invalid_action", "retryable": False}
        progress = _number(event.progress)
        if progress is None or not 0 <= progress <= 100:
            return {"ok": False, "error": "invalid_progress", "retryable": False}
        try:
            media = media_payload(event)
        except BingeBaseSyncError as exc:
            self._archive(event, config, event.action, progress, "fail", exc.reason)
            return {"ok": False, "error": exc.reason, "retryable": False}
        threshold = auth.watched_percent_for(config)
        adapter = SimpleNamespace(config=config, instance_id=self.instance_id, session=self._http)
        watch = (config.get("scrobble") or {}).get("watch") or {}
        source = str(watch.get("route_provider") or "watcher")
        source_instance = str(watch.get("route_provider_instance") or "default")
        scope = json.dumps([account_key(adapter), source, source_instance, event.server_uuid, event.account, event.session_key])
        name = _media_name(event)
        with self._lock:
            now = time.time()
            state = self._session(scope, media, now)
            if event.action == "start" and progress <= 2 and state.get("completed"):
                state.clear()
                state.update(seen=now, scope=scope, tokens=_tokens(media))
            if state.get("completed"):
                return {"ok": True, "log_status": "skipped", "reason": "session_completed"}
            action = event.action
            if action == "stop":
                action = resolve_stop_action(progress, threshold)
                previous = state.get("progress")
                if (not event.raw.get("_cw_preserve_stop") and not event.raw.get("_cw_seek")
                        and progress >= 98 and previous is not None and previous < _setting(config, "stop_pause_threshold", 85)
                        and progress - previous >= 30):
                    action, progress = "pause", previous
            if action == "start":
                if progress >= _setting(config, "suppress_start_at", 99, watch=True):
                    return {"ok": True, "log_status": "skipped", "reason": "start_suppressed"}
                step = progress_step(_setting(config, "progress_step", 25))
                if state.get("action") == "start" and not event.raw.get("_cw_seek") and abs(progress - state.get("progress", 0)) < step:
                    return {"ok": True, "log_status": "skipped", "reason": "progress_step",
                            "previous_progress": state.get("progress", 0), "progress_step": step}
            if (action == "pause" and state.get("action") == "pause" and state.get("progress") == progress
                    and now - state.get("sent_at", 0) < _setting(config, "pause_debounce_seconds", 5, watch=True)):
                return {"ok": True, "log_status": "skipped", "reason": "debounced"}
            if state.get("threshold") != threshold or (event.action == "stop" and state.get("threshold_set")):
                state["threshold"] = threshold
                state["threshold_set"] = auth.set_watched_percent(config, instance_id=self.instance_id, percent=threshold)
            session_id = state.setdefault("session_id", f"cw-{uuid.uuid4().hex}")
            body: dict[str, Any] = {"session_id": session_id, **media, "progress": round(progress, 1)}
            duration = _duration_seconds(event)
            if duration:
                body["duration_seconds"] = duration
            _log(f"intent action={action} media={json.dumps(media, sort_keys=True)} p={progress:.1f}", "DEBUG")
            try:
                answer = body_of(request(adapter, "POST", f"/scrobble/{action}", json=body, background=False))
            except BingeBaseSyncError as exc:
                retryable = exc.reason in ("rate_limited", "request_failed", "unavailable") or exc.status_code >= 500
                self._archive(event, config, action, progress, "fail", exc.reason)
                _log(f"{action} for {name} failed: status={exc.status_code} reason={exc.reason}", "WARN")
                return {"ok": False, "error": exc.reason, "retryable": retryable and exc.detail != "day",
                        "retry_after": exc.retry_after}
            return self._handled(event, config, state, action, progress, answer if isinstance(answer, Mapping) else {},
                                 source, source_instance, now)

    def _handled(self, event: ScrobbleEvent, config: Mapping[str, Any], state: dict[str, Any], action: str, progress: float,
                 answer: Mapping[str, Any], source: str, source_instance: str, now: float) -> dict[str, Any]:
        status, reason = str(answer.get("status") or ""), str(answer.get("reason") or "")
        returned = str(answer.get("action") or action)
        name = _media_name(event)
        user = mask_account(event.account)
        if status in ("invalid", "not_found"):
            self._archive(event, config, action, progress, "fail", reason or status)
            _log(f"{action} for {name} refused: {status} {reason or '-'}", "WARN")
            return {"ok": False, "error": reason or status, "retryable": False}
        state.update(action=action, progress=progress, sent_at=now)
        if action != "stop":
            if status == "skipped":
                _log(f"scrobble {action} skipped by BingeBase ({reason}) media='{name}'", "DEBUG")
                return {"ok": True, "log_status": "skipped", "reason": reason or "skipped"}
            self._archive(event, config, action, progress, "ok")
            _log(f"scrobble {action} user='{user}' p={progress:.1f}% media='{name}'")
            return {"ok": True, "action": returned}
        state.pop("session_id", None)
        if returned == "pause":
            _log(f"stop below the BingeBase watched threshold, kept as resume point media='{name}'")
            return {"ok": True, "action": "pause"}
        if status == "existing" and reason in ("recent_play", "scrobbled_play"):
            state["completed"] = True
            self._archive(event, config, "stop", progress, "skipped", "rewatch_window")
            _log(f"play skipped, another one within {REWATCH_WINDOW_HOURS}h media='{name}'")
            return {"ok": True, "log_status": "skipped", "reason": "rewatch_window", "rewatch_window_hours": REWATCH_WINDOW_HOURS}
        if status != "added" or returned != "scrobble":
            self._archive(event, config, "stop", progress, "skipped", reason or status or "not_recorded")
            _log(f"play not added by BingeBase ({reason or status}) media='{name}'")
            return {"ok": True, "log_status": "skipped", "reason": reason or status or "not_recorded"}
        state["completed"] = True
        self._archive(event, config, "stop", progress, "ok")
        try:
            record_scrobble_event(event, source=source, source_instance=source_instance, target="bingebase",
                                  target_instance=self.instance_id, progress=progress)
        except Exception:
            pass
        self._auto_remove(event, config)
        _log(f"scrobble stop user='{user}' p={progress:.1f}% media='{name}'")
        return {"ok": True, "action": "scrobble", "completed": True}

    def _archive(self, event: ScrobbleEvent, cfg: Mapping[str, Any], action: str, progress: float, status: str, reason: str = "") -> None:
        if event.action not in ("start", "stop") or (status == "ok" and action not in ("start", "stop")):
            return
        watch = (cfg.get("scrobble") or {}).get("watch") or {}
        try:
            record_watch(event, action=action, source_provider=str(watch.get("route_provider") or "watcher"),
                         source_instance=str(watch.get("route_provider_instance") or "default"), destination_provider="bingebase",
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
            remove_across_providers_by_ids(event.ids, event.media_type, scope=f"bingebase:{self.instance_id}")
        except Exception:
            pass


__all__ = ["BingeBaseSink", "media_payload"]
