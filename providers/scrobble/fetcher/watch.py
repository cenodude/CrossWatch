# providers/scrobble/fetcher/watch.py
# CrossWatch - Live playback from CrossWatch Fetcher
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
import threading
import time
from typing import Any, Literal, cast

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

from cw_platform.config_base import load_config
from cw_platform.provider_instances import normalize_instance_id
from providers.scrobble.currently_watching import update_from_event, update_from_payload
from providers.scrobble.routes import progress_step
from providers.scrobble.scrobble import Dispatcher, ScrobbleEvent, ScrobbleSink
from providers.scrobble.sources import source_enabled

PROVIDER = "fetcher"
CLOSED_LIMIT = 512
TICK_SECONDS = 30.0
CARD_SECONDS = 120.0
PAUSED_SECONDS = 1800.0
GRACE_SECONDS = 900.0
UNKNOWN_LENGTH_SECONDS = 4 * 3600.0


@dataclass(frozen=True)
class Playback:
    session: str
    state: str
    kind: str
    video_id: str
    title: str
    year: int | None = None
    season: int | None = None
    number: int | None = None
    ids: Mapping[str, str] = field(default_factory=dict)
    progress: float | None = None
    position_ms: int | None = None
    duration_ms: int | None = None
    known: bool = False


@dataclass
class Session:
    now: Playback
    updated: float
    card_at: float
    sent: tuple[str, float] | None = None
    matched: bool = False


def _log(message: str, level: str = "INFO") -> None:
    if BASE_LOG is not None:
        BASE_LOG(message, level=level, module="FETCHER-WATCH")


class FetcherWatchService:
    def __init__(self, sinks: list[ScrobbleSink] | None = None, *, dispatcher: Any | None = None,
                 cfg_provider: Callable[[], dict[str, Any]] | None = None, instance_id: Any = "default") -> None:
        self._cfg_provider = cfg_provider or load_config
        self._instance_id = normalize_instance_id(instance_id)
        self._dispatch = dispatcher or Dispatcher(list(sinks or []), cfg_provider=self._cfg)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.RLock()
        self._sessions: dict[str, Session] = {}
        self._closed: dict[str, None] = {}

    @property
    def instance_id(self) -> str:
        return self._instance_id

    def _cfg(self) -> dict[str, Any]:
        try:
            return self._cfg_provider() or {}
        except Exception as exc:
            _log(f"settings could not be read: {type(exc).__name__}", "WARNING")
            return {}

    def _setting(self, name: str, default: float) -> Any:
        return ((self._cfg().get("scrobble") or {}).get("trakt") or {}).get(name) or default

    def _event(self, play: Playback, action: str, progress: float) -> ScrobbleEvent:
        try:
            finished = float(self._setting("force_stop_at", 95))
        except (TypeError, ValueError):
            finished = 95.0
        episode = play.kind == "episode"
        raw = {"provider": PROVIDER, "provider_instance": self._instance_id, "video_id": play.video_id, "duration_ms": play.duration_ms,
               "item": {"type": play.kind, "showtitle": play.title if episode else None, "title": None if episode else play.title},
               "_cw_preserve_stop": action == "stop" and progress >= finished}
        return ScrobbleEvent(
            action=cast(Literal["start", "pause", "stop"], action), media_type=cast(Literal["movie", "episode"], play.kind), ids=dict(play.ids),
            title=play.title, year=play.year, season=play.season, number=play.number, progress=progress, account=None,
            server_uuid=f"{PROVIDER}:{self._instance_id}", session_key=play.session, raw=raw, position_ms=play.position_ms, duration_ms=play.duration_ms)

    def _card(self, play: Playback, progress: float, state: str) -> None:
        try:
            update_from_payload(PROVIDER, play.kind, play.title, play.year, play.season, play.number, int(progress), state == "stopped",
                                duration_ms=play.duration_ms, state=state, clear_on_stop=True, ids=dict(play.ids), session_key=play.session,
                                provider_instance=self._instance_id)
        except Exception as exc:
            _log(f"playing card could not be updated: {type(exc).__name__}", "WARNING")

    def _send(self, session: Session, action: str, progress: float) -> bool:
        play = session.now
        event = self._event(play, action, progress)
        session.matched = bool(self._dispatch.dispatch(event))
        if not session.matched:
            if action == "stop":
                self._card(play, progress, "stopped")
            return False
        if action == "stop":
            self._closed[play.session] = None
            if len(self._closed) > CLOSED_LIMIT:
                self._closed.pop(next(iter(self._closed)))
        try:
            update_from_event(PROVIDER, event, duration_ms=play.duration_ms, provider_instance=self._instance_id)
        except Exception as exc:
            _log(f"playing card could not be updated: {type(exc).__name__}", "WARNING")
        _log(f"event {action} {play.kind} p={progress:.1f} sess={play.session}", "DEBUG")
        return True

    def ingest(self, play: Playback, *, now: float | None = None) -> tuple[bool, str]:
        current = time.time() if now is None else now
        with self._lock:
            if play.state == "playing":
                self._closed.pop(play.session, None)
            elif play.session in self._closed:
                return False, "session_ended"
            if not play.known:
                self._sessions.pop(play.session, None)
                self._card(play, play.progress or 0.0, play.state)
                return False, "not_matched"
            session = self._sessions.get(play.session)
            progress = play.progress if play.progress is not None or session is None else session.now.progress
            play = replace(play, progress=progress)
            if session is None:
                session = Session(play, current, current)
            session.now, session.updated, session.card_at = play, current, current
            if play.state == "stopped":
                self._sessions.pop(play.session, None)
                if progress is None:
                    self._card(play, 0.0, "stopped")
                    return False, "progress_unknown"
                return (True, "") if self._send(session, "stop", progress) else (False, "no_matching_route")
            self._sessions[play.session] = session
            if progress is None:
                self._card(play, 0.0, play.state)
                return False, "progress_unknown"
            action = "pause" if play.state == "paused" else "start"
            progress = max(1.0, progress) if action == "start" else progress
            if session.sent and session.sent[0] == action:
                moved = abs(session.sent[1] - progress)
                if moved < (progress_step(self._setting("progress_step", 25)) if action == "start" else 1.0):
                    if session.matched:
                        self._card(play, progress, play.state)
                    return False, "progress_step"
            if not self._send(session, action, progress):
                return False, "no_matching_route"
            session.sent = (action, progress)
            return True, ""

    def _expired(self, session: Session, now: float) -> bool:
        play, idle = session.now, now - session.updated
        if play.state == "paused":
            return idle > PAUSED_SECONDS
        left = play.duration_ms * (100.0 - (play.progress or 0.0)) / 100_000.0 if play.duration_ms else UNKNOWN_LENGTH_SECONDS
        return idle > left + GRACE_SECONDS

    def sweep(self, *, now: float | None = None) -> None:
        current = time.time() if now is None else now
        with self._lock:
            for key, session in list(self._sessions.items()):
                play = session.now
                if self._expired(session, current):
                    self._sessions.pop(key)
                    _log(f"session timed out without a stop sess={key}", "DEBUG")
                    if play.progress is None:
                        self._card(play, 0.0, "stopped")
                    else:
                        self._send(session, "stop", play.progress)
                elif session.matched and current - session.card_at >= CARD_SECONDS:
                    session.card_at = current
                    progress = play.progress or 0.0
                    if play.state == "playing" and play.duration_ms:
                        progress = max(progress, min(99.0, progress + (current - session.updated) * 100_000.0 / play.duration_ms))
                    self._card(play, progress, play.state)

    def start(self) -> None:
        if not source_enabled(self._cfg(), "watcher"):
            _log("Watcher source is disabled; CrossWatch Fetcher watcher not started.")
            return
        self._stop.clear()
        _log(f"Watcher ready, waiting for CrossWatch Fetcher; inst={self._instance_id}")
        while not self._stop.wait(TICK_SECONDS):
            try:
                self.sweep()
            except Exception as exc:
                _log(f"session sweep failed: {type(exc).__name__}: {exc}", "WARNING")

    def start_async(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self.start, name=f"FetcherWatch:{self._instance_id}", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread and self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join(timeout=6.0)

    def is_alive(self) -> bool:
        return bool(self._thread and self._thread.is_alive() and not self._stop.is_set())


def playback_from(live: Mapping[str, Any]) -> Playback:
    raw, item = live["raw"], live["item"]
    kind = (item or raw).get("type") or raw["kind"]
    shared: dict[str, Any] = {"session": live["session"], "state": live["state"], "kind": kind, "video_id": live["video_id"], "progress": live["progress"],
                              "position_ms": live["position_ms"], "duration_ms": live["duration_ms"]}
    if item is None:
        return Playback(**shared, title=raw["show_title"] if kind == "episode" else raw["title"], year=raw["year"], season=raw["season"], number=raw["number"])
    if kind == "movie":
        return Playback(**shared, title=item["title"], year=item["year"], ids=dict(item["ids"]), known=True)
    return Playback(**shared, title=item["series_title"], year=item["year"], season=item["season"], number=item["episode"],
                    ids={f"{name}_show": value for name, value in item["show_ids"].items()}, known=True)


def deliver(app: Any, cfg: Mapping[str, Any], instance_id: Any, live: Mapping[str, Any] | None) -> str:
    if live is None:
        return "ignored"
    if not source_enabled(dict(cfg), "watcher"):
        return "watcher_off"
    groups = getattr(getattr(app, "state", None), "watch_groups", None)
    inst = normalize_instance_id(instance_id)
    for group in groups.values() if isinstance(groups, dict) else ():
        if str(getattr(group, "provider", "")).lower() == PROVIDER and normalize_instance_id(getattr(group, "provider_instance", "")) == inst:
            ingest = getattr(getattr(group, "watcher", None), "ingest", None)
            if callable(ingest):
                accepted, reason = ingest(playback_from(live))
                return "sent" if accepted else reason
    return "no_route"


def source_ready(cfg: Mapping[str, Any], instance_id: Any) -> bool:
    from services.fetcher import block_of, is_configured

    return is_configured(block_of(cfg, instance_id))


def make_default_watch(dispatcher: Any | None = None, cfg_provider: Callable[[], dict[str, Any]] | None = None, instance_id: Any = "default",
                       sinks: list[ScrobbleSink] | None = None) -> FetcherWatchService:
    return FetcherWatchService(sinks=sinks, dispatcher=dispatcher, cfg_provider=cfg_provider, instance_id=instance_id)


WatchService = FetcherWatchService

__all__ = ["FetcherWatchService", "Playback", "WatchService", "deliver", "make_default_watch", "playback_from", "source_ready"]
