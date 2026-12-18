# providers/scrobble/silo/watch.py
# CrossWatch - Silo playback session watcher
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import threading
import time
from collections.abc import Callable, Mapping
from types import SimpleNamespace
from typing import Any, cast

from providers.sync._pagination import PageGuard

import requests

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.config_base import load_config
from cw_platform.played_writes import written_by_crosswatch
from cw_platform.provider_instances import get_instance_block, list_sync_user_ids, normalize_instance_id
from providers.auth._auth_SILO import is_configured, normalize_server_url, provider_block
from providers.scrobble.currently_watching import update_from_event as _cw_update
from providers.scrobble.currently_watching import update_from_payload as _cw_update_payload
from providers.scrobble.manual_marks import (
    CLOCK_SLACK_SECONDS,
    MAX_MARKS_PER_POLL,
    MarkTracker,
    interval_seconds,
    log_read_failure,
    log_read_health,
    mark_label,
    parse_epoch,
    wants_marks,
)
from providers.scrobble.routes import watch_poll_seconds
from providers.scrobble.scrobble import Dispatcher, ScrobbleEvent, ScrobbleSink, mask_account
from providers.scrobble.sources import source_enabled
from providers.sync.silo._common import ItemUnavailable, as_int, ids_from_content_id, in_libraries, item_detail, item_ids, read_detail, row_ids, safe_json, seconds_of, selected_libraries, series_id_of, session_content_id, silo_request
from providers.scrobble.routes import progress_step

BASE_POLL_SECONDS = 10.0
MIN_POLL_SECONDS = 2.0
MAX_BASE_POLL_SECONDS = 60.0
MAX_IDLE_POLL_SECONDS = 30.0
OFFLINE_INITIAL_RETRY_SECONDS = 30.0
OFFLINE_MAX_RETRY_SECONDS = 300.0
SEEK_JUMP_PERCENT = 10.0
MISSING_POLLS_BEFORE_STOP = 1
SESSIONS_PATH = "/profiles/household/sessions"
PROGRESS_PATH = "/progress"
MARK_PAGE = 50
MARK_MAX_PAGES = 4
COMPLETION_SLACK_SECONDS = 2.0
COMPLETION_RECHECK_SECONDS = 5.0
COMPLETION_RECHECK_MIN_PROGRESS = 50.0
MARK_RETRY_SECONDS = 6 * 3600.0


class _MarkPending(Exception):
    pass


def _log(msg: str, level: str = "INFO") -> None:
    lvl = (str(level) or "INFO").upper()
    if BASE_LOG is not None:
        try:
            BASE_LOG(str(msg), level=lvl, module="SILO-WATCH")
            return
        except Exception:
            pass
    try:
        print(f"[SILO-WATCH:{lvl}] {msg}")
    except Exception:
        pass


def _clamp_float(value: Any, default: float, low: float, high: float) -> float:
    try:
        num = float(value)
    except Exception:
        num = default
    return max(low, min(high, num))


def _float(value: Any) -> float | None:
    try:
        return float(value)
    except Exception:
        return None


def server_uuid_for(server: str) -> str:
    base = normalize_server_url(server)
    return "silo:" + hashlib.sha1(base.encode("utf-8", "ignore")).hexdigest()[:16] if base else "silo"


def progress_of(row: Mapping[str, Any]) -> tuple[float, int | None, int | None]:
    pos = _float(row.get("position_seconds"))
    dur = as_int(row.get("file_duration"))
    position_ms = int(round(pos * 1000.0)) if pos is not None and pos >= 0 else None
    duration_ms = dur * 1000 if dur and dur > 0 else None
    percent = 0.0
    if position_ms is not None and duration_ms:
        percent = max(0.0, min(100.0, position_ms / duration_ms * 100.0))
    return percent, position_ms, duration_ms


def _session_kind(content_id: str, row: Mapping[str, Any]) -> str:
    if series_id_of(content_id):
        return "episode"
    kind, _ids = ids_from_content_id(content_id)
    if kind == "movie":
        return "movie"
    media_type = str(row.get("media_type") or "").strip().lower()
    if media_type in ("series", "show", "tv") and as_int(row.get("season_number")) is not None and as_int(row.get("episode_number")) is not None:
        return "episode"
    return media_type


class SiloWatchService:
    def __init__(
        self,
        sinks: list[ScrobbleSink] | None = None,
        *,
        dispatcher: Any | None = None,
        cfg_provider: Callable[[], dict[str, Any]] | None = None,
        instance_id: Any = "default",
        poll_secs: float = BASE_POLL_SECONDS,
        quiet_startup: bool = False,
    ) -> None:
        self._cfg_provider = cfg_provider
        self._instance_id = normalize_instance_id(instance_id)
        self._dispatch = dispatcher or Dispatcher(list(sinks or []), cfg_provider=self._active_cfg)
        self._default_poll = _clamp_float(poll_secs, BASE_POLL_SECONDS, MIN_POLL_SECONDS, MAX_BASE_POLL_SECONDS)
        self._base_poll = self._default_poll
        self._max_idle_poll = MAX_IDLE_POLL_SECONDS
        self._stop = threading.Event()
        self._bg: threading.Thread | None = None
        self._sessions: dict[str, dict[str, Any]] = {}
        self._missing: dict[str, int] = {}
        self._skipped: set[str] = set()
        self._outside: dict[tuple[str, str], bool] = {}
        self._idle_poll = self._base_poll
        self._last_error: tuple[str, float] = ("", 0.0)
        self._quiet_startup = bool(quiet_startup)
        self._offline = False
        self._offline_retry = OFFLINE_INITIAL_RETRY_SECONDS
        self._marks = MarkTracker()
        self._mark_retry: dict[str, dict[str, tuple[dict[str, Any], float]]] = {}
        self.session = requests.Session()
        try:
            self.session.headers.setdefault("Accept", "application/json")
            self.session.headers["User-Agent"] = http_user_agent("Watcher", override_env="CW_SILO_UA")
        except Exception:
            pass
        lvl = "DEBUG" if self._quiet_startup else "INFO"
        _log(f"Ensuring Watcher is running; inst={self._instance_id} | wired sinks: {self.sinks_count()}", lvl)

    def sinks_count(self) -> int:
        try:
            sc = getattr(self._dispatch, "sinks_count", None)
            if callable(sc):
                return int(cast(Any, sc()))
            return len(getattr(self._dispatch, "_dispatchers", None) or getattr(self._dispatch, "_sinks", None) or [])
        except Exception:
            return 0

    @property
    def config(self) -> dict[str, Any]:
        return self._active_cfg()

    @property
    def instance_id(self) -> str:
        return self._instance_id

    def _active_cfg(self) -> dict[str, Any]:
        if self._cfg_provider:
            try:
                cfg = self._cfg_provider() or {}
                return cfg if isinstance(cfg, dict) else {}
            except Exception:
                return {}
        try:
            cfg = load_config() or {}
            return cfg if isinstance(cfg, dict) else {}
        except Exception:
            return {}

    def _block(self, cfg: Mapping[str, Any]) -> dict[str, Any]:
        return provider_block(cfg, self._instance_id)

    def _log_error_limited(self, key: str, message: str) -> None:
        now = time.time()
        last_key, last_ts = self._last_error
        if key != last_key or (now - last_ts) >= 30.0:
            _log(message, "WARNING")
            self._last_error = (key, now)

    def _mark_offline(self, exc: Exception) -> None:
        if not self._offline:
            self._offline = True
            self._offline_retry = OFFLINE_INITIAL_RETRY_SECONDS
            _log(f"Silo watcher offline: {exc}; retrying with backoff", "WARNING")
            return
        self._offline_retry = min(OFFLINE_MAX_RETRY_SECONDS, max(OFFLINE_INITIAL_RETRY_SECONDS, self._offline_retry * 2.0))

    def _mark_online(self) -> None:
        if self._offline:
            _log("Silo watcher reconnected", "INFO")
        self._offline = False
        self._offline_retry = OFFLINE_INITIAL_RETRY_SECONDS
        self._last_error = ("", 0.0)

    def _scrobble_setting(self, key: str, default: float) -> float:
        cfg = self._active_cfg()
        try:
            return float((((cfg.get("scrobble") or {}).get("trakt") or {}).get(key) or default))
        except Exception:
            return default

    def _metadata(self, row: Mapping[str, Any], detail: Mapping[str, Any] | None = None, *,
                  strict: bool = False) -> dict[str, Any] | None:
        cid = session_content_id(row)
        media_type = _session_kind(cid, row)
        if not cid or media_type not in ("movie", "episode"):
            return None
        if media_type == "movie":
            _kind, ids = ids_from_content_id(cid)
            ids = {**ids, **(row_ids(detail) if detail is not None else item_ids(self, cid, feature="watch", strict=strict and not ids))}
            if not ids:
                return None
            return {"media_type": "movie", "ids": ids, "title": str(row.get("media_title") or "").strip() or None, "year": None, "season": None, "number": None}
        if detail is None:
            detail = item_detail(self, cid, feature="watch")
        series = str(detail.get("series_id") or "") or series_id_of(cid)
        if not series:
            return None
        _kind, show_ids = ids_from_content_id(series)
        show_ids = {**show_ids, **item_ids(self, series, feature="watch", strict=strict and not show_ids)}
        if not show_ids:
            return None
        ids = {f"{k}_show": v for k, v in show_ids.items()}
        for k in ("tmdb", "tvdb", "imdb"):
            v = str(detail.get(f"{k}_id") or "").strip()
            if v and v != show_ids.get(k):
                ids[f"{k}_episode"] = v
        season = as_int(row.get("season_number"))
        number = as_int(row.get("episode_number"))
        if season is None or number is None:
            season, number = as_int(detail.get("season_number")), as_int(detail.get("episode_number"))
        if season is None or number is None:
            return None
        new_shape = str(row.get("media_type") or "").strip().lower() == "episode" and "series_name" not in row
        episode_title = row.get("media_title") if new_shape else row.get("episode_name")
        return {
            "media_type": "episode",
            "ids": ids,
            "title": str(row.get("series_title") or row.get("series_name") or "").strip() or None,
            "episode_title": str(episode_title or "").strip() or None,
            "year": None,
            "season": season,
            "number": number,
        }

    def _event(self, session: Mapping[str, Any], action: str, progress: float) -> ScrobbleEvent:
        meta = dict(session.get("meta") or {})
        duration_ms = as_int(session.get("duration_ms"))
        position_ms = as_int(session.get("position_ms"))
        raw = {
            "provider": "silo",
            "provider_instance": self._instance_id,
            "session_key": session.get("source_session_key"),
            "content_id": session.get("content_id"),
            "profile_id": session.get("profile_id"),
            "client": session.get("client"),
            "_cw_session_identity": {"user_id": session.get("profile_id"), "name": session.get("account")},
            "_cw_seek": bool(session.get("seek_pending")),
            "_cw_preserve_stop": bool(action == "stop" and progress >= self._scrobble_setting("force_stop_at", 95.0)),
        }
        return ScrobbleEvent(
            action=action,  # type: ignore[arg-type]
            media_type=str(meta.get("media_type") or "movie"),  # type: ignore[arg-type]
            ids=dict(meta.get("ids") or {}),
            title=meta.get("title"),
            year=meta.get("year"),
            season=meta.get("season"),
            number=meta.get("number"),
            progress=max(0.0, min(100.0, float(progress or 0.0))),
            account=session.get("account"),
            server_uuid=session.get("server_uuid"),
            session_key=str(session.get("session_key") or ""),
            raw=raw,
            position_ms=position_ms,
            duration_ms=duration_ms if duration_ms and duration_ms > 0 else None,
        )

    def _dispatch_event(self, ev: ScrobbleEvent, duration_ms: int | None = None) -> bool:
        accepted = bool(self._dispatch.dispatch(ev))
        if accepted:
            try:
                _cw_update("silo", ev, duration_ms=duration_ms, provider_instance=self._instance_id)
            except Exception:
                pass
            _log(f"event {ev.action} {ev.media_type} user={mask_account(ev.account)} p={ev.progress:.1f} sess={ev.session_key}", "DEBUG")
        elif ev.action == "stop":
            try:
                _cw_update_payload(
                    "silo", ev.media_type, ev.title or "", ev.year, ev.season, ev.number, ev.progress, True,
                    state="stopped", clear_on_stop=True, ids=ev.ids, session_key=ev.session_key, provider_instance=self._instance_id,
                )
            except Exception:
                pass
        return accepted

    def _whitelist(self, content_id: str, source_key: str | None = None) -> bool | None:
        allowed = selected_libraries(self, "scrobble")
        if not allowed:
            return False
        memo = (source_key, content_id) if source_key else None
        if memo is not None and memo in self._outside:
            return self._outside[memo]
        inside = in_libraries(self, content_id, allowed, feature="watch")
        if inside is None:
            return None
        if memo is not None:
            self._outside[memo] = not inside
        return not inside

    def _outside_whitelist(self, content_id: str, source_key: str | None = None) -> bool:
        outside = self._whitelist(content_id, source_key)
        return True if outside is None else outside

    def _create_session(self, row: Mapping[str, Any], source_key: str) -> dict[str, Any] | None:
        cid = session_content_id(row)
        if cid and self._outside_whitelist(cid, source_key):
            if source_key not in self._skipped:
                self._skipped.add(source_key)
                _log(f"Silo session outside whitelisted libraries skipped content={cid}", "DEBUG")
            return None
        meta = self._metadata(row)
        if not meta:
            if source_key not in self._skipped:
                self._skipped.add(source_key)
                _log(f"Silo session skipped content={cid} media_type={row.get('media_type')}: no usable ids or episode numbers", "DEBUG")
            return None
        server = str(self._block(self._active_cfg()).get("server_url") or "")
        percent, position_ms, duration_ms = progress_of(row)
        session = {
            "session_key": f"silo:{self._instance_id}:{source_key}:{row.get('started_at') or ''}",
            "source_session_key": source_key,
            "content_id": cid,
            "profile_id": str(row.get("profile_id") or ""),
            "client": str(row.get("client_label") or row.get("client_name") or ""),
            "meta": meta,
            "account": str(row.get("profile_name") or "").strip() or None,
            "server_uuid": server_uuid_for(server),
            "state": "",
            "last_action": "",
            "last_progress": percent,
            "last_emitted_progress": None,
            "position_ms": position_ms,
            "duration_ms": duration_ms,
            "seek_pending": False,
            "started_at": str(row.get("started_at") or ""),
        }
        self._sessions[source_key] = session
        return session

    def _maybe_dispatch_progress(self, session: dict[str, Any], row: Mapping[str, Any]) -> None:
        percent, position_ms, duration_ms = progress_of(row)
        state = "paused" if row.get("is_paused") is True else "playing"
        session["last_progress"] = percent
        if position_ms is not None:
            session["position_ms"] = position_ms
        if duration_ms:
            session["duration_ms"] = duration_ms
        prev_state = str(session.get("state") or "")
        prev_action = str(session.get("last_action") or "")
        prev_progress = session.get("last_emitted_progress")
        emit_action: str | None = None
        if not prev_action:
            emit_action = "start"
        elif state == "paused" and prev_state != "paused":
            emit_action = "pause"
        elif state == "playing" and prev_state == "paused":
            emit_action = "start"
        elif state == "playing" and prev_action == "start":
            try:
                last_emit = float(prev_progress if prev_progress is not None else percent)
            except Exception:
                last_emit = percent
            jump = abs(percent - last_emit)
            if jump >= progress_step(self._scrobble_setting("progress_step", 25.0)):
                emit_action = "start"
                session["seek_pending"] = bool(jump >= SEEK_JUMP_PERCENT)
        session["state"] = state
        if not emit_action:
            return
        emit_progress = max(1.0, percent) if emit_action == "start" else percent
        if self._dispatch_event(self._event(session, emit_action, emit_progress), session.get("duration_ms")):
            session["last_action"] = emit_action
            session["last_emitted_progress"] = emit_progress
        session["seek_pending"] = False

    def _stop_session(self, source_key: str) -> None:
        session = self._sessions.pop(source_key, None)
        self._missing.pop(source_key, None)
        if not session:
            return
        progress = float(session.get("last_progress") or 0.0)
        if progress < 100.0 and self._completed_after_stop(session, progress):
            _log(f"Silo finished content={session.get('content_id')} at last seen p={progress:.1f}; stop sent as 100", "DEBUG")
            progress = 100.0
            if session.get("duration_ms"):
                session["position_ms"] = session["duration_ms"]
        self._dispatch_event(self._event(session, "stop", progress), session.get("duration_ms"))

    def _instance_for_profile(self, cfg: Mapping[str, Any], profile_id: str) -> str:
        if str(self._block(cfg).get("profile_id") or "") == profile_id:
            return self._instance_id
        for user_inst in list_sync_user_ids(cfg, "silo", self._instance_id):
            if str(get_instance_block(cfg, "silo", user_inst).get("profile_id") or "") == profile_id:
                return user_inst
        return ""

    def _completed_after_stop(self, session: Mapping[str, Any], progress: float) -> bool:
        if self._completed_in_session(session):
            return True
        if progress < COMPLETION_RECHECK_MIN_PROGRESS:
            return False
        if self._stop.wait(COMPLETION_RECHECK_SECONDS):
            return False
        return self._completed_in_session(session)

    def _completed_in_session(self, session: Mapping[str, Any]) -> bool:
        cid = str(session.get("content_id") or "")
        started = parse_epoch(session.get("started_at"))
        inst = self._instance_for_profile(self._active_cfg(), str(session.get("profile_id") or ""))
        if not cid or started is None or not inst:
            return False
        try:
            rows = self._completed_rows(inst, None)
        except Exception as exc:
            _log(f"Silo completion check failed content={cid}: {exc}", "DEBUG")
            return False
        for row in rows:
            if str(row.get("media_item_id") or "") != cid or not row.get("completed"):
                continue
            if (_float(row.get("position_seconds")) or 0.0) > 0:
                continue
            done = parse_epoch(row.get("updated_at"))
            if done is not None and done >= started - COMPLETION_SLACK_SECONDS:
                return True
        return False

    def _fetch_sessions(self) -> list[dict[str, Any]]:
        resp = silo_request(self, "GET", SESSIONS_PATH)
        if resp.status_code != 200:
            raise RuntimeError(f"http:{int(resp.status_code)}")
        data = safe_json(resp)
        rows = data.get("items") if isinstance(data, Mapping) else None
        if not isinstance(rows, list):
            raise RuntimeError("invalid_response")
        return [dict(r) for r in rows if isinstance(r, Mapping)]

    def _account_instances(self, cfg: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
        out: dict[str, tuple[str, str]] = {}
        for user_inst in list_sync_user_ids(cfg, "silo", self._instance_id):
            blk = provider_block(cfg, user_inst)
            uid = str(blk.get("account_user_id") or "").strip()
            if uid and uid not in out and is_configured(blk):
                out[uid] = (user_inst, str(blk.get("account_primary_profile_id") or blk.get("profile_id") or ""))
        return out

    def _account_profile_ids(self, cfg: Mapping[str, Any], uid: str) -> set[str]:
        out: set[str] = set()
        for user_inst in list_sync_user_ids(cfg, "silo", self._instance_id):
            blk = provider_block(cfg, user_inst)
            if str(blk.get("account_user_id") or "").strip() == uid:
                out.add(str(blk.get("profile_id") or ""))
        out.discard("")
        return out

    def _fetch_account_sessions(self, cfg: Mapping[str, Any]) -> tuple[list[dict[str, Any]], set[str]]:
        rows: list[dict[str, Any]] = []
        held: set[str] = set()
        for uid, (inst, primary) in self._account_instances(cfg).items():
            reader = SimpleNamespace(config=cfg, instance_id=inst, session=self.session)
            try:
                resp = silo_request(reader, "GET", SESSIONS_PATH, headers={"X-Profile-Id": primary} if primary else None)
                if resp.status_code != 200:
                    raise RuntimeError(f"http:{int(resp.status_code)}")
                data = safe_json(resp)
                items = data.get("items") if isinstance(data, Mapping) else None
                if not isinstance(items, list):
                    raise RuntimeError("invalid_response")
                rows.extend(dict(r) for r in items if isinstance(r, Mapping))
            except Exception as exc:
                held |= self._account_profile_ids(cfg, uid)
                self._log_error_limited(f"account:{uid}:{type(exc).__name__}", f"Silo sessions of another account unavailable: {exc}")
        return rows, held

    def _wants_users(self) -> bool:
        needs = getattr(self._dispatch, "needs_user_resolution", None)
        try:
            return bool(needs()) if callable(needs) else False
        except Exception:
            return False

    def _profile_ids(self, cfg: Mapping[str, Any], block: Mapping[str, Any]) -> set[str]:
        out = {str(block.get("profile_id") or "")}
        if self._wants_users():
            for user_inst in list_sync_user_ids(cfg, "silo", self._instance_id):
                pid = str(get_instance_block(cfg, "silo", user_inst).get("profile_id") or "")
                if pid:
                    out.add(pid)
        out.discard("")
        return out

    def _tick(self) -> bool:
        cfg = self._active_cfg()
        self._base_poll = watch_poll_seconds(cfg, self._default_poll)
        self._max_idle_poll = watch_poll_seconds(cfg, MAX_IDLE_POLL_SECONDS, "idle_poll_seconds")
        block = self._block(cfg)
        if not is_configured(block):
            return False
        try:
            rows = self._fetch_sessions()
        except Exception as exc:
            self._mark_offline(exc)
            return bool(self._sessions)
        self._mark_online()
        held: set[str] = set()
        if self._wants_users():
            known = {str(r.get("id") or "") for r in rows}
            extra, held = self._fetch_account_sessions(cfg)
            rows += [r for r in extra if str(r.get("id") or "") not in known]
        profiles = self._profile_ids(cfg, block)
        seen: set[str] = set()
        active = False
        now = time.time()
        for row in rows:
            seen_cid = session_content_id(row)
            seen_pid = str(row.get("profile_id") or "").strip()
            if seen_cid and seen_pid:
                self._marks.note_session(f"{seen_pid}:{seen_cid}", now)
            source_key = str(row.get("id") or "").strip()
            if not source_key or str(row.get("profile_id") or "") not in profiles:
                continue
            seen.add(source_key)
            session = self._sessions.get(source_key)
            try:
                if session is None:
                    session = self._create_session(row, source_key)
                    if session is None:
                        continue
                active = True
                self._missing.pop(source_key, None)
                self._maybe_dispatch_progress(session, row)
            except Exception as exc:
                self._log_error_limited(f"{type(exc).__name__}:{source_key}", f"Silo session poll failed: {exc}")
        self._skipped &= seen
        self._outside = {k: v for k, v in self._outside.items() if k[0] in seen}
        for source_key in list(self._sessions.keys()):
            if source_key in seen or str(self._sessions[source_key].get("profile_id") or "") in held:
                continue
            misses = self._missing.get(source_key, 0) + 1
            self._missing[source_key] = misses
            if misses >= MISSING_POLLS_BEFORE_STOP:
                self._stop_session(source_key)
        self._poll_manual_marks(cfg, block)
        return active

    def _mark_profiles(self, cfg: Mapping[str, Any], block: Mapping[str, Any]) -> list[tuple[str, str, str]]:
        found: list[tuple[str, Mapping[str, Any]]] = [(self._instance_id, block)]
        needs = getattr(self._dispatch, "needs_user_resolution", None)
        try:
            wants_users = bool(needs()) if callable(needs) else False
        except Exception:
            wants_users = False
        if wants_users:
            for user_inst in list_sync_user_ids(cfg, "silo", self._instance_id):
                found.append((user_inst, provider_block(cfg, user_inst)))
        accepts = getattr(self._dispatch, "accepts_user", None)
        out: list[tuple[str, str, str]] = []
        seen: set[str] = set()
        for inst, item in found:
            pid = str(item.get("profile_id") or "").strip()
            name = str(item.get("profile_name") or "").strip()
            if not pid or pid in seen:
                continue
            seen.add(pid)
            probe = ScrobbleEvent(
                action="stop",
                media_type="movie",
                ids={},
                title=None,
                year=None,
                season=None,
                number=None,
                progress=100.0,
                account=name or None,
                server_uuid=None,
                session_key=None,
                raw={"_cw_session_identity": {"user_id": pid, "name": name}, "_cw_manual_mark": True, "_cw_user_probe": True},
            )
            try:
                allowed = bool(accepts(probe)) if callable(accepts) else True
            except Exception:
                allowed = True
            if allowed:
                out.append((inst, pid, name))
        return out

    def _completed_rows(self, inst: str, watermark: float | None) -> list[dict[str, Any]]:
        reader = SimpleNamespace(config=self._active_cfg(), instance_id=inst, session=self.session)
        rows: list[dict[str, Any]] = []
        cursor = ""
        guard = PageGuard(RuntimeError, "repeated completed items page", check_cancel=False)
        cursors: set[str] = set()
        for _ in range(MARK_MAX_PAGES):
            if cursor and self._stop.is_set():
                raise InterruptedError("Watcher stopped")
            params: dict[str, Any] = {"status": "completed", "limit": MARK_PAGE}
            if cursor:
                params["cursor"] = cursor
            resp = silo_request(reader, "GET", PROGRESS_PATH, params=params)
            if resp.status_code != 200:
                raise RuntimeError(f"http:{int(resp.status_code)}")
            data = safe_json(resp)
            if not isinstance(data, Mapping):
                raise RuntimeError("invalid_response")
            items = data.get("items")
            if not isinstance(items, list):
                raise RuntimeError("invalid_response")
            guard.check(items)
            rows.extend(dict(r) for r in items if isinstance(r, Mapping))
            raw_page = data.get("page")
            page: Mapping[str, Any] = raw_page if isinstance(raw_page, Mapping) else {}
            cursor = str(page.get("next_cursor") or "")
            if watermark is None or not cursor or not items:
                break
            if cursor in cursors:
                raise RuntimeError("repeated completed items cursor")
            cursors.add(cursor)
            last = items[-1] if isinstance(items[-1], Mapping) else {}
            oldest = parse_epoch(last.get("updated_at"))
            if oldest is None or oldest < watermark:
                break
        return rows

    def _mark_meta(self, inst: str, cid: str, *, confirm: bool) -> dict[str, Any] | None:
        source: dict[str, Any] = {"content_id": cid}
        series = series_id_of(cid)
        kind = _session_kind(cid, source)
        detail: dict[str, Any] | None = None
        if confirm or kind != "movie":
            reader = SimpleNamespace(config=self._active_cfg(), instance_id=inst, session=self.session)
            detail = read_detail(reader, cid, feature="watch")
            if detail is None:
                raise ItemUnavailable("silo_item_unavailable")
            state = detail.get("user_state")
            if confirm and not (isinstance(state, Mapping) and state.get("played")):
                return None
            series = series or str(detail.get("series_id") or "")
            if kind != "movie":
                source.update({
                    "season_number": detail.get("season_number"),
                    "episode_number": detail.get("episode_number"),
                })
            if kind not in ("movie", "episode"):
                source["media_type"] = detail.get("type")
        meta = self._metadata(source, detail, strict=True)
        if not meta:
            return None
        if not meta.get("title"):
            if meta.get("media_type") == "episode" and not series:
                series = str(item_detail(self, cid, feature="watch").get("series_id") or "")
            lookup = series if meta.get("media_type") == "episode" else cid
            found = item_detail(self, lookup, feature="watch") if lookup else {}
            meta["title"] = str(found.get("title") or "").strip() or None
        return meta

    def _emit_manual_mark(self, inst: str, pid: str, name: str, row: Mapping[str, Any], *, confirm: bool = False) -> bool | None:
        cid = str(row.get("media_item_id") or "").strip()
        if not cid:
            return None
        try:
            outside = self._whitelist(cid)
        except Exception as exc:
            raise _MarkPending("library_check_failed") from exc
        if outside is None:
            raise _MarkPending("library_check_failed")
        if outside:
            return None
        try:
            meta = self._mark_meta(inst, cid, confirm=confirm)
        except (ItemUnavailable, requests.RequestException) as exc:
            raise _MarkPending("detail_unavailable") from exc
        if not meta:
            return None
        seconds = seconds_of(row.get("duration_seconds"))
        duration_ms = seconds * 1000 if seconds else None
        server = str(self._block(self._active_cfg()).get("server_url") or "")
        session = {
            "session_key": f"silo:{self._instance_id}:mark:{pid}:{cid}:{row.get('updated_at') or ''}",
            "source_session_key": f"mark:{pid}:{cid}",
            "content_id": cid,
            "profile_id": pid,
            "client": "",
            "meta": meta,
            "account": name or None,
            "server_uuid": server_uuid_for(server),
            "position_ms": duration_ms,
            "duration_ms": duration_ms,
            "seek_pending": False,
        }
        ev = self._event(session, "stop", 100.0)
        raw = dict(ev.raw or {})
        raw["_cw_manual_mark"] = True
        raw["_cw_preserve_stop"] = True
        stamp = parse_epoch(row.get("updated_at"))
        if stamp:
            raw["_cw_watched_at"] = int(stamp)
        ev = ScrobbleEvent(**{**ev.__dict__, "raw": raw})
        if not self._dispatch.dispatch(ev):
            return False
        _log(f"manual mark {ev.media_type} user={mask_account(ev.account)} media='{mark_label(ev)}'", "INFO")
        return True

    def _poll_manual_marks(self, cfg: Mapping[str, Any], block: Mapping[str, Any]) -> None:
        try:
            now = time.time()
            if not self._marks.due(cfg, now) or not wants_marks(self._dispatch):
                return
            slack = interval_seconds(cfg) + CLOCK_SLACK_SECONDS
            for inst, pid, name in self._mark_profiles(cfg, block):
                who = f"user={mask_account(name)}"
                try:
                    rows = self._completed_rows(inst, self._marks.watermark(pid))
                except Exception as exc:
                    log_read_failure(self._marks, pid, who, exc, _log)
                    continue
                dated = [(str(row.get("media_item_id") or "").strip(), row, parse_epoch(row.get("updated_at"))) for row in rows]
                fresh = self._marks.fresh(pid, dated, now, slack)
                log_read_health(self._marks, pid, who, now, _log)
                listed = {str(row.get("media_item_id") or "").strip() for row in fresh}
                since: dict[str, float] = {}
                retry: dict[str, tuple[dict[str, Any], float]] = {}
                for cid, (row, first) in self._mark_retry.pop(pid, {}).items():
                    if now - first < MARK_RETRY_SECONDS:
                        since[cid] = first
                        if cid not in listed:
                            retry[cid] = (row, first)
                queue = [(row, False) for row in fresh] + [(row, True) for row, _first in retry.values()]
                pending: dict[str, tuple[dict[str, Any], float]] = {}
                admitted = 0
                for index, (row, retried) in enumerate(queue):
                    cid = str(row.get("media_item_id") or "").strip()
                    if not cid or self._marks.seen_in_session(f"{pid}:{cid}", now):
                        continue
                    if written_by_crosswatch("silo", pid, cid, parse_epoch(row.get("updated_at")), now):
                        continue
                    if (_float(row.get("position_seconds")) or 0.0) > 0:
                        continue
                    if admitted >= MAX_MARKS_PER_POLL:
                        if not retried:
                            _log(f"manual marks: more than {MAX_MARKS_PER_POLL} marks for user={mask_account(name)}; the rest is left to sync", "WARNING")
                        for later, later_retried in queue[index:]:
                            key = str(later.get("media_item_id") or "").strip()
                            if later_retried and key in retry:
                                pending[key] = retry[key]
                        break
                    admitted += 1
                    try:
                        self._emit_manual_mark(inst, pid, name, row, confirm=retried)
                    except _MarkPending as exc:
                        pending[cid] = (dict(row), since.get(cid, now))
                        _log(f"manual marks: retrying content={cid} next poll: {exc}", "DEBUG")
                    except Exception as exc:
                        _log(f"manual marks: dispatch failed content={cid}: {exc}", "DEBUG")
                if pending:
                    self._mark_retry[pid] = pending
        except Exception as exc:
            _log(f"manual marks poll failed: {exc}", "DEBUG")

    def start(self) -> None:
        cfg = self._active_cfg()
        if not source_enabled(cfg, "watcher"):
            if not self._quiet_startup:
                _log("Watcher source is disabled; Silo watcher not started.", "INFO")
            return
        if not is_configured(self._block(cfg)):
            if not self._quiet_startup:
                _log("Silo is not connected; watcher not started.", "WARNING")
            return
        self._stop.clear()
        _log(f"Watcher connected; inst={self._instance_id}", "DEBUG" if self._quiet_startup else "INFO")
        while not self._stop.is_set():
            active = self._tick()
            if self._offline:
                self._stop.wait(self._offline_retry)
                continue
            if active:
                self._idle_poll = self._base_poll
            else:
                self._idle_poll = min(max(self._max_idle_poll, self._base_poll), max(self._base_poll, self._idle_poll * 1.5))
            self._stop.wait(min(self._idle_poll, self._marks.seconds_until_due(time.time())))

    def start_async(self) -> None:
        if self._bg and self._bg.is_alive():
            return
        self._stop.clear()
        self._bg = threading.Thread(target=self.start, name=f"SiloWatch:{self._instance_id}", daemon=True)
        self._bg.start()

    def stop(self) -> None:
        self._stop.set()
        bg = self._bg
        if bg and bg.is_alive() and bg is not threading.current_thread():
            bg.join(timeout=6.0)

    def is_alive(self) -> bool:
        bg = self._bg
        return bool(bg and bg.is_alive() and not self._stop.is_set())


def make_default_watch(
    dispatcher: Any | None = None,
    cfg_provider: Callable[[], dict[str, Any]] | None = None,
    instance_id: Any = "default",
    sinks: list[ScrobbleSink] | None = None,
) -> SiloWatchService:
    return SiloWatchService(sinks=sinks, dispatcher=dispatcher, cfg_provider=cfg_provider, instance_id=instance_id)


WatchService = SiloWatchService

__all__ = ["SiloWatchService", "WatchService", "make_default_watch"]
