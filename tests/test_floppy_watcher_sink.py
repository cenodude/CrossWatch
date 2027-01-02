# tests/test_floppy_watcher_sink.py
# CrossWatch test scripts
from __future__ import annotations

from pathlib import Path
from typing import Any

import providers.scrobble.floppy.sink as floppy_sink
from providers.auth._auth_FLOPPY import FloppyRequestError
import providers.scrobble.watch_manager as watch_manager
from providers.scrobble.floppy.sink import FloppySink
from providers.scrobble.routes import build_route_cfg, normalize_route
from providers.scrobble.scrobble import ScrobbleEvent
from providers.webhooks.config import sink_configured, webhook_sinks

import pytest
from tests.i18n_source import english_source


@pytest.fixture(autouse=True)
def _isolate_floppy_dedupe(monkeypatch):
    """Floppy dedupe is persistent (SQLite); give every test a clean slate."""
    seen: set[tuple[str, str]] = set()

    def fake_once_per_ttl(base_path, namespace, key, *, ttl_seconds, max_entries=2000):
        entry = (str(namespace), str(key))
        if entry in seen:
            return False
        seen.add(entry)
        return True

    monkeypatch.setattr(floppy_sink, "once_per_ttl", fake_once_per_ttl)
    return seen


@pytest.fixture()
def _outside_play_window(monkeypatch):
    monkeypatch.setattr(floppy_sink, "recent_play", lambda *a, **k: False)



ROOT = Path(__file__).resolve().parents[1]


def _cfg() -> dict[str, Any]:
    return {
        "floppy": {
            "server_url": "http://floppy.local",
            "api_token": "token",
            "verify_ssl": False,
        },
        "scrobble": {
            "watch": {
                "route_provider": "plex",
                "route_provider_instance": "default",
                "route_sink": "floppy",
                "route_sink_instance": "default",
            },
            "trakt": {"watched_at": 90},
        },
    }


def _movie(action: str = "pause", progress: float = 40.0) -> ScrobbleEvent:
    return ScrobbleEvent(
        action=action,
        media_type="movie",
        ids={"tmdb": "1435092", "imdb": "tt1234567"},
        title="Goodbye June",
        year=2026,
        season=None,
        number=None,
        progress=progress,
        account="Living Room",
        server_uuid="server-1",
        session_key="session-1",
        raw={"duration": 6000000, "viewOffset": 2400000},
    )


def _episode(action: str = "stop", progress: float = 92.0) -> ScrobbleEvent:
    return ScrobbleEvent(
        action=action,
        media_type="episode",
        ids={"tmdb_show": "124800", "tvdb_episode": "9621656"},
        title="Love & Death",
        year=2023,
        season=1,
        number=7,
        progress=progress,
        account="Living Room",
        server_uuid="server-1",
        session_key="session-2",
        raw={"duration": 3000000},
    )


def test_watcher_routes_accept_floppy_sink_profile() -> None:
    cfg = {"plex": {"account_token": "source-token"}, "floppy": {"instances": {"FLOPPY-P01": {"server_url": "http://x", "api_token": "t"}}}}
    route = normalize_route({"id": "R1", "provider": "plex", "sink": "floppy", "sink_instance": "FLOPPY-P01"}, "R1")
    view = build_route_cfg(cfg, route)

    assert route["sink"] == "floppy"
    assert view["floppy"]["server_url"] == "http://x"


def test_watch_manager_can_create_floppy_sink() -> None:
    sink = watch_manager._make_sink("floppy", _cfg, "default")

    assert isinstance(sink, FloppySink)


def test_floppy_is_available_as_configured_watcher_destination() -> None:
    cfg = _cfg()
    cfg["scrobble"]["webhook"] = {"sinks": ["floppy", "trakt"]}

    assert sink_configured(cfg, "floppy", "default") is True
    assert "floppy" in webhook_sinks(cfg, "plex", "default")


def test_floppy_sink_sends_movie_pause_payload(monkeypatch: Any) -> None:
    calls: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda _adapter, path, **kwargs: calls.append({"path": path, "body": kwargs.get("json")}) or {"detail": "ok"})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *args, **kwargs: events.append(kwargs))

    FloppySink(cfg_provider=_cfg).send(_movie())

    assert calls == [
        {
            "path": "scrobble",
            "body": {
                "action": "pause",
                "media_type": "movie",
                "ids": {"tmdb": "1435092", "imdb": "tt1234567"},
                "title": "Goodbye June",
                "duration_seconds": 6000,
                "position_seconds": 2400,
            },
        }
    ]
    assert events[0]["destination_provider"] == "floppy"


def test_floppy_sink_sends_completed_episode_stop(monkeypatch: Any) -> None:
    calls: list[dict[str, Any]] = []
    activities: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda _adapter, path, **kwargs: calls.append({"path": path, "body": kwargs.get("json")}) or {"detail": "ok"})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *args, **kwargs: activities.append(kwargs))
    monkeypatch.setattr(floppy_sink, "utc_now_iso", lambda: "2026-08-01T12:00:00Z")

    FloppySink(cfg_provider=_cfg).send(_episode(progress=99.5))

    body = calls[0]["body"]
    assert body["action"] == "stop"
    assert body["media_type"] == "episode"
    assert body["ids"] == {"tmdb": "124800"}
    assert body["series_title"] == "Love & Death"
    assert body["season_number"] == 1
    assert body["episode_number"] == 7
    assert body["position_seconds"] == 2985
    assert body["duration_seconds"] == 3000
    assert body["completed"] is True
    assert body["played_at"] == "2026-08-01T12:00:00Z"
    assert activities[0]["target"] == "floppy"


@pytest.mark.parametrize(
    ("ids", "expected"),
    [
        ({"tmdb_show": "125988", "imdb_show": "tt14688458", "tvdb_show": "403245", "tvdb_episode": "9999"}, {"tmdb": "125988"}),
        ({"imdb_show": "tt14688458", "tvdb_show": "403245"}, {"imdb": "tt14688458"}),
        ({"tvdb_show": "403245"}, {"tvdb": "403245"}),
        ({"tmdb": "5001", "tvdb": "6001"}, {"tmdb": "5001", "tvdb": "6001"}),
    ],
)
def test_floppy_episode_scrobble_names_show_by_one_id(ids: dict[str, str], expected: dict[str, str]) -> None:
    ev = ScrobbleEvent(**{**_episode().__dict__, "ids": ids})

    assert floppy_sink._payload(ev)["ids"] == expected


def test_floppy_movie_scrobble_keeps_all_ids() -> None:
    ev = ScrobbleEvent(**{**_movie().__dict__, "ids": {"tmdb": "550", "imdb": "tt0137523", "tvdb": "123"}})

    assert floppy_sink._payload(ev)["ids"] == {"tmdb": "550", "imdb": "tt0137523", "tvdb": "123"}


def test_floppy_auto_remove_keeps_all_show_ids(monkeypatch: Any) -> None:
    removed: list[dict[str, str]] = []
    monkeypatch.setattr(floppy_sink, "_auto_remove_enabled", lambda cfg, mt: True)
    monkeypatch.setattr(floppy_sink, "once_per_ttl", lambda *args, **kwargs: True)
    monkeypatch.setattr(floppy_sink, "_rm_across", lambda ids, mt, scope="": removed.append(ids))
    ev = ScrobbleEvent(**{**_episode().__dict__, "ids": {"tmdb_show": "125988", "tvdb_show": "403245"}})

    floppy_sink._auto_remove_across(ev, {})

    assert removed == [{"tmdb": "125988", "tvdb": "403245"}]


def test_floppy_sink_sends_completed_false_for_resume_stop(monkeypatch: Any) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda _adapter, path, **kwargs: calls.append({"path": path, "body": kwargs.get("json")}) or {"detail": "ok"})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(floppy_sink, "utc_now_iso", lambda: "2026-08-01T12:00:00Z")

    FloppySink(cfg_provider=_cfg).send(_episode(progress=68.0))

    body = calls[0]["body"]
    assert body["action"] == "stop"
    assert body["position_seconds"] == 2040
    assert body["completed"] is False


def test_floppy_sink_does_not_let_floppy_fallback_complete_resume_without_duration(monkeypatch: Any) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda _adapter, path, **kwargs: calls.append({"path": path, "body": kwargs.get("json")}) or {"detail": "ok"})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(floppy_sink, "utc_now_iso", lambda: "2026-08-01T12:00:00Z")

    ev = ScrobbleEvent(**{**_episode(progress=53.0).__dict__, "raw": {"viewOffset": 1886000}})

    FloppySink(cfg_provider=_cfg).send(ev)

    body = calls[0]["body"]
    assert body["position_seconds"] == 1886
    assert body["completed"] is False
    assert "duration_seconds" not in body


def test_floppy_sink_prefers_normalized_event_timing(monkeypatch: Any) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda _adapter, path, **kwargs: calls.append({"path": path, "body": kwargs.get("json")}) or {"detail": "ok"})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(floppy_sink, "utc_now_iso", lambda: "2026-08-01T12:00:00Z")

    ev = ScrobbleEvent(**{**_episode(progress=31.0).__dict__, "raw": {"viewOffset": 749000}, "position_ms": 749000, "duration_ms": 2416000})

    FloppySink(cfg_provider=_cfg).send(ev)

    body = calls[0]["body"]
    assert body["position_seconds"] == 749
    assert body["duration_seconds"] == 2416
    assert body["completed"] is False


def test_floppy_sink_uses_nested_duration_when_raw_has_zero_first(monkeypatch: Any) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda _adapter, path, **kwargs: calls.append({"path": path, "body": kwargs.get("json")}) or {"detail": "ok"})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(floppy_sink, "utc_now_iso", lambda: "2026-08-01T12:00:00Z")

    ev = ScrobbleEvent(**{**_episode(progress=68.0).__dict__, "raw": {"duration": 0, "MediaContainer": {"Metadata": [{"duration": 3000000, "viewOffset": 2040000}]}}})

    FloppySink(cfg_provider=_cfg).send(ev)

    body = calls[0]["body"]
    assert body["duration_seconds"] == 3000
    assert body["position_seconds"] == 2040
    assert body["completed"] is False


def test_scrobbler_route_modal_lists_floppy_sink() -> None:
    text = english_source((ROOT / "assets" / "js" / "modals" / "scrobbler-route" / "index.js").read_text("utf-8"))
    meta = english_source((ROOT / "assets" / "helpers" / "provider-meta.js").read_text("utf-8"))

    assert '"floppy"' in text.split("const sinks")[1].split("]")[0]
    assert 'floppy: "Floppy"' in text
    assert '"floppy"' in text.split("const ratingSinks")[1].split("]")[0]
    assert "FLOPPY:" in meta
    assert "scrobblerSink: true" in meta


def test_scrobbler_webhook_modal_lists_floppy_sink() -> None:
    text = english_source((ROOT / "assets" / "js" / "modals" / "scrobbler-webhook" / "index.js").read_text("utf-8"))

    assert '"floppy"' in text.split("const sinks")[1].split("]")[0]
    assert '"floppy"' in text.split("const ratingSinks")[1].split("]")[0]
    assert 'floppy: "Floppy"' in text
    assert "window.CW?.ProviderMeta?.logoPath?.(provider)" in text
    assert "for (const sink of ratingSinks)" in text


# --- sink parity fixes --------------------------------------------------------

def test_completion_honours_the_configured_watched_threshold() -> None:
    from providers.scrobble.floppy import sink as s

    # 80% watched of a 1000s title
    assert s._completed(800_000, 1_000_000, 80.0, 80.0) is True
    assert s._completed(800_000, 1_000_000, 80.0, 95.0) is False
    # no duration -> fall back to the reported percentage
    assert s._completed(1, None, 85.0, 80.0) is True
    assert s._completed(1, None, 85.0, 90.0) is False
    assert s._completed(None, None, 95.0, 90.0) is True
    assert s._completed(None, None, 85.0, 90.0) is False


def test_percent_only_events_send_progress_percent_and_completed() -> None:
    from providers.scrobble.floppy import sink as s
    from providers.scrobble.scrobble import ScrobbleEvent

    ev = ScrobbleEvent(action="stop", media_type="movie", ids={"tmdb": "550"}, title="Fight Club", year=1999, season=None,
                       number=None, progress=95, account="viewer", server_uuid="srv", session_key="sess", raw={})
    stop = s._payload(ev, 90.0)
    assert stop["progress_percent"] == 95 and stop["completed"] is True and "position_seconds" not in stop
    pause = s._payload(ScrobbleEvent(**{**ev.__dict__, "action": "pause", "progress": 40}), 90.0)
    assert pause["progress_percent"] == 40 and "completed" not in pause


def test_watched_threshold_reads_provider_then_trakt_then_default() -> None:
    from providers.scrobble.floppy import sink as s

    assert s._watched_at({"scrobble": {"floppy": {"watched_at": 75}}}) == 75.0
    assert s._watched_at({"scrobble": {"trakt": {"watched_at": 85}}}) == 85.0
    assert s._watched_at({}) == s.DEFAULT_WATCHED_AT


def test_payload_uses_the_configured_threshold() -> None:
    from providers.scrobble.floppy import sink as s
    from providers.scrobble.scrobble import ScrobbleEvent

    ev = ScrobbleEvent(
        action="stop", media_type="movie", ids={"tmdb": "550"}, title="Fight Club", year=1999,
        season=None, number=None, progress=82.0, account="u", server_uuid="srv", session_key="k",
        raw={}, position_ms=820_000, duration_ms=1_000_000,
    )

    lenient = s._payload(ev, 80.0)
    strict = s._payload(ev, 95.0)
    assert lenient is not None and strict is not None
    assert lenient["completed"] is True
    assert strict["completed"] is False


def test_floppy_sink_has_parity_with_other_sinks() -> None:
    text = (ROOT / "providers" / "scrobble" / "floppy" / "sink.py").read_text("utf-8")

    for symbol in ("record_watch", "record_scrobble_event", "mask_account", "_rm_across", "self._completed"):
        assert symbol in text, f"floppy sink is missing {symbol}"
    assert "floppy_scrobble_completed" not in text


def test_completed_stop_is_deduped_per_sink_instance(monkeypatch, _isolate_floppy_dedupe) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda adapter, path, **kw: calls.append(kw) or {})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "_rm_across", lambda *a, **k: None)

    event = _episode(progress=99.5)
    sink = FloppySink(cfg_provider=_cfg)
    sink.send(event)

    assert sink.send(event) == {"ok": True, "log_status": "skipped", "reason": "session_completed"}
    assert len(calls) == 1


def test_replayed_session_after_restart_sends_completed_stop(monkeypatch, _isolate_floppy_dedupe, _outside_play_window) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda adapter, path, **kw: calls.append(kw["json"]) or {})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "_rm_across", lambda *a, **k: None)

    event = _episode(progress=98.0)
    FloppySink(cfg_provider=_cfg).send(event)

    assert FloppySink(cfg_provider=_cfg).send(event) is None
    assert [(c["action"], c["completed"]) for c in calls] == [("stop", True), ("stop", True)]


def test_replayed_session_after_restart_within_the_window_is_skipped(monkeypatch, _isolate_floppy_dedupe) -> None:
    sink, calls = _completion_sink(monkeypatch)

    sink.send(_episode(progress=98.0))

    assert FloppySink(cfg_provider=_cfg).send(_episode(progress=98.0)) == {
        "ok": True, "log_status": "skipped", "reason": "rewatch_window", "rewatch_window_hours": 12}
    assert len(calls) == 1


def test_new_session_inside_the_window_adds_no_play(monkeypatch, _isolate_floppy_dedupe) -> None:
    sink, calls = _completion_sink(monkeypatch)
    archived: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: archived.append(k))
    later = ScrobbleEvent(**{**_episode(progress=99.0).__dict__, "session_key": "session-3"})

    sink.send(_episode(progress=98.0))

    assert sink.send(later)["reason"] == "rewatch_window"
    assert len(calls) == 1
    assert (archived[-1]["status"], archived[-1]["reason"]) == ("skipped", "rewatch_window")


def test_new_session_after_the_window_adds_a_play(monkeypatch, _isolate_floppy_dedupe) -> None:
    from providers.scrobble import _play_window
    from types import SimpleNamespace

    sink, calls = _completion_sink(monkeypatch)
    real = _play_window.time.time
    later = ScrobbleEvent(**{**_episode(progress=99.0).__dict__, "session_key": "session-3"})

    sink.send(_episode(progress=98.0))
    monkeypatch.setattr(_play_window, "time", SimpleNamespace(time=lambda: real() + 12 * 3600 + 1, time_ns=_play_window.time.time_ns))

    assert sink.send(later) is None
    assert len(calls) == 2


def test_failed_completion_does_not_open_the_window(monkeypatch) -> None:
    sink, calls = _keyed_sink(monkeypatch, [floppy_sink.FloppyAuthError("bad", reason="http_422", status_code=422)])
    later = ScrobbleEvent(**{**_episode(progress=99.0).__dict__, "session_key": "session-3"})

    assert sink.send(_episode(progress=98.0))["retryable"] is False

    assert sink.send(later) is None
    assert len(calls) == 2


def _completion_sink(monkeypatch) -> tuple[FloppySink, list[dict[str, Any]]]:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda adapter, path, **kw: calls.append(kw["json"]) or {})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "_rm_across", lambda *a, **k: None)
    return FloppySink(cfg_provider=_cfg), calls


def test_restart_from_beginning_on_reused_session_completes_again(monkeypatch, _isolate_floppy_dedupe, _outside_play_window) -> None:
    sink, calls = _completion_sink(monkeypatch)

    sink.send(_episode(progress=98.0))
    sink.send(_episode(action="start", progress=0.0))

    assert sink.send(_episode(progress=98.0)) is None
    assert [c["action"] for c in calls] == ["stop", "start", "stop"]


def test_resume_near_end_keeps_session_completed(monkeypatch, _isolate_floppy_dedupe) -> None:
    sink, calls = _completion_sink(monkeypatch)

    sink.send(_episode(progress=98.0))
    sink.send(_episode(action="start", progress=97.0))

    assert sink.send(_episode(progress=98.0)) == {"ok": True, "log_status": "skipped", "reason": "session_completed"}
    assert [c["action"] for c in calls] == ["stop", "start"]


def test_session_completion_expires(monkeypatch, _isolate_floppy_dedupe, _outside_play_window) -> None:
    sink, calls = _completion_sink(monkeypatch)
    now = [1_000_000.0]
    monkeypatch.setattr(floppy_sink.time, "time", lambda: now[0])

    sink.send(_episode(progress=98.0))
    now[0] += floppy_sink._COMPLETE_TTL + 1

    assert sink.send(_episode(progress=98.0)) is None
    assert len(calls) == 2


def test_session_completion_is_bounded(monkeypatch, _isolate_floppy_dedupe) -> None:
    sink, _calls = _completion_sink(monkeypatch)

    for number in range(floppy_sink._COMPLETE_MAX + 5):
        sink.send(ScrobbleEvent(**{**_episode(progress=98.0).__dict__, "number": number + 1}))

    assert len(sink._completed) == floppy_sink._COMPLETE_MAX


def test_session_completion_is_scoped_to_server(monkeypatch, _isolate_floppy_dedupe, _outside_play_window) -> None:
    sink, calls = _completion_sink(monkeypatch)

    sink.send(_episode(progress=98.0))

    assert sink.send(ScrobbleEvent(**{**_episode(progress=98.0).__dict__, "server_uuid": "server-2"})) is None
    assert len(calls) == 2


@pytest.mark.parametrize("error,expected", [
    (floppy_sink.FloppyAuthError("boom", reason="http_502", status_code=502), {"ok": False, "error": "http_502", "retryable": True}),
    (floppy_sink.FloppyAuthError("busy", reason="http_503", status_code=503), {"ok": False, "error": "http_503", "retryable": True}),
    (floppy_sink.FloppyAuthError("lost", reason="request_failed"), {"ok": False, "error": "request_failed", "retryable": True}),
    (ConnectionError("reset"), {"ok": False, "error": "request_failed", "retryable": True}),
    (floppy_sink.FloppyAuthError("slow", reason="http_429", status_code=429), {"ok": False, "error": "http_429", "retryable": True}),
    (floppy_sink.FloppyAuthError("Could not resolve media.", reason="http_404", status_code=404), {"ok": False, "error": "http_404", "retryable": False}),
    (floppy_sink.FloppyAuthError("conflict", reason="http_409", status_code=409), {"ok": False, "error": "http_409", "retryable": False}),
])
def test_completed_stop_failures_report_retryability(monkeypatch, error, expected) -> None:
    def post(adapter, path, **kw):
        raise error

    monkeypatch.setattr(floppy_sink, "api_post", post)
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)

    assert FloppySink(cfg_provider=_cfg).send(_episode(progress=99.5)) == expected


def _failing_once_sink(monkeypatch, error: Exception) -> tuple[FloppySink, list[dict[str, Any]]]:
    calls: list[dict[str, Any]] = []
    sink, _requests = _keyed_sink(monkeypatch, [error], calls)
    return sink, calls


def _keyed_sink(monkeypatch, failures: list[Exception], bodies: list[dict[str, Any]] | None = None) -> tuple[FloppySink, list[dict[str, Any]]]:
    requests: list[dict[str, Any]] = []
    pending = list(failures)

    def post(adapter, path, **kw):
        requests.append({"json": dict(kw["json"]), "key": (kw.get("headers") or {}).get("Idempotency-Key")})
        if bodies is not None:
            bodies.append(kw["json"])
        if pending:
            raise pending.pop(0)
        return {}

    monkeypatch.setattr(floppy_sink, "api_post", post)
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "_rm_across", lambda *a, **k: None)
    return FloppySink(cfg_provider=_cfg), requests


_HTTP_404 = floppy_sink.FloppyAuthError("Could not resolve media.", reason="http_404", status_code=404)
_HTTP_503 = floppy_sink.FloppyAuthError("busy", reason="http_503", status_code=503)
_KEY_CONFLICT = FloppyRequestError(
    "{'type': 'conflict_error', 'code': 'idempotency_conflict'}", reason="http_409", status_code=409)


def test_unresolved_completion_blocks_later_stops(monkeypatch) -> None:
    sink, calls = _failing_once_sink(monkeypatch, _HTTP_404)

    sink.send(_episode(progress=98.0))

    assert sink.send(_episode(progress=99.0)) == {"ok": False, "error": "completion_unconfirmed", "retryable": False}
    assert len(calls) == 1


def test_unresolved_completion_blocks_grouped_resend(monkeypatch) -> None:
    sink, calls = _failing_once_sink(monkeypatch, _HTTP_404)
    grouped = ScrobbleEvent(**{**_episode(progress=99.5).__dict__, "raw": {"duration": 3000000, "_cw_episode_group": {"id": "g"}}})

    sink.send(grouped)

    assert sink.send(grouped) == {"ok": False, "error": "completion_unconfirmed", "retryable": False}
    assert len(calls) == 1


def test_restart_from_beginning_clears_unresolved_completion(monkeypatch) -> None:
    sink, calls = _failing_once_sink(monkeypatch, _HTTP_404)

    sink.send(_episode(progress=98.0))
    sink.send(_episode(action="start", progress=0.0))

    assert sink.send(_episode(progress=98.0)) is None
    assert [c["action"] for c in calls] == ["stop", "start", "stop"]


@pytest.mark.parametrize("error", [_HTTP_503, ConnectionError("reset"), floppy_sink.FloppyAuthError("lost", reason="request_failed")])
def test_retry_after_transient_failure_replays_the_same_completion(monkeypatch, error) -> None:
    sink, requests = _keyed_sink(monkeypatch, [error])
    stamps = ["2026-11-21T12:00:00Z", "2026-11-21T12:05:00Z"]
    monkeypatch.setattr(floppy_sink, "utc_now_iso", lambda: stamps.pop(0) if len(stamps) > 1 else stamps[0])

    assert sink.send(_episode(progress=98.0))["retryable"] is True
    assert sink.send(_episode(progress=99.5)) is None

    first, second = requests
    assert first["key"] and first["key"] == second["key"]
    assert first["json"] == second["json"]
    assert second["json"]["played_at"] == "2026-11-21T12:00:00Z"
    assert sink.send(_episode(progress=99.5)) == {"ok": True, "log_status": "skipped", "reason": "session_completed"}


def test_idempotency_conflict_counts_as_delivered(monkeypatch) -> None:
    activities: list[dict[str, Any]] = []
    sink, requests = _keyed_sink(monkeypatch, [_HTTP_503, _KEY_CONFLICT])
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *a, **k: activities.append(k))

    sink.send(_episode(progress=98.0))

    assert sink.send(_episode(progress=98.0)) is None
    assert len(activities) == 1
    assert sink.send(_episode(progress=98.0)) == {"ok": True, "log_status": "skipped", "reason": "session_completed"}
    assert len(requests) == 2


@pytest.mark.parametrize("error", [
    floppy_sink.FloppyAuthError("bad", reason="http_422", status_code=422),
    FloppyRequestError("conflict", reason="http_409", status_code=409),
])
def test_rejected_completion_is_rebuilt_on_the_next_stop(monkeypatch, error) -> None:
    sink, requests = _keyed_sink(monkeypatch, [error])
    stamps = ["2026-11-21T12:00:00Z", "2026-11-21T12:05:00Z"]
    monkeypatch.setattr(floppy_sink, "utc_now_iso", lambda: stamps.pop(0) if len(stamps) > 1 else stamps[0])

    assert sink.send(_episode(progress=98.0))["retryable"] is False
    assert sink.send(_episode(progress=99.5)) is None

    first, second = requests
    assert first["key"] != second["key"]
    assert second["json"]["played_at"] == "2026-11-21T12:05:00Z"


def test_each_viewing_gets_its_own_key(monkeypatch, _outside_play_window) -> None:
    sink, requests = _keyed_sink(monkeypatch, [])

    sink.send(_episode(progress=98.0))
    sink.send(_episode(action="start", progress=0.0))
    sink.send(_episode(progress=98.0))

    keys = [request["key"] for request in requests]
    assert keys[1] is None
    assert keys[0] and keys[2] and keys[0] != keys[2]


def test_completed_grouped_resend_gets_a_new_key(monkeypatch, _outside_play_window) -> None:
    sink, requests = _keyed_sink(monkeypatch, [])
    grouped = ScrobbleEvent(**{**_episode(progress=99.5).__dict__, "raw": {"duration": 3000000, "_cw_episode_group": {"id": "g"}}})

    assert sink.send(grouped) is None
    assert sink.send(grouped) is None

    assert requests[0]["key"] != requests[1]["key"]


def test_only_completed_stops_carry_a_key(monkeypatch) -> None:
    sink, requests = _keyed_sink(monkeypatch, [])

    sink.send(_movie(action="start", progress=10.0))
    sink.send(_movie(action="pause", progress=40.0))
    sink.send(_movie(action="stop", progress=40.0))

    assert [request["key"] for request in requests] == [None, None, None]


def test_rejected_completed_stop_can_succeed_later(monkeypatch, _isolate_floppy_dedupe) -> None:
    calls: list[dict[str, Any]] = []
    failures = [floppy_sink.FloppyAuthError("slow", reason="http_429", status_code=429)]

    def post(adapter, path, **kw):
        calls.append(kw["json"])
        if failures:
            raise failures.pop()
        return {}

    monkeypatch.setattr(floppy_sink, "api_post", post)
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "_rm_across", lambda *a, **k: None)

    sink = FloppySink(cfg_provider=_cfg)
    event = _episode(progress=99.5)

    assert sink.send(event) == {"ok": False, "error": "http_429", "retryable": True}
    assert sink.send(event) is None
    assert len(calls) == 2


@pytest.mark.parametrize("error,expected", [
    (floppy_sink.FloppyAuthError("denied", reason="invalid_api_token", status_code=401), {"ok": False, "error": "invalid_api_token", "retryable": False}),
    (floppy_sink.FloppyAuthError("bad", reason="http_400", status_code=400), {"ok": False, "error": "http_400", "retryable": False}),
    (floppy_sink.FloppyAuthError("slow", reason="http_429", status_code=429), {"ok": False, "error": "http_429", "retryable": True}),
    (ConnectionError("down"), {"ok": False, "error": "request_failed", "retryable": True}),
])
def test_floppy_sink_reports_failures_to_dispatcher(monkeypatch, error, expected) -> None:
    def post(adapter, path, **kw):
        raise error

    monkeypatch.setattr(floppy_sink, "api_post", post)
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)

    assert FloppySink(cfg_provider=_cfg).send(_movie(action="start")) == expected


def _cfg_with_auto_remove() -> dict[str, Any]:
    cfg = dict(_cfg())
    scrobble = dict(cfg.get("scrobble") or {})
    scrobble["delete_plex"] = True
    scrobble["delete_plex_types"] = ["movie", "show", "episode"]
    cfg["scrobble"] = scrobble
    return cfg


def test_completed_stop_auto_removes_when_enabled(monkeypatch, _isolate_floppy_dedupe) -> None:
    removed: list[tuple[Any, ...]] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda adapter, path, **kw: {})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "_rm_across", lambda ids, mt, scope="": removed.append((ids, mt, scope)))

    FloppySink(cfg_provider=_cfg_with_auto_remove).send(_episode(progress=99.5))

    assert removed, "a completed stop should auto-remove when the feature is enabled"
    assert removed[0][1] == "episode"
    assert removed[0][2].startswith("floppy:")


def test_auto_remove_is_off_unless_configured(monkeypatch, _isolate_floppy_dedupe) -> None:
    removed: list[Any] = []
    monkeypatch.setattr(floppy_sink, "api_post", lambda adapter, path, **kw: {})
    monkeypatch.setattr(floppy_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(floppy_sink, "_rm_across", lambda ids, mt, scope="": removed.append(ids))

    FloppySink(cfg_provider=_cfg).send(_episode(progress=99.5))

    assert removed == [], "auto-remove must never fire unless the user enabled it"
