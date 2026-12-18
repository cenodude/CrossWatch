# tests/test_crosswatch_watcher_sink.py
# CrossWatch - Local tracker watcher sink tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from pathlib import Path

import pytest
from typing import Any

import providers.scrobble.crosswatch.sink as crosswatch_sink
import providers.scrobble.watch_manager as watch_manager
from providers.scrobble.crosswatch.sink import CrossWatchSink
from providers.scrobble.routes import build_route_cfg, normalize_route
from providers.scrobble.scrobble import ScrobbleAction, ScrobbleEvent
from tests.i18n_source import english_source


@pytest.fixture(autouse=True)
def _no_real_config(monkeypatch):
    import cw_platform.config_base as config_base

    monkeypatch.setattr(config_base, "load_config", lambda: {})


ROOT = Path(__file__).resolve().parents[1]


class _FakeCrossWatchOps:
    def __init__(self) -> None:
        self.added: list[dict[str, Any]] = []
        self.removed: list[dict[str, Any]] = []

    def is_configured(self, cfg: dict[str, Any]) -> bool:
        return (cfg.get("crosswatch") or {}).get("enabled") is not False

    def add(self, cfg: dict[str, Any], items, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        self.added.append({"root": (cfg.get("crosswatch") or {}).get("root_dir"), "feature": feature, "items": list(items)})
        return {"ok": True, "count": len(self.added[-1]["items"])}

    def remove(self, cfg: dict[str, Any], items, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        self.removed.append({"root": (cfg.get("crosswatch") or {}).get("root_dir"), "feature": feature, "items": list(items)})
        return {"ok": True, "count": len(self.removed[-1]["items"])}


def _episode_event(action: ScrobbleAction = "start", progress: float = 12.0) -> ScrobbleEvent:
    return ScrobbleEvent(
        action=action,
        media_type="episode",
        ids={"tvdb_episode": "9621656"},
        title="Love & Death",
        year=2023,
        season=1,
        number=7,
        progress=progress,
        account="Living Room",
        server_uuid="server-1",
        session_key="session-1",
        raw={"duration": 3000000},
    )


def test_watcher_routes_accept_crosswatch_profile_sink(tmp_path: Path) -> None:
    root = tmp_path / "cw_provider"
    cfg = {
        "plex": {"account_token": "source-token"},
        "crosswatch": {"root_dir": str(root), "instances": {"CW-P01": {"label": "Desk"}}},
    }
    route = normalize_route(
        {
            "id": "R1",
            "provider": "plex",
            "sink": "crosswatch",
            "sink_instance": "CW-P01",
        },
        "R1",
    )
    view = build_route_cfg(cfg, route)

    assert route["sink"] == "crosswatch"
    assert view["crosswatch"]["root_dir"].replace("\\", "/").endswith("/cw_provider/profiles/CW-P01")


@pytest.mark.parametrize(
    ("sink", "rating_targets"),
    [("crosswatch", []), ("crosswatch", ["crosswatch"]), ("trakt", ["crosswatch"])],
)
def test_watcher_route_keeps_one_tracker_profile_root(monkeypatch, tmp_path: Path, sink: str, rating_targets: list[str]) -> None:
    import copy

    import providers.scrobble.plex.ratings_sync as ratings_sync

    root = tmp_path / "cw_provider"
    own = tmp_path / "own"
    cfg = {
        "plex": {"account_token": "source-token"},
        "trakt": {"instances": {"CW-P01": {"access_token": "token"}}},
        "crosswatch": {"root_dir": str(root), "instances": {
            "CW-P01": {"label": "Desk", "connected": True},
            "CW-P02": {"label": "Kids"},
            "CW-P03": {"root_dir": str(own)},
        }},
    }
    before = copy.deepcopy(cfg)
    route = normalize_route(
        {"id": "R1", "provider": "plex", "sink": sink, "sink_instance": "CW-P01",
         "options": {"ratings": {"mode": "custom", "targets": rating_targets}}},
        "R1",
    )
    view = build_route_cfg(cfg, route)
    ops = _FakeCrossWatchOps()
    monkeypatch.setattr(ratings_sync, "_ops", lambda *_args, **_kwargs: ops)

    def profile_root(name: str) -> Path:
        return Path(CrossWatchSink(instance_id=name)._config_view(view)["crosswatch"]["root_dir"])

    assert cfg == before
    assert profile_root("CW-P01") == root / "profiles" / "CW-P01"
    assert profile_root("CW-P02") == root / "profiles" / "CW-P02"
    assert profile_root("CW-P03") == own
    assert ratings_sync.send_rating("crosswatch", view, "CW-P01", {"type": "movie", "ids": {"tmdb": "949"}}, 8.0)["ok"]
    assert Path(ops.added[0]["root"]) == root / "profiles" / "CW-P01"


def test_watch_manager_can_create_crosswatch_sink() -> None:
    sink = watch_manager._make_sink("crosswatch", lambda: {"crosswatch": {}}, "CW-P01")

    assert isinstance(sink, CrossWatchSink)


def test_crosswatch_watcher_sink_writes_progress_and_history(monkeypatch, tmp_path: Path) -> None:
    ops = _FakeCrossWatchOps()
    root = tmp_path / "cw_provider"
    cfg = {
        "crosswatch": {"root_dir": str(root), "instances": {"CW-P01": {"label": "Desk"}}},
        "scrobble": {
            "watch": {
                "route_provider": "kodi",
                "route_provider_instance": "living-room",
                "route_sink": "crosswatch",
                "route_sink_instance": "CW-P01",
            },
            "trakt": {"watched_at": 90, "progress_step": 15},
        },
    }
    events: list[dict[str, Any]] = []

    monkeypatch.setattr(crosswatch_sink, "CROSSWATCH_OPS", ops)
    monkeypatch.setattr(crosswatch_sink, "_tmdb_enrich", lambda *_args, **_kwargs: {"ids": {"tmdb": "124800"}, "title": "Love & Death", "year": 2023})
    monkeypatch.setattr(crosswatch_sink, "record_watch", lambda *args, **kwargs: events.append({"kind": "watch", **kwargs}))
    monkeypatch.setattr(crosswatch_sink, "record_scrobble_event", lambda *args, **kwargs: events.append({"kind": "activity", **kwargs}))

    sink = CrossWatchSink(cfg_provider=lambda: cfg, instance_id="CW-P01")

    sink.send(_episode_event("start", 12.0))
    assert sink.send(_episode_event("start", 13.0)) == {
        "ok": True, "log_status": "skipped", "reason": "progress_step", "previous_progress": 12.0, "progress_step": 15.0}
    assert len(ops.added) == 1
    sink.send(_episode_event("pause", 30.0))
    sink.send(_episode_event("stop", 92.0))
    assert (sink.send(_episode_event("stop", 92.0)) or {})["reason"] == "session_completed"

    expected_root = str(root / "profiles" / "CW-P01").replace("\\", "/")

    assert [call["feature"] for call in ops.added] == ["progress", "progress", "history"]
    assert [call["feature"] for call in ops.removed] == ["progress"]
    assert all(str(call["root"]).replace("\\", "/") == expected_root for call in ops.added + ops.removed)
    progress_item = ops.added[0]["items"][0]
    history_item = ops.added[-1]["items"][0]
    assert progress_item["type"] == "episode"
    assert progress_item["show_ids"] == {"tmdb": "124800"}
    assert progress_item["ids"] == {"tvdb": "9621656"}
    assert history_item["ids"] == {"tvdb": "9621656"}
    assert progress_item["season"] == 1
    assert progress_item["episode"] == 7
    assert progress_item["progress_percent"] == 12.0
    assert progress_item["duration_ms"] == 3000000
    assert history_item["watched_at"]
    assert {"kind": "watch", "action": "stop", "source_provider": "kodi", "source_instance": "living-room", "destination_provider": "crosswatch", "destination_instance": "CW-P01", "progress": 92.0} in events
    assert {"kind": "activity", "source": "kodi", "source_instance": "living-room", "target": "crosswatch", "target_instance": "CW-P01", "progress": 92.0} in events


def test_crosswatch_sink_adds_up_small_progress_steps(monkeypatch, tmp_path: Path) -> None:
    ops = _FakeCrossWatchOps()
    cfg = {
        "crosswatch": {"root_dir": str(tmp_path / "cw_provider"), "instances": {"CW-P01": {"label": "Desk"}}},
        "scrobble": {"watch": {"route_provider": "jellyfin", "route_sink": "crosswatch", "route_sink_instance": "CW-P01"},
                     "trakt": {"watched_at": 90, "progress_step": 15}},
    }
    monkeypatch.setattr(crosswatch_sink, "CROSSWATCH_OPS", ops)
    monkeypatch.setattr(crosswatch_sink, "_tmdb_enrich", lambda *_args, **_kwargs: {"ids": {"tmdb": "124800"}})
    monkeypatch.setattr(crosswatch_sink, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(crosswatch_sink, "record_scrobble_event", lambda *args, **kwargs: None)
    sink = CrossWatchSink(cfg_provider=lambda: cfg, instance_id="CW-P01")

    for progress in (10.0, 15.0, 20.0, 25.0, 30.0):
        sink.send(_episode_event("start", progress))
    sink.send(_episode_event("pause", 31.0))
    sink.send(_episode_event("pause", 31.0))
    sink.send(_episode_event("stop", 40.0))

    assert [call["items"][0]["progress_percent"] for call in ops.added] == [10.0, 25.0, 31.0, 40.0]


def test_crosswatch_sink_retries_progress_after_a_failed_write(monkeypatch, tmp_path: Path) -> None:
    ops = _FakeCrossWatchOps()
    outcomes = [True, False, True]
    real_add = ops.add

    def add(cfg: dict[str, Any], items, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        result = real_add(cfg, items, feature=feature, dry_run=dry_run)
        return {**result, "ok": outcomes.pop(0)}

    ops.add = add  # type: ignore[method-assign]
    cfg = {
        "crosswatch": {"root_dir": str(tmp_path / "cw_provider"), "instances": {"CW-P01": {"label": "Desk"}}},
        "scrobble": {"watch": {"route_provider": "jellyfin", "route_sink": "crosswatch", "route_sink_instance": "CW-P01"},
                     "trakt": {"watched_at": 90, "progress_step": 15}},
    }
    monkeypatch.setattr(crosswatch_sink, "CROSSWATCH_OPS", ops)
    monkeypatch.setattr(crosswatch_sink, "_tmdb_enrich", lambda *_args, **_kwargs: {"ids": {"tmdb": "124800"}})
    monkeypatch.setattr(crosswatch_sink, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(crosswatch_sink, "record_scrobble_event", lambda *args, **kwargs: None)
    sink = CrossWatchSink(cfg_provider=lambda: cfg, instance_id="CW-P01")

    sink.send(_episode_event("start", 10.0))
    sink.send(_episode_event("start", 25.0))
    sink.send(_episode_event("pause", 25.0))
    sink.send(_episode_event("pause", 25.0))

    assert [call["items"][0]["progress_percent"] for call in ops.added] == [10.0, 25.0, 25.0]


def test_crosswatch_sink_completion_keeps_saved_rewatches(monkeypatch, tmp_path: Path) -> None:
    from cw_platform.tracker_store import TrackerStore
    from providers.sync._mod_CROSSWATCH import CROSSWATCHModule

    cfg = {
        "crosswatch": {"root_dir": str(tmp_path / "cw_provider"), "instances": {"CW-P01": {"label": "Desk", "connected": True}}},
        "scrobble": {"watch": {"route_provider": "kodi", "route_sink": "crosswatch", "route_sink_instance": "CW-P01"},
                     "trakt": {"watched_at": 90, "progress_step": 15}},
    }
    monkeypatch.setattr(crosswatch_sink, "_tmdb_enrich", lambda *_args, **_kwargs: {"ids": {"tmdb": "124800"}})
    monkeypatch.setattr(crosswatch_sink, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(crosswatch_sink, "record_scrobble_event", lambda *args, **kwargs: None)
    sink = CrossWatchSink(cfg_provider=lambda: cfg, instance_id="CW-P01")
    view = sink._config_view(cfg)
    heat = {"type": "movie", "title": "Heat", "ids": {"tmdb": "949"}}
    plays = [{**heat, "watched_at": "2026-01-01T00:00:00Z"}, {**heat, "watched_at": "2026-02-01T00:00:00Z"}]
    CROSSWATCHModule({**view, "_cw_history_rewatches": True}).add("history", plays)

    sink.send(_episode_event("start", 50.0))
    sink.send(_episode_event("stop", 95.0))
    sink.send(_episode_event("stop", 95.0))

    stored = TrackerStore(Path(view["crosswatch"]["root_dir"])).read_current("history")["items"].values()
    assert sorted(item["watched_at"] for item in stored if item["ids"].get("tmdb") == "949") == [
        "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"]
    assert len([item for item in stored if item["ids"].get("tvdb") == "9621656"]) == 1


def _tracker_sink(monkeypatch, tmp_path: Path, watch_options: dict[str, Any], tracker: dict[str, Any] | None = None, *, route_view: bool = False) -> tuple[Any, Path, list[dict[str, Any]]]:
    from dataclasses import replace

    cfg = {
        "crosswatch": {"root_dir": str(tmp_path / "cw_provider"), "instances": {"CW-P01": {"label": "Desk", "connected": True}}, **(tracker or {})},
        "scrobble": {"watch": {"route_provider": "kodi", "route_sink": "crosswatch", "route_sink_instance": "CW-P01",
                               "route_options": {"watch": watch_options}},
                     "trakt": {"watched_at": 90, "progress_step": 15}},
    }
    clock = ["2026-03-01T20:00:00Z"]
    events: list[dict[str, Any]] = []
    import cw_platform.config_base as config_base

    monkeypatch.setattr(config_base, "load_config", lambda: cfg)
    monkeypatch.setattr(crosswatch_sink, "_tmdb_enrich", lambda *_args, **_kwargs: {"ids": {"tmdb": "124800"}})
    monkeypatch.setattr(crosswatch_sink, "record_watch", lambda *args, **kwargs: events.append({"kind": "watch", **kwargs}))
    monkeypatch.setattr(crosswatch_sink, "record_scrobble_event", lambda *args, **kwargs: events.append({"kind": "activity", **kwargs}))
    monkeypatch.setattr(crosswatch_sink, "utc_now_iso", lambda: clock[0])
    route = {"id": "R1", "provider": "kodi", "sink": "crosswatch", "sink_instance": "CW-P01", "options": {"watch": watch_options}}
    sink = CrossWatchSink(cfg_provider=(lambda: build_route_cfg(cfg, route)) if route_view else (lambda: cfg), instance_id="CW-P01")
    root = Path(sink._config_view(cfg)["crosswatch"]["root_dir"])

    def watch(at: str, session: str, number: int = 7) -> Any:
        clock[0] = at
        return sink.send(replace(_episode_event("stop", 95.0), session_key=session, number=number, ids={"tvdb_episode": f"96216{number:02d}"}))

    return watch, root, events


def _episode_plays(root: Path, number: int = 7) -> list[str]:
    from cw_platform.tracker_store import TrackerStore

    stored = TrackerStore(root).read_current("history")["items"].values()
    return sorted(item["watched_at"] for item in stored if item.get("episode") == number)


@pytest.mark.parametrize("saved", [{}, {"crosswatch_rewatches": False}, {"crosswatch_rewatches": True}])
def test_crosswatch_sink_always_keeps_every_play(monkeypatch, tmp_path: Path, saved) -> None:
    watch, root, _ = _tracker_sink(monkeypatch, tmp_path, saved)
    watch("2026-03-01T20:00:00Z", "s1")
    watch("2026-03-05T20:00:00Z", "s2")

    assert _episode_plays(root) == ["2026-03-01T20:00:00Z", "2026-03-05T20:00:00Z"]


def test_crosswatch_sink_rewatches_merge_inside_the_window(monkeypatch, tmp_path: Path) -> None:
    watch, root, events = _tracker_sink(monkeypatch, tmp_path, {})
    watch("2026-03-01T20:00:00Z", "s1")
    events.clear()
    assert watch("2026-03-01T21:30:00Z", "s2") == {"ok": True, "log_status": "skipped", "reason": "rewatch_window", "rewatch_window_hours": 12}
    assert [(event["kind"], event.get("status"), event.get("reason")) for event in events] == [("watch", "skipped", "rewatch_window")]
    watch("2026-03-01T21:40:00Z", "s3", number=8)
    watch("2026-03-02T09:00:00Z", "s4")

    assert _episode_plays(root) == ["2026-03-01T20:00:00Z", "2026-03-02T09:00:00Z"]
    assert _episode_plays(root, 8) == ["2026-03-01T21:40:00Z"]
    assert [event["kind"] for event in events[1:]] == ["watch", "activity", "watch", "activity"]


def test_crosswatch_sink_same_second_completion_is_merged(monkeypatch, tmp_path: Path) -> None:
    watch, root, events = _tracker_sink(monkeypatch, tmp_path, {})
    watch("2026-03-01T20:00:00Z", "s1")
    events.clear()

    assert watch("2026-03-01T20:00:00Z", "s2")["reason"] == "rewatch_window"
    assert [(event["kind"], event.get("status")) for event in events] == [("watch", "skipped")]
    assert _episode_plays(root) == ["2026-03-01T20:00:00Z"]


@pytest.mark.parametrize(("hours", "plays"), [
    (2, ["2026-03-01T20:00:00Z", "2026-03-01T23:00:00Z", "2026-03-02T20:00:00Z"]),
    (0, ["2026-03-01T20:00:00Z", "2026-03-01T21:00:00Z", "2026-03-01T23:00:00Z", "2026-03-02T20:00:00Z"]),
    (48, ["2026-03-01T20:00:00Z"]),
])
def test_crosswatch_sink_window_follows_the_tracker_setting(monkeypatch, tmp_path: Path, hours, plays) -> None:
    watch, root, events = _tracker_sink(monkeypatch, tmp_path, {}, {"rewatch_window_hours": hours})
    for at, session in (("2026-03-01T20:00:00Z", "s1"), ("2026-03-01T21:00:00Z", "s2"), ("2026-03-01T23:00:00Z", "s3"), ("2026-03-02T20:00:00Z", "s4")):
        result = watch(at, session)
    if hours == 48:
        assert result["rewatch_window_hours"] == 48
        assert [event.get("reason_text") for event in events if event.get("status") == "skipped"] == ["rewatch_window:48"] * 3

    assert _episode_plays(root) == plays


def test_crosswatch_sink_ignores_a_profile_window(monkeypatch, tmp_path: Path) -> None:
    profile = {"label": "Desk", "connected": True, "rewatch_window_hours": 12}
    tracker = {"rewatch_window_hours": 0, "instances": {"CW-P01": profile}}
    watch, root, _ = _tracker_sink(monkeypatch, tmp_path, {}, tracker, route_view=True)
    route_cfg = build_route_cfg({"crosswatch": tracker}, {"id": "R1", "provider": "kodi", "sink": "crosswatch", "sink_instance": "CW-P01"})
    assert route_cfg["crosswatch"]["rewatch_window_hours"] == 12
    watch("2026-03-01T20:00:00Z", "s1")
    watch("2026-03-01T21:00:00Z", "s2")

    assert _episode_plays(root) == ["2026-03-01T20:00:00Z", "2026-03-01T21:00:00Z"]


def test_crosswatch_sink_ignores_an_old_saved_window(monkeypatch, tmp_path: Path) -> None:
    watch, root, _ = _tracker_sink(monkeypatch, tmp_path, {"crosswatch_rewatches": True, "crosswatch_rewatch_window_hours": 48})
    watch("2026-03-01T20:00:00Z", "s1")
    watch("2026-03-01T23:00:00Z", "s2")
    watch("2026-03-02T20:00:00Z", "s3")

    assert _episode_plays(root) == ["2026-03-01T20:00:00Z", "2026-03-02T20:00:00Z"]


def test_old_crosswatch_rewatch_route_options_are_dropped() -> None:
    from providers.scrobble.routes import normalize_route_options

    watch = normalize_route_options({"watch": {"crosswatch_rewatches": True, "crosswatch_rewatch_window_hours": 24}})["watch"]
    assert watch == {}


def test_old_crosswatch_rewatch_webhook_settings_are_dropped(monkeypatch) -> None:
    from typing import cast
    from api import scrobblerManagementAPI as api
    from providers.webhooks.dispatch import _route_cfg

    cfg: dict[str, Any] = {"plex": {"server_url": "http://plex", "pms_token": "token"}, "crosswatch": {"enabled": True},
                           "scrobble": {"webhook": {"profiles": {"plex": {"default": {
                               "sinks": ["crosswatch"], "crosswatch_rewatches": False, "crosswatch_rewatch_window_hours": 6}}}}}}
    options = (_route_cfg(cfg, "plex", "default", "crosswatch", "default")["scrobble"]["watch"].get("route_options") or {}).get("watch") or {}
    assert "crosswatch_rewatches" not in options and "crosswatch_rewatch_window_hours" not in options
    saved: list[dict[str, Any]] = []
    monkeypatch.setattr(api, "load_config", lambda: cfg)
    monkeypatch.setattr(api, "_ensure_media_profile_webhook_ids", lambda *a, **k: [])
    monkeypatch.setattr(api, "_save_and_runtime", lambda request, before, after: saved.append(after) or {"ok": True})
    body = {"provider": "plex", "sinks": ["crosswatch"], "crosswatch_rewatches": True, "crosswatch_rewatch_window_hours": 24}
    assert api.api_profile_webhook_save(cast(Any, None), body).status_code == 200
    node = saved[0]["scrobble"]["webhook"]["profiles"]["plex"]["default"]
    assert "crosswatch_rewatches" not in node and "crosswatch_rewatch_window_hours" not in node
    with pytest.raises(api.ValidationFailure):
        api._normalize_webhook_settings(cfg, "plex", {"sinks": ["crosswatch"], "made_up_setting": True})


def test_route_and_webhook_modals_have_no_crosswatch_rewatch_switch() -> None:
    for name in ("scrobbler-route", "scrobbler-webhook"):
        text = (ROOT / "assets" / "js" / "modals" / name / "index.js").read_text("utf-8")
        assert "cw-rewatches" not in text and "cw-rewatch-window" not in text and "crosswatch_rewatch" not in text
        assert "simkl-rewatches" in text


def test_scrobbler_route_modal_lists_crosswatch_sink() -> None:
    text = english_source((ROOT / "assets" / "js" / "modals" / "scrobbler-route" / "index.js").read_text("utf-8"))
    scrobbler = english_source((ROOT / "assets" / "js" / "scrobbler.js").read_text("utf-8"))
    css = (ROOT / "assets" / "css" / "providers.css").read_text("utf-8")
    meta = english_source((ROOT / "assets" / "helpers" / "provider-meta.js").read_text("utf-8"))

    assert '"crosswatch"' in text.split("const sinks")[1].split("]")[0]
    assert '"crosswatch"' in text.split("const ratingSinks")[1].split("]")[0]
    assert 'crosswatch: "CrossWatch"' in text
    assert "window.CW?.ProviderMeta?.logoPath?.(provider)" in text
    assert ".scrm-provider-card.provider-crosswatch" in css
    assert ".scrm-provider-card.provider-crosswatch::after{background-image:url(/assets/img/CROSSWATCH.svg)}" in css
    assert "providerMeta().logoPath?.(v)" in scrobbler
    assert '"crosswatch"' in scrobbler.split("plexRatingSinks")[1].split("]")[0]
    assert 'mdblist: "/assets/img/MDBLIST.svg"' not in scrobbler
    assert "CROSSWATCH:" in meta
    assert "scrobblerSink: true" in meta


def test_scrobbler_webhook_modal_lists_crosswatch_sink() -> None:
    text = english_source((ROOT / "assets" / "js" / "modals" / "scrobbler-webhook" / "index.js").read_text("utf-8"))

    assert '"crosswatch"' in text.split("const sinks")[1].split("]")[0]
    assert '"crosswatch"' in text.split("const ratingSinks")[1].split("]")[0]
    assert 'crosswatch: "CrossWatch"' in text
    assert 'crosswatch: "/assets/img/CROSSWATCH.svg"' in text
    assert "for (const sink of ratingSinks)" in text
