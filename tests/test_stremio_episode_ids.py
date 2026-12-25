# tests/test_stremio_episode_ids.py
# CrossWatch - Stremio episodes found by their TVDB episode ID
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
from collections.abc import Mapping
from types import SimpleNamespace
from typing import Any

import pytest
import requests

from cw_platform.id_map import canonical_key
from cw_platform.orchestrator import _pairs_oneway, _pairs_twoway
from providers.scrobble.scrobble import ScrobbleEvent
from providers.scrobble.stremio import sink as sink_mod
from providers.sync.stremio import _common, _history, _progress

SHOW = "tt2085059"
SHOW_IDS = {"imdb": SHOW, "tvdb": "253463"}
SPECIAL = f"{SHOW}:0:1"
AT = "2026-03-01T20:00:00Z"


def video(season: int, number: int, tvdb: int | None) -> dict[str, Any]:
    return {"id": f"{SHOW}:{season}:{number}", "season": season, "episode": number, "name": f"E{number}", **({"tvdb_id": tvdb} if tvdb else {})}


VIDEOS = [video(0, 1, 5057304), video(1, 1, 4186661), video(2, 1, 4500001), video(2, 2, 4500002), video(2, 3, 4500003)]
IDS = [row["id"] for row in VIDEOS]


class Cinemeta:
    def __init__(self) -> None:
        self.videos = VIDEOS
        self.calls = 0
        self.down = False

    def get(self, _url: str, **_: Any) -> Any:
        self.calls += 1
        if self.down:
            raise requests.ConnectionError("down")
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"meta": {"videos": copy.deepcopy(self.videos)}})


class Server:
    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}

    def request_json(self, path: str, payload: Mapping[str, Any] | None = None, **_: Any) -> dict[str, Any]:
        body = dict(payload or {})
        if path == "datastoreMeta":
            return {"result": [[key, 1] for key in self.records]}
        if path == "datastoreGet":
            wanted = list(self.records) if body.get("all") else body["ids"]
            return {"result": [copy.deepcopy(self.records[key]) for key in wanted if key in self.records]}
        assert path == "datastorePut"
        for row in body["changes"]:
            self.records[row["_id"]] = copy.deepcopy(row)
        return {"result": {"success": True}}

    def watched(self) -> set[str]:
        return _history.decode_watched_episodes(self.records[SHOW]["state"]["watched"], IDS)


@pytest.fixture()
def cinemeta(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> Cinemeta:
    fake = Cinemeta()
    monkeypatch.setattr(_common, "cinemeta_cache_dir", lambda: tmp_path / "cinemeta")
    monkeypatch.setattr(_history, "requests", SimpleNamespace(get=fake.get))
    return fake


@pytest.fixture()
def server() -> Server:
    return Server()


def adapter(server: Server) -> SimpleNamespace:
    return SimpleNamespace(client=server)


def episode(season: int = 2, number: int = 4, tvdb: str = "5057304", **extra: Any) -> dict[str, Any]:
    return {"type": "episode", "season": season, "episode": number, "ids": {"tvdb": tvdb}, "show_ids": dict(SHOW_IDS), "watched_at": AT, **extra}


def resume(**extra: Any) -> dict[str, Any]:
    return episode(progress_ms=900_000, duration_ms=3_000_000, progress_percent=30, progress_at=AT, **extra)


def test_a_watched_episode_stremio_numbers_differently_is_marked(cinemeta: Cinemeta, server: Server) -> None:
    result = _history.add(adapter(server), [episode()])
    assert (result["ok"], result["count"]) == (True, 1)
    assert server.watched() == {SPECIAL}
    assert _history.remove(adapter(server), [episode()])["ok"]
    assert server.watched() == set()


def test_a_resume_point_lands_on_the_same_episode(cinemeta: Cinemeta, server: Server) -> None:
    assert _progress.add(adapter(server), [resume()])["ok"]
    state = server.records[SHOW]["state"]
    assert (state["video_id"], state["season"], state["episode"], state["timeOffset"]) == (SPECIAL, 0, 1, 900_000)


def test_an_existing_number_wins_over_the_episode_id(cinemeta: Cinemeta, server: Server) -> None:
    moved = episode(2, 1, "4500002")
    assert _history.add(adapter(server), [moved])["ok"]
    assert server.watched() == {f"{SHOW}:2:1"}
    assert _progress.add(adapter(server), [{**resume(), **moved}])["ok"]
    assert server.records[SHOW]["state"]["video_id"] == f"{SHOW}:2:1"


@pytest.mark.parametrize("item", [
    episode(tvdb="999"),
    episode(tvdb=SHOW_IDS["tvdb"]),
    {**episode(), "ids": {}},
    {key: value for key, value in episode().items() if key != "show_ids"} | {"ids": {"imdb": SHOW, "tvdb": "5057304"}},
])
def test_without_a_known_episode_id_nothing_is_guessed(cinemeta: Cinemeta, server: Server, item: dict[str, Any]) -> None:
    cinemeta.videos = [*VIDEOS[:-1], video(2, 3, int(SHOW_IDS["tvdb"]))] if item["ids"].get("tvdb") == SHOW_IDS["tvdb"] else VIDEOS
    assert _history.add(adapter(server), [item])["unresolved"][0]["reason"] == "stremio_episode_unresolved"
    assert server.records == {}


def test_reading_gives_the_episode_its_own_id_and_keeps_its_key_and_date(cinemeta: Cinemeta, server: Server) -> None:
    _history.add(adapter(server), [episode(2, 1, "4500001")])
    _progress.add(adapter(server), [resume()])
    reader = adapter(server)
    key = f"imdb:{SHOW}#s02e01"
    reader._stremio_history_baseline = {key: {"type": "episode", "ids": {"imdb": SHOW}, "show_ids": {"imdb": SHOW}, "season": 2,
                                              "episode": 1, "watched": True, "watched_at": "2026-01-01T00:00:00Z"}}
    row = _history.build_index(reader)[key]
    assert (row["ids"], row["show_ids"], row["watched_at"]) == ({"tvdb": "4500001"}, {"imdb": SHOW}, "2026-01-01T00:00:00Z")
    point = _progress.build_index(adapter(server))[f"imdb:{SHOW}#s00e01"]
    assert (point["ids"], point["show_ids"]) == ({"tvdb": "5057304"}, {"imdb": SHOW})


def test_a_saved_list_from_an_older_version_is_renewed_once(cinemeta: Cinemeta, server: Server) -> None:
    _common.update_cinemeta_entry(SHOW, videos=[{k: v for k, v in row.items() if k != "tvdb_id"} for row in VIDEOS], checked_watched="x")
    assert _progress.add(adapter(server), [{**resume(), "episode": 1}])["ok"]
    assert cinemeta.calls == 0
    cinemeta.videos = [{k: v for k, v in row.items() if k != "tvdb_id"} for row in VIDEOS]
    for _ in range(2):
        assert _progress.add(adapter(server), [resume()])["ok"]
        assert cinemeta.calls == 1
    assert _common.read_cinemeta_entry(SHOW)["checked_watched"] == "x"


def test_an_outage_costs_one_request_and_keeps_resume_points_working(cinemeta: Cinemeta, server: Server) -> None:
    cinemeta.down = True
    items = [{**resume(), "season": 1, "episode": 1} | {"show_ids": {"imdb": f"tt000000{n}"}} for n in range(1, 6)]
    assert _progress.add(adapter(server), items)["count"] == 5
    assert cinemeta.calls == 1


def test_scrobbling_uses_the_same_episode_for_pause_and_stop(cinemeta: Cinemeta, server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
    real = sink_mod.STREMIOModule

    def build(cfg: Mapping[str, Any]) -> Any:
        made = real(cfg)
        made.client = server
        return made

    monkeypatch.setattr(sink_mod, "STREMIOModule", build)
    for name in ("record_watch", "record_scrobble_event"):
        monkeypatch.setattr(f"providers.scrobble._media_server.{name}", lambda *_a, **_k: None)
    config = {"stremio": {"auth_key": "key"}, "scrobble": {"watch": {
        "route_provider": "plex", "route_provider_instance": "default", "route_sink": "stremio",
        "route_options": {"scrobble": {"watched_at": 90}, "auto_remove_watchlist": "off"}}}}

    def event(action: str, progress: float) -> ScrobbleEvent:
        return ScrobbleEvent(action=action, media_type="episode", ids={"tvdb": "5057304", "tvdb_show": SHOW_IDS["tvdb"], "imdb_show": SHOW},
                             title="Black Mirror", year=2011, season=2, number=4, progress=progress, account="me", server_uuid="s",
                             session_key="1", raw={}, duration_ms=3_600_000)

    sink = sink_mod.StremioSink(lambda: config)
    assert sink.send(event("pause", 50)) == {"ok": True}
    state = server.records[SHOW]["state"]
    assert (state["video_id"], state["season"], state["episode"], state["timeOffset"]) == (SPECIAL, 0, 1, 1_800_000)
    assert sink.send(event("stop", 95)) == {"ok": True}
    assert server.watched() == {SPECIAL}
    assert server.records[SHOW]["state"]["timeOffset"] == 0


class Planned(BaseException):
    pass


class Ops:
    def __init__(self, feature: str) -> None:
        self.feature = feature

    def capabilities(self) -> dict[str, Any]:
        rules = {"index_semantics": "present", "observed_deletes": True}
        return {**rules, "features": {self.feature: True}, self.feature: rules}

    def activities(self, _config: Any) -> dict[str, Any]:
        return {"updated_at": AT}


def plan(monkeypatch: pytest.MonkeyPatch, base: Any, feature: str, one_way: bool, source: dict, target: dict, before: dict) -> dict[str, int]:
    module, name = (_pairs_oneway, "one:plan") if one_way else (_pairs_twoway, "two:plan")
    out: dict[str, Any] = {}

    def emit(event: str, **data: Any) -> None:
        if event == name:
            out.update(data)
            raise Planned

    state = {"providers": {key: {feature: {"baseline": {"items": rows}, "checkpoint": "x"}} for key, rows in (("SCROB", source), ("STREMIO", before))}}
    store = SimpleNamespace(base_path=base, load_state=lambda: state, load_tomb=lambda: {"keys": {}}, save_tomb=lambda _data: None)
    ctx = SimpleNamespace(
        config={"sync": {"enable_add": True, "enable_remove": True, "include_observed_deletes": True, "allow_mass_delete": True,
                         "tombstone_ttl_days": 1}, "runtime": {}},
        providers={"SCROB": Ops(feature), "STREMIO": Ops(feature)}, emit=emit, emit_info=lambda *_: None, dbg=lambda *_a, **_k: None,
        dry_run=True, snap_cache={}, snap_ttl_sec=0, state_store=store, stats_manual_blocked=0, apply_chunk_pause_ms=0)
    monkeypatch.setattr(module, "build_snapshots_for_feature", lambda **_: copy.deepcopy({"SCROB": source, "STREMIO": target}))
    options = {"enable": True, "add": True, "remove": True, "mode": "all", "types": ["all"]}
    with pytest.raises(Planned):
        run = module.run_one_way_feature if one_way else module._two_way_sync
        run(ctx, "SCROB", "STREMIO", feature=feature, fcfg=options, health_map={})
    return {key: value for key, value in out.items() if isinstance(value, int) and value and not key.endswith("_count")}


@pytest.mark.parametrize("one_way", [True, False])
@pytest.mark.parametrize("feature", ["history", "progress"])
def test_the_next_sync_has_nothing_left_to_do(cinemeta: Cinemeta, server: Server, monkeypatch: pytest.MonkeyPatch, config_base: Any, feature: str, one_way: bool) -> None:
    part = _history if feature == "history" else _progress
    item = episode() if feature == "history" else resume()
    source = {canonical_key(item): item}
    assert plan(monkeypatch, config_base, feature, one_way, source, {}, {}) in ({"adds": 1}, {"add_to_B": 1})
    assert part.add(adapter(server), [item])["ok"]
    target = part.build_index(adapter(server))
    assert list(target) == [f"imdb:{SHOW}#s00e01"]
    assert plan(monkeypatch, config_base, feature, one_way, source, target, {}) == {}
    assert plan(monkeypatch, config_base, feature, one_way, source, target, target) == {}


@pytest.mark.parametrize("one_way", [True, False])
def test_new_episodes_keep_syncing_when_the_ids_are_shifted(cinemeta: Cinemeta, server: Server, monkeypatch: pytest.MonkeyPatch, config_base: Any, one_way: bool) -> None:
    items = [episode(2, 1, "4500002"), episode(2, 2, "4500003"), episode(2, 3, "4500004")]
    for count in (1, 2, 3):
        source = {canonical_key(item): item for item in items[:count]}
        before = _history.build_index(adapter(server))
        assert plan(monkeypatch, config_base, "history", one_way, source, before, before) in ({"adds": 1}, {"add_to_B": 1})
        assert _history.add(adapter(server), [items[count - 1]])["ok"]
    after = _history.build_index(adapter(server))
    assert plan(monkeypatch, config_base, "history", one_way, source, after, after) == {}
