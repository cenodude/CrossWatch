# tests/test_hub_airing.py
# CrossWatch - Hub episode dates, deduplication and profile isolation
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from datetime import date
import json
from types import SimpleNamespace
from threading import Event

import pytest

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from api import profileAPI
from services import hub_airing


class Metadata:
    def __init__(self):
        self.calls = []

    def lookup(self, kind, tmdb, *, season=None, **kwargs):
        self.calls.append((tmdb, season))
        data = {"name": "Example", "status": "Returning Series", "seasons": [{"season_number": 1, "episode_count": 4, "air_date": "2026-11-01"}]}
        if season:
            data = {"episodes": [{"episode_number": n, "name": f"Episode {n}", "air_date": day, "still_path": "/still.jpg"} for n, day in enumerate(["2026-11-21", "2026-11-22", "2026-11-25", "2026-12-22"], 1)]}
        return SimpleNamespace(data=data, fetched_at=9999999999)


def row(number, ids=None):
    return {"_type": "episode", "title": "Example", "season": 1, "episode": number, "ids": {"tmdb": "99999", "show_ids": ids or {"tmdb": "12"}}}


def test_hub_airing_merges_provider_histories_and_excludes_watched_episodes(monkeypatch):
    resolutions = []

    def resolve(cfg, ids, episode_ids, *, strict):
        assert strict
        resolutions.append(dict(ids))
        return 12 if ids.get("tvdb") else None

    monkeypatch.setattr(hub_airing, "show_tmdb_id", resolve)
    provider = Metadata()
    indices = [{"rows": [row(1)] * 1000}, {"rows": [row(2, {"tvdb": "44"}), {"_type": "movie", "ids": {"tmdb": "77"}}]}]
    result = hub_airing.airing_payload(indices, {}, provider, date(2026, 11, 22))
    assert result["total"] == 1
    assert len(resolutions) == 1
    assert [(r["show_ids"], r["episode"]) for r in result["airing"]] == [({"tmdb": "12"}, 3)]
    assert "continue" not in result
    assert [(ep["episode"], ep["status"]) for ep in result["seasons"]["12:1"]["episodes"]] == [(1, "watched"), (2, "watched"), (3, "upcoming"), (4, "upcoming")]
    assert provider.calls == [("12", None), ("12", 1)]


class Finale(Metadata):
    def lookup(self, kind, tmdb, *, season=None, **kwargs):
        found = super().lookup(kind, tmdb, season=season, **kwargs)
        if season:
            found.data["episodes"][1]["episode_type"] = "mid_season"
            found.data["episodes"][3]["episode_type"] = "finale"
        return found


@pytest.mark.parametrize("provider, finales", [(Metadata, []), (Finale, [4])])
def test_hub_airing_marks_only_tmdb_finales(provider, finales):
    result = hub_airing.airing_payload([{"rows": [row(1)]}], {}, provider(), date(2026, 11, 22))
    assert [ep["episode"] for ep in result["seasons"]["12:1"]["episodes"] if ep.get("finale")] == finales


def test_hub_airing_lists_the_next_aired_episode_newest_first_and_skips_dropped_shows():
    indices = [{"rows": [
        {**row(1), "sort_epoch": 1763800000},
        {**row(1, {"tmdb": "13"}), "sort_epoch": 1763900000},
        {**row(1, {"tmdb": "14"}), "sort_epoch": 1764000000},
    ]}]

    def annotate(shows):
        for show in shows:
            show["cw_note"] = {"status": "dropped" if show["ids"]["tmdb"] == "14" else ""}

    result = hub_airing.airing_payload(indices, {}, Metadata(), date(2026, 11, 23), annotate)
    assert [(r["show_ids"]["tmdb"], r["season"], r["episode"], r["aired_episodes_left"]) for r in result["next"]] == [("13", 1, 2, 1), ("12", 1, 2, 1)]
    assert result["next"][0]["date"] == "2025-11-23T12:13:20Z"
    assert sorted({r["show_ids"]["tmdb"] for r in result["airing"]}) == ["12", "13"]
    assert "14:1" in result["seasons"]


@pytest.mark.parametrize("status, listed", [("", 1), ("watching", 1), ("on_hold", 1), ("completed", 0), ("dropped", 0)])
def test_hub_airing_leaves_out_completed_and_dropped_shows(status, listed):
    def annotate(shows):
        for show in shows:
            show["cw_note"] = {"key": "show:tmdb:12", "status": status}

    result = hub_airing.airing_payload([{"rows": [{**row(1), "sort_epoch": 1763800000}]}], {}, Metadata(), date(2026, 11, 22), annotate)
    assert len(result["next"]) == listed


def test_hub_airing_reads_a_saved_history_index():
    from services import profile_history

    rows = [{**row(1), "key": "a", "sort_epoch": 1763800000}, {**row(1, {"tmdb": "13"}), "key": "b", "sort_epoch": 1763900000}]
    profile_history.clear_history_cache()
    try:
        saved = profile_history.cached_history_index(("synced", "", "airing"), lambda: {"source": "synced", "rows": [dict(r) for r in rows]})
        assert "rows" not in saved
        plain = hub_airing.airing_payload([{"rows": rows}], {}, Metadata(), date(2026, 11, 23))
        assert plain["next"] and hub_airing.airing_payload([saved], {}, Metadata(), date(2026, 11, 23)) == plain
    finally:
        profile_history.clear_history_cache()


def test_hub_airing_hides_shows_dropped_on_a_provider():
    indices = [{"rows": [row(1), row(1, {"tmdb": "13", "imdb": "tt0013"})]}]
    result = hub_airing.airing_payload(indices, {}, Metadata(), date(2026, 11, 23), dropped_tokens={"imdb:tt0013"})
    assert {r["show_ids"]["tmdb"] for r in result["airing"]} == {"12"}
    assert [r["show_ids"]["tmdb"] for r in result["next"]] == ["12"]
    assert "13:1" in result["seasons"]


def test_hub_airing_matches_provider_drops_on_any_history_row_of_the_show():
    indices = [{"rows": [row(1), row(1, {"tmdb": "13"})]}, {"rows": [row(1, {"tmdb": "13", "simkl": "77"}), row(1, {"tmdb": "14", "tvdb": "88"})]}]
    result = hub_airing.airing_payload(indices, {}, Metadata(), date(2026, 11, 23), dropped_tokens={"simkl:77", "tvdb:88"})
    assert {r["show_ids"]["tmdb"] for r in result["airing"]} == {"12"}
    assert [r["show_ids"]["tmdb"] for r in result["next"]] == ["12"]


class Returning(Metadata):
    def lookup(self, kind, tmdb, *, season=None, **kwargs):
        found = super().lookup(kind, tmdb, season=season, **kwargs)
        if not season:
            found.data["seasons"] = [*found.data["seasons"], {"season_number": 2, "episode_count": 8, "air_date": "2027-06-01"}]
        return found


def test_hub_airing_lists_one_premiere_per_show_soonest_first_without_dropped_shows():
    indices = [{"rows": [row(1), row(2), row(1, {"tmdb": "13"}), row(1, {"tmdb": "14", "imdb": "tt0014"})]}]
    result = hub_airing.airing_payload(indices, {}, Returning(), date(2026, 11, 23), dropped_tokens={"imdb:tt0014"})
    assert [(r["show_ids"]["tmdb"], r["season"], r["air_date"]) for r in result["premieres"]] == [("12", 2, "2027-06-01"), ("13", 2, "2027-06-01")]
    assert [(r["show_ids"]["tmdb"], r["season"], r["episode"], r["accounts"]) for r in result["returning"]] == [("12", 2, None, [])]
    assert hub_airing.airing_payload(indices, {}, Metadata(), date(2026, 11, 23))["premieres"] == []


def test_pair_dropped_tokens_only_reads_history_pairs_the_profile_can_see(tmp_path):
    from cw_platform.local_db import pair_skips
    from cw_platform.pair_scope import pair_feature_scope

    pairs = [
        {"id": "mine", "source": "TRAKT", "target": "PLEX", "features": {"history": {"enable": True}}},
        {"id": "other", "source": "SIMKL", "source_instance": "work", "target": "PLEX", "features": {"history": {"enable": True}}},
        {"id": "off", "source": "TRAKT", "target": "PLEX", "enabled": False, "features": {"history": {"enable": True}}},
        {"id": "ratings", "source": "TRAKT", "target": "PLEX", "features": {"history": {"enable": False}}},
    ]
    cfg = {"pairs": pairs}
    sources = {"mine": ("TRAKT", "default"), "other": ("SIMKL", "work"), "off": ("TRAKT", "default"), "ratings": ("TRAKT", "default")}
    for index, pair in enumerate(pairs, 1):
        state = {"endpoints": [list(sources[pair["id"]]), ["PLEX", "default"]], "dropped": [f"tmdb:{pair['id']}"], "resets": {}}
        pair_skips.save(tmp_path, pair_feature_scope(cfg, pair, "history", index), "history", state)
    assert hub_airing.pair_dropped_tokens(cfg, tmp_path, {"TRAKT": ["default"], "PLEX": ["default"]}) == {"tmdb:mine"}
    assert hub_airing.pair_dropped_tokens(cfg, tmp_path, {}) == {"tmdb:mine", "tmdb:other"}
    assert hub_airing.pair_dropped_tokens(cfg, tmp_path, {"__NONE__": ["__NONE__"]}) == set()


def test_hub_airing_reports_unavailable_metadata(monkeypatch):
    monkeypatch.setattr(hub_airing, "show_tmdb_id", lambda *args, **kwargs: None)
    result = hub_airing.airing_payload([{"rows": [row(1, {"tvdb": "44"})]}], {}, Metadata(), date(2026, 11, 22))
    assert result["unavailable"] == 1
    assert result["airing"] == []


@pytest.mark.parametrize("failed_season", [None, 1])
def test_hub_airing_rejects_partial_metadata_failures(monkeypatch, failed_season):
    provider = Metadata()
    lookup = provider.lookup

    def unavailable(kind, tmdb, *, season=None, **kwargs):
        if tmdb == "12" and season == failed_season:
            raise TimeoutError("Metadata request timed out")
        return lookup(kind, tmdb, season=season, **kwargs)

    monkeypatch.setattr(provider, "lookup", unavailable)
    indices = [{"rows": [row(1), row(1, {"tmdb": "13"})]}]
    result = hub_airing.airing_payload(indices, {}, provider, date(2026, 11, 22))
    assert result["ok"] is False
    assert result["error"] == "episode_metadata_unavailable"
    assert result["total"] == 2
    assert result["unavailable"] == 1
    assert {entry["show_ids"]["tmdb"] for entry in result["airing"]} == {"13"}


def test_hub_identity_timeout_preserves_snapshot_and_recovers(tmp_path, monkeypatch):
    from services.view_cache import ViewCache

    failure = False
    revision = 1
    indices = [{"rows": [row(1, {"tvdb": "44"}), row(1, {"tmdb": "13"})]}]

    def resolve(cfg, ids, episode_ids, *, strict):
        assert strict
        if failure:
            raise TimeoutError("Identity lookup timed out")
        return 12

    monkeypatch.setattr(hub_airing, "show_tmdb_id", resolve)
    cache = ViewCache()

    def read(*, retry=False):
        return json.loads(bytes(cache.get(tmp_path, "hub", "airing", lambda: revision,
                                         lambda: hub_airing.airing_payload(indices, {}, Metadata(), date(2026, 11, 22)), retry=retry).body))

    def settle():
        assert cache.pool is not None
        cache.pool.submit(lambda: None).result(timeout=5)

    try:
        read()
        settle()
        saved = read()
        assert {entry["show_ids"]["tmdb"] for entry in saved["airing"]} == {"12", "13"}
        revision += 1
        indices[0]["rows"].append(row(2, {"tmdb": "13"}))
        failure = True
        cache.mark_stale()
        read()
        settle()
        failed = read()
        assert failed["airing"] == saved["airing"]
        assert failed["_view"]["error"] == "refresh_failed"
        failure = False
        read(retry=True)
        settle()
        recovered = read()
        assert recovered["_view"]["error"] is None
        assert recovered["_view"]["version"] != saved["_view"]["version"]
        assert not any(entry["show_ids"]["tmdb"] == "13" and entry["episode"] == 2 for entry in recovered["airing"])
    finally:
        cache.stop()


def test_hub_airing_uses_effective_profile_for_both_history_sources(monkeypatch):
    from providers.metadata import _meta_TMDB

    cfg = {"tmdb": {"api_key": "test"}}
    calls = []
    monkeypatch.setattr(profileAPI, "_profile_context", lambda request: (cfg, None, "user", {}, {}, "token"))
    monkeypatch.setattr(profileAPI, "effective_user_profile_id", lambda cfg, token, requested: "family")

    def index(cfg, profile, source):
        calls.append((profile, source))
        return {"rows": [row(1)]}, "revision"

    monkeypatch.setattr(profileAPI, "_profile_history_index", index)
    monkeypatch.setattr(_meta_TMDB, "TmdbProvider", lambda *args: Metadata())
    app = FastAPI()
    app.include_router(profileAPI.router)
    client = TestClient(app)
    data = client.get("/api/profile/airing?day=2026-11-22&user_profile=other").json()
    assert calls == [("family", "synced"), ("family", "scrobble")]
    assert [r["episode"] for r in data["airing"]] == [2, 3]
    calls.clear()
    cfg.clear()
    assert client.get("/api/profile/airing?day=2026-11-22").json()["metadata_available"] is False
    assert calls == []
    assert client.get("/api/profile/airing?day=invalid").status_code == 400


@pytest.mark.parametrize("path", ["/api/profile/airing"])
def test_airing_build_does_not_block_other_cached_pages_and_survives_restart(tmp_path, monkeypatch, path):
    from api import view_cache
    from services.view_cache import ViewCache

    regular, airing = ViewCache(), ViewCache()
    monkeypatch.setattr(view_cache, "CACHE", regular)
    monkeypatch.setattr(view_cache, "AIRING_CACHE", airing)
    monkeypatch.setattr(view_cache, "_context", lambda request, arguments: (tmp_path, arguments.get("user_profile", ""), lambda: 1, None))
    entered, release = Event(), Event()
    app = FastAPI()

    @app.get(path)
    @view_cache.background_view
    def slow(request: Request, user_profile: str = "family"):
        entered.set()
        assert release.wait(5)
        return {"ok": True, "airing": [user_profile]}

    @app.get("/api/profile/history")
    @view_cache.background_view
    def fast(request: Request):
        return {"ok": True, "items": ["ready"]}

    client = TestClient(app)
    try:
        assert not client.get(path + "?background=1").json()["_view"]["ready"]
        assert entered.wait(3)
        client.get("/api/profile/history?background=1")
        assert regular.pool is not None
        regular.pool.submit(lambda: None).result(timeout=3)
        assert client.get("/api/profile/history?background=1").json()["items"] == ["ready"]
        release.set()
        assert airing.pool is not None
        airing.pool.submit(lambda: None).result(timeout=3)
        airing.entries.clear()
        assert client.get(path + "?background=1").json()["airing"] == ["family"]
        assert not client.get(path + "?background=1&user_profile=other").json()["_view"]["ready"]
        airing.pool.submit(lambda: None).result(timeout=3)
        assert client.get(path + "?background=1&user_profile=other").json()["airing"] == ["other"]
    finally:
        release.set()
        regular.stop()
        airing.stop()
