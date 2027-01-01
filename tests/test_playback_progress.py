from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import cast

import pytest

from providers.metadata._meta_TMDB import TmdbProvider

from services.playback_progress.service import (
    _combine_records,
    _group_records,
    _matches_show_tmdb,
    _overlay_live_streams,
    _progress_edit_max_exclusive,
    _profile_has_explicit_identity,
    _record_group_keys,
    _share_artwork_metadata,
    _user_filter_allows,
    _validated_progress_percent,
    PlaybackProgressService,
)
from services.playback_progress.models import PlaybackCapabilities
from services.playback_progress.adapters.base import PlaybackProgressAdapter, enrich_parallel
import services.playback_progress.adapters.base as base_adapter
import services.playback_progress.adapters.media_servers as media_servers_adapter
import services.playback_progress.service as playback_service
import services.playback_progress.adapters.floppy as floppy_playback_adapter
import services.playback_progress.adapters.mdblist as mdblist_playback_adapter
import services.playback_progress.adapters.nuvio as nuvio_playback_adapter
import services.playback_progress.adapters.stremio as stremio_playback_adapter
from services.playback_progress.adapters.crosswatch import CrossWatchPlaybackAdapter
from services.playback_progress.adapters.media_servers import JellyfinPlaybackAdapter, KodiPlaybackAdapter
from services.playback_progress.adapters.trakt import _trakt_image_url
from providers.sync.mdblist import _progress as mdblist_progress


ROOT = Path(__file__).resolve().parents[1]


def _record(**overrides):
    record = {
        "provider": "plex",
        "provider_label": "Plex",
        "instance_id": "default",
        "instance_label": "Plex Default",
        "remote_id": "101",
        "canonical_key": "tmdb:123",
        "media_type": "movie",
        "title": "Pressure",
        "year": 2026,
        "ids": {"tmdb": "123"},
        "progress_percent": 2.0,
        "updated_at": "2026-06-27T10:00:00Z",
        "poster_url": "",
        "backdrop_url": "",
        "provider_metadata": {},
    }
    record.update(overrides)
    return record


def test_playback_progress_frontend_includes_kodi_provider_key():
    js = (ROOT / "assets" / "js" / "profile-page.js").read_text(encoding="utf-8")

    keys = js.split("PLAYBACK_PROVIDER_KEYS")[1].split("]")[0]
    for provider in ("crosswatch", "trakt", "simkl", "mdblist", "publicmetadb", "punchplay", "flicklist", "plex", "emby", "jellyfin", "nuvio", "kodi", "stremio", "floppy"):
        assert f'"{provider}"' in keys, provider


def test_playback_progress_frontend_is_readonly_for_managed_users():
    js = (ROOT / "assets" / "js" / "profile-page.js").read_text(encoding="utf-8")

    assert 'const isManaged = () => doc?.dataset?.cwRole === "user";' in js
    assert 'const canAct = () => !viewingAs() && (!isManaged() || doc?.dataset?.cwPermWrite === "on");' in js
    assert "if (!canAct() || !items.length || state.pendingAction) return;" in js


def test_playback_progress_provider_instances_respect_user_filter():
    service = PlaybackProgressService()
    cfg = {
        "plex": {
            "instances": {
                "PLEX-P01": {"server_url": "http://plex-a"},
                "PLEX-P02": {"server_url": "http://plex-b"},
            }
        },
        "trakt": {"access_token": "token"},
    }

    specs = service.provider_instances(cfg, user_filter={"PLEX": ["PLEX-P02"]})

    assert _user_filter_allows({"PLEX": ["PLEX-P02"]}, "plex", "PLEX-P02") is True
    assert _user_filter_allows({"PLEX": ["PLEX-P02"]}, "plex", "PLEX-P01") is False
    assert [(row["provider"], row["instance_id"]) for row in specs] == [("plex", "PLEX-P02")]


class _PolicyOps:
    def __init__(self, progress_caps):
        self._progress_caps = progress_caps

    def capabilities(self):
        return {"progress": self._progress_caps}


class _PolicyAdapter(PlaybackProgressAdapter):
    ops: _PolicyOps

    def __init__(self, progress_caps):
        self.ops = _PolicyOps(progress_caps)


def test_playback_progress_edit_validation_uses_progress_write_cutoff():
    adapter = _PolicyAdapter({"completion_policy": {"progress_write": {"mode": "auto_complete", "percent": 80}}})
    record = _record(duration_seconds=3600)
    max_exclusive = _progress_edit_max_exclusive(adapter, record)

    assert max_exclusive == 80
    assert _validated_progress_percent(79.5, max_exclusive=max_exclusive) == (79.5, "")
    progress, reason = _validated_progress_percent(80, max_exclusive=max_exclusive)
    assert progress is None
    assert "below 80 percent" in reason


def test_playback_progress_edit_validation_ignores_stop_only_cutoff():
    adapter = _PolicyAdapter({
        "completion_policy": {
            "progress_write": {"mode": "none"},
            "stop_scrobble": {"marks_watched_percent": 80, "comparison": "gte"},
        }
    })

    max_exclusive = _progress_edit_max_exclusive(adapter, _record(duration_seconds=3600))

    assert max_exclusive == 100
    assert _validated_progress_percent(95, max_exclusive=max_exclusive) == (95, "")


def test_playback_progress_edit_validation_honors_duration_floor():
    adapter = _PolicyAdapter({
        "completion_policy": {
            "progress_write": {
                "mode": "auto_complete",
                "percent": 90,
                "min_duration_seconds": 60,
            }
        }
    })

    assert _progress_edit_max_exclusive(adapter, _record(duration_seconds=3600)) == 90
    assert _progress_edit_max_exclusive(adapter, _record(duration_seconds=30)) == 100


class _NoMetadata:
    def fetch(self, **_kwargs):
        return {}


def _mdblist_caps() -> PlaybackCapabilities:
    return PlaybackCapabilities(
        provider="mdblist",
        provider_label="MDBList",
        instance_id="default",
        instance_label="MDBList Default",
        configured=True,
        read=True,
        remove_progress=True,
        mark_watched=True,
        update_progress=True,
    )


def test_mdblist_playback_adapter_parses_official_id_keys_and_uses_documented_movie_payload():
    row = {
        "id": 10467596,
        "progress": 21,
        "paused_at": "2026-08-17T19:51:05Z",
        "type": "movie",
        "movie": {"title": "Evil Dead Burn", "year": 2026, "ids": {"imdbid": "tt1234567", "tmdbid": 550, "traktid": 1}},
    }

    record = mdblist_playback_adapter.MDBListPlaybackAdapter()._normalize(row, "default", "MDBList Default", _mdblist_caps(), _NoMetadata())
    assert record is not None

    body, reason = mdblist_playback_adapter._progress_body_from_record(record.to_dict(), 21)

    assert record.ids == {"imdb": "tt1234567", "tmdb": 550, "trakt": 1}
    assert record.can_update_progress is True
    assert reason is None
    assert body == {"movie": {"ids": {"imdb": "tt1234567"}}, "progress": 21, "app_name": "CrossWatch", "app_version": mdblist_progress._app_version()}


def test_mdblist_playback_adapter_uses_documented_nested_episode_payload():
    row = {
        "id": 10467597,
        "progress": 26,
        "paused_at": "2026-08-17T19:51:05Z",
        "type": "episode",
        "episode": {"season": 6, "number": 2, "title": "Exile", "ids": {"imdbid": "tt7654321", "tmdbid": 5978363}},
        "show": {"title": "The Handmaid's Tale", "year": 2017, "ids": {"imdbid": "tt5834204", "tmdbid": 69478, "tvdbid": 321239}},
    }

    record = mdblist_playback_adapter.MDBListPlaybackAdapter()._normalize(row, "default", "MDBList Default", _mdblist_caps(), _NoMetadata())
    assert record is not None

    body, reason = mdblist_playback_adapter._progress_body_from_record(record.to_dict(), 26)

    assert record.provider_metadata["show_ids"] == {"imdb": "tt5834204", "tmdb": "69478", "tvdb": "321239"}
    assert record.can_update_progress is True
    assert reason is None
    assert body == {
        "show": {"ids": {"imdb": "tt5834204"}, "season": {"number": 6, "episode": {"number": 2, "ids": {"tmdb": 5978363}}}},
        "progress": 26,
        "app_name": "CrossWatch",
        "app_version": mdblist_progress._app_version(),
    }


def test_combined_record_keeps_available_artwork_regardless_of_input_order():
    missing = _record(provider="simkl", remote_id="simkl-1", ids={})
    artwork = _record(
        provider="trakt",
        remote_id="trakt-1",
        poster_url="https://images.example/pressure.jpg",
        backdrop_url="https://images.example/pressure-bg.jpg",
    )

    forward = _combine_records([missing, artwork])
    reverse = _combine_records([artwork, missing])

    assert forward["poster_url"] == artwork["poster_url"]
    assert forward["backdrop_url"] == artwork["backdrop_url"]
    assert forward["ids"] == {"tmdb": "123"}
    assert reverse["poster_url"] == forward["poster_url"]
    assert reverse["backdrop_url"] == forward["backdrop_url"]


def test_combined_record_uses_stable_artwork_source_instead_of_newest_record():
    newer = _record(
        provider="simkl",
        remote_id="simkl-1",
        updated_at="2026-06-27T11:00:00Z",
        poster_url="https://simkl.example/pressure.jpg",
    )
    older = _record(
        provider="mdblist",
        remote_id="mdblist-1",
        updated_at="2026-06-27T09:00:00Z",
        poster_url="https://mdblist.example/pressure.jpg",
    )

    forward = _combine_records([newer, older])
    reverse = _combine_records([older, newer])

    assert forward["poster_url"] == older["poster_url"]
    assert reverse["poster_url"] == older["poster_url"]


def test_playback_progress_groups_cross_provider_id_aliases():
    trakt = _record(
        provider="trakt",
        provider_label="Trakt",
        remote_id="trakt-1",
        canonical_key="tmdb:1662317",
        title="The Crash",
        year=2026,
        ids={"tmdb": "1662317", "imdb": "tt40792117"},
        progress_percent=21.0,
    )
    stremio = _record(
        provider="stremio",
        provider_label="Stremio",
        remote_id="stremio-1",
        canonical_key="imdb:tt40792117",
        title="The Crash",
        year=None,
        ids={"imdb": "tt40792117"},
        progress_percent=21.5,
    )

    rows = _group_records([trakt, stremio])

    assert len(rows) == 1
    assert rows[0]["provider"] == "combined"
    assert rows[0]["provider_count"] == 2
    assert rows[0]["ids"] == {"tmdb": "1662317", "imdb": "tt40792117"}


def test_same_title_with_different_profile_progress_does_not_group():
    default = _record(instance_id="default", progress_percent=5.1)
    profile = _record(instance_id="P01", progress_percent=22.4)

    assert set(_record_group_keys(default)).isdisjoint(_record_group_keys(profile))


def test_profile_grouping_merges_nondefault_instances_and_preserves_targets():
    records = [_record(), _record(provider="trakt", instance_id="P01", instance_label="My Trakt", remote_id="t1")]
    scopes = playback_service._grouping_scopes({}, records, {"PLEX": ["default"], "TRAKT": ["P01"]})
    rows = _group_records(records, scopes)
    assert len(rows) == 1
    assert {(row["provider"], row["instance_id"]) for row in rows[0]["records"]} == {("plex", "default"), ("trakt", "P01")}
    assert any(row["instance_label"] == "My Trakt" for row in rows[0]["records"])
    records[1]["progress_percent"] = 45
    assert len(_group_records(records, scopes)) == 1


def test_all_profiles_grouping_keeps_people_and_shared_instances_separate(monkeypatch):
    profiles = [
        {"id": "ann", "instances": {"PLEX": ["default"], "TRAKT": ["P01"], "SIMKL": ["shared"]}},
        {"id": "bob", "instances": {"PLEX": ["P02"], "SIMKL": ["shared"]}},
    ]
    monkeypatch.setattr(playback_service, "list_user_profiles", lambda cfg: profiles)
    records = [_record(), _record(provider="trakt", instance_id="P01"), _record(instance_id="P02"), _record(provider="simkl", instance_id="shared")]
    scopes = playback_service._grouping_scopes({}, records, None)
    rows = _group_records(records, scopes)
    assert sorted(row.get("provider_count", 1) for row in rows) == [1, 1, 2]
    for record in records:
        record["live_session_key"] = "shared-session"
    assert len(_group_records(records, scopes)) == 3


def test_unassigned_nondefault_instances_group_but_distinct_episodes_do_not():
    records = [_record(instance_id="P01", media_type="episode", canonical_key="tmdb:123#s01e01", season=1, episode=1), _record(provider="trakt", instance_id="P02", media_type="episode", canonical_key="tmdb:123#s01e01", season=1, episode=1)]
    scopes = playback_service._grouping_scopes({}, records, None)
    assert len(_group_records(records, scopes)) == 1
    records[1]["episode"] = 2
    records[1]["canonical_key"] = "tmdb:123#s01e02"
    assert len(_group_records(records, scopes)) == 2


def test_playback_grouping_settings_preserve_other_profile_exclusions(monkeypatch):
    cfg = {"playback_progress": {"disabled_profiles": ["plex:other", "trakt:P01"]}}
    service = PlaybackProgressService()
    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)
    monkeypatch.setattr(playback_service, "save_config", lambda value: None)
    monkeypatch.setattr(service, "provider_instances", lambda cfg, user_filter=None: [{"provider": "trakt", "instance_id": "P01"}])
    monkeypatch.setattr(service, "settings", lambda cfg, user_filter=None: {"grouping": playback_service._grouping_mode(cfg)})
    result = service.save_settings({"grouping": "separate", "profiles": [{"provider": "trakt", "instance_id": "P01", "included": True}]}, {"TRAKT": ["P01"]})
    assert result["settings"]["grouping"] == "separate"
    assert cfg["playback_progress"]["disabled_profiles"] == ["plex:other"]
    assert service.save_settings({"grouping": "invalid"})["ok"] is False
    assert playback_service._grouping_mode({}) == "automatic"


def test_items_leave_out_hidden_sections_before_paging(monkeypatch):
    from datetime import datetime, timedelta, timezone

    from services.playback_progress.models import PlaybackListResult, PlaybackRecord

    def record(title, tmdb, days=1, **more):
        stamp = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        return PlaybackRecord(**{**_record(), "title": title, "ids": {"tmdb": tmdb}, "canonical_key": f"movie:tmdb:{tmdb}", "remote_id": tmdb, "media_type": "movie", "season": None, "episode": None, "progress_percent": 40, "remaining_seconds": 3000, "updated_at": stamp, "progress_at": stamp, **more})

    records = [record("live", "1", 90), record("ninety", "2", 90, progress_percent=95), record("minutes", "3", remaining_seconds=300), record("half", "4"), record("lost", "5", 45)]
    spec = _record()
    service = PlaybackProgressService()
    monkeypatch.setattr(playback_service, "load_config", lambda: {"playback_progress": {}})
    monkeypatch.setattr(playback_service, "_overlay_live_streams", lambda items, **kwargs: [item.update(live_state="playing") for item in items if item["title"] == "live"])
    monkeypatch.setattr(service, "provider_instances", lambda *args, **kwargs: [spec])
    monkeypatch.setattr(service, "capabilities", lambda *args, **kwargs: [PlaybackCapabilities(provider=spec["provider"], provider_label=spec["provider"], instance_id=spec["instance_id"], instance_label=spec["instance_label"], configured=True, read=True, included=True)])
    monkeypatch.setattr(service, "_list_one", lambda cfg, row, force: PlaybackListResult(ok=True, provider=row["provider"], instance_id=row["instance_id"], items=records))

    def titles(**options):
        result = service.items(page_size=2, **options)
        return result["total"], {item["title"] for item in result["items"]}

    assert titles()[0] == 5
    assert titles(hide=["live", "almost", "progress"]) == (1, {"lost"})
    assert titles(hide=["forgotten", "progress", "live"]) == (2, {"ninety", "minutes"})
    assert titles(hide=["almost", "forgotten"]) == (2, {"live", "half"})
    assert titles(hide=["live", "almost", "progress", "forgotten"]) == (0, set())
    assert titles(hide=["other"])[0] == 5

    everything = service.items()
    assert (everything["summary"]["total"], everything["summary"]["almost_done"], everything["summary"]["stale"]) == (5, 1, 3)
    assert "hidden_records" not in everything
    some = service.items(hide=["almost", "forgotten"], hidden_records=True)
    assert (some["summary"]["total"], some["summary"]["almost_done"], some["summary"]["stale"]) == (2, 0, 1)
    assert some["accounts"] == [{"provider": spec["provider"], "instance_id": spec["instance_id"], "count": 2}]
    assert sorted(some["hidden_records"]) == [f"{spec['provider']}:{spec['instance_id']}:{tmdb}" for tmdb in ("2", "3", "5")]


def test_items_use_grouping_preference_and_keep_excluded_instances_out(monkeypatch):
    from services.playback_progress.models import PlaybackListResult, PlaybackRecord

    cfg = {"playback_progress": {}}
    records = [_record(), _record(provider="trakt", instance_id="P01"), _record(provider="simkl", instance_id="P02")]
    service = PlaybackProgressService()
    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)
    monkeypatch.setattr(playback_service, "_overlay_live_streams", lambda *args, **kwargs: None)
    monkeypatch.setattr(service, "provider_instances", lambda *args, **kwargs: records)
    monkeypatch.setattr(service, "capabilities", lambda *args, **kwargs: [PlaybackCapabilities(provider=r["provider"], provider_label=r["provider"], instance_id=r["instance_id"], instance_label=r["instance_label"], configured=True, read=True, included=r["provider"] != "simkl") for r in records])
    monkeypatch.setattr(service, "_list_one", lambda cfg, spec, force: PlaybackListResult(ok=True, provider=spec["provider"], instance_id=spec["instance_id"], items=[PlaybackRecord(**spec)]))
    grouped = service.items()
    assert grouped["total"] == 1
    assert {r["provider"] for r in grouped["items"][0]["records"]} == {"plex", "trakt"}
    cfg["playback_progress"]["grouping"] = "separate"
    separate = service.items()
    assert separate["total"] == 2
    assert {r["provider"] for r in separate["items"]} == {"plex", "trakt"}
    assert separate["summary"]["total"] == 2
    for result in (grouped, separate):
        assert sorted((row["provider"], row["instance_id"], row["count"]) for row in result["accounts"]) == [("plex", records[0]["instance_id"], 1), ("trakt", "P01", 1)]


def test_same_episode_profiles_share_only_artwork_metadata():
    donor = _record(
        instance_id="default",
        remote_id="default-1",
        canonical_key="tmdb:69478#s06e02",
        media_type="episode",
        title="The Handmaid's Tale",
        series_title="The Handmaid's Tale",
        episode_title="Exile",
        season=6,
        episode=2,
        ids={"tmdb": "5978363"},
        provider_metadata={"show_ids": {"tmdb": "69478"}},
        progress_percent=21.0,
        poster_url="https://images.example/handmaid-poster.jpg",
        backdrop_url="https://images.example/handmaid-bg.jpg",
    )
    profile = _record(
        provider="simkl",
        instance_id="SIMKL-P01",
        remote_id="profile-1",
        canonical_key="tvdb:10958852#s06e02",
        media_type="episode",
        title="The Handmaid's Tale",
        series_title="The Handmaid's Tale",
        episode_title="Exile",
        season=6,
        episode=2,
        ids={"tvdb": "10958852"},
        provider_metadata={},
        progress_percent=33.0,
    )

    _share_artwork_metadata([donor, profile])

    assert set(_record_group_keys(donor)).isdisjoint(_record_group_keys(profile))
    assert profile["progress_percent"] == 33.0
    assert profile["remote_id"] == "profile-1"
    assert profile["provider_metadata"]["show_ids"] == {"tmdb": "69478"}
    assert profile["ids"]["tmdb_show"] == "69478"
    assert profile["poster_url"] == donor["poster_url"]
    assert profile["backdrop_url"] == donor["backdrop_url"]


def test_media_server_episode_metadata_resolution_passes_show_year():
    from services.playback_progress.adapters.media_servers import PlexPlaybackAdapter

    class FakeMetadata:
        def __init__(self):
            self.calls = []

        def fetch(self, *, entity, ids, locale=None, need=None):
            self.calls.append({"entity": entity, "ids": dict(ids)})
            return {"ids": {"tmdb": "210787", "tvdb": "421123"}}

    adapter = PlexPlaybackAdapter()
    metadata = FakeMetadata()
    caps = PlaybackCapabilities("plex", "Plex", "P01", "P01", True, True, True, True, True, True, True, True, True, True, False)
    record = adapter._normalize(
        "plex:25515#s01e02",
        {
            "type": "episode",
            "title": "Pak me als je kan",
            "series_title": "Shelter",
            "year": 2023,
            "season": 1,
            "episode": 2,
            "ids": {"tmdb": "4524138"},
            "show_ids": {"plex": "25515"},
            "progress_ms": 1119000,
            "duration_ms": 2675904,
        },
        cast(TmdbProvider, metadata),
        "P01",
        "Plex P01",
        caps,
    )

    assert metadata.calls[0] == {"entity": "tv", "ids": {"plex": "25515", "title": "Shelter", "year": "2023"}}
    assert record is not None
    assert record.provider_metadata["show_ids"]["tmdb"] == "210787"


def test_unscoped_live_stream_only_updates_default_profile():
    items = [
        _record(instance_id="default"),
        _record(instance_id="P01", remote_id="102"),
    ]
    stream = {
        "source": "plex",
        "state": "playing",
        "media_type": "movie",
        "title": "Pressure",
        "year": 2026,
        "ids": {"tmdb": "123"},
        "progress": 12,
        "updated": 1_750_000_000,
    }

    _overlay_live_streams(items, [stream])

    assert items[0]["live_state"] == "playing"
    assert items[0]["live_instance_id"] == "default"
    assert "live_state" not in items[1]


def test_scoped_live_stream_only_updates_matching_profile():
    items = [
        _record(instance_id="default"),
        _record(instance_id="P01", remote_id="102"),
    ]
    stream = {
        "source": "plex",
        "provider_instance": "P01",
        "state": "paused",
        "media_type": "movie",
        "title": "Pressure",
        "year": 2026,
        "ids": {"tmdb": "123"},
        "progress": 18,
        "updated": 1_750_000_000,
    }

    _overlay_live_streams(items, [stream])

    assert "live_state" not in items[0]
    assert items[1]["live_state"] == "paused"
    assert items[1]["live_instance_id"] == "P01"



def test_live_route_groups_stale_destination_progress_without_overwriting_it():
    items = [
        _record(progress_percent=75),
        _record(provider="crosswatch", instance_id="P01", remote_id="cw-1", progress_percent=53),
        _record(provider="crosswatch", instance_id="P02", remote_id="cw-2", progress_percent=53),
        _record(provider="trakt", remote_id="trakt-1", progress_percent=30),
        _record(provider="simkl", remote_id="simkl-1", canonical_key="tmdb:456", ids={"tmdb":"456"}, title="Another movie"),
    ]
    stream = {
        "source":"plex", "provider_instance":"default", "session_key":"session-1",
        "state":"playing", "media_type":"movie", "title":"Pressure", "year":2026,
        "ids":{"tmdb":"123"}, "progress":76, "duration_ms":6000000, "updated":1_750_000_000,
        "routes":[
            {"destination":"crosswatch", "destination_instance":"P01"},
            {"destination":"simkl", "destination_instance":"default"},
        ],
    }

    _overlay_live_streams(items, [stream])
    rows = _group_records(items)

    assert len(rows) == 3
    combined = next(row for row in rows if row["is_combined"])
    assert combined["provider_count"] == 3
    assert combined["live_progress_percent"] == 76
    assert combined["live_remaining_seconds"] == 1440
    assert {row["provider"]:row["progress_percent"] for row in combined["records"]} == {"plex":75, "crosswatch":53, "trakt":30}
    assert all("live_state" not in item for item in items[2:])


def test_live_routes_keep_different_sessions_and_episodes_separate():
    items = [
        _record(instance_id=instance, provider=provider, remote_id=f"{provider}-{instance}", progress_percent=progress)
        for instance in ("default", "P01")
        for provider, progress in (("plex",75),("crosswatch",53))
    ]
    streams = [
        {"source":"plex", "provider_instance":instance, "session_key":instance, "state":"playing",
         "media_type":"movie", "title":"Pressure", "year":2026, "ids":{"tmdb":"123"},
         "progress":progress, "updated":1_750_000_000,
         "routes":[{"destination":"crosswatch", "destination_instance":instance}]}
        for instance, progress in (("default",76),("P01",40))
    ]
    _overlay_live_streams(items, streams)
    rows = _group_records(items)
    assert len(rows) == 2
    assert {row["live_progress_percent"] for row in rows} == {76,40}
    assert all(len({record["instance_id"] for record in row["records"]}) == 1 for row in rows)

    episode = _record(provider="crosswatch", media_type="episode", canonical_key="tmdb:123#s01e02", season=1, episode=2)
    stream = {**streams[0], "media_type":"episode", "season":1, "episode":1, "ids":{"tmdb_show":"123"}}
    _overlay_live_streams([episode], [stream])
    assert "live_state" not in episode


def test_same_title_with_different_saved_progress_combines():
    rows = _group_records([_record(progress_percent=75), _record(provider="crosswatch", progress_percent=53)])
    assert len(rows) == 1
    assert rows[0]["is_combined"]
    assert {row["provider"]:row["progress_percent"] for row in rows[0]["records"]} == {"plex":75, "crosswatch":53}


def test_two_live_sessions_of_one_title_stay_separate():
    rows = _group_records([
        _record(live_session_key="a", progress_percent=20),
        _record(provider="crosswatch", live_session_key="b", progress_percent=60),
        _record(provider="trakt", progress_percent=40),
    ])
    assert len(rows) == 3

def test_empty_provider_profile_does_not_inherit_default_identity():
    cfg = {
        "plex": {
            "account_token": "default-owner-token",
            "instances": {"PLEX-P01": {}},
        }
    }

    assert _profile_has_explicit_identity(cfg, "plex", "default") is True
    assert _profile_has_explicit_identity(cfg, "plex", "PLEX-P01") is False
    plex_specs = [spec for spec in PlaybackProgressService().provider_instances(cfg) if spec["provider"] == "plex"]
    assert [spec["instance_id"] for spec in plex_specs] == ["default"]


def test_plex_home_profile_with_explicit_user_scope_can_inherit_connection():
    cfg = {
        "plex": {
            "account_token": "default-owner-token",
            "server_url": "https://plex.example",
            "instances": {
                "PLEX-P01": {"username": "Home User", "account_id": 42},
            },
        }
    }

    assert _profile_has_explicit_identity(cfg, "plex", "PLEX-P01") is True
    plex_specs = [spec for spec in PlaybackProgressService().provider_instances(cfg) if spec["provider"] == "plex"]
    assert [spec["instance_id"] for spec in plex_specs] == ["default", "PLEX-P01"]


def test_empty_oauth_profile_is_not_treated_as_default_account():
    cfg = {
        "trakt": {
            "access_token": "default-token",
            "client_id": "client-id",
            "instances": {
                "TRAKT-P01": {},
                "TRAKT-P02": {"access_token": "second-account-token"},
            },
        }
    }

    assert _profile_has_explicit_identity(cfg, "trakt", "TRAKT-P01") is False
    assert _profile_has_explicit_identity(cfg, "trakt", "TRAKT-P02") is True
    trakt_specs = [spec for spec in PlaybackProgressService().provider_instances(cfg) if spec["provider"] == "trakt"]
    assert [spec["instance_id"] for spec in trakt_specs] == ["default", "TRAKT-P02"]


def test_trakt_image_urls_are_absolute():
    path = "media.trakt.tv/images/movies/001/077/714/posters/thumb/9646f8cb88.jpg.webp"

    assert _trakt_image_url(path) == f"https://{path}"
    assert _trakt_image_url(f"//{path}") == f"https://{path}"
    assert _trakt_image_url(f"https://{path}") == f"https://{path}"


def test_playback_progress_save_settings_stores_selection_and_ignores_unknown(monkeypatch):
    cfg = {
        "trakt": {
            "access_token": "default-token",
            "client_id": "client-id",
            "instances": {"TRAKT-P01": {"access_token": "second-token"}},
        }
    }
    saved = {}

    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)
    monkeypatch.setattr(playback_service, "save_config", lambda next_cfg: saved.setdefault("cfg", next_cfg))

    result = PlaybackProgressService().save_settings(
        {
            "profiles": [
                {"provider": "trakt", "instance_id": "default", "included": True},
                {"provider": "trakt", "instance_id": "TRAKT-P01", "included": False},
                {"provider": "notaprovider", "instance_id": "default", "included": False},
            ],
        }
    )

    block = saved["cfg"]["playback_progress"]
    assert result["ok"] is True
    assert block["disabled_profiles"] == ["trakt:TRAKT-P01"]
    assert "provider_timeout_seconds" not in block


def test_playback_progress_settings_reports_disabled_profiles(monkeypatch):
    cfg = {
        "trakt": {
            "access_token": "default-token",
            "client_id": "client-id",
            "instances": {"TRAKT-P01": {"access_token": "second-token"}},
        },
        "playback_progress": {
            "disabled_profiles": ["trakt:TRAKT-P01"],
        },
    }

    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    data = PlaybackProgressService().settings()
    by_key = {row["key"]: row for row in data["profiles"]}

    assert "provider_timeout_seconds" not in data
    assert by_key["trakt:default"]["included"] is True
    assert by_key["trakt:TRAKT-P01"]["included"] is False


class _FakeCrossWatchOps:
    def __init__(self) -> None:
        self.index_roots = []
        self.added = []
        self.removed = []

    def _root(self, cfg):
        return str((cfg.get("crosswatch") or {}).get("root_dir") or "")

    def capabilities(self):
        return {
            "progress": {
                "types": {"movies": True, "episodes": True},
                "upsert": True,
                "remove": True,
            },
            "history": {"upsert": True},
        }

    def is_configured(self, cfg):
        block = cfg.get("crosswatch") or {}
        value = block.get("enabled")
        if isinstance(value, bool):
            return value
        return str(value or "").strip().lower() not in {"0", "false", "no", "off", "disabled"}

    def build_index(self, cfg, *, feature):
        assert feature == "progress"
        self.index_roots.append(self._root(cfg))
        return {
            "tmdb:123": {
                "type": "movie",
                "title": "Pressure",
                "year": 2026,
                "ids": {"tmdb": "123"},
                "progress_ms": 120000,
                "duration_ms": 600000,
                "progress_at": "2026-07-30T20:00:00Z",
            }
        }

    def remove(self, cfg, items, *, feature, dry_run=False):
        self.removed.append({"feature": feature, "root": self._root(cfg), "items": list(items)})
        return {"ok": True, "count": len(items), "feature": feature}

    def add(self, cfg, items, *, feature, dry_run=False):
        self.added.append({"feature": feature, "root": self._root(cfg), "items": list(items)})
        return {"ok": True, "count": len(items), "feature": feature}


def test_playback_progress_uses_crosswatch_profiles(monkeypatch, tmp_path):
    cw_ops = _FakeCrossWatchOps()
    root = tmp_path / "cw_provider"
    cfg = {
        "crosswatch": {
            "root_dir": str(root),
            "instances": {
                "CW-P01": {"label": "Desk"},
                "CW-P02": {"enabled": False, "label": "Old"},
            },
        }
    }

    monkeypatch.setattr(CrossWatchPlaybackAdapter, "ops", cw_ops)
    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    service = PlaybackProgressService()
    providers = [spec for spec in service.provider_instances(cfg) if spec["provider"] == "crosswatch"]
    caps_by_instance = {
        cap.instance_id: cap
        for cap in service.capabilities(cfg)
        if cap.provider == "crosswatch"
    }

    assert providers == [
        {"provider": "crosswatch", "instance_id": "default", "instance_label": "CrossWatch Default"},
        {"provider": "crosswatch", "instance_id": "CW-P01", "instance_label": "CrossWatch Desk"},
        {"provider": "crosswatch", "instance_id": "CW-P02", "instance_label": "CrossWatch Old"},
    ]
    assert caps_by_instance["default"].read is True
    assert caps_by_instance["CW-P01"].read is True
    assert caps_by_instance["CW-P02"].configured is False
    assert caps_by_instance["CW-P02"].read is False

    result = service.items(provider="crosswatch", instance_id="CW-P01", force_refresh=True)
    record = result["items"][0]

    assert result["errors"] == []
    expected_profile_root = str(root / "profiles" / "CW-P01").replace("\\", "/")

    assert [value.replace("\\", "/") for value in cw_ops.index_roots] == [expected_profile_root]
    assert record["provider"] == "crosswatch"
    assert record["provider_label"] == "CrossWatch"
    assert record["instance_id"] == "CW-P01"
    assert record["instance_label"] == "CrossWatch Desk"
    assert record["progress_percent"] == 20.0
    assert record["can_remove_progress"] is True
    assert record["can_mark_watched"] is True
    assert record["can_update_progress"] is True

    service.remove({"provider": "crosswatch", "instance_id": "CW-P01", "record": record})
    service.mark_watched({"provider": "crosswatch", "instance_id": "CW-P01", "record": record})
    service.update_progress({"provider": "crosswatch", "instance_id": "CW-P01", "record": record, "progress_percent": 25})

    assert [call["feature"] for call in cw_ops.removed] == ["progress", "progress", "progress"]
    assert [call["feature"] for call in cw_ops.added] == ["history", "progress"]
    assert all(call["root"].replace("\\", "/") == expected_profile_root for call in cw_ops.removed + cw_ops.added)
    assert cw_ops.added[0]["items"][0]["watched_at"]
    assert cw_ops.added[1]["items"][0]["progress_ms"] == 150000


def test_crosswatch_remaining_time_uses_the_displayed_progress(monkeypatch):
    adapter = CrossWatchPlaybackAdapter()
    monkeypatch.setattr(adapter, "ops", _FakeCrossWatchOps())
    caps = adapter.capabilities({}, instance_id="default", instance_label="Default")
    item = {
        "type": "movie", "title": "Apocalypse Z: New World", "ids": {"tmdb": "1507696"},
        "progress_ms": 5884781, "duration_ms": 5885440, "progress_percent": 49.0,
    }
    row = adapter._record("tmdb:1507696", item, "default", "Default", caps)
    assert row is not None
    assert row.progress_percent == 49
    assert row.remaining_seconds == 3002

    row = adapter._record("tmdb:1507696", {**item, "progress_percent": 0}, "default", "Default", caps)
    assert row is not None
    assert row.progress_percent == 0
    assert row.remaining_seconds == 5885


def test_crosswatch_progress_edit_updates_position_and_percentage(monkeypatch):
    adapter = CrossWatchPlaybackAdapter()
    ops = _FakeCrossWatchOps()
    monkeypatch.setattr(adapter, "ops", ops)
    caps = adapter.capabilities({}, instance_id="default", instance_label="Default")
    item = {
        "type": "movie", "title": "Example", "ids": {"tmdb": "123"},
        "progress_ms": 2940000, "duration_ms": 6000000, "progress_percent": 49,
    }
    original = adapter._record("tmdb:123", item, "default", "Default", caps)
    assert original is not None
    result = adapter.update_progress({}, original.to_dict(), 25, instance_id="default", instance_label="Default")
    assert result.ok
    saved = ops.added[0]["items"][0]
    assert saved["progress_ms"] == 1500000
    assert saved["progress_percent"] == 25
    reread = adapter._record("tmdb:123", saved, "default", "Default", caps)
    assert reread is not None
    assert reread.progress_percent == 25
    assert reread.remaining_seconds == 4500
    assert item["progress_percent"] == 49


class _UnreadPlaybackAdapter(PlaybackProgressAdapter):
    provider = "trakt"
    provider_label = "Trakt"

    def __init__(self, *, configured=True):
        self.configured = configured

    def capabilities(self, config_view, *, instance_id, instance_label):
        return PlaybackCapabilities(
            provider=self.provider,
            provider_label=self.provider_label,
            instance_id=instance_id,
            instance_label=instance_label,
            configured=self.configured,
            read=False,
            reason="Trakt playback support is unavailable in this installation." if self.configured else "Trakt is not connected for this instance.",
        )


def test_playback_progress_items_reports_included_unreadable_provider(monkeypatch):
    cfg = {"trakt": {"access_token": "default-token", "client_id": "client-id"}}

    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    service = PlaybackProgressService()
    service.adapters["trakt"] = _UnreadPlaybackAdapter()
    result = service.items(provider="trakt", force_refresh=True)

    assert result["items"] == []
    assert result["errors"] == [
        {
            "ok": False,
            "provider": "trakt",
            "provider_label": "Trakt",
            "instance_id": "default",
            "instance_label": "Trakt Default",
            "operation": "list_progress",
            "error_code": "provider_unavailable",
            "message": "Trakt playback support is unavailable in this installation.",
            "retryable": False,
            "remote_status": None,
        }
    ]


def test_playback_progress_items_ignores_included_unconfigured_provider(monkeypatch):
    cfg = {"trakt": {"access_token": "default-token", "client_id": "client-id"}}

    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    service = PlaybackProgressService()
    service.adapters["trakt"] = _UnreadPlaybackAdapter(configured=False)
    result = service.items(provider="trakt", force_refresh=True)

    assert result["items"] == []
    assert result["errors"] == []


class _DownJellyfinOps:
    def is_configured(self, cfg):
        return True

    def progress_write_capability(self, cfg):
        return True, "", "10.10.0"

    def health(self, cfg):
        return {
            "ok": False,
            "status": "down",
            "details": {"reason": "server_unreachable"},
            "api": {"user": {"status": None}},
        }

    def build_index(self, cfg, *, feature):
        raise AssertionError("server-down health should stop before build_index")


def test_media_server_playback_reports_configured_server_down():
    adapter = JellyfinPlaybackAdapter()
    adapter.ops = _DownJellyfinOps()

    result = adapter.list_progress(
        {"jellyfin": {"server": "http://jellyfin.local", "access_token": "token", "user_id": "u1"}},
        instance_id="default",
        instance_label="Jellyfin Default",
        force_refresh=True,
    )

    assert result.ok is False
    assert result.provider == "jellyfin"
    assert result.error_code == "provider_unavailable"
    assert result.message == "Jellyfin server is not reachable."
    assert result.retryable is True


class _FakeKodiOps:
    def __init__(self) -> None:
        self.added = []
        self.removed = []

    def is_configured(self, cfg):
        return bool(cfg.get("kodi", {}).get("server"))

    def health(self, cfg):
        return {"ok": True, "status": "ok"}

    def build_index(self, cfg, *, feature):
        assert feature == "progress"
        return {
            "tmdb:1468683": {
                "type": "movie",
                "title": "Heartstopper Forever",
                "year": 2026,
                "ids": {"tmdb": "1468683"},
                "_kodi_id": 134,
                "_kodi_type": "movie",
                "progress_ms": 120000,
                "duration_ms": 6000000,
            }
        }

    def remove(self, cfg, items, *, feature, dry_run=False):
        self.removed.extend(items)
        return {"ok": True, "count": len(items), "feature": feature, "unresolved": []}

    def add(self, cfg, items, *, feature, dry_run=False):
        self.added.extend(items)
        return {"ok": True, "count": len(items), "feature": feature, "unresolved": []}


def test_playback_progress_includes_kodi_provider(monkeypatch):
    kodi_ops = _FakeKodiOps()
    cfg = {"kodi": {"server": "http://kodi.local:8080", "connection_verified": True}}

    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    service = PlaybackProgressService()
    cast(KodiPlaybackAdapter, service.adapters["kodi"]).ops = kodi_ops
    providers = service.provider_instances(cfg)
    result = service.items(provider="kodi", force_refresh=True)
    record = result["items"][0]

    assert {"provider": "kodi", "instance_id": "default", "instance_label": "Kodi Default"} in providers
    assert result["errors"] == []
    assert record["provider"] == "kodi"
    assert record["provider_label"] == "Kodi"
    assert record["remote_id"] == "134"
    assert record["progress_percent"] == 2.0

    service.remove({"provider": "kodi", "instance_id": "default", "record": record})
    service.update_progress({"provider": "kodi", "instance_id": "default", "record": record, "progress_percent": 25})

    assert kodi_ops.removed[0]["_kodi_id"] == 134
    assert kodi_ops.removed[0]["_kodi_type"] == "movie"
    assert kodi_ops.added[0]["_kodi_id"] == 134
    assert kodi_ops.added[0]["progress_ms"] == 1500000


def test_kodi_playback_adapter_reports_connected_capabilities():
    adapter = KodiPlaybackAdapter()
    adapter.ops = _FakeKodiOps()

    caps = adapter.capabilities(
        {"kodi": {"server": "http://kodi.local:8080", "connection_verified": True}},
        instance_id="default",
        instance_label="Kodi Default",
    )

    assert caps.provider == "kodi"
    assert caps.provider_label == "Kodi"
    assert caps.read is True
    assert caps.update_progress is True


class _FakeNuvioOps:
    def __init__(self) -> None:
        self.removed = []
        self.index_profile_ids = []
        self.remove_profile_ids = []
        self.add_profile_ids = []

    def capabilities(self):
        return {
            "progress": {
                "types": {"movies": True, "episodes": True},
                "upsert": True,
                "remove": True,
            },
            "history": {"upsert": True},
        }

    def is_configured(self, cfg):
        return bool(cfg.get("nuvio", {}).get("profile_id"))

    def build_index(self, cfg, *, feature):
        assert feature == "progress"
        self.index_profile_ids.append(cfg.get("nuvio", {}).get("profile_id"))
        return {
            "tmdb:123": {
                "type": "movie",
                "title": "Pressure",
                "year": 2026,
                "ids": {"tmdb": "123"},
                "progress_ms": 120000,
                "duration_ms": 600000,
                "progress_at": 1785501708,
            }
        }

    def remove(self, cfg, items, *, feature, dry_run=False):
        self.removed.extend(items)
        self.remove_profile_ids.append(cfg.get("nuvio", {}).get("profile_id"))
        return {"ok": True, "count": len(items), "feature": feature}

    def add(self, cfg, items, *, feature, dry_run=False):
        self.add_profile_ids.append(cfg.get("nuvio", {}).get("profile_id"))
        return {"ok": True, "count": len(items), "feature": feature}


def test_playback_progress_uses_explicit_nuvio_adapter(monkeypatch):
    nuvio_ops = _FakeNuvioOps()

    monkeypatch.setattr(nuvio_playback_adapter, "NUVIO_OPS", nuvio_ops)
    monkeypatch.setattr(playback_service, "load_config", lambda: {"nuvio": {"access_token": "token", "profile_id": 2}})

    service = PlaybackProgressService()
    providers = service.provider_instances({"nuvio": {"access_token": "token", "profile_id": 2}})

    assert any(spec["provider"] == "nuvio" for spec in providers)

    result = service.items(provider="nuvio", force_refresh=True)

    assert result["errors"] == []
    assert len(result["items"]) == 1
    assert result["items"][0]["provider"] == "nuvio"
    assert result["items"][0]["progress_percent"] == 20.0
    assert nuvio_ops.index_profile_ids == [2]


def test_playback_progress_uses_selected_nuvio_profile(monkeypatch):
    nuvio_ops = _FakeNuvioOps()
    cfg = {
        "nuvio": {
            "base_url": "https://api.nuvio.tv",
            "access_token": "default-token",
            "refresh_token": "default-refresh",
            "profile_id": 1,
            "profile_name": "Main",
            "instances": {
                "kid": {
                    "profile_id": 2,
                    "profile_name": "Kids",
                }
            },
        }
    }

    monkeypatch.setattr(nuvio_playback_adapter, "NUVIO_OPS", nuvio_ops)
    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    service = PlaybackProgressService()
    providers = [spec for spec in service.provider_instances(cfg) if spec["provider"] == "nuvio"]
    result = service.items(provider="nuvio", instance_id="kid", force_refresh=True)
    record = result["items"][0]

    assert providers == [
        {"provider": "nuvio", "instance_id": "default", "instance_label": "Nuvio Main"},
        {"provider": "nuvio", "instance_id": "kid", "instance_label": "Nuvio Kids"},
    ]
    assert result["errors"] == []
    assert record["instance_id"] == "kid"
    assert record["instance_label"] == "Nuvio Kids"
    assert nuvio_ops.index_profile_ids == [2]

    service.remove({"provider": "nuvio", "instance_id": "kid", "record": record})
    service.mark_watched({"provider": "nuvio", "instance_id": "kid", "record": record})
    service.update_progress({"provider": "nuvio", "instance_id": "kid", "record": record, "progress_percent": 25})

    assert nuvio_ops.remove_profile_ids == [2, 2]
    assert nuvio_ops.add_profile_ids == [2, 2]


def test_nuvio_playback_progress_enriches_missing_episode_metadata_from_content_id(monkeypatch):
    class FakeMetadata:
        def fetch(self, *, entity, ids, locale=None, need=None):
            assert entity == "tv"
            assert ids == {"tmdb": "69478"}
            return {
                "title": "The Boys",
                "year": 2019,
                "images": {
                    "poster": [{"url": "https://image.tmdb.org/t/p/w342/poster.jpg"}],
                    "backdrop": [{"url": "https://image.tmdb.org/t/p/w780/backdrop.jpg"}],
                },
            }

    caps = nuvio_playback_adapter.NuvioPlaybackAdapter().capabilities(
        {"nuvio": {"profile_id": 1}},
        instance_id="default",
        instance_label="Default",
    )
    item = {
        "type": "episode",
        "ids": {"tmdb": "5978363"},
        "show_ids": {"tmdb": "69478"},
        "series_title": "tmdb:69478",
        "season": 6,
        "episode": 2,
        "progress_ms": 703000,
        "duration_ms": 3307930,
        "progress_at": 1784848068000,
    }

    record = nuvio_playback_adapter.NuvioPlaybackAdapter()._record(
        "tmdb:69478#s06e02",
        item,
        "default",
        "Default",
        caps,
        FakeMetadata(),
    )

    assert record is not None
    assert record.title == "The Boys"
    assert record.series_title == "The Boys"
    assert record.year == 2019
    assert record.poster_url == "https://image.tmdb.org/t/p/w342/poster.jpg"
    assert record.backdrop_url == "https://image.tmdb.org/t/p/w780/backdrop.jpg"


class _FakeStremioOps:
    def __init__(self) -> None:
        self.added = []
        self.removed = []

    def capabilities(self):
        return {
            "progress": {
                "types": {"movies": True, "episodes": True},
                "upsert": True,
                "remove": True,
            },
            "history": {"upsert": True},
        }

    def is_configured(self, cfg):
        return bool(cfg.get("stremio", {}).get("auth_key"))

    def build_index(self, cfg, *, feature):
        assert feature == "progress"
        return {
            "imdb:tt0903747#s01e02": {
                "type": "episode",
                "ids": {"imdb": "tt0903747"},
                "show_ids": {"imdb": "tt0903747"},
                "series_title": "Breaking Bad",
                "season": 1,
                "episode": 2,
                "_stremio_id": "tt0903747",
                "_stremio_video_id": "tt0903747:1:2",
                "progress_ms": 120000,
                "duration_ms": 600000,
                "progress_at": "2026-07-30T20:00:00Z",
                "poster": "https://image.example/breaking-bad.jpg",
            }
        }

    def remove(self, cfg, items, *, feature, dry_run=False):
        self.removed.extend(items)
        return {"ok": True, "count": len(items), "feature": feature}

    def add(self, cfg, items, *, feature, dry_run=False):
        self.added.append((feature, list(items)))
        return {"ok": True, "count": len(items), "feature": feature}


def test_playback_progress_uses_stremio_adapter(monkeypatch):
    stremio_ops = _FakeStremioOps()
    cfg = {"stremio": {"auth_key": "secret"}}

    monkeypatch.setattr(stremio_playback_adapter, "STREMIO_OPS", stremio_ops)
    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    service = PlaybackProgressService()
    providers = service.provider_instances(cfg)
    result = service.items(provider="stremio", force_refresh=True)
    record = result["items"][0]

    assert {"provider": "stremio", "instance_id": "default", "instance_label": "Stremio Default"} in providers
    assert result["errors"] == []
    assert record["provider"] == "stremio"
    assert record["provider_label"] == "Stremio"
    assert record["remote_id"] == "tt0903747:1:2"
    assert record["progress_percent"] == 20.0
    assert record["poster_url"] == "https://image.example/breaking-bad.jpg"
    assert record["provider_metadata"]["stremio_profile_id"] == "default"
    assert ("stremio", "default", "default") in service._cache

    service.remove({"provider": "stremio", "instance_id": "default", "record": record})
    service.mark_watched({"provider": "stremio", "instance_id": "default", "record": record})
    service.update_progress({"provider": "stremio", "instance_id": "default", "record": record, "progress_percent": 25})

    assert stremio_ops.removed[0]["_stremio_video_id"] == "tt0903747:1:2"
    assert stremio_ops.added[0][0] == "history"
    assert stremio_ops.added[1][0] == "progress"
    assert stremio_ops.added[1][1][0]["progress_ms"] == 150000


def test_stremio_playback_progress_update_allows_percent_only(monkeypatch):
    stremio_ops = _FakeStremioOps()
    monkeypatch.setattr(stremio_playback_adapter, "STREMIO_OPS", stremio_ops)
    record = {
        "media_type": "episode",
        "title": "Love & Death",
        "series_title": "Love & Death",
        "season": 1,
        "episode": 7,
        "ids": {"tmdb": "124800"},
        "canonical_key": "tmdb:124800#s01e07",
        "provider_metadata": {"show_ids": {"tmdb": "124800"}},
    }

    result = stremio_playback_adapter.StremioPlaybackAdapter().update_progress({"stremio": {"auth_key": "secret"}}, record, 10.63, instance_id="default", instance_label="Stremio Default")

    assert result.ok is True
    assert stremio_ops.added[0][0] == "progress"
    assert stremio_ops.added[0][1][0]["progress_percent"] == 10.63
    assert "progress_ms" not in stremio_ops.added[0][1][0]


class _FakeFloppyOps:
    def __init__(self):
        self.removed = []
        self.added = []

    def capabilities(self):
        return {
            "progress": {"read": True, "upsert": True, "remove": True, "types": {"movies": True, "episodes": True}},
            "history": {"upsert": True},
        }

    def is_configured(self, cfg):
        return bool(cfg.get("floppy", {}).get("server_url") and cfg.get("floppy", {}).get("api_token"))

    def build_index(self, cfg, *, feature):
        assert feature == "progress"
        return {
            "tmdb:22#s01e02": {
                "type": "episode",
                "show_ids": {"tmdb": "22"},
                "series_title": "Show",
                "title": "Episode",
                "season": 1,
                "episode": 2,
                "progress_ms": 120000,
                "duration_ms": 600000,
                "progress_at": "2026-08-01T12:00:00Z",
            }
        }

    def remove(self, cfg, items, *, feature, dry_run=False):
        self.removed.extend(items)
        return {"ok": True, "count": len(items), "feature": feature}

    def add(self, cfg, items, *, feature, dry_run=False):
        self.added.append((feature, list(items)))
        return {"ok": True, "count": len(items), "feature": feature}


def test_playback_progress_uses_floppy_adapter(monkeypatch):
    floppy_ops = _FakeFloppyOps()
    cfg = {"floppy": {"server_url": "http://floppy.local", "api_token": "secret"}}

    monkeypatch.setattr(floppy_playback_adapter, "FLOPPY_OPS", floppy_ops)
    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    service = PlaybackProgressService()
    providers = service.provider_instances(cfg)
    result = service.items(provider="floppy", force_refresh=True)
    record = result["items"][0]

    assert {"provider": "floppy", "instance_id": "default", "instance_label": "Floppy Default"} in providers
    assert result["errors"] == []
    assert record["provider"] == "floppy"
    assert record["progress_percent"] == 20.0

    service.remove({"provider": "floppy", "instance_id": "default", "record": record})
    service.mark_watched({"provider": "floppy", "instance_id": "default", "record": record})
    service.update_progress({"provider": "floppy", "instance_id": "default", "record": record, "progress_percent": 25})

    assert floppy_ops.removed[0]["show_ids"] == {"tmdb": "22"}
    assert floppy_ops.added[0][0] == "history"
    assert floppy_ops.added[1][0] == "progress"
    assert floppy_ops.added[1][1][0]["progress_ms"] == 150000


def test_playback_progress_lists_floppy_position_without_duration(monkeypatch):
    class PositionOnlyFloppyOps(_FakeFloppyOps):
        def build_index(self, cfg, *, feature):
            assert feature == "progress"
            return {
                "tmdb:223300#s01e03": {
                    "type": "episode",
                    "show_ids": {"tmdb": "223300"},
                    "series_title": "The Abandons",
                    "title": "Triage",
                    "season": 1,
                    "episode": 3,
                    "progress_ms": 749000,
                    "progress_at": "2026-08-01T18:48:14Z",
                }
            }

    cfg = {"floppy": {"server_url": "http://floppy.local", "api_token": "secret"}}

    monkeypatch.setattr(floppy_playback_adapter, "FLOPPY_OPS", PositionOnlyFloppyOps())
    monkeypatch.setattr(playback_service, "load_config", lambda: cfg)

    result = PlaybackProgressService().items(provider="floppy", force_refresh=True)
    record = result["items"][0]

    assert result["errors"] == []
    assert record["provider"] == "floppy"
    assert record["title"] == "The Abandons"
    assert record["progress_percent"] is None
    assert record["duration_seconds"] is None
    assert record["can_update_progress"] is False


def test_nuvio_playback_progress_enriches_episode_metadata_from_tvdb_id(monkeypatch):
    class FakeMetadata:
        def fetch(self, *, entity, ids, locale=None, need=None):
            assert entity == "tv"
            assert ids == {"tvdb": "355567"}
            return {"title": "The Boys", "year": 2019}

    caps = nuvio_playback_adapter.NuvioPlaybackAdapter().capabilities(
        {"nuvio": {"profile_id": 1}},
        instance_id="default",
        instance_label="Default",
    )
    item = {
        "type": "episode",
        "ids": {},
        "show_ids": {"tvdb": "355567"},
        "series_title": "Untitled",
        "season": 6,
        "episode": 2,
        "progress_ms": 703000,
        "duration_ms": 3307930,
        "progress_at": 1784848068000,
    }

    record = nuvio_playback_adapter.NuvioPlaybackAdapter()._record(
        "tvdb:355567#s06e02",
        item,
        "default",
        "Default",
        caps,
        FakeMetadata(),
    )

    assert record is not None
    assert record.title == "The Boys"
    assert record.series_title == "The Boys"


class _CountingTmdb:
    def __init__(self, *, resolves=True):
        self.resolves = resolves
        self.calls = []

    def fetch(self, *, entity, ids, need=None):
        self.calls.append(dict(ids))
        if not self.resolves:
            return {}
        return {"vote_average": 8.0, "ids": {"tmdb": "999"}}


def _progress_rows(count, *, with_ids):
    rows = {}
    for i in range(count):
        ids = {"plex": str(9000 + i)}
        if with_ids:
            ids["imdb"] = f"tt{i:07d}"
        rows[f"movie:{i}"] = {
            "type": "movie",
            "title": f"Movie {i}",
            "year": 2026,
            "ids": ids,
            "progress_ms": 60000,
            "duration_ms": 600000,
        }
    return rows


def _plex_adapter(rows):
    class _Ops:
        def is_configured(self, cfg):
            return True

        def health(self, cfg):
            return {"ok": True, "status": "ok"}

        def build_index(self, cfg, feature=None):
            return rows

    adapter = media_servers_adapter.PlexPlaybackAdapter()
    adapter.ops = _Ops()
    return adapter


def test_playback_progress_does_not_search_twice_for_unresolvable_rows(monkeypatch):
    tmdb = _CountingTmdb(resolves=False)
    monkeypatch.setattr(media_servers_adapter, "tmdb_metadata_provider", lambda cfg: tmdb)

    result = _plex_adapter(_progress_rows(5, with_ids=False)).list_progress(
        {"tmdb": {"api_key": "key"}}, instance_id="default", instance_label="Default"
    )

    assert result.ok is True
    assert len(result.items) == 5
    assert all(record.rating is None for record in result.items)
    assert len(tmdb.calls) == 5


def test_playback_progress_keeps_ratings_for_rows_resolved_by_search(monkeypatch):
    tmdb = _CountingTmdb()
    monkeypatch.setattr(media_servers_adapter, "tmdb_metadata_provider", lambda cfg: tmdb)

    result = _plex_adapter(_progress_rows(5, with_ids=False)).list_progress(
        {"tmdb": {"api_key": "key"}}, instance_id="default", instance_label="Default"
    )

    assert result.ok is True
    assert all(record.rating == 8.0 for record in result.items)


def test_playback_progress_skips_resolve_when_external_ids_exist(monkeypatch):
    tmdb = _CountingTmdb()
    monkeypatch.setattr(media_servers_adapter, "tmdb_metadata_provider", lambda cfg: tmdb)

    result = _plex_adapter(_progress_rows(5, with_ids=True)).list_progress(
        {"tmdb": {"api_key": "key"}}, instance_id="default", instance_label="Default"
    )

    assert result.ok is True
    assert all(record.rating == 8.0 for record in result.items)
    assert len(tmdb.calls) == 5
    assert all(call.get("imdb") for call in tmdb.calls)


def test_enrich_parallel_preserves_order_and_runs_concurrently():
    barrier = threading.Barrier(4, timeout=10)

    def worker(value):
        barrier.wait()
        return value * 2

    assert enrich_parallel(list(range(4)), worker) == [0, 2, 4, 6]


def test_enrich_parallel_handles_small_inputs():
    assert enrich_parallel([], lambda value: value) == []
    assert enrich_parallel([7], lambda value: value * 3) == [21]


def test_tmdb_metadata_provider_is_reused_across_refreshes():
    cfg = {"tmdb": {"api_key": "shared-key"}, "metadata": {"ttl_hours": 720}}

    first = base_adapter.tmdb_metadata_provider(cfg)
    assert first is not None
    first._cache["probe"] = (time.time(), {"cached": True})
    second = base_adapter.tmdb_metadata_provider(cfg)
    assert second is not None

    assert first is second
    assert "probe" in second._cache
    assert base_adapter.tmdb_metadata_provider({}) is None


def test_tmdb_cache_is_bounded(monkeypatch):
    provider = TmdbProvider(lambda: {"metadata": {"ttl_hours": 1}}, lambda cfg: None)
    monkeypatch.setattr(TmdbProvider, "CACHE_MAX_ENTRIES", 10)
    now = time.time()
    provider._cache["expired"] = (now - 7200, "old")
    for i in range(12):
        provider._cache[f"fresh{i}"] = (now + i, i)

    provider._prune_cache()

    assert "expired" not in provider._cache
    assert len(provider._cache) <= 10
    assert "fresh11" in provider._cache


def test_profile_label_drops_the_separator_left_by_the_prefix() -> None:
    js = Path("assets/js/profile-page.js").read_text("utf-8")
    block = js.split("const profileLabel = (p) =>", 1)[1].split("const settingsLabel", 1)[0]

    assert r'replace(/^[\s_-]+/, "")' in block


def test_user_profile_filter_narrows_the_provider_instances() -> None:
    from cw_platform.provider_instances import instances_for_user_profile
    from services.playback_progress import get_service

    cfg = {
        "plex": {"instances": {"PLEX-P01": {"account_token": "t"}}},
        "scrob": {"instances": {"SCROB-P01": {"server_url": "u", "api_key": "k", "username": "u", "password": "p"}}},
        "user_profiles": {"up1": {"label": "Pazzie", "instances": {"PLEX": ["PLEX-P01"]}}},
    }
    service = get_service()

    unscoped = {(s["provider"], s["instance_id"]) for s in service.provider_instances(cfg)}
    scoped = {
        (s["provider"], s["instance_id"])
        for s in service.provider_instances(cfg, user_filter=instances_for_user_profile(cfg, "up1"))
    }

    assert ("plex", "PLEX-P01") in unscoped
    assert ("scrob", "SCROB-P01") in unscoped
    assert scoped == {("plex", "PLEX-P01")}


def test_show_tmdb_filter_matches_episodes_by_their_show_ids():
    from_metadata = _record(media_type="episode", season=2, episode=4, ids={"tmdb": "5978363"}, provider_metadata={"show_ids": {"tmdb": "69478"}})
    from_ids = _record(media_type="episode", season=1, episode=1, ids={"tmdb": "1", "tmdb_show": "69478"})
    other_show = _record(media_type="episode", ids={"tmdb": "69478"}, provider_metadata={"show_ids": {"tmdb": "1399"}})
    movie = _record(ids={"tmdb": "69478"})

    assert _matches_show_tmdb(from_metadata, "69478")
    assert _matches_show_tmdb(from_ids, "69478")
    assert not _matches_show_tmdb(other_show, "69478")
    assert not _matches_show_tmdb(movie, "69478")
    assert not _matches_show_tmdb(from_metadata, "")


@pytest.mark.parametrize("reason,ok,error_code", [
    ("watched_keeps_resume", False, "progress_remove_kept_watched"),
    ("no_resume_point", True, ""),
])
def test_plex_remove_progress_reports_kept_resume_points(reason, ok, error_code):
    class _Ops:
        def remove(self, cfg, items, feature=None):
            return {"ok": True, "count": 0, "unresolved": [], "results": [{"status": "skipped", "reason": reason}]}

    adapter = media_servers_adapter.PlexPlaybackAdapter()
    adapter.ops = _Ops()
    record = {"type": "movie", "title": "Movie", "ids": {"tmdb": "1"}, "remote_id": "11", "canonical_key": "tmdb:1"}

    result = adapter.remove_progress({}, record, instance_id="default", instance_label="Default")

    assert result.ok is ok
    assert result.error_code == error_code
    assert result.status == "skipped"
    assert result.reason == reason


class _ActionAdapter(PlaybackProgressAdapter):
    provider = "trakt"
    provider_label = "Trakt"

    def __init__(self):
        from services.playback_progress.models import PlaybackRecord

        self.ops = _PolicyOps({})
        self.reads = 0
        self.records = [PlaybackRecord(**_record(provider="trakt", remote_id=rid, canonical_key=f"tmdb:{rid}", ids={"tmdb": rid})) for rid in ("1", "2")]
        self.cleanup_ok = True

    def capabilities(self, config_view, *, instance_id="default", instance_label=""):
        return PlaybackCapabilities(provider="trakt", provider_label="Trakt", instance_id=instance_id, instance_label=instance_label,
                                    configured=True, read=True, remove_progress=True, mark_watched=True)

    def list_progress(self, config_view, *, instance_id="default", instance_label="", force_refresh=False):
        from services.playback_progress.models import PlaybackListResult

        self.reads += 1
        return PlaybackListResult(True, "trakt", instance_id, items=list(self.records))

    def remove_progress(self, config_view, record, *, instance_id="default", instance_label=""):
        from services.playback_progress.models import PlaybackActionResult

        self.records = [row for row in self.records if row.remote_id != record.get("remote_id")]
        return PlaybackActionResult(self.cleanup_ok, "trakt", instance_id, "remove_progress")

    def mark_watched(self, config_view, record, *, instance_id="default", instance_label="", watched_at=None):
        from services.playback_progress.models import PlaybackActionResult

        return PlaybackActionResult(True, "trakt", instance_id, "mark_watched")


def _action_service(monkeypatch):
    service = PlaybackProgressService()
    adapter = _ActionAdapter()
    service.adapters["trakt"] = adapter
    monkeypatch.setattr(playback_service, "load_config", lambda: {})
    monkeypatch.setattr(playback_service, "CACHE_TTL_SECONDS", 300.0)
    remembered = []
    import api.editorAPI as editor_api
    monkeypatch.setattr(editor_api, "remember_sent_items", lambda *args, **kwargs: remembered.append(args))
    spec = {"provider": "trakt", "instance_id": "default", "instance_label": "Trakt"}
    listed = lambda: [row.remote_id for row in service._list_one({}, spec, False).items]
    return service, adapter, listed, remembered


def test_removing_progress_drops_the_cached_record_without_reading_the_list_again(monkeypatch):
    service, adapter, listed, _ = _action_service(monkeypatch)
    assert listed() == ["1", "2"] and adapter.reads == 1
    assert service.remove({"provider": "trakt", "instance_id": "default", "record": _record(provider="trakt", remote_id="1", canonical_key="tmdb:1")})["ok"]
    assert listed() == ["2"]
    assert adapter.reads == 1
    monkeypatch.setattr(playback_service, "CACHE_TTL_SECONDS", 0.0)
    assert listed() == ["2"] and adapter.reads == 2


def test_mark_watched_saves_the_watch_and_drops_the_cached_record(monkeypatch):
    service, adapter, listed, remembered = _action_service(monkeypatch)
    listed()
    record = _record(provider="trakt", remote_id="1", canonical_key="tmdb:1", ids={"tmdb": "1"})
    assert service.mark_watched({"provider": "trakt", "instance_id": "default", "record": record, "watched_at": "2026-12-15T10:00:00Z"})["ok"]
    assert listed() == ["2"] and adapter.reads == 1
    [(provider, instance, feature, items, res)] = remembered
    assert (provider, instance, feature) == ("TRAKT", "default", "history")
    assert items == [{"type": "movie", "title": "Pressure", "year": 2026, "ids": {"tmdb": "1"}, "watched_at": "2026-12-15T10:00:00Z"}]
    assert res["ok"] and res["confirmed"] == 1


def test_a_failed_progress_cleanup_after_mark_watched_reads_the_list_again(monkeypatch):
    service, adapter, listed, remembered = _action_service(monkeypatch)
    listed()
    adapter.cleanup_ok = False
    service.mark_watched({"provider": "trakt", "instance_id": "default", "record": _record(provider="trakt", remote_id="1", canonical_key="tmdb:1")})
    assert len(remembered) == 1
    listed()
    assert adapter.reads == 2


def test_title_only_match_does_not_merge_records_with_different_ids():
    one = _record(canonical_key="tmdb:1", ids={"tmdb": "1"}, title="Pilot", year=2026, progress_percent=12)
    two = _record(provider="jellyfin", remote_id="jf-1", canonical_key="tmdb:2", ids={"tmdb": "2"}, title="Pilot", year=2026, progress_percent=70)
    bare = _record(provider="kodi", remote_id="kodi-1", canonical_key="", ids={}, title="Pilot", year=2026, progress_percent=40)
    rows = _group_records([one, two, bare])
    assert len(rows) == 2
    assert sorted(row.get("provider_count", 1) for row in rows) == [1, 2]


def test_title_match_joins_records_whose_ids_do_not_conflict():
    plex = _record(canonical_key="tmdb:603", ids={"tmdb": "603"}, title="The Matrix", year=1999, progress_percent=12)
    kodi = _record(provider="kodi", remote_id="kodi-1", canonical_key="imdb:tt0133093", ids={"imdb": "tt0133093"}, title="The Matrix", year=1999, progress_percent=70)
    rows = _group_records([plex, kodi])
    assert len(rows) == 1
    assert rows[0]["provider_count"] == 2


def test_episode_title_match_joins_when_one_source_only_has_episode_ids():
    trakt = _record(provider="trakt", remote_id="t-1", media_type="episode", canonical_key="tvdb:81189#s01e02", ids={"tvdb_show": "81189"}, title="Breaking Bad", series_title="Breaking Bad", season=1, episode=2, progress_percent=30)
    jellyfin = _record(provider="jellyfin", remote_id="jf-1", media_type="episode", canonical_key="tvdb:349232", ids={"tvdb": "349232"}, title="Breaking Bad", series_title="Breaking Bad", season=1, episode=2, progress_percent=55)
    rows = _group_records([trakt, jellyfin])
    assert len(rows) == 1
    assert rows[0]["provider_count"] == 2


def test_episode_title_match_keeps_shows_with_different_show_ids_apart():
    uk = _record(provider="trakt", remote_id="t-1", media_type="episode", canonical_key="tmdb:2996#s01e01", ids={"tmdb_show": "2996"}, title="The Office", series_title="The Office", season=1, episode=1, progress_percent=15)
    us = _record(provider="jellyfin", remote_id="jf-1", media_type="episode", canonical_key="tmdb:2316#s01e01", ids={"tmdb_show": "2316"}, title="The Office", series_title="The Office", season=1, episode=1, progress_percent=75)
    rows = _group_records([uk, us])
    assert len(rows) == 2
    assert all(row.get("provider_count", 1) == 1 for row in rows)
