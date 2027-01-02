# tests/test_playback_completed_progress.py
# CrossWatch - Completed watches supersede stale playback progress
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime, timezone
import time

import pytest

from cw_platform.event_archive import query, recorder, scrobble_recorder
from cw_platform.event_archive.db import connect
from services.playback_progress import service as playback
from services.playback_progress.models import PlaybackListResult, PlaybackRecord


@pytest.fixture
def archive(monkeypatch, tmp_path):
    conn = connect(tmp_path / "events.db")
    monkeypatch.setattr(query, "get_conn", lambda: conn)
    monkeypatch.setattr(recorder, "get_conn", lambda: conn)
    monkeypatch.setattr(scrobble_recorder, "get_conn", lambda: conn)
    monkeypatch.setattr(scrobble_recorder, "_SEEN", scrobble_recorder.OrderedDict())
    yield conn
    conn.close()


def complete(**overrides):
    values = dict(
        event_type="scrobble_completed", source_provider="plex", destination_provider="crosswatch",
        ids={"imdb": "tt123", "tmdb": "123"}, media_type="movie", progress=100, created_at=2000,
    )
    scrobble_recorder.record(**(values | overrides))


def record(timestamp=1000, **overrides):
    values = dict(
        provider="crosswatch", provider_label="CrossWatch", instance_id="default", instance_label="Default",
        remote_id="123", canonical_key="tmdb:123", media_type="movie", ids={"tmdb": "123", "imdb": "tt123"},
        progress_percent=49, updated_at=datetime.fromtimestamp(timestamp, timezone.utc).isoformat(),
    )
    return PlaybackRecord(**(values | overrides))


def test_confirmed_completion_removes_each_stale_destination_but_preserves_rewatch(archive):
    for provider in ("crosswatch", "trakt", "simkl"):
        complete(destination_provider=provider)
    archive.execute("UPDATE events SET acknowledged_at=2100")
    rows = [record(provider=provider).to_dict() for provider in ("crosswatch", "trakt", "simkl")]
    newer = record(timestamp=2100).to_dict()
    completed_second = record(timestamp=2000.5).to_dict()
    assert playback._without_completed_progress([*rows, completed_second, newer]) == [newer]


def test_completion_is_scoped_to_account_and_media_type(archive):
    complete()
    other_account = record(instance_id="CW-P02").to_dict()
    other_provider = record(provider="trakt").to_dict()
    episode = record(media_type="episode", season=1, episode=1).to_dict()
    unknown_time = record(updated_at=None).to_dict()
    expected = [other_account, other_provider, episode, unknown_time]
    assert playback._without_completed_progress([record().to_dict(), *expected]) == expected


def test_episode_completion_preserves_next_episode(archive):
    complete(media_type="episode", season=3, episode=7)
    watched = record(media_type="episode", season=3, episode=7).to_dict()
    upcoming = record(media_type="episode", season=3, episode=8).to_dict()
    assert playback._without_completed_progress([watched, upcoming]) == [upcoming]


def test_episode_completion_under_its_own_id_matches_the_show_id(archive):
    complete(ids={"imdb": "tt11582948", "tmdb_show": "83631"}, media_type="episode", season=2, episode=3)
    shared = {"canonical_key": "tmdb:83631#s02e03", "media_type": "episode", "season": 2, "ids": {},
              "provider_metadata": {"show_ids": {"tmdb": "83631"}}}
    watched = record(**shared, episode=3).to_dict()
    upcoming = record(**shared, episode=4).to_dict()
    rewatch = record(timestamp=2100, **shared, episode=3).to_dict()
    assert playback._without_completed_progress([watched, upcoming, rewatch]) == [upcoming, rewatch]


def test_an_episode_id_equal_to_another_show_id_keeps_its_progress(archive):
    complete(ids={"imdb": "tt9", "tmdb_show": "63056"}, media_type="episode", season=1, episode=1)
    row = record(canonical_key="tmdb:1399#s01e01", media_type="episode", season=1, episode=1, ids={"tmdb": "63056"},
                 provider_metadata={"show_ids": {"tmdb": "1399"}}).to_dict()
    assert playback._without_completed_progress([row]) == [row]


def test_an_episode_without_show_ids_is_not_matched_to_a_finished_show(archive):
    complete(ids={"imdb": "tt9", "tmdb_show": "63056"}, media_type="episode", season=1, episode=1)
    row = record(canonical_key="tmdb:63056#s01e01", media_type="episode", season=1, episode=1, ids={"tmdb": "63056"}).to_dict()
    assert playback._without_completed_progress([row]) == [row]


def test_finished_movie_matches_on_another_shared_id(archive):
    complete()
    row = record(ids={"tmdb": "123"}).to_dict()
    assert playback._without_completed_progress([row]) == []


def test_failed_scrobble_and_unavailable_archive_keep_progress(archive, monkeypatch):
    complete(event_type="scrobble_failed")
    rows = [record().to_dict()]
    assert playback._without_completed_progress(rows) == rows
    monkeypatch.setattr(query, "get_conn", lambda: None)
    assert playback._without_completed_progress(rows) == rows


def test_completed_query_batches_keys_and_uses_latest_watch(archive):
    complete(created_at=1500, session_key="first")
    complete(created_at=2000, session_key="second")
    keys = [f"{query.SAVED_ID}tmdb:{index}" for index in range(600)] + [f"tmdb:{index}" for index in range(600)] + ["imdb:tt123"]
    rows = query.latest_completed_watches(keys)
    assert {row["item_key"]: row["completed_at"] for row in rows} == {"imdb:tt123": 2000, "saved:tmdb:123": 2000}
    assert len(rows) == 2


def test_cached_service_response_reconciles_completion_without_provider_reload(archive, monkeypatch):
    monkeypatch.setattr(playback, "load_config", lambda: {"crosswatch": {"enabled": True}})
    monkeypatch.setattr(playback, "_overlay_live_streams", lambda *args, **kwargs: None)
    service = playback.PlaybackProgressService()
    adapter = service.adapters["crosswatch"]
    monkeypatch.setattr(adapter.ops, "is_configured", lambda cfg: True)
    cached = PlaybackListResult(True, "crosswatch", "default", items=[record()])
    key = service._cache_key("crosswatch", "default", adapter)
    service._cache[key] = {"ts": time.time(), "result": cached}
    first = service.items(provider="crosswatch")
    assert first["total"] == 1
    complete()
    result = service.items(provider="crosswatch")
    assert result["total"] == 0
    assert result["items"] == []
    assert result["months"] == []
    assert len(cached.items) == 1


def test_a_finish_of_another_show_with_the_same_title_keeps_the_resume(archive, monkeypatch):
    monkeypatch.setattr(playback, "load_config", lambda: {"crosswatch": {"enabled": True}})
    monkeypatch.setattr(playback, "_overlay_live_streams", lambda *args, **kwargs: None)
    service = playback.PlaybackProgressService()
    adapter = service.adapters["crosswatch"]
    monkeypatch.setattr(adapter.ops, "is_configured", lambda cfg: True)
    ghosts = {"media_type": "episode", "series_title": "Ghosts", "season": 1, "episode": 1, "ids": {}}
    british = record(**ghosts, remote_id="uk", canonical_key="tmdb:86831#s01e01", provider_metadata={"show_ids": {"tmdb": "86831"}})
    american = record(**ghosts, remote_id="us", canonical_key="imdb:tt11379026#s01e01", provider_metadata={"show_ids": {"imdb": "tt11379026"}})
    service._cache[service._cache_key("crosswatch", "default", adapter)] = {
        "ts": time.time(), "result": PlaybackListResult(True, "crosswatch", "default", items=[british, american])}
    complete(ids={"imdb": "tt99", "imdb_show": "tt11379026"}, media_type="episode", season=1, episode=1)
    assert [item["remote_id"] for item in service.items(provider="crosswatch")["items"]] == ["uk"]
