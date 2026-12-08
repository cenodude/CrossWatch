from __future__ import annotations

import json

import pytest

from api import metaAPI
from cw_platform.config_base import DEFAULT_CFG
from cw_platform.metadata_cache import (
    merge_metadata_cache_payload,
    metadata_cache_path,
    read_metadata_cache,
    write_metadata_cache,
)


def test_metadata_cache_has_no_expiry_setting() -> None:
    assert "ttl_hours" not in DEFAULT_CFG["metadata"]


def test_metadata_locale_default_stays_english() -> None:
    assert DEFAULT_CFG["metadata"]["locale"] == "en-US"


@pytest.mark.parametrize("locale", [None, "", " \t\n"])
def test_blank_cache_locale_uses_english(tmp_path, locale) -> None:
    assert metadata_cache_path(tmp_path, "movie", 123, locale).name == "123.en-US.json"


@pytest.mark.parametrize("locale", ["en_US", "en US", "../en", "en\\US", "en-US\u200b", "abcdefgh-" * 8 + "en", 123])
def test_invalid_cache_locale_is_still_rejected(tmp_path, locale) -> None:
    with pytest.raises(ValueError, match="valid language tag"):
        metadata_cache_path(tmp_path, "movie", 123, locale)


def test_shared_metadata_cache_round_trip_and_expiry(tmp_path, monkeypatch) -> None:
    path = metadata_cache_path(tmp_path, "movie", "123", "nl-NL")
    assert path == tmp_path / "movie" / "123.nl-NL.json"
    assert write_metadata_cache(tmp_path, "movie", "123", "nl-NL", {"title": "Example", "year": 2026}) is True
    assert read_metadata_cache(tmp_path, "movie", "123", "nl-NL", ttl_seconds=720 * 3600)["title"] == "Example"

    payload = json.loads(path.read_text("utf-8"))
    payload["fetched_at"] = 1
    path.write_text(json.dumps(payload), encoding="utf-8")
    assert read_metadata_cache(tmp_path, "movie", "123", "nl-NL", ttl_seconds=720 * 3600) is None
    assert read_metadata_cache(tmp_path, "movie", "123", "nl-NL", ttl_seconds=None)["title"] == "Example"

    monkeypatch.setattr(metaAPI, "_meta_cache_dir", lambda: tmp_path)
    assert metaAPI._meta_cache_path("movie", "123", "nl-NL") == path
    assert metaAPI._read_meta_cache("movie", "123", "nl-NL")["title"] == "Example"


def test_clearing_memory_reaches_the_playback_provider_pool(monkeypatch) -> None:
    from services.playback_progress.adapters import base

    provider = base.tmdb_metadata_provider({"tmdb": {"api_key": "cache-clear-test"}})
    monkeypatch.setattr(metaAPI, "_tmdb_provider", lambda: None)
    provider._cache["key"] = (1.0, {"stale": True})
    try:
        metaAPI.clear_memory_caches()
        assert provider._cache == {}
    finally:
        base._TMDB_PROVIDERS.pop("cache-clear-test", None)


def test_shared_metadata_cache_merge_preserves_existing_artwork() -> None:
    merged = merge_metadata_cache_payload(
        {
            "title": "Old title",
            "ids": {"tmdb": "1", "imdb": "tt1"},
            "images": {"poster": [{"url": "poster.jpg"}]},
        },
        {"title": "New title", "year": 2026, "ids": {"tmdb": "1"}},
    )

    assert merged["title"] == "New title"
    assert merged["year"] == 2026
    assert merged["ids"] == {"tmdb": "1", "imdb": "tt1"}
    assert merged["images"] == {"poster": [{"url": "poster.jpg"}]}


def test_meta_api_reuses_shared_disk_cache_after_memory_cache_reset(tmp_path, monkeypatch) -> None:
    calls: list[tuple[str, str]] = []

    class Metadata:
        def resolve(self, *, entity, ids, locale=None, need=None):
            calls.append((entity, ids["tmdb"]))
            return {"type": entity, "title": "Cached title", "year": 2026, "ids": dict(ids)}

    monkeypatch.setattr(metaAPI, "_env", lambda: (Metadata(), tmp_path.parent, lambda: {}))
    monkeypatch.setattr(metaAPI, "_meta_cache_dir", lambda: tmp_path)
    monkeypatch.setattr(metaAPI, "_meta_cache_enabled", lambda: True)
    metaAPI._resolve_tmdb_cached.cache_clear()

    first = metaAPI.get_meta("unused", "movie", "321", tmp_path, need={"title": True, "year": True}, locale="en-US")
    metaAPI._resolve_tmdb_cached.cache_clear()
    second = metaAPI.get_meta("unused", "movie", "321", tmp_path, need={"title": True, "year": True}, locale="en-US")

    assert first["title"] == "Cached title"
    assert second["title"] == "Cached title"
    assert calls == [("movie", "321")]


def test_empty_tmdb_result_is_not_cached_after_transient_failure(tmp_path, monkeypatch) -> None:
    calls: list[tuple[str, str]] = []

    class Metadata:
        def resolve(self, *, entity, ids, locale=None, need=None):
            calls.append((entity, ids["tmdb"]))
            if len(calls) == 1:
                return {}
            return {"type": entity, "title": "Recovered title", "ids": dict(ids)}

    monkeypatch.setattr(metaAPI, "_env", lambda: (Metadata(), tmp_path.parent, lambda: {}))
    monkeypatch.setattr(metaAPI, "_meta_cache_dir", lambda: tmp_path)
    monkeypatch.setattr(metaAPI, "_meta_cache_enabled", lambda: False)
    metaAPI._resolve_tmdb_cached.cache_clear()

    first = metaAPI.get_meta("unused", "movie", "654", tmp_path, need={"title": True}, locale="en-US")
    second = metaAPI.get_meta("unused", "movie", "654", tmp_path, need={"title": True}, locale="en-US")

    assert first == {}
    assert second["title"] == "Recovered title"
    assert calls == [("movie", "654"), ("movie", "654")]


def _expired_entry(tmp_path, monkeypatch, provider_result):
    calls: list[str] = []
    monkeypatch.setattr(metaAPI, "_env", lambda: (None, tmp_path.parent, lambda: {}))
    monkeypatch.setattr(metaAPI, "_meta_cache_dir", lambda: tmp_path)
    monkeypatch.setattr(metaAPI, "_meta_cache_enabled", lambda: True)
    monkeypatch.setattr(metaAPI, "_resolve_tmdb_cached", lambda *a: calls.append("memory") or {"title": "Memory"})
    monkeypatch.setattr(metaAPI, "_provider_meta", lambda *a: calls.append("provider") or dict(provider_result))
    write_metadata_cache(tmp_path, "movie", "777", "en-US", {"title": "Old title"})
    path = metadata_cache_path(tmp_path, "movie", "777", "en-US")
    payload = json.loads(path.read_text("utf-8"))
    payload["fetched_at"] = 1
    path.write_text(json.dumps(payload), encoding="utf-8")
    return calls


def test_expired_item_metadata_is_refreshed_through_the_provider(tmp_path, monkeypatch) -> None:
    calls = _expired_entry(tmp_path, monkeypatch, {"title": "New title"})
    result = metaAPI.get_meta("unused", "movie", "777", tmp_path, need={"title": True}, locale="en-US")
    assert result["title"] == "New title"
    assert calls == ["provider"]
    again = metaAPI.get_meta("unused", "movie", "777", tmp_path, need={"title": True}, locale="en-US")
    assert again["title"] == "New title"
    assert calls == ["provider"]


def test_expired_item_metadata_stays_available_when_tmdb_is_down(tmp_path, monkeypatch) -> None:
    calls = _expired_entry(tmp_path, monkeypatch, {})
    result = metaAPI.get_meta("unused", "movie", "777", tmp_path, need={"title": True}, locale="en-US")
    assert result["title"] == "Old title"
    assert calls == ["provider"]


@pytest.mark.parametrize(("need", "expected", "calls"), [
    ({"title": True, "series_info": True}, "New show", ["provider"]),
    ({"title": True}, "Old show", []),
])
def test_show_series_info_skips_the_saved_metadata_copy(tmp_path, monkeypatch, need, expected, calls) -> None:
    seen: list[str] = []
    monkeypatch.setattr(metaAPI, "_env", lambda: (None, tmp_path.parent, lambda: {}))
    monkeypatch.setattr(metaAPI, "_meta_cache_dir", lambda: tmp_path)
    monkeypatch.setattr(metaAPI, "_meta_cache_enabled", lambda: True)
    monkeypatch.setattr(metaAPI, "_resolve_entity", lambda entity, *a, **k: entity)
    monkeypatch.setattr(metaAPI, "_provider_meta", lambda *a: seen.append("provider") or {"title": "New show", "detail": {"status": "Returning Series", "number_of_seasons": 3, "number_of_episodes": 12, "next_episode_to_air": None}})
    write_metadata_cache(tmp_path, "show", "888", "en-US", {"title": "Old show", "detail": {"status": "Returning Series", "number_of_seasons": 3, "number_of_episodes": 6, "next_episode_to_air": None}})
    result = metaAPI.get_meta("unused", "show", "888", tmp_path, need=need, locale="en-US")
    assert result["title"] == expected
    assert seen == calls
