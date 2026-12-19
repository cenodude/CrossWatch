from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from api import profileAPI


def _baseline(items: dict) -> dict:
    return {"collection": {"baseline": {"items": items}}}


def test_collection_cache_survives_unrelated_writes_and_refreshes_changes(tmp_path, monkeypatch) -> None:
    from cw_platform.local_db import state as sqlite_state

    monkeypatch.setattr(profileAPI, "CONFIG_DIR", tmp_path)
    profileAPI._COLLECTION_INDEX_CACHE.clear()
    item = {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}
    sqlite_state.save_feature_baseline(tmp_path, provider="PLEX", feature="collection", items={"tmdb:1": item})
    loads = []

    def payload():
        def loader():
            loads.append(1)
            return sqlite_state.load_state_features(tmp_path, {"collection"})
        return profileAPI.build_profile_collection_payload(loader, {}, cache_key=profileAPI.collection_cache_fingerprint())

    assert payload()["items"][0]["title"] == "One"
    sqlite_state.save_feature_baseline(tmp_path, provider="PLEX", feature="history", items={"tmdb:1": item}, last_sync_epoch=123)
    assert payload()["total"] == 1
    assert len(loads) == 1
    sqlite_state.save_feature_baseline(tmp_path, provider="PLEX", feature="collection", items={"tmdb:1": {**item, "title": "Updated"}})
    assert payload()["items"][0]["title"] == "Updated"
    assert len(loads) == 2
    (tmp_path / "config.json").write_text("{}")
    payload()
    assert len(loads) == 3


@pytest.mark.parametrize("fail", [False, True])
def test_collection_concurrent_requests_share_build_and_retry_failure(monkeypatch, fail) -> None:
    entered = threading.Event()
    waiting = threading.Event()
    release = threading.Event()
    loads = []
    profileAPI._COLLECTION_INDEX_CACHE.clear()
    original_result = profileAPI.Future.result

    def result(future, *args, **kwargs):
        waiting.set()
        return original_result(future, *args, **kwargs)

    monkeypatch.setattr(profileAPI.Future, "result", result)

    def loader():
        loads.append(1)
        entered.set()
        assert release.wait(5)
        if fail:
            raise ValueError("failed build")
        return {"providers": {"PLEX": _baseline({"tmdb:1": {"type": "movie", "ids": {"tmdb": "1"}}})}}

    def load():
        return profileAPI._collection_index(loader, {}, "", ("concurrent", fail))

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(load)
        try:
            assert entered.wait(5)
            second = pool.submit(load)
            assert waiting.wait(5)
        finally:
            release.set()
        if fail:
            for task in (first, second):
                with pytest.raises(ValueError, match="failed build"):
                    task.result()
        else:
            assert first.result() == second.result()
    assert len(loads) == 1
    assert not profileAPI._COLLECTION_BUILDS
    if fail:
        recovered = profileAPI._collection_index({}, {}, "", ("concurrent", fail))
        assert recovered[1]["all"] == 0


def test_profile_collection_merges_owned_sources_for_user_profile() -> None:
    state = {
        "providers": {
            "PLEX": {
                "instances": {
                    "PLEX-P01": _baseline({
                        "tmdb:10": {
                            "type": "movie",
                            "title": "Owned Movie",
                            "year": 2026,
                            "ids": {"tmdb": "10"},
                            "collected_at": "2026-01-01T00:00:00Z",
                            "library_title": "Movies",
                        }
                    })
                }
            },
            "MDBLIST": _baseline({
                "tmdb:10": {
                    "type": "movie",
                    "title": "Owned Movie",
                    "year": 2026,
                    "ids": {"tmdb": "10"},
                    "collected_at": "2026-02-01T00:00:00Z",
                }
            }),
            "TRAKT": _baseline({
                "tmdb:99": {
                    "type": "movie",
                    "title": "Other Profile",
                    "ids": {"tmdb": "99"},
                }
            }),
        }
    }
    cfg = {
        "plex": {"instances": {"PLEX-P01": {"label": "Plex"}}},
        "mdblist": {},
        "user_profiles": {
            "alice": {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"], "MDBLIST": ["default"]}},
        }
    }

    payload = profileAPI.build_profile_collection_payload(state, cfg, profile_id="alice")

    assert payload["total"] == 1
    item = payload["items"][0]
    assert item["title"] == "Owned Movie"
    assert item["owned_instance_count"] == 2
    assert item["providers"] == ["mdblist", "plex"]
    assert item["sources_by_provider"] == {"plex": ["PLEX-P01"], "mdblist": ["default"]}
    assert item["first_collected_at"] == "2026-01-01T00:00:00Z"
    assert item["last_collected_at"] == "2026-02-01T00:00:00Z"
    assert item["libraries"] == ["Movies"]
    assert payload["counts"]["movie"] == 1


def test_profile_collection_ui_assets_are_registered() -> None:
    root = Path(__file__).resolve().parents[1]
    html = (root / "ui_frontend.py").read_text(encoding="utf-8")
    js = (root / "assets/js/profile-page.js").read_text(encoding="utf-8")
    css = (root / "assets/css/profile-page.css").read_text(encoding="utf-8")

    assert 'data-profile-tab="collection"' in html
    assert 'id="profile-panel-collection"' in html
    assert "Your unified library across all providers" not in html
    assert 'data-collection-view="grid"' in html
    assert 'data-collection-view="list"' in html
    assert 'id="profile-collection-page-size"' in html
    assert "/assets/helpers/icon-select.js" in html
    assert "/api/profile/collection" in js
    assert "IconSelect.enhance" in js
    assert "last_collected_at" in js
    assert "cw-profile-collection-own" not in js
    assert ".cw-collection-grid" in css


def test_profile_collection_index_is_cached_per_fingerprint() -> None:
    state = {
        "providers": {
            "PLEX": _baseline({
                "tmdb:1": {"type": "movie", "title": "One", "ids": {"tmdb": "1"}},
                "tmdb:2": {"type": "show", "title": "Two", "ids": {"tmdb": "2"}},
            })
        }
    }
    loads = []

    def loader():
        loads.append(1)
        return state

    first = profileAPI.build_profile_collection_payload(loader, {}, cache_key=("unit", 1))
    second = profileAPI.build_profile_collection_payload(loader, {}, cache_key=("unit", 1), sort="title")

    assert first["total"] == 2
    assert second["total"] == 2
    assert len(loads) == 1

    profileAPI.build_profile_collection_payload(loader, {}, cache_key=("unit", 2))
    assert len(loads) == 2

    uncached = profileAPI.build_profile_collection_payload(state, {})
    assert uncached["total"] == 2


def test_profile_collection_cache_does_not_leak_sorts_between_requests() -> None:
    state = {
        "providers": {
            "PLEX": _baseline({
                "tmdb:1": {"type": "movie", "title": "Bravo", "ids": {"tmdb": "1"}, "collected_at": "2026-01-01T00:00:00Z"},
                "tmdb:2": {"type": "movie", "title": "Alpha", "ids": {"tmdb": "2"}, "collected_at": "2026-02-01T00:00:00Z"},
            })
        }
    }
    key = ("unit-sort", 1)

    by_title = profileAPI.build_profile_collection_payload(state, {}, cache_key=key, sort="title")
    by_date = profileAPI.build_profile_collection_payload(state, {}, cache_key=key, sort="collected_at")

    assert [item["title"] for item in by_title["items"]] == ["Alpha", "Bravo"]
    assert [item["title"] for item in by_date["items"]] == ["Alpha", "Bravo"]
    assert by_date["counts"]["all"] == 2

    filtered = profileAPI.build_profile_collection_payload(state, {}, cache_key=key, search="alpha")
    assert filtered["total"] == 1
    assert profileAPI.build_profile_collection_payload(state, {}, cache_key=key)["total"] == 2


def test_profile_collection_keeps_show_ids_for_episodes() -> None:
    state = {
        "providers": {
            "TRAKT": _baseline({
                "tmdb:7461052": {
                    "type": "episode",
                    "title": "Pilot",
                    "series_title": "Lioness",
                    "season": 3,
                    "episode": 4,
                    "show_ids": {"tmdb": "125988", "tvdb": "404126", "imdb": "tt13111078"},
                    "ids": {"tmdb": "7461052", "trakt": "999"},
                    "collected_at": "2026-08-23T00:00:00Z",
                }
            })
        }
    }

    item = profileAPI.build_profile_collection_payload(state, {})["items"][0]

    assert item["show_ids"]["tmdb"] == "125988"
    assert item["ids"]["tmdb_show"] == "125988"
    assert item["ids"]["imdb_show"] == "tt13111078"
    assert item["ids"]["tvdb_show"] == "404126"
    assert item["ids"]["tmdb"] == "7461052"


def test_profile_collection_movies_keep_plain_ids() -> None:
    state = {"providers": {"TRAKT": _baseline({
        "tmdb:550": {"type": "movie", "title": "Fight Club", "year": 1999, "ids": {"tmdb": "550"}},
    })}}

    item = profileAPI.build_profile_collection_payload(state, {})["items"][0]

    assert item["ids"] == {"tmdb": "550"}
    assert "tmdb_show" not in item["ids"]


def test_profile_page_uses_show_ids_for_episode_art() -> None:
    js = Path(__file__).resolve().parents[1].joinpath("assets/js/profile-page.js").read_text(encoding="utf-8")

    assert "const showTmdbId = (item)" in js
    assert "const id = episode ? showTmdbId(item) : tmdbId(item);" in js


def test_profile_collection_merges_best_media_info_across_providers() -> None:
    state = {
        "providers": {
            "PLEX": _baseline({
                "tmdb:10": {"type": "movie", "title": "Dune", "ids": {"tmdb": "10"}, "format": "digital", "media_info": {"resolution": "hd_1080p", "audio": "dolby_digital_plus_atmos", "audio_channels": "5.1"}}
            }),
            "FLOPPY": _baseline({
                "tmdb:10": {"type": "movie", "title": "Dune", "ids": {"tmdb": "10"}, "format": "Blu-ray", "media_info": {"resolution": "uhd_4k", "hdr": "dolby_vision", "audio": "dolby_atmos", "audio_channels": "7.1", "is_3d": True}}
            }),
            "TRAKT": _baseline({
                "tmdb:20": {"type": "movie", "title": "Plain", "ids": {"tmdb": "20"}}
            }),
        }
    }

    items = {item["title"]: item for item in profileAPI.build_profile_collection_payload(state, {}, profile_id="")["items"]}

    assert items["Dune"]["format"] == "bluray"
    assert items["Dune"]["media_info"] == {"resolution": "uhd_4k", "hdr": "dolby_vision", "audio": "dolby_atmos", "audio_channels": "7.1", "is_3d": True}
    assert "media_info" not in items["Plain"] and "format" not in items["Plain"]
    assert "_media_entries" not in items["Dune"]


def test_profile_collection_quality_pill_assets() -> None:
    root = Path(__file__).resolve().parents[1]
    js = (root / "assets" / "js" / "profile-page.js").read_text(encoding="utf-8")
    css = (root / "assets" / "css" / "profile-page.css").read_text(encoding="utf-8")

    assert "function collectionQuality(item)" in js
    assert "cw-collection-quality" in js and ".cw-collection-quality{" in css
    assert ".cw-collection-quality-tip{" in css


def test_profile_collection_quality_logos_exist() -> None:
    root = Path(__file__).resolve().parents[1]
    js = (root / "assets" / "js" / "profile-page.js").read_text(encoding="utf-8")
    for name in ("4k-uhd.svg", "uhd-bluray.svg", "bluray.svg", "dvd.svg", "dolby-vision.svg", "hdr10-plus.svg", "hdr10.svg", "dolby-atmos.svg", "dts-x.png"):
        assert f'"{name}"' in js
        logo = root / "assets" / "img" / "quality" / name
        assert logo.is_file()
        if name.endswith(".svg"):
            text = logo.read_text(encoding="utf-8").lower()
            assert "<script" not in text and "foreignobject" not in text and "href=\"http" not in text


def _ready(monkeypatch, *providers) -> None:
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda cfg: {profileAPI.hub_accounts._ref(name, "default") for name in providers})


def test_profile_collection_reports_and_filters_missing_providers(monkeypatch) -> None:
    _ready(monkeypatch, "PLEX", "TRAKT")
    state = {
        "providers": {
            "PLEX": _baseline({
                "tmdb:1": {"type": "movie", "title": "Both", "ids": {"tmdb": "1"}},
                "tmdb:2": {"type": "movie", "title": "Plex Only", "ids": {"tmdb": "2"}},
                "tmdb:3": {"type": "show", "title": "Plex Show", "ids": {"tmdb": "3"}},
            }),
            "TRAKT": _baseline({
                "tmdb:1": {"type": "movie", "title": "Both", "ids": {"tmdb": "1"}},
                "tmdb:4": {"type": "movie", "title": "Trakt Only", "ids": {"tmdb": "4"}},
            }),
        }
    }

    def titles(**kw):
        return sorted(item["title"] for item in profileAPI.build_profile_collection_payload(state, {}, **kw)["items"])

    payload = profileAPI.build_profile_collection_payload(state, {})
    assert payload["partial"] == 2
    assert {row["provider"]: row["missing"] for row in payload["providers"]} == {"plex": 1, "trakt": 1}
    assert titles(missing="trakt") == ["Plex Only"]
    assert titles(coverage="partial") == ["Plex Only", "Trakt Only"]
    assert titles(coverage="full") == ["Both", "Plex Show"]


def test_profile_collection_single_provider_has_no_coverage(monkeypatch) -> None:
    _ready(monkeypatch, "PLEX")
    state = {"providers": {"PLEX": _baseline({"tmdb:1": {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}})}}
    payload = profileAPI.build_profile_collection_payload(state, {}, missing="plex", coverage="partial")
    assert "partial" not in payload
    assert payload["providers"] == [{"provider": "plex", "count": 1}]
    assert payload["total"] == 1
