from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import json
import threading

import pytest

from api import profileAPI


class _AllSetUp(set):
    def __contains__(self, _item: object) -> bool:
        return True


@pytest.fixture(autouse=True)
def _every_account_set_up(monkeypatch) -> None:
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda _cfg: _AllSetUp())


def _baseline(items: dict) -> dict:
    return {"collection": {"baseline": {"items": items}}}


def test_collection_cache_survives_unrelated_writes_and_refreshes_changes(tmp_path, monkeypatch) -> None:
    from cw_platform.local_db import state as sqlite_state

    monkeypatch.setattr(profileAPI, "CONFIG_DIR", tmp_path)
    profileAPI.clear_collection_indexes()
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
    profileAPI.clear_collection_indexes()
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
            assert first.result() is second.result()
    assert len(loads) == 1
    assert not profileAPI._COLLECTION_BUILDS
    if fail:
        recovered = profileAPI._collection_index({}, {}, "", ("concurrent", fail))
        assert recovered.counts["all"] == 0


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


def test_profile_collection_provider_counts_follow_the_type_filter(monkeypatch) -> None:
    _ready(monkeypatch, "PLEX", "TRAKT")
    state = {"providers": {
        "PLEX": _baseline({
            "tmdb:1": {"type": "movie", "title": "Both", "ids": {"tmdb": "1"}},
            "tmdb:2": {"type": "movie", "title": "Plex Only", "ids": {"tmdb": "2"}},
            "tmdb:3": {"type": "show", "title": "Plex Show", "ids": {"tmdb": "3"}},
        }),
        "TRAKT": _baseline({"tmdb:1": {"type": "movie", "title": "Both", "ids": {"tmdb": "1"}}}),
    }}

    def rows(**kw):
        payload = profileAPI.build_profile_collection_payload(state, {}, **kw)
        return payload, {row["provider"]: (row["count"], row["missing"]) for row in payload["providers"]}

    everything, found = rows()
    assert found == {"plex": (3, 0), "trakt": (1, 1)}
    movies, found = rows(media_type="movie")
    assert found == {"plex": (2, 0), "trakt": (1, 1)}
    assert movies["partial"] == 1
    assert movies["counts"] == everything["counts"]
    shows, found = rows(media_type="show")
    assert found == {"plex": (1, 0), "trakt": (0, 0)}
    assert shows["partial"] == 0


def test_profile_collection_filters_movies_and_shows_together(monkeypatch) -> None:
    _ready(monkeypatch, "PLEX", "TRAKT")
    show = {"tmdb": "3"}
    state = {"providers": {
        "PLEX": _baseline({
            "tmdb:1": {"type": "movie", "title": "Both", "year": 2020, "ids": {"tmdb": "1"}},
            "tmdb:2": {"type": "movie", "title": "Plex Only", "year": 2022, "ids": {"tmdb": "2"}},
            "tmdb:3": {"type": "show", "title": "Plex Show", "year": 2021, "ids": show},
            "tmdb:3#season:1": {"type": "season", "title": "Plex Show", "season": 1, "year": 2021, "show_ids": show},
            "tmdb:3#s01e01": {"type": "episode", "title": "Plex Show", "season": 1, "episode": 1, "year": 2021, "show_ids": show},
        }),
        "TRAKT": _baseline({"tmdb:1": {"type": "movie", "title": "Both", "year": 2020, "ids": {"tmdb": "1"}}}),
    }}

    def ask(**kw):
        return profileAPI.build_profile_collection_payload(state, {}, **{"media_type": "movie_show", "sort": "title", **kw})

    def titles(**kw):
        return [(item["type"], item["title"]) for item in ask(**kw)["items"]]

    both, plex, plex_show = ("movie", "Both"), ("movie", "Plex Only"), ("show", "Plex Show")
    payload = ask(include_keys=True)
    assert titles() == [both, plex, plex_show]
    assert payload["total"] == len(payload["selection"]) == 3
    assert payload["partial"] == 1
    assert {row["provider"]: (row["count"], row["missing"]) for row in payload["providers"]} == {"plex": (3, 0), "trakt": (1, 1)}
    assert payload["counts"]["episode"] == payload["counts"]["season"] == 1
    assert titles(provider="trakt") == [both]
    assert titles(missing="trakt") == [plex]
    assert titles(search="show") == [plex_show]
    assert titles(page=2, page_size=2) == [plex_show]
    shelved = ask(shelf="all")
    assert {item["type"] for item in shelved["items"]} <= {"movie", "show"}
    assert shelved["total"] == sum(ask(shelf="all", media_type=kind)["total"] for kind in ("movie", "show"))


def test_collection_type_counts_are_read_once_per_index(monkeypatch) -> None:
    _ready(monkeypatch, "PLEX", "TRAKT")
    profileAPI.clear_collection_indexes()
    items = {"tmdb:1": {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}}
    state = {"providers": {"PLEX": _baseline(items), "TRAKT": _baseline(dict(items))}}
    scans = []
    scan = profileAPI.pstore.IndexStore.scan

    def counted(self, sql, params=()):
        if "GROUP BY" in sql:
            scans.append(params[0])
        return scan(self, sql, params)

    monkeypatch.setattr(profileAPI.pstore.IndexStore, "scan", counted)

    def plex(version, media_type="movie"):
        payload = profileAPI.build_profile_collection_payload(state, {}, media_type=media_type, cache_key=("type-counts", version))
        return {row["provider"]: row["count"] for row in payload["providers"]}["plex"]

    assert [plex(1), plex(1)] == [1, 1]
    assert scans == ["movie"]
    assert plex(1, "nonsense") == 0
    assert scans == ["movie"]
    items["tmdb:2"] = {"type": "movie", "title": "Two", "ids": {"tmdb": "2"}}
    assert plex(2) == 2
    assert scans == ["movie", "movie"]


def test_profile_collection_single_provider_has_no_coverage(monkeypatch) -> None:
    _ready(monkeypatch, "PLEX")
    state = {"providers": {"PLEX": _baseline({"tmdb:1": {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}})}}
    payload = profileAPI.build_profile_collection_payload(state, {}, missing="plex", coverage="partial")
    assert "partial" not in payload
    assert payload["providers"] == [{"provider": "plex", "count": 1}]
    assert payload["total"] == 1


def test_collection_index_lives_in_a_file_and_reopens_without_a_rebuild() -> None:
    profileAPI.clear_collection_indexes()
    state = {"providers": {
        "PLEX": _baseline({
            "tmdb:1": {"type": "movie", "title": "One", "ids": {"tmdb": "1"}},
            "tmdb:2": {"type": "show", "title": "Two", "ids": {"tmdb": "2"}},
        }),
        "TRAKT": _baseline({"tmdb:3": {"type": "movie", "title": "Three", "ids": {"tmdb": "3"}}}),
    }}
    loads = []

    def loader():
        loads.append(1)
        return state

    first = profileAPI._collection_index(loader, {}, "", ("file", 1))
    assert first.store.path is not None and first.store.path.is_file()
    with profileAPI._COLLECTION_CACHE_LOCK:
        profileAPI._COLLECTION_INDEXES.clear()
    again = profileAPI._collection_index(loader, {}, "", ("file", 1))
    assert len(loads) == 1
    assert again.counts == first.counts
    assert [row["title"] for row in again.get("movie:1")] == ["One"]
    assert again.get("movie:9") is None
    assert again.first_with_shelf("tv:2")["title"] == "Two"
    assert again.first_with_shelf("tv:3") is None
    assert again.on_server_shelves({"movie:1": {}, "movie:3": {}, "tv:9": {}}) == {"movie:1"}
    profileAPI._collection_index(loader, {}, "", ("file", 2))
    assert len(loads) == 2
    assert first.store.path.exists()
    profileAPI._collection_index(loader, {}, "", ("file", 3))
    assert not first.store.path.exists()
    profileAPI.clear_collection_indexes()


def test_an_older_build_finishing_late_keeps_the_newer_index() -> None:
    profileAPI.clear_collection_indexes()
    release = threading.Event()
    entered = threading.Event()

    def slow():
        entered.set()
        assert release.wait(5)
        return {"providers": {"PLEX": _baseline({"tmdb:1": {"type": "movie", "title": "Old", "ids": {"tmdb": "1"}}})}}

    fresh = {"providers": {"PLEX": _baseline({"tmdb:1": {"type": "movie", "title": "New", "ids": {"tmdb": "1"}}})}}
    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(profileAPI._collection_index, slow, {}, "", ("race", 1))
        assert entered.wait(5)
        new = profileAPI._collection_index(fresh, {}, "", ("race", 2))
        release.set()
        old.result()
    assert new.available()
    assert profileAPI._COLLECTION_INDEXES[("", "race", 2)] is new
    assert profileAPI._collection_index(fresh, {}, "", ("race", 2)).get("movie:1")[0]["title"] == "New"
    profileAPI.clear_collection_indexes()


def test_collection_key_ignores_config_saves_that_do_not_change_its_titles(tmp_path, monkeypatch) -> None:
    from cw_platform import config_base

    monkeypatch.setattr(profileAPI, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda cfg: {("TRAKT", "default")} if (cfg.get("trakt") or {}).get("access_token") else set())
    current: dict = {}
    monkeypatch.setattr(profileAPI, "load_config", lambda: current)

    def key(cfg: dict) -> str:
        current.clear()
        current.update(cfg)
        (tmp_path / "config.json").write_text(json.dumps(cfg))
        return profileAPI._collection_config_digest()

    base = {"trakt": {"access_token": "one"}, "ui": {"theme": "dark"}}
    first = key(base)
    assert key({**base, "trakt": {"access_token": "two"}, "ui": {"theme": "light"}, "scheduling": {"enabled": True}}) == first
    assert key({**base, "trakt": {}}) != first
    assert key({**base, "hub": {"excluded": {"collection": ["TRAKT:default"]}}}) != first
    assert key({**base, "user_profiles": {"family": {"name": "Family", "instances": {"PLEX": ["default"]}}}}) != first
