# tests/test_playlist_exclusions.py
# CrossWatch - Ignored titles in playlist syncs and published lists
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from cw_platform import playlist_exclusions as X
from cw_platform import playlists_runner as R
from cw_platform.id_map import canonical_key
from cw_platform.playlists import BUILTIN_RULESETS, BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID, PlaylistItem, PlaylistResource, PlaylistSnapshot
from services import playlists as svc
from services import published_lists as published
from services.ignored_items import undo
from tests.test_playlists_runner import _cfg, _mapping, _movie, _providers
from tests.test_playlists_rulesets import cfg as ruleset_cfg, mapping as ruleset_mapping, movie, providers as ruleset_providers


@pytest.fixture(autouse=True)
def _isolated(config_base):
    return config_base


def _excluding(base: dict[str, Any], *entries: dict[str, Any]) -> dict[str, Any]:
    conf = dict(base)
    conf["playlists"] = {**(base.get("playlists") or {}), "exclusions": list(entries)}
    return conf


def test_parse_text_reads_links_prefixed_ids_imdb_and_plain_numbers() -> None:
    entries, invalid = X.parse_text(
        "https://www.themoviedb.org/movie/603-the-matrix, tv:1399 tt0133093;42\nhttps://www.imdb.com/title/tt0944947/ nope",
        "show",
    )
    assert entries == [
        {"type": "movie", "tmdb": "603"},
        {"type": "show", "tmdb": "1399"},
        {"imdb": "tt0133093"},
        {"type": "show", "tmdb": "42"},
        {"imdb": "tt0944947"},
    ]
    assert invalid == ["nope"]


def test_parse_rejects_zero_oversized_and_non_ascii_ids() -> None:
    huge = "9" * 4301
    entries, invalid = X.parse_text(f"tv:0 https://www.themoviedb.org/movie/0 {huge} ² 0 00603", "movie")
    assert entries == [{"type": "movie", "tmdb": "603"}]
    assert invalid == ["tv:0", "https://www.themoviedb.org/movie/0", huge[:80], "²", "0"]
    assert X.normalize_entry({"type": "movie", "ids": {"tmdb": huge}}) is None


def test_matcher_keeps_movie_and_show_with_the_same_tmdb_number_apart() -> None:
    is_excluded = X.matcher({"playlists": {"exclusions": [{"type": "movie", "tmdb": "10"}, {"imdb": "tt0000099"}]}})
    assert is_excluded is not None
    assert is_excluded({"type": "movie", "ids": {"tmdb": 10}})
    assert not is_excluded({"type": "show", "ids": {"tmdb": "10"}})
    assert is_excluded({"type": "show", "ids": {"imdb": "TT0000099"}})
    assert X.matcher({"playlists": {"exclusions": []}}) is None


def test_show_exclusion_covers_its_seasons_and_episodes() -> None:
    is_excluded = X.matcher({"playlists": {"exclusions": [{"type": "show", "tmdb": "1399"}]}})
    assert is_excluded is not None
    assert is_excluded({"type": "episode", "ids": {"tmdb": "63056"}, "show_ids": {"tmdb": "1399"}, "season": 1, "episode": 1})
    assert is_excluded({"type": "anime", "ids": {"tmdb": "1399"}})
    assert not is_excluded({"type": "episode", "ids": {"tmdb": "1399"}, "show_ids": {"tmdb": "5"}})


def test_direct_sync_skips_excluded_source_items(config_base) -> None:
    src = {"L1": {"name": "src", "items": [_movie(1), _movie(2), _movie(3)]}}
    dst = {"T1": {"name": "dst", "items": []}}
    provs = _providers(src, dst)
    res = R.run_mapping(_excluding(_cfg(), {"type": "movie", "tmdb": "2"}), _mapping(), providers=provs)
    assert res["added"] == 2
    assert res["excluded_count"] == 1
    assert {canonical_key(m) for m in dst["T1"]["items"]} == {"tmdb:1", "tmdb:3"}


@pytest.mark.parametrize("membership", ["managed_only", "mirror"])
def test_a_sync_never_removes_an_ignored_title_not_even_after_the_undo(config_base, membership) -> None:
    src = {"L1": {"name": "src", "items": [_movie(1), _movie(2)]}}
    dst = {"T1": {"name": "dst", "items": []}}
    provs = _providers(src, dst)
    mapping = _mapping(membership=membership)
    conf = {**_cfg(), "playlists": {"mappings": [mapping]}}
    keys = lambda: {canonical_key(m) for m in dst["T1"]["items"]}
    R.run_mapping(conf, mapping, providers=provs)
    X.storage.add(config_base, [X.entry_rule({"type": "movie", "tmdb": "2"})], "b")
    res = R.run_mapping(conf, mapping, providers=provs)
    assert res["removed"] == 0 and res["excluded_count"] == 1 and keys() == {"tmdb:1", "tmdb:2"}
    src["L1"]["items"] = [_movie(1)]
    assert R.run_mapping(conf, mapping, providers=provs)["removed"] == 0
    assert undo(config_base, conf, batch="b")
    assert R.run_mapping(conf, mapping, providers=provs)["removed"] == 0 and keys() == {"tmdb:1", "tmdb:2"}
    if membership == "managed_only":
        assert R.run_mapping(conf, mapping, providers=provs)["removed"] == 0 and keys() == {"tmdb:1", "tmdb:2"}


def test_undo_forgets_a_source_delete_no_sync_has_seen(config_base) -> None:
    src = {"L1": {"name": "src", "items": [_movie(1), _movie(2)]}}
    dst = {"T1": {"name": "dst", "items": []}}
    provs = _providers(src, dst)
    mapping = _mapping()
    conf = {**_cfg(), "playlists": {"mappings": [mapping]}}
    R.run_mapping(conf, mapping, providers=provs)
    X.storage.add(config_base, [X.entry_rule({"type": "movie", "tmdb": "2"})], "b")
    src["L1"]["items"] = [_movie(1)]
    undo(config_base, conf, batch="b")
    for _ in range(2):
        assert R.run_mapping(conf, mapping, providers=provs)["removed"] == 0
    assert len(dst["T1"]["items"]) == 2


def test_an_ignored_title_keeps_its_place_and_does_not_reorder_every_sync(config_base) -> None:
    assert R._keeping_places(["a", "c", "d"], ["a", "x", "c"], {"x": 1}) == ["a", "x", "c", "d"]
    assert R._keeping_places(["c", "a"], ["a", "x", "c"], {"x": 1}) == ["c", "x", "a"]
    assert R._keeping_places(["c", "a"], ["a", "c"], {}) == ["c", "a"]


def test_old_exclusions_move_once_and_stay_when_the_save_fails(config_base, monkeypatch) -> None:
    conf = {"playlists": {"exclusions": [{"type": "movie", "tmdb": "2", "title": "Two", "added_at": 5}, {"imdb": "tt0000099"}], "mappings": []}, "other": 1}
    _service_store(monkeypatch, conf)
    keep = X.storage.add
    monkeypatch.setattr(X.storage, "add", lambda *_a: 0)
    with pytest.raises(X.storage.StorageUnavailable):
        svc.move_exclusions()
    assert len(conf["playlists"]["exclusions"]) == 2 and len(X.list_entries(conf)) == 2
    monkeypatch.setattr(X.storage, "add", keep)
    assert svc.move_exclusions() == 2
    assert conf == {"playlists": {"mappings": []}, "other": 1}
    assert sorted((X.entry_key(e), e.get("title"), e["added_at"]) for e in X.list_entries(conf))[1] == ("tmdb:2#movie", "Two", 5)
    conf["playlists"]["exclusions"] = [{"type": "movie", "tmdb": "2"}, {"type": "movie", "tmdb": "3"}]
    assert svc.move_exclusions() == 2 and svc.move_exclusions() == 0
    assert {X.entry_key(e) for e in X.list_entries(conf)} == {"imdb:tt0000099", "tmdb:2#movie", "tmdb:3#movie"}


def test_add_only_sync_leaves_existing_target_items_alone(config_base) -> None:
    src = {"L1": {"name": "src", "items": [_movie(1)]}}
    dst = {"T1": {"name": "dst", "items": [_movie(1)]}}
    provs = _providers(src, dst)
    res = R.run_mapping(_excluding(_cfg(), {"type": "movie", "tmdb": "1"}), _mapping(membership="add_only"), providers=provs)
    assert res["added"] == 0 and res["removed"] == 0
    assert {canonical_key(m) for m in dst["T1"]["items"]} == {"tmdb:1"}


def test_ruleset_sync_never_writes_excluded_titles_to_either_side(config_base) -> None:
    rule = dict(BUILTIN_RULESETS[BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID])
    rule.update({"id": "customrl", "name": "Custom", "built_in": False, "per_endpoint_capacity": 10, "aggregate_capacity": 20})
    conf = _excluding(ruleset_cfg(rule), {"type": "movie", "tmdb": "2"}, {"type": "movie", "tmdb": "7"})
    provs = ruleset_providers([movie(1), movie(2)])
    m = ruleset_mapping("customrl")
    first = R.run_mapping(conf, m, providers=provs)
    assert first["ok"] is True
    targets = provs["TRAKT"].playlists
    assert {canonical_key(x) for x in targets["T1"] + targets["T2"]} == {"tmdb:1"}
    targets["T1"].append(movie(7))
    R.run_mapping(conf, m, providers=provs)
    assert {canonical_key(x) for x in provs["PLEX"].playlists["S"]} == {"tmdb:1", "tmdb:2"}
    R.run_mapping(_excluding(ruleset_cfg(rule), {"type": "movie", "tmdb": "2"}), m, providers=provs)
    assert {canonical_key(x) for x in provs["PLEX"].playlists["S"]} == {"tmdb:1", "tmdb:2", "tmdb:7"}


def test_ruleset_does_not_re_add_items_the_source_already_has(config_base) -> None:
    rule = dict(BUILTIN_RULESETS[BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID])
    rule.update({"id": "customrl", "name": "Custom", "built_in": False, "per_endpoint_capacity": 10, "aggregate_capacity": 20})
    conf = ruleset_cfg(rule)
    provs = ruleset_providers([movie(1)])
    m = ruleset_mapping("customrl")
    R.run_mapping(conf, m, providers=provs)
    provs["PLEX"].playlists["S"].append(movie(3))
    provs["TRAKT"].playlists["T2"].append(movie(3))
    plan = R.preview_mapping(conf, m, providers=provs)
    assert plan["planned_additions"] == 0


def _service_store(monkeypatch, conf: dict[str, Any]) -> list[int]:
    writes: list[int] = []

    def update(mutator):
        result = mutator(conf)
        writes.append(1)
        return conf, result

    monkeypatch.setattr(svc, "_load_config", lambda: conf)
    monkeypatch.setattr(svc, "_update_config", update)
    monkeypatch.setattr(svc, "_lookup_exclusion_title", lambda entry: entry.update(title="Looked up"))
    return writes


def test_service_adds_dedupes_and_removes_entries(monkeypatch) -> None:
    conf: dict[str, Any] = {}
    _service_store(monkeypatch, conf)
    res = svc.add_exclusions({"text": "603 603 bad", "type": "movie", "items": [{"type": "episode", "show_ids": {}, "title": "Ep"}, {"type": "show", "ids": {"tmdb": "1399"}, "title": "Thrones", "year": 2011}]})
    assert res["added"] == 2
    assert res["invalid"] == ["bad", "Ep"]
    assert [(e["key"], e["title"]) for e in res["exclusions"]] == [("tmdb:603#movie", "Looked up"), ("tmdb:1399#show", "Thrones")]
    assert svc.add_exclusions({"text": "movie:603"})["added"] == 0
    gone = svc.remove_exclusions(["tmdb:603#movie"])
    assert gone["removed"] == 1
    assert [e["key"] for e in gone["exclusions"]] == ["tmdb:1399#show"]


def test_service_skips_a_title_already_excluded_under_another_id(monkeypatch) -> None:
    conf: dict[str, Any] = {"playlists": {"exclusions": [{"type": "show", "tmdb": "1399"}]}}
    _service_store(monkeypatch, conf)
    monkeypatch.setattr(svc, "_lookup_exclusion_title", lambda entry: entry.update(type="show", tmdb="1399", title="Thrones"))
    res = svc.add_exclusions({"text": "tt0944947"})
    assert res["added"] == 0
    assert [e["key"] for e in res["exclusions"]] == ["tmdb:1399#show"]
    monkeypatch.setattr(svc, "_lookup_exclusion_title", lambda entry: None)
    both = svc.add_exclusions({"items": [{"type": "movie", "ids": {"tmdb": "5", "imdb": "tt0000005"}}], "text": "movie:5"})
    assert both["added"] == 1


def test_title_lookup_takes_the_type_from_the_metadata_result(monkeypatch) -> None:
    from services import dashboard_widgets

    class Manager:
        def resolve(self, *, entity, ids, need):
            return {"type": "tv", "title": "Game of Thrones", "year": 2011, "ids": {"tmdb": "1399"}}

    monkeypatch.setattr(dashboard_widgets, "_metadata_manager", lambda: Manager())
    entry = {"imdb": "tt0944947"}
    svc._lookup_exclusion_title(entry)
    assert entry == {"imdb": "tt0944947", "title": "Game of Thrones", "year": 2011, "type": "show", "tmdb": "1399"}
    movie_entry = {"type": "movie", "imdb": "tt0944947"}
    svc._lookup_exclusion_title(movie_entry)
    assert "tmdb" not in movie_entry and movie_entry["type"] == "movie"


def test_review_hash_ignores_exclusions_and_mapping_version_tracks_them(monkeypatch) -> None:
    from services import interactive_sync as isvc

    base = {"playlists": {"endpoints": [], "exclusions": [{"type": "movie", "tmdb": "1"}]}, "runtime": {}}
    changed = {"playlists": {"endpoints": [], "exclusions": [{"type": "movie", "tmdb": "2"}]}, "runtime": {}}
    assert isvc.review_hash(base) == isvc.review_hash(changed)
    assert isvc.review_hash(base) != isvc.review_hash({**changed, "runtime": {"debug": True}})
    assert isvc.mapping_version(base) != isvc.mapping_version(changed)


def test_published_list_leaves_excluded_titles_out(monkeypatch) -> None:
    class Ops:
        def get_playlist_snapshot(self, cfg, list_id, *, instance=None):
            res = PlaylistResource(provider="CROSSWATCH", id=list_id, name="cw")
            return PlaylistSnapshot(resource=res, items=[PlaylistItem.from_media(_movie(1)), PlaylistItem.from_media(_movie(2))])

    monkeypatch.setattr(published, "_ops", lambda: Ops())
    conf = {"playlists": {"exclusions": [{"type": "movie", "tmdb": "2"}]}}
    items = published.list_items(conf, {"instance": "default", "list_id": "cwpl_1"})
    assert [i["ids"]["tmdb"] for i in items or []] == ["1"]
