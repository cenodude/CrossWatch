# tests/test_shared_movie_show_ids.py
# CrossWatch - Movies and shows that share a TMDB, TVDB or Trakt ID
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from functools import partial
from types import SimpleNamespace
from typing import Any, cast

import pytest

from cw_platform.id_map import canonical_key, minimal
from cw_platform.orchestrator import Orchestrator, _pairs_blocklist
from cw_platform.orchestrator._anime_kinds import MERGED_FIELD, learn_anime_kinds, match_type, split_merged_rows, with_anime_kinds
from cw_platform.orchestrator._snapshots import canonicalize_index
from cw_platform.orchestrator._state_store import StateStore
from cw_platform.orchestrator._tombstones import add_keys_for_feature, clear_items_for_feature, filter_with, media_tombstone_tokens
from cw_platform.pair_scope import pair_feature_scope
from providers.sync.crosswatch import _watchlist as cw_watchlist
from providers.sync.flicklist import _common as flicklist
from providers.sync.simkl import _playlists, _ratings, _watchlist
from services import watchlist as watchlist_page
from test_interactive_sync_features import feature_setup
from test_simkl_request_policy import response

WHEN = "2026-01-01T00:00:00Z"
SHARED = ["tmdb", "tvdb", "trakt"]


def pair(shared):
    movie = {"type": "movie", "title": "sex, lies, and videotape", "year": 1989, "rating": 8, "rated_at": WHEN,
             "ids": {"tmdb": "11", "tvdb": "12", "trakt": "13", "imdb": "tt0098724", shared: "1412"}}
    show = {"type": "show", "title": "Arrow", "year": 2012, "rating": 8, "rated_at": WHEN,
            "ids": {"tmdb": "21", "tvdb": "22", "trakt": "23", "imdb": "tt2193021", shared: "1412"}}
    return movie, show


@pytest.fixture()
def simkl(monkeypatch, tmp_path):
    state = SimpleNamespace(movies=[], shows=[], stamp=WHEN, calls=0, path=tmp_path / "ratings.json", fail=False)

    class Session:
        def get(self, url, **_kwargs):
            state.calls += 1
            kind = url.split("/")[-2]
            rows = {"movies": state.movies, "shows": state.shows}.get(kind, [])
            return response(503 if state.fail else 200, {kind: list(rows)})

    monkeypatch.setenv("CW_PAIR_KEY", "shared-ids")
    monkeypatch.delenv("CW_CAPTURE_MODE", raising=False)
    monkeypatch.setattr(_ratings, "_shadow_path", lambda: str(state.path))
    monkeypatch.setattr(_ratings, "_headers", lambda *a, **kw: {})
    monkeypatch.setattr(_ratings, "normalize_flat_watermarks", lambda: None)
    monkeypatch.setattr(_ratings, "get_watermark", lambda _: WHEN)
    monkeypatch.setattr(_ratings, "update_watermark_if_new", lambda *a: None)
    monkeypatch.setattr(_ratings, "fetch_activities", lambda *a, **kw: (
        {kind: {"rated_at": state.stamp} for kind in ("movies", "tv_shows", "anime")}, {}))
    adapter = SimpleNamespace(client=SimpleNamespace(session=Session()), cfg=SimpleNamespace(timeout=5))
    state.index = lambda: _ratings.build_index(adapter)
    return state


def simkl_row(item, number):
    return {item["type"]: {"title": item["title"], "year": item["year"], "ids": {**item["ids"], "simkl": number}},
            "user_rating": item["rating"], "user_rated_at": WHEN}


@pytest.mark.parametrize("shared", ["tmdb", "tvdb"])
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_simkl_ratings_with_a_shared_id_are_not_sent_again(config_base, monkeypatch, simkl, shared, mode):
    movie, show = pair(shared)
    simkl.movies, simkl.shows = [simkl_row(movie, 1)], [simkl_row(show, 2)]
    index = simkl.index()
    assert {row["title"] for row in index.values()} == {movie["title"], show["title"]}
    cfg, src, dst = feature_setup(config_base, monkeypatch, "ratings", [movie, show], list(index.values()), mode)
    monkeypatch.setattr("cw_platform.orchestrator._pairs.record_health", lambda *a: None)
    assert Orchestrator(cfg).run()["ok"]
    assert not [row for ops in (src, dst) for batch in ops.add_calls for row in batch]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_rating_a_movie_on_simkl_does_not_remove_the_show_elsewhere(config_base, monkeypatch, simkl, mode):
    movie, show = pair("tmdb")
    other = {**show, "title": "Other", "ids": {"tmdb": "9", "imdb": "tt0000009"}}
    simkl.shows = [simkl_row(show, 2), simkl_row(other, 3)]
    cfg, src, dst = feature_setup(config_base, monkeypatch, "ratings", list(simkl.index().values()), [show, other], mode)
    monkeypatch.setattr("cw_platform.orchestrator._pairs.record_health", lambda *a: None)
    removed = []
    for ops in (src, dst):
        monkeypatch.setattr(ops, "remove", lambda _cfg, items, **_kw: removed.extend(items) or {"ok": True, "count": len(removed)})
    Orchestrator(cfg).run()
    simkl.movies, simkl.stamp = [simkl_row(movie, 1)], "2026-02-01T00:00:00Z"
    src.index = simkl.index()
    Orchestrator(cfg).run()
    assert removed == []


def test_simkl_duplicates_of_the_same_kind_are_still_merged():
    movie, _show = pair("tmdb")
    rows = {"a": movie, "b": {**movie, "ids": {**movie["ids"], "plex": "9"}}}
    _ratings._dedupe_prefer_plex_id(rows)
    assert list(rows) == ["b"]


def test_ratings_saved_before_the_fix_are_read_from_simkl_once(simkl):
    movie, show = pair("tmdb")
    simkl.movies, simkl.shows = [simkl_row(movie, 1)], [simkl_row(show, 2)]
    simkl.index()
    saved = json.loads(simkl.path.read_text(encoding="utf-8"))
    saved.pop("schema")
    saved["items"].pop(canonical_key(show))
    simkl.path.write_text(json.dumps(saved), encoding="utf-8")
    simkl.calls = 0
    assert canonical_key(show) in simkl.index()
    assert simkl.calls == 3
    assert canonical_key(show) in simkl.index()
    assert simkl.calls == 3


def test_a_failed_read_keeps_the_old_file_marked_for_a_refresh(simkl):
    movie, show = pair("tmdb")
    simkl.movies, simkl.shows = [simkl_row(movie, 1)], [simkl_row(show, 2)]
    simkl.index()
    saved = json.loads(simkl.path.read_text(encoding="utf-8"))
    saved.pop("schema")
    saved["items"].pop(canonical_key(show))
    simkl.path.write_text(json.dumps(saved), encoding="utf-8")
    simkl.fail = True
    assert list(simkl.index()) == [canonical_key(movie)]
    simkl.fail = False
    assert canonical_key(show) in simkl.index()


@pytest.mark.parametrize("group,failed", [("movies", 0), ("shows", 1)])
def test_simkl_ratings_not_found_only_fails_its_own_kind(group, failed):
    rows: list[Any] = list(pair("tmdb"))
    confirmed, rejected = _ratings._partition_write_result(rows, {"not_found": {group: [{"ids": {"tmdb": 1412}}]}})
    assert rejected == [rows[failed]]
    assert confirmed == [rows[1 - failed]]


def test_simkl_ratings_not_found_in_another_group_still_fails_the_item():
    movie, _show = pair("tmdb")
    assert _ratings._partition_write_result([movie], {"not_found": {"shows": [{"ids": {"tmdb": 1412}}]}}) == ([], [movie])


def covered(monkeypatch, row, item):
    monkeypatch.setattr(_watchlist, "_history_cache_items", lambda: {f"{canonical_key(row)}@1": {"simkl_bucket": "movies" if row["type"] == "movie" else "shows", **row, "watched_at": WHEN}})
    monkeypatch.setattr(_watchlist, "_history_cover_load", lambda: {})
    pending, skipped = _watchlist._split_history_covered([item])
    assert len(pending) + len(skipped) == 1
    return bool(skipped)


@pytest.mark.parametrize("shared", SHARED)
def test_simkl_watchlist_skips_only_the_watched_title(monkeypatch, shared):
    movie, show = pair(shared)
    episode = {"type": "episode", "season": 1, "episode": 1, "show_ids": show["ids"], "ids": {}}
    assert not covered(monkeypatch, movie, show)
    assert not covered(monkeypatch, episode, movie)
    assert covered(monkeypatch, movie, movie)
    assert covered(monkeypatch, episode, show)


def test_simkl_watchlist_keeps_protecting_watched_titles_it_cannot_tell_apart(monkeypatch):
    movie, show = pair("tmdb")
    without_imdb = {**show, "ids": {"tmdb": "1412"}}
    anime = {**show, "ids": {**show["ids"], "mal": "5"}}
    same_imdb = {**show, "ids": {**show["ids"], "imdb": movie["ids"]["imdb"]}}
    for row in (without_imdb, anime, same_imdb, {**show, "simkl_bucket": "anime"}):
        assert covered(monkeypatch, row, movie)


def test_simkl_watchlist_confirms_only_the_returned_kind():
    movie, show = pair("tmdb")
    sigs = _watchlist._sigs_from_write_resp({"added": {"movies": [{"ids": {"tmdb": 1412}}]}})
    assert _watchlist._confirmed_items([movie, show], sigs) == [movie]
    assert _watchlist._confirmed_items([show], sigs) == [show]


def test_simkl_status_lists_confirm_only_the_returned_kind():
    rows = [{"key": canonical_key(row), "item": row, "ids": row["ids"], "bucket": bucket}
            for row, bucket in zip(pair("tmdb"), ("movies", "shows"))]
    body = {"added": {"movies": [{"ids": {"tmdb": 1412}, "status": "completed"}]}}
    confirmed, unresolved = _playlists._confirmed_from_response(body, rows, "completed")
    assert confirmed == ["tmdb:1412"]
    assert [row["hint"] for row in unresolved] == ["not_confirmed"]
    body["added"]["shows"] = [{"ids": {"tmdb": 1412}, "status": "watching"}]
    confirmed, unresolved = _playlists._confirmed_from_response(body, rows, "completed")
    assert confirmed == ["tmdb:1412"]
    assert [row["hint"] for row in unresolved] == ["status_rewritten:watching"]


@pytest.mark.parametrize("missing,failed", [
    ({"ids": {"tmdb": 1412}, "media_type": "show"}, "show"),
    ({"ids": {"tmdb": 1412}, "media_type": "movie"}, "movie"),
    ({"ids": {"tmdb": 1412, "imdb": "tt2193021"}}, "show"),
])
def test_flicklist_not_found_fails_the_right_item(missing, failed):
    sent = [(str(row["type"]), flicklist.write_ident(row) or {}) for row in pair("tmdb")]
    for rows in (sent, sent[::-1]):
        confirmed, unresolved, _rows, _counters = flicklist.classify_write(rows, {"added": 1, "not_found": [missing]})
        assert unresolved == [failed]
        assert len(confirmed) == 1 and failed not in confirmed


@pytest.mark.parametrize("shared", SHARED)
def test_crosswatch_watchlist_absence_is_checked_per_kind(monkeypatch, shared):
    movie, show = pair(shared)
    monkeypatch.setattr(cw_watchlist, "read_items_strict", lambda _adapter: {canonical_key(movie): movie})
    untyped = {key: value for key, value in movie.items() if key != "type"}
    assert cw_watchlist.absent_flags(None, [movie, show, untyped]) == [False, True, False]


class Store:
    def __init__(self):
        self.tomb = {"keys": {}}

    def load_tomb(self):
        return self.tomb

    def save_tomb(self, value):
        self.tomb = value


def blocked(monkeypatch, store, item, feature):
    monkeypatch.setattr(_pairs_blocklist, "load_unresolved_keys", lambda *a, **kw: set())
    monkeypatch.setattr(_pairs_blocklist, "load_blackbox_keys", lambda *a, **kw: set())
    return _pairs_blocklist.apply_blocklist(store, [dict(item)], dst="B", feature=feature, pair_key="A-B") == []


@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
@pytest.mark.parametrize("shared", SHARED)
@pytest.mark.parametrize("first", [0, 1])
def test_a_removed_title_blocks_only_its_own_kind(monkeypatch, feature, shared, first):
    rows = pair(shared)
    removed, other = rows[first], rows[1 - first]
    store = cast(Any, Store())
    add_keys_for_feature(store, lambda *a, **kw: None, feature, media_tombstone_tokens(removed), pair="A-B")
    assert blocked(monkeypatch, store, removed, feature)
    assert not blocked(monkeypatch, store, other, feature)
    add_keys_for_feature(store, lambda *a, **kw: None, feature, media_tombstone_tokens(other), pair="A-B")
    clear_items_for_feature(store, lambda *a, **kw: None, feature, [removed], pair="A-B")
    assert blocked(monkeypatch, store, other, feature)
    assert not blocked(monkeypatch, store, removed, feature)


@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
def test_blocks_saved_before_the_fix_still_work(monkeypatch, feature):
    _movie, show = pair("tvdb")
    store = cast(Any, Store())
    add_keys_for_feature(store, lambda *a, **kw: None, feature, ["tvdb:1412"], pair="A-B")
    assert blocked(monkeypatch, store, show, feature)


def test_a_rating_removed_by_the_old_bug_comes_back(config_base, monkeypatch):
    movie, show = pair("tmdb")
    cfg, src, dst = feature_setup(config_base, monkeypatch, "ratings", [movie], [movie], "two-way")
    monkeypatch.setattr("cw_platform.orchestrator._pairs.record_health", lambda *a: None)
    Orchestrator(cfg).run()
    add_keys_for_feature(StateStore(config_base), lambda *a, **kw: None, "ratings", media_tombstone_tokens(show),
                         pair=pair_feature_scope(cfg, cfg["pairs"][0], "ratings"))
    removed = []
    for ops in (src, dst):
        monkeypatch.setattr(ops, "remove", lambda _cfg, items, **_kw: removed.extend(items) or {"ok": True, "count": len(removed)})
    src.index = {canonical_key(row): row for row in (movie, show)}
    Orchestrator(cfg).run()
    assert [row["title"] for batch in dst.add_calls for row in batch] == [show["title"]]
    assert removed == []


def matcher_setup(config_base, monkeypatch, feature, source, target, mode):
    cfg, src, dst = feature_setup(config_base, monkeypatch, feature, source, target, mode)
    monkeypatch.setattr("cw_platform.orchestrator._pairs.record_health", lambda *a: None)
    if feature == "collection":
        cfg["pairs"][0]["features"][feature]["types"] = ["all"]
    changes = {"add": [], "remove": []}
    for ops in (src, dst):
        def write(_cfg, items, *, _ops=ops, _op, **_kw):
            rows = [dict(row) for row in items]
            changes[_op] += [(_ops.name(), row["title"]) for row in rows]
            for row in rows:
                if _op == "add":
                    _ops.index[canonical_key(row)] = row
                else:
                    _ops.index.pop(canonical_key(row), None)
            keys = [canonical_key(row) for row in rows]
            return {"ok": True, "count": len(rows), "confirmed_keys": keys}

        monkeypatch.setattr(ops, "add", partial(write, _op="add"))
        monkeypatch.setattr(ops, "remove", partial(write, _op="remove"))

    def sync():
        for rows in changes.values():
            rows.clear()
        assert Orchestrator(cfg).run()["ok"]
        return {op: sorted(rows) for op, rows in changes.items()}

    return sync, src, dst


def feature_row(row, feature):
    dates = {"ratings": {}, "watchlist": {}, "history": {"watched_at": WHEN}, "collection": {"collected_at": WHEN}}[feature]
    return {key: value for key, value in row.items() if feature == "ratings" or key not in ("rating", "rated_at")} | dates


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
@pytest.mark.parametrize("shared", SHARED)
@pytest.mark.parametrize("first", [0, 1])
def test_sync_adds_and_removes_each_kind_on_its_own(config_base, monkeypatch, mode, feature, shared, first):
    rows = [feature_row(row, feature) for row in pair(shared)]
    known, new = rows[first], rows[1 - first]
    other = {**rows[0], "title": "Other", "ids": {"tmdb": "9", "imdb": "tt0000009"}}
    sync, src, _dst = matcher_setup(config_base, monkeypatch, feature, [known, new, other], [known, other], mode)
    assert sync() == {"add": [("DST", new["title"])], "remove": []}
    assert sync() == {"add": [], "remove": []}
    src.index.pop(canonical_key(known))
    assert sync() == {"add": [], "remove": [("DST", known["title"])]}
    assert sync() == {"add": [], "remove": []}


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
@pytest.mark.parametrize("shared", SHARED)
@pytest.mark.parametrize("kind", [0, 1])
def test_same_title_with_other_ids_still_matches(config_base, monkeypatch, mode, feature, shared, kind):
    row = feature_row(pair(shared)[kind], feature)
    if (shared, feature, mode) == ("trakt", "ratings", "one-way"):
        pytest.skip("One-way ratings do not match on a Trakt ID alone")
    left = {**row, "ids": {shared: row["ids"][shared], "imdb": "tt0000001"}}
    right = {**row, "ids": {shared: row["ids"][shared], "simkl": "55"}}
    other = {**row, "title": "Other", "ids": {"tmdb": "9"}}
    sync, src, _dst = matcher_setup(config_base, monkeypatch, feature, [left, other], [right, other], mode)
    assert sync() == {"add": [], "remove": []}
    src.index.pop(canonical_key(left))
    assert sync() == {"add": [], "remove": [("DST", row["title"])]}


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("feature", ["watchlist", "ratings", "collection"])
def test_renamed_key_is_not_a_removal(config_base, monkeypatch, mode, feature):
    row = feature_row(pair("tvdb")[1], feature)
    tvdb_only = {**row, "ids": {"tvdb": row["ids"]["tvdb"]}}
    other = {**row, "title": "Other", "ids": {"tmdb": "9"}}
    sync, src, _dst = matcher_setup(config_base, monkeypatch, feature, [tvdb_only, other], [tvdb_only, other], mode)
    assert sync() == {"add": [], "remove": []}
    src.index.pop(canonical_key(tvdb_only))
    src.index[canonical_key(row)] = row
    assert sync() == {"add": [], "remove": []}


def page_state(monkeypatch, blocks):
    monkeypatch.setattr(watchlist_page, "_registry_sync_providers", lambda: list(blocks))
    monkeypatch.setattr(watchlist_page, "_load_hide_set", lambda: set())
    return {"providers": {
        name: {"watchlist": {"baseline": {"items": {canonical_key(row): row for row in rows}}}} for name, rows in blocks.items()
    }}


@pytest.mark.parametrize("shared", [*SHARED, "wetrakr", "slug"])
@pytest.mark.parametrize("apart", [False, True])
def test_watchlist_page_keeps_each_kind_on_its_own_row(monkeypatch, shared, apart):
    movie, show = pair(shared)
    state = page_state(monkeypatch, {"TRAKT": [movie], "SIMKL": [show]} if apart else {"TRAKT": [movie, show], "SIMKL": [movie, show]})
    rows = {row["title"]: row for row in watchlist_page.build_watchlist(state, False)}
    assert {title: row["type"] for title, row in rows.items()} == {movie["title"]: "movie", show["title"]: "tv"}
    assert rows[movie["title"]]["aliases"] == [canonical_key(movie)]
    assert rows[show["title"]]["aliases"] == [canonical_key(show)]
    assert rows[show["title"]]["sources"] == (["simkl"] if apart else ["simkl", "trakt"])


@pytest.mark.parametrize("shared", SHARED)
@pytest.mark.parametrize("kind", [0, 1])
def test_watchlist_page_still_groups_the_same_title(monkeypatch, shared, kind):
    row = pair(shared)[kind]
    left = {**row, "ids": {shared: row["ids"][shared], "imdb": row["ids"]["imdb"]}}
    right = {**row, "ids": {shared: row["ids"][shared], "simkl": "55"}}
    page, = watchlist_page.build_watchlist(page_state(monkeypatch, {"TRAKT": [left], "SIMKL": [right]}), False)
    assert page["sources"] == ["simkl", "trakt"]


@pytest.mark.parametrize("server", ["JELLYFIN", "EMBY"])
@pytest.mark.parametrize("shared", SHARED)
@pytest.mark.parametrize("target", [0, 1])
@pytest.mark.parametrize("order", [1, -1])
def test_media_server_delete_removes_only_that_kind(monkeypatch, tmp_path, server, shared, target, order):
    rows = [{**row, "ids": {shared: row["ids"][shared]}} for row in pair(shared)]
    favorites = [{"Id": row["title"], "Type": "Movie" if row["type"] == "movie" else "Series",
                  "ProviderIds": {shared.capitalize(): row["ids"][shared]}} for row in rows][::order]
    deleted = []
    monkeypatch.setattr(watchlist_page, "_jf_favorite_items", lambda *a: favorites)
    monkeypatch.setattr(watchlist_page, "_jf_delete", lambda base, path, headers, params=None: deleted.append(path.rsplit("/", 1)[-1]))
    monkeypatch.setattr(watchlist_page, "_forget_saved_items", lambda *a, **kw: None)
    state = page_state(monkeypatch, {server: [rows[target]]})
    cfg = {server.lower(): {"server": "http://media.test", "user_id": "u"}}
    result = watchlist_page.delete_watchlist_batch([canonical_key(rows[target])], server, state, cfg, state_path=tmp_path / "state.json")
    assert result["ok"] and result["deleted"] == 1
    assert deleted == [rows[target]["title"]]


def test_media_server_delete_ignores_the_same_number_from_another_catalog(monkeypatch):
    deleted = []
    monkeypatch.setattr(watchlist_page, "_jf_favorite_items", lambda *a: [{"Id": "x", "Type": "Movie", "ProviderIds": {"Tvdb": "88"}}])
    monkeypatch.setattr(watchlist_page, "_jf_delete", lambda *a, **kw: deleted.append(a))
    item = {"key": "tmdb:88", "type": "movie", "item": {"type": "movie", "ids": {"tmdb": "88"}}}
    with pytest.raises(RuntimeError):
        watchlist_page._delete_on_jellyfin_batch([item], {"server": "http://media.test", "user_id": "u"})
    assert deleted == []


def test_media_server_delete_without_a_known_type_still_finds_the_item(monkeypatch):
    deleted = []
    monkeypatch.setattr(watchlist_page, "_jf_favorite_items", lambda *a: [{"Id": "x", "Type": "Movie", "ProviderIds": {"Tvdb": "88"}}])
    monkeypatch.setattr(watchlist_page, "_jf_delete", lambda base, path, headers, params=None: deleted.append(path.rsplit("/", 1)[-1]))
    watchlist_page._delete_on_jellyfin_batch([{"key": "tvdb:88", "type": "tv", "item": {}}], {"server": "http://media.test", "user_id": "u"})
    assert deleted == ["x"]


FILM = {"type": "movie", "title": "Film", "year": 2001, "rating": 8, "rated_at": WHEN}


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
@pytest.mark.parametrize("anime_side", ["source", "target"])
def test_anime_film_still_matches_the_movie(config_base, monkeypatch, mode, feature, anime_side):
    film = feature_row({**FILM, "ids": {"imdb": "tt0000009", "tvdb": "9"}}, feature)
    anime = {**film, "type": "anime", "ids": {"tvdb": "9", "anilist": "77"}}
    other = {**film, "title": "Other", "ids": {"tmdb": "5"}}
    left, right = (anime, film) if anime_side == "source" else (film, anime)
    sync, src, _dst = matcher_setup(config_base, monkeypatch, feature, [left, other], [right, other], mode)
    assert sync() == {"add": [], "remove": []}
    src.index.pop(canonical_key(left))
    assert sync() == {"add": [], "remove": [("DST", "Film")]}
    assert sync() == {"add": [], "remove": []}


@pytest.mark.parametrize("removed,item", [("movie", "anime"), ("show", "anime"), ("anime", "movie"), ("anime", "show")])
def test_removal_mark_and_anime_match_both_ways(removed, item):
    ids = {"tvdb": "9"}
    marks = media_tombstone_tokens({"type": removed, "ids": ids})
    assert filter_with(cast(Any, None), [{"type": item, "ids": ids}], extra_block=marks) == []


def test_watchlist_page_groups_an_anime_film_with_the_movie(monkeypatch):
    film = {**FILM, "ids": {"tvdb": "9", "trakt": "8"}}
    page, = watchlist_page.build_watchlist(page_state(monkeypatch, {"TRAKT": [film], "ANILIST": [{**film, "type": "anime", "ids": {"tvdb": "9", "anilist": "77"}}]}), False)
    assert page["sources"] == ["anilist", "trakt"]


@pytest.mark.parametrize("extra,expected", [({}, ["Movie"]), ({"Tmdb": "5"}, None), ({"Tmdb": "5", "Imdb": "tt9"}, ["Movie"])])
def test_media_server_delete_of_an_anime_film(monkeypatch, extra, expected):
    favorites = [{"Id": "Series", "Type": "Series", "ProviderIds": {"Tvdb": "1", **{k: v for k, v in extra.items() if k == "Tmdb"}}},
                 {"Id": "Movie", "Type": "Movie", "ProviderIds": {"Tmdb": "5", "Imdb": "tt9"}}]
    deleted = []
    monkeypatch.setattr(watchlist_page, "_jf_favorite_items", lambda *a: favorites)
    monkeypatch.setattr(watchlist_page, "_jf_delete", lambda base, path, headers, params=None: deleted.append(path.rsplit("/", 1)[-1]))
    ids = {"tmdb": "5", **({"imdb": "tt9"} if "Imdb" in extra else {})}
    item = {"key": "tmdb:5#show", "type": "tv", "item": {"type": "anime", "ids": ids}}
    cfg = {"server": "http://media.test", "user_id": "u"}
    if expected is None:
        with pytest.raises(RuntimeError):
            watchlist_page._delete_on_jellyfin_batch([item], cfg)
        assert deleted == []
    else:
        watchlist_page._delete_on_jellyfin_batch([item], cfg)
        assert deleted == expected


@pytest.mark.parametrize("key,row,absent", [
    ("tvdb:7", {"title": "S"}, [False, False]),
    ("tmdb:7#show", {"title": "S"}, [True, False]),
    ("tvdb:7", {"title": "S", "type": "tv"}, [True, False]),
    ("tvdb:7", {"title": "S", "type": "movie"}, [False, True]),
])
def test_crosswatch_saved_row_without_a_type_is_not_a_movie(tmp_path, key, row, absent):
    name = key.split(":")[0]
    (tmp_path / "watchlist.json").write_text(json.dumps({"ts": 1, "items": {key: {**row, "ids": {name: "7"}}}}), encoding="utf-8")
    adapter = SimpleNamespace(cfg=SimpleNamespace(base_path=tmp_path), config={})
    assert cw_watchlist.absent_flags(adapter, [{"type": kind, "ids": {name: "7"}} for kind in ("movie", "show")]) == absent


def test_crosswatch_delete_without_a_known_type_is_not_guessed(tmp_path, monkeypatch):
    (tmp_path / "watchlist.json").write_text(json.dumps({"ts": 1, "items": {"imdb:tt1": {"type": "movie", "title": "M", "ids": {"imdb": "tt1", "tvdb": "7"}}}}), encoding="utf-8")
    monkeypatch.setattr(watchlist_page, "build_config_view", lambda cfg, sel: cfg)
    monkeypatch.setattr(watchlist_page, "_forget_saved_items", lambda *a, **kw: None)
    items = {"tvdb:7": {"title": "M", "ids": {"tvdb": "7"}}}
    state = {"providers": {"CROSSWATCH": {"watchlist": {"baseline": {"items": items}}}}}
    result = watchlist_page.delete_watchlist_batch(["tvdb:7"], "CROSSWATCH", state, {"crosswatch": {"root_dir": str(tmp_path), "connected": True}})
    assert result["ok"] is False
    assert list(items) == ["tvdb:7"]


@pytest.mark.parametrize("feature", ["watchlist", "collection", "ratings", "history"])
def test_removed_show_does_not_release_a_blocked_movie(monkeypatch, feature):
    movie = {"type": "movie", "title": "M", "ids": {"tvdb": "1412"}}
    store = cast(Any, Store())
    add_keys_for_feature(store, lambda *a, **kw: None, feature, media_tombstone_tokens({"type": "show", "ids": {"tvdb": "1412"}}), pair="p")
    monkeypatch.setattr(_pairs_blocklist, "load_unresolved_keys", lambda *a, **kw: set())
    for keys, left in (({"tvdb:1412"}, []), (set(), [movie])):
        monkeypatch.setattr(_pairs_blocklist, "load_blackbox_keys", lambda *a, _keys=keys, **kw: _keys)
        assert _pairs_blocklist.apply_blocklist(store, [movie], dst="DST", feature=feature, pair_key="p") == left


@pytest.mark.parametrize("bucket,skipped", [("anime", True), (None, True), ("shows", False)])
def test_simkl_saved_cover_keeps_anime_protected(monkeypatch, bucket, skipped):
    movie, show = pair("tmdb")
    row = {key: value for key, value in {**show, "simkl_bucket": bucket}.items() if value}
    saved = json.loads(json.dumps(_watchlist._cover_row(row)))
    monkeypatch.setattr(_watchlist, "_history_cache_items", lambda: {})
    monkeypatch.setattr(_watchlist, "_history_cover_load", lambda: {canonical_key(show): saved})
    assert bool(_watchlist._split_history_covered([movie])[1]) is skipped


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
@pytest.mark.parametrize("shared", ["tvdb", "trakt"])
@pytest.mark.parametrize("listed", [False, True])
def test_removed_movie_leaves_the_anime_series(config_base, monkeypatch, mode, feature, shared, listed):
    movie, show = (feature_row(row, feature) for row in pair(shared))
    anime = {**show, "type": "anime", "ids": {"anilist": "7", shared: "1412", **({} if shared == "tvdb" else {"tvdb": show["ids"]["tvdb"]})}}
    other = {**movie, "title": "Other", "ids": {"tmdb": "5"}}
    far = {**movie, "ids": {"imdb": movie["ids"]["imdb"], shared: "1412"}}
    sync, src, dst = matcher_setup(config_base, monkeypatch, feature, [movie, show, other], [*([far] if listed else []), anime, other], mode)
    sync()
    sync()
    src.index.pop(canonical_key(movie))
    sync()
    sync()
    assert show["title"] in {row["title"] for row in dst.index.values()}
    assert show["title"] in {row["title"] for row in src.index.values()}
    if listed:
        assert movie["title"] not in {row["title"] for row in dst.index.values()}


@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
@pytest.mark.parametrize("order", [1, -1])
@pytest.mark.parametrize("title,year,removed", [("movie", 1989, "movie"), ("show", 2012, "show"), ("Shingeki", 2012, "show"), ("Shingeki", None, None)])
def test_removed_anime_never_removes_the_other_kind(config_base, monkeypatch, feature, order, title, year, removed):
    movie, show = (feature_row(row, feature) for row in pair("tvdb"))
    titles = {"movie": movie["title"], "show": show["title"]}
    anime = {**show, "type": "anime", "title": titles.get(title, title), "year": year, "ids": {"anilist": "7", "tvdb": "1412"}}
    other = {**movie, "title": "Other", "ids": {"tmdb": "5"}}
    sync, src, _dst = matcher_setup(config_base, monkeypatch, feature, [anime, other], [*[movie, show][::order], other], "one-way")
    assert sync() == {"add": [], "remove": []}
    src.index.pop(canonical_key(anime))
    assert sync() == {"add": [], "remove": [("DST", titles[removed])] if removed else []}


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("order", [1, -1])
@pytest.mark.parametrize("anime_side", ["source", "target"])
def test_anime_rating_is_compared_with_the_show(config_base, monkeypatch, mode, order, anime_side):
    movie, show = pair("tvdb")
    show["rating"] = 5
    anime = {**show, "type": "anime", "ids": {"anilist": "7", "tvdb": "1412"}}
    both = [movie, show][::order]
    left, right = ([movie, anime][::order], both) if anime_side == "source" else (both, [movie, anime][::order])
    sync, _src, _dst = matcher_setup(config_base, monkeypatch, "ratings", left, right, mode)
    assert sync() == {"add": [], "remove": []}
    assert sync() == {"add": [], "remove": []}


@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
@pytest.mark.parametrize("order", [1, -1])
@pytest.mark.parametrize("far_ids", [("tmdb", "tvdb"), ("imdb", "tvdb")])
def test_removed_anime_series_is_not_added_back(config_base, monkeypatch, feature, order, far_ids):
    movie, show = (feature_row(row, feature) for row in pair("tvdb"))
    far = {**movie, "ids": {name: movie["ids"][name] for name in far_ids}}
    anime = {**show, "type": "anime", "ids": {"anilist": "7", "tvdb": "1412"}}
    other = {**movie, "title": "Other", "ids": {"tmdb": "5"}}
    sync, _src, dst = matcher_setup(config_base, monkeypatch, feature, [*[movie, show][::order], other], [*[far, anime][::order], other], "two-way")
    assert sync() == {"add": [], "remove": []}
    dst.index.pop(canonical_key(anime))
    assert sync() == {"add": [], "remove": [("SRC", show["title"])]}
    assert sync() == {"add": [], "remove": []}


@pytest.mark.parametrize("feature", ["watchlist", "ratings", "history", "collection"])
def test_anime_film_listed_twice_keeps_the_movie(config_base, monkeypatch, feature):
    film = feature_row({**FILM, "ids": {"tmdb": "10", "imdb": "tt0000009", "tvdb": "9"}}, feature)
    anime = {**film, "type": "anime", "ids": {"anilist": "77", "imdb": "tt0000009", "tvdb": "9"}}
    other = {**film, "title": "Other", "ids": {"tmdb": "5"}}
    sync, _src, dst = matcher_setup(config_base, monkeypatch, feature, [film, other], [film, anime, other], "two-way")
    assert sync() == {"add": [], "remove": []}
    dst.index.pop(canonical_key(anime))
    assert sync() == {"add": [], "remove": []}
    assert sync() == {"add": [], "remove": []}


@pytest.mark.parametrize("order", [1, -1])
def test_newer_movie_rating_does_not_hold_back_the_anime(config_base, monkeypatch, order):
    movie, show = pair("tvdb")
    movie["rated_at"] = "2026-03-01T00:00:00Z"
    anime = {**show, "type": "anime", "rating": 9, "rated_at": "2026-02-01T00:00:00Z", "ids": {"anilist": "7", "tvdb": "1412"}}
    sync, _src, _dst = matcher_setup(config_base, monkeypatch, "ratings", [movie, anime][::order], [movie, show][::order], "one-way")
    assert sync() == {"add": [("DST", show["title"])], "remove": []}


def anime_pair():
    film = {"type": "movie", "title": "Film", "year": 2001, "ids": {"tmdb": "101", "imdb": "tt0000101", "tvdb": "102"}}
    series = {"type": "show", "title": "Series", "year": 2010, "ids": {"tmdb": "201", "imdb": "tt0000201", "tvdb": "102"}}
    film_anime = {**film, "type": "anime", "title": "Eiga", "ids": {"anilist": "9101", **film["ids"]}}
    series_anime = {**series, "type": "anime", "title": "Shirizu", "ids": {"anilist": "9201", **series["ids"]}}
    return film, series, film_anime, series_anime


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("order", [1, -1])
@pytest.mark.parametrize("series_type", ["show", "anime", "number only"])
def test_anime_film_and_series_on_one_provider_stay_two_titles(config_base, monkeypatch, mode, order, series_type):
    film, series, film_anime, series_anime = anime_pair()
    far = {"show": series, "anime": series_anime, "number only": {**series, "ids": {"tvdb": "102"}}}[series_type]
    other = {"type": "movie", "title": "Other", "year": 1999, "ids": {"tmdb": "5"}}
    sync, src, dst = matcher_setup(config_base, monkeypatch, "watchlist", [film, series, other][::order], [film_anime, far, other][::order], mode)
    assert sync() == {"add": [], "remove": []}
    src.index.pop(canonical_key(series))
    assert sync() == {"add": [], "remove": [("DST", far["title"])]}
    assert sync() == {"add": [], "remove": []}
    assert {row["title"] for row in dst.index.values()} == {"Eiga", "Other"}
    assert {row["title"] for row in src.index.values()} == {"Film", "Other"}


def test_removed_anime_film_with_two_equal_numbers_is_not_added_back(config_base, monkeypatch):
    film, _series, film_anime, series_anime = anime_pair()
    film_anime["ids"].pop("imdb")
    series_anime["ids"].pop("imdb")
    other = {"type": "movie", "title": "Other", "year": 1999, "ids": {"tmdb": "5"}}
    sync, _src, dst = matcher_setup(config_base, monkeypatch, "watchlist", [film, other], [film_anime, series_anime, other], "two-way")
    assert sync() == {"add": [("SRC", "Shirizu")], "remove": []}
    dst.index.pop(canonical_key(film_anime))
    assert sync() == {"add": [], "remove": [("SRC", "Film")]}
    assert sync() == {"add": [], "remove": []}


@pytest.mark.parametrize("number,rows", [("102", 2), ("999", 1)])
def test_merged_anime_rows_are_only_split_beside_a_movie(number, rows):
    film, series, _film_anime, series_anime = anime_pair()
    movie = {**film, "ids": {**film["ids"], "tvdb": number}}
    merged = canonicalize_index([series, {**series_anime, "ids": {"anilist": "9201", "tvdb": "102"}}], feature="watchlist")
    assert len(merged) == 1
    assert all(MERGED_FIELD not in minimal(row) for row in merged.values())
    left, right = split_merged_rows(({canonical_key(movie): movie}, merged))
    assert len(left) == 1 and len(right) == rows
    assert not any(MERGED_FIELD in row for row in right.values()) or rows == 1


@pytest.mark.parametrize("row,kind", [
    ({"ids": {"tvdb": "102", "imdb": "tt0000101"}}, "movie"),
    ({"ids": {"tvdb": "102", "tmdb": "101"}}, "movie"),
    ({"ids": {"tvdb": "102", "imdb": "tt0000201"}}, "show"),
    ({"ids": {"tvdb": "102"}, "title": "Film"}, "movie"),
    ({"ids": {"tvdb": "102"}, "title": "Eiga", "year": 2010}, "show"),
    ({"ids": {"tvdb": "102"}, "title": "Eiga"}, "anime"),
    ({"ids": {"tvdb": "7"}, "title": "Film"}, "anime"),
])
def test_anime_type_beside_a_movie_with_the_same_number(row, kind):
    film = anime_pair()[0]
    anime = {"type": "anime", **row}

    @with_anime_kinds
    def run():
        learn_anime_kinds({"film": film}, {"anime": anime})
        return match_type(anime), match_type(film)

    assert run() == (kind, "movie")
    assert match_type(anime) == "anime"
