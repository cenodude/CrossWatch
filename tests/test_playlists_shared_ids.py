# tests/test_playlists_shared_ids.py
# Playlist rulesets, preserve order and seasons match titles on any shared id
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

from cw_platform import playlists_runner as R
from cw_platform.id_map import canonical_key
from cw_platform.playlists import BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID, PlaylistItem, PlaylistResource, PlaylistSnapshot

TMDB = {"tt0120791": "6435", "tt0137523": "550"}


def imdb_movie(imdb: str, title: str) -> dict[str, Any]:
    return {"type": "movie", "title": title, "ids": {"imdb": imdb}}


class Ops:
    def __init__(self, name: str, playlists: dict[str, list[dict[str, Any]]], *, stores_tmdb: bool = False) -> None:
        self.name, self.playlists, self.stores_tmdb = name, playlists, stores_tmdb
        self.calls: list[tuple[str, str, list[str]]] = []

    def _resource(self, pid: str) -> PlaylistResource:
        return PlaylistResource(provider=self.name, id=pid, name=pid, can_read=True, can_add=True, can_remove=True, can_reorder=True)

    def list_playlist_resources(self, cfg: Any, *, instance: Any = None) -> list[PlaylistResource]:
        return [self._resource(pid) for pid in self.playlists]

    def get_playlist_snapshot(self, cfg: Any, playlist_id: Any, *, instance: Any = None) -> PlaylistSnapshot:
        rows = self.playlists[str(playlist_id)]
        return PlaylistSnapshot(resource=self._resource(str(playlist_id)), items=[PlaylistItem.from_media(m, position=i) for i, m in enumerate(rows)])

    def create_playlist(self, *_args: Any, **_kwargs: Any) -> PlaylistResource:
        return self._resource("new")

    def _stored(self, item: dict[str, Any]) -> dict[str, Any]:
        ids = dict(item.get("ids") or {})
        if self.stores_tmdb and ids.get("imdb") in TMDB:
            ids["tmdb"] = TMDB[ids["imdb"]]
        return {**item, "ids": ids}

    def add_playlist_items(self, cfg: Any, playlist_id: Any, items: Any, *, instance: Any = None, dry_run: bool = False) -> dict[str, Any]:
        keys = [canonical_key(x) for x in items]
        self.calls.append(("add", str(playlist_id), keys))
        self.playlists[str(playlist_id)].extend(self._stored(dict(x)) for x in items)
        return {"ok": True, "count": len(keys), "unresolved": [], "confirmed_keys": keys}

    def remove_playlist_items(self, cfg: Any, playlist_id: Any, items: Any, *, instance: Any = None, dry_run: bool = False) -> dict[str, Any]:
        keys = [canonical_key(x) for x in items]
        self.calls.append(("remove", str(playlist_id), keys))
        rows = self.playlists[str(playlist_id)]
        self.playlists[str(playlist_id)] = [x for x in rows if canonical_key(x) not in keys]
        return {"ok": True, "count": len(rows) - len(self.playlists[str(playlist_id)]), "unresolved": [], "confirmed_keys": keys}

    def reorder_playlist_items(self, cfg: Any, playlist_id: Any, ordered_keys: Any, *, instance: Any = None, dry_run: bool = False) -> dict[str, Any]:
        self.calls.append(("reorder", str(playlist_id), list(ordered_keys)))
        order = {k: i for i, k in enumerate(ordered_keys)}
        self.playlists[str(playlist_id)].sort(key=lambda m: order.get(canonical_key(m), 10**9))
        return {"ok": True, "count": len(ordered_keys), "reordered": len(ordered_keys)}


def ruleset_mapping() -> dict[str, Any]:
    return {
        "id": "MAP-IDS",
        "ruleset_id": BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID,
        "enabled": True,
        "source": {"provider": "PLEX", "instance": "default", "playlist_id": "S", "endpoint_id": "EP-S"},
        "targets": [{"provider": "TMDB", "instance": "default", "playlist_id": "T", "endpoint_id": "EP-T"}],
    }


def direct_mapping(order: str = "preserve") -> dict[str, Any]:
    return {
        "id": "MAP-DIRECT",
        "source": {"provider": "PLEX", "instance": "default", "playlist_id": "S"},
        "target": {"provider": "TMDB", "instance": "default", "playlist_id": "T"},
        "targets": [{"provider": "TMDB", "instance": "default", "playlist_id": "T"}],
        "membership": "managed_only",
        "order": order,
        "enabled": True,
    }


CFG: dict[str, Any] = {"runtime": {}, "playlists": {"endpoints": [], "mappings": [], "rulesets": []}}


def test_bidirectional_ruleset_keeps_a_title_the_target_stores_under_another_id(config_base: Any) -> None:
    source = Ops("PLEX", {"S": [imdb_movie("tt0120791", "Practical Magic")]})
    target = Ops("TMDB", {"T": []}, stores_tmdb=True)
    providers = {"PLEX": source, "TMDB": target}

    first = R.run_mapping(CFG, ruleset_mapping(), providers=providers)
    plan = R.preview_mapping(CFG, ruleset_mapping(), providers=providers)

    assert first["added"] == 1
    assert plan["planned_additions"] == 0 and plan["planned_removals"] == 0
    assert source.playlists["S"] == [imdb_movie("tt0120791", "Practical Magic")]


def test_bidirectional_ruleset_state_from_before_the_update_does_not_remove_anything(config_base: Any) -> None:
    source = Ops("PLEX", {"S": [imdb_movie("tt0120791", "Practical Magic")]})
    target = Ops("TMDB", {"T": [{"type": "movie", "title": "Practical Magic", "ids": {"tmdb": "6435", "imdb": "tt0120791"}}]})
    R._save_state_entry(ruleset_mapping(), {
        "last_success": {"source_keys": ["imdb:tt0120791"], "target_keys": ["tmdb:6435"]},
        "assignments": {
            "imdb:tt0120791": {"endpoint_id": "EP-T", "managed": True, "item": imdb_movie("tt0120791", "Practical Magic")},
            "tmdb:6435": {"endpoint_id": "EP-T", "managed": True, "item": {"type": "movie", "title": "Practical Magic", "ids": {"tmdb": "6435"}}},
        },
    })

    plan = R.preview_mapping(CFG, ruleset_mapping(), providers={"PLEX": source, "TMDB": target})

    assert plan["planned_additions"] == 0 and plan["planned_removals"] == 0


def test_bidirectional_ruleset_removal_at_the_source_reaches_the_target(config_base: Any) -> None:
    source = Ops("PLEX", {"S": [imdb_movie("tt0120791", "Practical Magic")]})
    target = Ops("TMDB", {"T": []}, stores_tmdb=True)
    providers = {"PLEX": source, "TMDB": target}
    R.run_mapping(CFG, ruleset_mapping(), providers=providers)
    source.playlists["S"].clear()

    res = R.run_mapping(CFG, ruleset_mapping(), providers=providers)

    assert res["removed"] == 1
    assert target.playlists["T"] == [] and source.playlists["S"] == []


def test_preserve_order_reorders_titles_the_target_stores_under_another_id(config_base: Any) -> None:
    movies = [imdb_movie("tt0120791", "Practical Magic"), imdb_movie("tt0137523", "Fight Club")]
    source = Ops("PLEX", {"S": list(movies)})
    target = Ops("TMDB", {"T": []}, stores_tmdb=True)
    providers = {"PLEX": source, "TMDB": target}
    R.run_mapping(CFG, direct_mapping(), providers=providers)
    source.playlists["S"].reverse()

    res = R.run_mapping(CFG, direct_mapping(), providers=providers)

    assert res["added"] == 0 and res["removed"] == 0
    assert target.calls[-1] == ("reorder", "T", ["tmdb:550", "tmdb:6435"])
    assert [m["title"] for m in target.playlists["T"]] == ["Fight Club", "Practical Magic"]


def test_season_matches_on_any_show_id(config_base: Any) -> None:
    season = {"type": "season", "season": 1, "title": "PLUTO", "ids": {}, "show_ids": {"imdb": "tt26737616"}}
    stored = {**season, "show_ids": {"tmdb": "91997", "imdb": "tt26737616"}}
    source = Ops("PLEX", {"S": [season]})
    target = Ops("TMDB", {"T": [stored]})
    R.save_baseline(direct_mapping("ignore"), {"imdb:tt26737616#season:1"})

    plan, _ctx = R.build_plan(CFG, direct_mapping("ignore"), providers={"PLEX": source, "TMDB": target})
    assert plan.additions == []

    source.playlists["S"].clear()
    plan, _ctx = R.build_plan(CFG, direct_mapping("ignore"), providers={"PLEX": source, "TMDB": target})
    assert plan.removals == ["tmdb:91997#season:1"]


class KeepAll:
    preview = False

    def filter(self, _feature: str, _provider: str, _instance: Any, _operation: str, items: list[dict[str, Any]], **_kwargs: Any) -> list[dict[str, Any]]:
        return list(items)


def test_interactive_ruleset_removal_keeps_the_shared_key(config_base: Any) -> None:
    source = Ops("PLEX", {"S": [imdb_movie("tt0120791", "Practical Magic")]})
    target = Ops("TMDB", {"T": []}, stores_tmdb=True)
    providers = {"PLEX": source, "TMDB": target}
    R.run_mapping(CFG, ruleset_mapping(), providers=providers)
    source.playlists["S"].clear()

    res = R.run_mapping(CFG, ruleset_mapping(), providers=providers, interactive=KeepAll())
    again = R.preview_mapping(CFG, ruleset_mapping(), providers=providers)

    assert res["removed"] == 1 and target.playlists["T"] == []
    assert again["planned_additions"] == 0 and again["planned_removals"] == 0


def test_movie_never_matches_a_season_that_shares_its_number(config_base: Any) -> None:
    movie = {"type": "movie", "title": "Movie", "ids": {"tmdb": "100"}}
    season = {"type": "season", "season": 1, "title": "Show", "ids": {"tmdb": "100"}, "show_ids": {"tmdb": "200"}}
    source = Ops("PLEX", {"S": [movie]})
    target = Ops("TMDB", {"T": [season]})
    R._save_state_entry(ruleset_mapping(), {
        "last_success": {"source_keys": ["tmdb:200#season:1"], "target_keys": ["tmdb:200#season:1"]},
        "assignments": {"tmdb:200#season:1": {"endpoint_id": "EP-T", "managed": False}},
    })

    plan = R.preview_mapping(CFG, ruleset_mapping(), providers={"PLEX": source, "TMDB": target})
    assert plan["planned_additions"] == 1 and plan["planned_removals"] == 0

    source.playlists["S"].clear()
    R._save_state_entry(ruleset_mapping(), {
        "last_success": {"source_keys": ["tmdb:100"], "target_keys": ["tmdb:200#season:1"]},
        "assignments": {"tmdb:100": {"endpoint_id": "EP-T", "managed": True}},
    })
    R.run_mapping(CFG, ruleset_mapping(), providers={"PLEX": source, "TMDB": target})
    assert target.playlists["T"] == [season]


def test_two_target_rows_of_one_title_do_not_return_to_the_source(config_base: Any) -> None:
    source = Ops("PLEX", {"S": [imdb_movie("tt0120791", "Practical Magic")]})
    target = Ops("TMDB", {"T": [imdb_movie("tt0120791", "Practical Magic"),
                                {"type": "movie", "title": "Practical Magic", "ids": {"tmdb": "6435", "imdb": "tt0120791"}}]})
    providers = {"PLEX": source, "TMDB": target}
    R.run_mapping(CFG, ruleset_mapping(), providers=providers)
    source.playlists["S"].clear()

    R.run_mapping(CFG, ruleset_mapping(), providers=providers)
    R.run_mapping(CFG, ruleset_mapping(), providers=providers)

    assert source.playlists["S"] == []


def test_preserve_order_keeps_duplicate_entries_with_the_same_ids(config_base: Any) -> None:
    a = {"type": "movie", "title": "A", "ids": {"tmdb": "1"}}
    b = {"type": "movie", "title": "B", "ids": {"tmdb": "2"}}
    source = Ops("PLEX", {"S": [a, a, b]})
    target = Ops("TMDB", {"T": [a, a, b]})

    plan, _ctx = R.build_plan(CFG, direct_mapping(), providers={"PLEX": source, "TMDB": target})

    assert plan.target_order == ["tmdb:1", "tmdb:1", "tmdb:2"]
    assert plan.reorder_count == 0


def test_saved_movie_never_translates_to_a_show_with_the_same_trakt_number(config_base: Any) -> None:
    show = {"type": "show", "title": "Show", "ids": {"tmdb": "200", "trakt": "42"}}
    source = Ops("PLEX", {"S": []})
    target = Ops("TMDB", {"T": [show]})
    R._save_state_entry(ruleset_mapping(), {
        "last_success": {"source_keys": ["trakt:42"], "target_keys": ["tmdb:200#show"]},
        "assignments": {"trakt:42": {"endpoint_id": "EP-T", "managed": True, "item": {"type": "movie", "title": "Movie", "ids": {"trakt": "42"}}}},
    })

    R.run_mapping(CFG, ruleset_mapping(), providers={"PLEX": source, "TMDB": target})

    assert target.playlists["T"] == [show]


def test_server_local_ids_never_match_titles(config_base: Any) -> None:
    source = Ops("PLEX", {"S": [{"type": "movie", "title": "A", "ids": {"tmdb": "1", "plex": "100"}}]})
    target = Ops("TMDB", {"T": [{"type": "movie", "title": "B", "ids": {"tmdb": "2", "plex": "100"}}]})

    plan = R.preview_mapping(CFG, ruleset_mapping(), providers={"PLEX": source, "TMDB": target})

    assert plan["planned_additions"] == 1


def test_preserve_order_keeps_duplicate_entries_stored_under_another_id(config_base: Any) -> None:
    a, b = imdb_movie("tt0120791", "Practical Magic"), imdb_movie("tt0137523", "Fight Club")
    stored = Ops("TMDB", {}, stores_tmdb=True)
    source = Ops("PLEX", {"S": [a, a, b]})
    target = Ops("TMDB", {"T": [stored._stored(a), stored._stored(a), stored._stored(b)]})

    plan, _ctx = R.build_plan(CFG, direct_mapping(), providers={"PLEX": source, "TMDB": target})

    assert plan.target_order == ["tmdb:6435", "tmdb:6435", "tmdb:550"]
    assert plan.reorder_count == 0


def test_preserve_order_counts_one_title_listed_under_two_ids_once(config_base: Any) -> None:
    a_imdb = imdb_movie("tt0120791", "Practical Magic")
    a_tmdb = {"type": "movie", "title": "Practical Magic", "ids": {"tmdb": "6435", "imdb": "tt0120791"}}
    b = {"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550", "imdb": "tt0137523"}}
    source = Ops("PLEX", {"S": [a_imdb, a_tmdb, b]})
    target = Ops("TMDB", {"T": [a_tmdb, b]})

    plan, _ctx = R.build_plan(CFG, direct_mapping(), providers={"PLEX": source, "TMDB": target})

    assert plan.target_order == ["tmdb:6435", "tmdb:550"]
    assert plan.reorder_count == 0
