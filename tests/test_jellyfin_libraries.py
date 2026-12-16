# /tests/test_jellyfin_libraries.py
# Jellyfin library membership lookups.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace

import pytest

from cw_platform.log_context import log_run_id
from providers.sync.jellyfin import _common as common, _libraries as libraries

FOLDERS = [
    {"ItemId": "films", "Name": "Films", "CollectionType": "movies", "Locations": ["/media/movies"]},
    {"ItemId": "series", "Name": "Series", "CollectionType": "tvshows", "Locations": ["/media/tv-1080p"]},
    {"ItemId": "series2", "Name": "Series2", "CollectionType": "tvshows", "Locations": ["/media/tv/"]},
    {"ItemId": "boxsets", "Name": "Collections", "CollectionType": "boxsets", "Locations": ["/config/data/collections"]},
]
class Server:
    def __init__(self, *, admin=True, folders=None, ancestors=None):
        self.admin = admin
        self.folders = list(FOLDERS if folders is None else folders)
        self.ancestors = dict(ancestors or {})
        self.calls = []

    def get(self, path, params=None):
        params = dict(params or {})
        self.calls.append((path, params))
        if path == "/Library/VirtualFolders":
            return SimpleNamespace(status_code=200 if self.admin else 403, json=lambda: list(self.folders))
        if path.endswith("/Ancestors"):
            iid = path.split("/")[2]
            if iid not in self.ancestors:
                return SimpleNamespace(status_code=503, json=lambda: None)
            body = [{"Id": self.ancestors[iid], "Type": "CollectionFolder"}, {"Id": "root", "Type": "UserRootFolder"}]
            return SimpleNamespace(status_code=200, json=lambda: body)
        raise AssertionError(path)


def adapter(server, **cfg):
    return SimpleNamespace(client=server, config={"_cw_pair_scope": "pair-a"}, cfg=SimpleNamespace(**{
        "server": "http://jellyfin", "user_id": "user", "access_token": "token",
        "targeted_lookup": True, "strict_id_matching": False, **cfg,
    }))


def test_admin_matches_paths_on_folder_boundaries_without_ancestors():
    server = Server()
    ad = adapter(server)
    assert libraries.adapter_library_of(ad, {"Id": "a", "Path": "/media/tv-1080p/Show/S01E01.mkv"}) == "series"
    assert libraries.adapter_library_of(ad, {"Id": "b", "Path": "/media/tv/Show/S02E01.mkv"}) == "series2"
    assert libraries.adapter_library_of(ad, {"Id": "c", "Path": "/MEDIA/movies/Film (2020)/Film.mkv"}) == "films"
    assert [path for path, _ in server.calls] == ["/Library/VirtualFolders"]


def test_normal_user_uses_ancestors_once_per_item():
    server = Server(admin=False, ancestors={"a": "series2"})
    ad = adapter(server)
    for _ in range(3):
        assert libraries.adapter_library_of(ad, {"Id": "a", "Path": "/media/tv/Show/S02E01.mkv"}) == "series2"
    assert [path for path, _ in server.calls] == ["/Library/VirtualFolders", "/Items/a/Ancestors"]


def test_failed_ancestors_are_not_remembered():
    server = Server(admin=False)
    ad = adapter(server)
    with pytest.raises(libraries.LibraryLookupError):
        libraries.adapter_library_of(ad, {"Id": "a"})
    server.ancestors["a"] = "films"
    assert libraries.adapter_library_of(ad, {"Id": "a"}) == "films"


def test_new_library_rereads_folders_once():
    server = Server(folders=FOLDERS[:1], ancestors={"c": "series2"})
    ad = adapter(server)
    assert libraries.adapter_library_of(ad, {"Id": "a", "Path": "/media/movies/Film/Film.mkv"}) == "films"
    server.folders = list(FOLDERS)
    assert libraries.adapter_library_of(ad, {"Id": "c", "Path": "/media/tv/Show/S01E01.mkv"}) == "series2"
    assert libraries.adapter_library_of(ad, {"Id": "d", "Path": "/media/tv/Other/S01E01.mkv"}) == "series2"
    assert [path for path, _ in server.calls] == ["/Library/VirtualFolders", "/Items/c/Ancestors", "/Library/VirtualFolders"]


def test_unmatched_path_rereads_folders_only_once_per_library():
    server = Server(folders=FOLDERS[:1], ancestors={"c": "series2", "d": "series2"})
    ad = adapter(server)
    assert libraries.adapter_library_of(ad, {"Id": "c", "Path": "/media/tv/Show/S01E01.mkv"}) == "series2"
    assert libraries.adapter_library_of(ad, {"Id": "d", "Path": "/media/tv/Other/S01E01.mkv"}) == "series2"
    assert [path for path, _ in server.calls].count("/Library/VirtualFolders") == 2


def test_shared_folder_is_ambiguous_and_uses_ancestors():
    folders = FOLDERS + [{"ItemId": "kids", "Locations": ["/media/movies"]}]
    server = Server(folders=folders, ancestors={"a": "kids"})
    assert libraries.adapter_library_of(adapter(server), {"Id": "a", "Path": "/media/movies/Film/Film.mkv"}) == "kids"


def test_read_parents_admin_reads_once_and_labels_by_path():
    server = Server()
    parents, label = common.jf_read_parents(adapter(server), set())
    assert parents == [None] and label is not None
    assert label({"Id": "a", "Path": "/media/movies/Film/Film.mkv"}) == "films"


def test_read_parents_normal_user_reads_once_without_views():
    server = Server(admin=False)
    parents, label = common.jf_read_parents(adapter(server), set())
    assert parents == [None] and label is None
    assert [path for path, _ in server.calls] == ["/Library/VirtualFolders"]


def test_read_parents_keeps_selected_libraries_without_calls():
    server = Server()
    assert common.jf_read_parents(adapter(server), {"series", "films"}) == (["films", "series"], None)
    assert server.calls == []


@pytest.mark.parametrize("admin", [True, False])
@pytest.mark.parametrize("library,expected", [("films", "movie"), ("series", None)])
def test_known_item_id_is_accepted_inside_whitelist(admin, library, expected):
    server = Server(admin=admin, ancestors={"movie": library})
    row = {"Id": "movie", "Type": "Movie", "Name": "Film", "ProviderIds": {"Tmdb": "1"},
           "Path": "/media/movies/Film/Film.mkv" if library == "films" else "/media/tv-1080p/Film.mkv"}
    get = server.get

    def serve(path, params=None):
        if path == "/Items/movie":
            server.calls.append((path, dict(params or {})))
            return SimpleNamespace(status_code=200, json=lambda: dict(row))
        return get(path, params)

    server.get = serve
    token = log_run_id.set("libraries-test")
    try:
        found = common._validate_native_item_id(
            adapter(server, history_libraries=["films"]), "movie", {"tmdb": "1"},
            selected_libs={"films"}, want_type="movie", title="Film", year=None,
        )
    finally:
        log_run_id.reset(token)
    assert found == expected


def test_season_without_folder_takes_its_series_library():
    server = Server()
    _, label = common.jf_read_parents(adapter(server), set())
    assert label({"Id": "show", "Type": "Series", "Path": "/media/tv/Show"}) == "series2"
    assert label({"Id": "season", "Type": "Season", "SeriesId": "show"}) == "series2"
    assert [path for path, _ in server.calls] == ["/Library/VirtualFolders"]


def test_network_error_is_an_unknown_library_and_not_remembered():
    server = Server(admin=False, ancestors={"a": "films"})
    ad = adapter(server)
    real = server.get

    def broken(path, params=None):
        if path.endswith("/Ancestors"):
            raise TimeoutError("read timed out")
        return real(path, params)

    server.get = broken
    with pytest.raises(libraries.LibraryLookupError):
        libraries.adapter_library_of(ad, {"Id": "a"})
    assert common._row_in_libraries(ad, {"Id": "a"}, {"films"}) is False
    server.get = real
    assert libraries.adapter_library_of(ad, {"Id": "a"}) == "films"


def test_moved_location_is_seen_on_the_next_run_only():
    server = Server()
    ad = adapter(server)
    row = {"Id": "a", "Path": "/media/tv/Show/S01E01.mkv"}
    token = log_run_id.set("run-1")
    try:
        assert libraries.adapter_library_of(ad, row) == "series2"
        server.folders = [FOLDERS[0], {**FOLDERS[1], "Locations": ["/media/tv-1080p", "/media/tv"]}]
        assert libraries.adapter_library_of(ad, row) == "series2"
    finally:
        log_run_id.reset(token)
    token = log_run_id.set("run-2")
    try:
        assert libraries.adapter_library_of(ad, row) == "series"
        assert libraries.adapter_library_of(ad, row) == "series"
    finally:
        log_run_id.reset(token)
    assert [path for path, _ in server.calls] == ["/Library/VirtualFolders", "/Library/VirtualFolders"]


def test_unchanged_folders_keep_remembered_items_across_runs():
    server = Server(admin=False, ancestors={"a": "films"})
    ad = adapter(server)
    for run in ("run-1", "run-2"):
        token = log_run_id.set(run)
        try:
            assert libraries.adapter_library_of(ad, {"Id": "a"}) == "films"
        finally:
            log_run_id.reset(token)
    assert [path for path, _ in server.calls] == ["/Items/a/Ancestors"]


def test_read_parents_labels_never_ask_ancestors():
    folders = FOLDERS + [{"ItemId": "kids", "Locations": ["/media/movies"]}]
    server = Server(folders=folders, ancestors={"a": "kids", "b": "films"})
    _, label = common.jf_read_parents(adapter(server), set())
    assert label({"Id": "a", "Path": "/media/movies/Film/Film.mkv"}) is None
    assert label({"Id": "b", "Path": "/srv/elsewhere/Film.mkv"}) is None
    assert label({"Id": "c", "Path": "/media/tv/Show/S01E01.mkv"}) == "series2"
    assert not any(path.endswith("/Ancestors") for path, _ in server.calls)


def test_users_sharing_a_token_keep_their_own_lookups():
    server = Server(admin=False, ancestors={"a": "films"})
    first = adapter(server, user_id="user-1")
    second = adapter(server, user_id="user-2")
    assert libraries.adapter_library_of(first, {"Id": "a"}) == "films"
    server.ancestors["a"] = "kids"
    assert libraries.adapter_library_of(second, {"Id": "a"}) == "kids"
    assert libraries.adapter_library_of(first, {"Id": "a"}) == "films"
    assert libraries.adapter_key(first) != libraries.adapter_key(second)


def test_path_matches_are_not_remembered():
    server = Server()
    ad = adapter(server)
    _, label = common.jf_read_parents(ad, set())
    for n in range(100):
        assert label({"Id": f"e{n}", "Type": "Episode", "Path": f"/media/tv/Show/S01E{n:02}.mkv"}) == "series2"
    assert libraries.adapter_library_of(ad, {"Id": "m", "Path": "/media/movies/Film/Film.mkv"}) == "films"
    assert libraries._state(libraries.adapter_key(ad)).items == {}
    assert [path for path, _ in server.calls] == ["/Library/VirtualFolders"]
