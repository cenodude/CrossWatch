# tests/test_emby_libraries.py
# CrossWatch - Emby library membership lookup tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace

import pytest

from cw_platform.log_context import log_run_id
from providers.sync.emby import _common as common, _libraries as libraries

FOLDERS = [
    {"ItemId": "films", "Name": "Films", "CollectionType": "movies", "Locations": ["/volume2/media/movies"]},
    {"ItemId": "kids", "Name": "Kids", "CollectionType": "movies", "Locations": ["/volume2/media/kids"]},
    {"ItemId": "series", "Name": "Series", "CollectionType": "tvshows", "Locations": ["/volume2/media/tv-1080p"]},
    {"ItemId": "anime", "Name": "Anime", "CollectionType": "tvshows", "Locations": ["/volume2/media/anime/"]},
    {"ItemId": "boxsets", "Name": "Collections", "CollectionType": "boxsets", "Locations": []},
]


class Server:
    def __init__(self, *, admin=True, folders=None, ancestors=None, items=None):
        self.admin = admin
        self.folders = list(FOLDERS if folders is None else folders)
        self.ancestors = dict(ancestors or {})
        self.items = dict(items or {})
        self.calls = []

    def get(self, path, params=None):
        params = dict(params or {})
        self.calls.append((path, params))
        if path == "/Library/VirtualFolders":
            return SimpleNamespace(status_code=200 if self.admin else 403, json=lambda: list(self.folders))
        if path.endswith("/Ancestors"):
            assert params.get("UserId") == "user"
            iid = path.split("/")[2]
            if iid not in self.ancestors:
                return SimpleNamespace(status_code=503, json=lambda: None)
            body = [{"Id": "folder", "Type": "Folder"}, {"Id": self.ancestors[iid], "Type": "CollectionFolder"},
                    {"Id": "root", "Type": "UserRootFolder"}]
            return SimpleNamespace(status_code=200, json=lambda: body)
        if path in ("/Users/user/Items", "/Items"):
            return SimpleNamespace(status_code=200, json=lambda: {"Items": [], "TotalRecordCount": 0})
        if path.startswith("/Users/user/Items/"):
            row = self.items.get(path.rsplit("/", 1)[-1])
            return SimpleNamespace(status_code=200 if row else 404, json=lambda: dict(row or {}))
        raise AssertionError(path)


def adapter(server, **cfg):
    return SimpleNamespace(client=server, config={"_cw_pair_scope": "pair-a"}, cfg=SimpleNamespace(**{
        "server": "http://emby", "user_id": "user", "access_token": "token",
        "strict_id_matching": False, **cfg,
    }))


def paths(server):
    return [path for path, _ in server.calls]


def test_admin_matches_paths_on_folder_boundaries_without_ancestors():
    server = Server()
    ad = adapter(server)
    assert libraries.adapter_library_of(ad, {"Id": "a", "Path": "/volume2/media/tv-1080p/Show/S01E01.mkv"}) == "series"
    assert libraries.adapter_library_of(ad, {"Id": "b", "Path": "/volume2/media/anime/Show/S02E01.mkv"}) == "anime"
    assert libraries.adapter_library_of(ad, {"Id": "c", "Path": "/VOLUME2/media/kids/Film (2020)/Film.mkv"}) == "kids"
    assert paths(server)[0] == "/Library/VirtualFolders"
    assert "/Items/a/Ancestors" not in paths(server)


def test_normal_user_uses_ancestors_once_per_item():
    server = Server(admin=False, ancestors={"a": "anime"})
    ad = adapter(server)
    for _ in range(3):
        assert libraries.adapter_library_of(ad, {"Id": "a", "Path": "/volume2/media/anime/Show/S02E01.mkv"}) == "anime"
    assert paths(server) == ["/Library/VirtualFolders", "/Items/a/Ancestors"]


def test_failed_or_unreachable_ancestors_are_not_remembered():
    server = Server(admin=False)
    ad = adapter(server)
    with pytest.raises(libraries.LibraryLookupError):
        libraries.adapter_library_of(ad, {"Id": "a"})
    real = server.get

    def broken(path, params=None):
        if path.endswith("/Ancestors"):
            raise TimeoutError("read timed out")
        return real(path, params)

    server.get = broken
    with pytest.raises(libraries.LibraryLookupError):
        libraries.adapter_library_of(ad, {"Id": "a"})
    server.get = real
    server.ancestors["a"] = "films"
    assert libraries.adapter_library_of(ad, {"Id": "a"}) == "films"


def test_shared_folder_is_ambiguous_and_uses_ancestors():
    folders = FOLDERS + [{"ItemId": "docs", "Locations": ["/volume2/media/movies"]}]
    server = Server(folders=folders, ancestors={"a": "docs"})
    assert libraries.adapter_library_of(adapter(server), {"Id": "a", "Path": "/volume2/media/movies/Film/Film.mkv"}) == "docs"


def test_new_library_is_seen_on_the_next_run():
    server = Server(folders=FOLDERS[:1])
    ad = adapter(server)
    row = {"Id": "a", "Path": "/volume2/media/kids/Film/Film.mkv"}
    token = log_run_id.set("run-1")
    try:
        assert libraries.library_of(libraries.adapter_key(ad), libraries.client_getter(server), "user", row, ancestors=False) is None
        server.folders = list(FOLDERS)
    finally:
        log_run_id.reset(token)
    token = log_run_id.set("run-2")
    try:
        assert libraries.adapter_library_of(ad, row) == "kids"
    finally:
        log_run_id.reset(token)
    assert paths(server) == ["/Library/VirtualFolders", "/Library/VirtualFolders"]


def test_path_matches_are_not_remembered():
    server = Server()
    ad = adapter(server)
    for n in range(50):
        assert libraries.adapter_library_of(ad, {"Id": f"e{n}", "Path": f"/volume2/media/anime/Show/S01E{n:02}.mkv"}) == "anime"
    assert libraries._state(libraries.adapter_key(ad)).items == {}
    assert paths(server) == ["/Library/VirtualFolders"]


def test_users_sharing_a_token_keep_their_own_lookups():
    server = Server(admin=False, ancestors={"a": "films"})
    first = adapter(server)
    assert libraries.adapter_library_of(first, {"Id": "a"}) == "films"
    assert libraries.adapter_key(first) != libraries.adapter_key(adapter(server, user_id="other"))


def test_read_parents_admin_labels_by_path_and_seasons_by_series():
    server = Server(ancestors={"x": "kids"})
    parents, label = common.emby_read_parents(adapter(server), set())
    assert parents == [None] and label is not None
    assert label({"Id": "m", "Type": "Movie", "Path": "/volume2/media/movies/Film/Film.mkv"}) == "films"
    assert label({"Id": "show", "Type": "Series", "Path": "/volume2/media/anime/Show"}) == "anime"
    assert label({"Id": "season", "Type": "Season", "SeriesId": "show"}) == "anime"
    assert label({"Id": "x", "Type": "Movie", "Path": "/elsewhere/Film.mkv"}) is None
    assert paths(server) == ["/Library/VirtualFolders"]


def test_read_parents_normal_user_reads_once_without_labels():
    server = Server(admin=False)
    assert common.emby_read_parents(adapter(server), set()) == ([None], None)


def test_read_parents_keeps_selected_libraries_without_calls():
    server = Server()
    assert common.emby_read_parents(adapter(server), {"kids", "films"}) == (["films", "kids"], None)
    assert paths(server) == []


@pytest.mark.parametrize("admin", [True, False])
@pytest.mark.parametrize("library,expected", [("films", "movie"), ("kids", None)])
def test_known_item_id_is_checked_against_the_whitelist(admin, library, expected):
    row = {"Id": "movie", "Type": "Movie", "Name": "Film", "ProviderIds": {"Tmdb": "1"},
           "Path": f"/volume2/media/{'movies' if library == 'films' else 'kids'}/Film/Film.mkv"}
    server = Server(admin=admin, ancestors={"movie": library}, items={"movie": row})
    ad = adapter(server, history_libraries=["films"])
    token = log_run_id.set(f"emby-libraries-{admin}-{library}")
    try:
        found = common.resolve_item_id(ad, {"type": "movie", "title": "Film", "ids": {"emby": "movie", "tmdb": "1"}})
    finally:
        log_run_id.reset(token)
    assert found == expected
