# tests/test_interactive_sync_catalogs.py
# CrossWatch - Mapping catalog availability and provider contract tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from copy import deepcopy

import pytest
import requests
from fastapi import HTTPException

from services.interactive_sync_catalogs import search_catalogs
from services.interactive_sync_mapping import search_candidates


CONNECTIONS = {
    "PLEX": {"account_token": "plex-token"},
    "JELLYFIN": {"server": "https://jellyfin.test", "user_id": "user-two", "access_token": "jf-token"},
    "EMBY": {"server": "https://emby.test", "user_id": "user-two", "access_token": "emby-token"},
    "KODI": {"server": "https://kodi.test", "connection_verified": True},
    "SCROB": {"server_url": "https://scrob.test", "api_key": "scrob-key", "username": "me", "password": "pass"},
    "TRAKT": {"client_id": "trakt-key", "access_token": "trakt-token"},
    "MDBLIST": {"api_key": "mdblist-key"},
    "SIMKL": {"client_id": "simkl-key", "access_token": "simkl-token"},
    "PUNCHPLAY": {"access_token": "punchplay-token"},
    "FLICKLIST": {"api_key": "flicklist-key"},
    "TMDB": {"api_key": "sync-key", "session_id": "sync-session"},
    "PUBLICMETADB": {"api_key": "publicmeta-key"},
    "NUVIO": {"access_token": "nuvio-token", "profile_id": 2, "base_url": "https://nuvio.test"},
    "STREMIO": {"auth_key": "stremio-key"},
    "FLOPPY": {"server_url": "https://floppy.test", "api_token": "floppy-token"},
    "SILO": {"server_url": "https://silo.test", "access_token": "silo-token", "refresh_token": "r", "profile_id": "p-1"},
    "BINGEBASE": {"access_token": "bingebase-token", "refresh_token": "r"},
}


def context(provider, metadata=True):
    key = "tmdb_sync" if provider == "TMDB" else provider.lower()
    cfg = {key: {"instances": {"second": deepcopy(CONNECTIONS[provider])}}}
    if metadata:
        cfg["tmdb"] = {"api_key": "metadata-key"}
    return cfg, dict(provider=provider, instance="second", item=dict(type="episode"))


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_catalogs_require_configured_exact_instance(provider, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("Availability checks must not access provider APIs")
    monkeypatch.setattr(requests.Session, "request", unexpected)
    cfg, row = context(provider)
    options = search_catalogs(cfg, row)["catalogs"]
    assert options and "metadata-key" not in str(options)
    assert not search_catalogs(cfg, dict(row, instance="missing"))["catalogs"]
    assert not search_catalogs(cfg, dict(row, instance="default"))["catalogs"]
    with pytest.raises(HTTPException) as error:
        search_candidates(cfg, dict(row, instance="missing"), "Monster", catalog="tmdb")
    assert error.value.status_code == 409


@pytest.mark.parametrize("provider", ["FLICKLIST", "PUBLICMETADB", "NUVIO", "STREMIO", "BINGEBASE"])
def test_unverified_destination_search_is_not_advertised_as_native(provider):
    cfg, row = context(provider)
    assert search_catalogs(cfg, row)["catalogs"] == [{"id": "tmdb", "label": "TMDb metadata"}]
    del cfg["tmdb"]
    assert not search_catalogs(cfg, row)["catalogs"]


@pytest.mark.parametrize("instance", ["default", "not-created-yet"])
def test_the_tracker_can_be_searched_with_tmdb_metadata(instance, monkeypatch):
    from services import interactive_sync_mapping
    from services.interactive_sync_episodes import metadata_key

    monkeypatch.setattr(interactive_sync_mapping, "_tmdb_search", lambda client, key, entity, query, language: [{"id": 949, "title": "Heat", "release_date": "1995-12-15"}])
    row = dict(provider="CROSSWATCH", instance=instance, item=dict(type="movie", title="Heat"))
    cfg = {"crosswatch": {}, "tmdb": {"api_key": "metadata-key"}}
    assert search_catalogs(cfg, row)["catalogs"] == [{"id": "tmdb", "label": "TMDb metadata"}]
    assert metadata_key(cfg, row) == "metadata-key"
    assert search_candidates(cfg, row, "Heat", catalog="tmdb")["results"][0]["ids"]["tmdb"] == "949"
    assert not search_catalogs({"crosswatch": {}}, row)["catalogs"]


@pytest.mark.parametrize("provider", ["JELLYFIN", "EMBY"])
def test_server_search_uses_selected_user_and_external_ids(provider, monkeypatch):
    cfg, row = context(provider)
    class Response:
        status_code = 200
        def json(self):
            return {"Items": [{"Name": "Monster", "ProductionYear": 2022,
                               "Id": "internal-id", "ProviderIds": {"Tmdb": "113988", "Imdb": "tt13207736"}}]}
    def get(self, url, **kwargs):
        assert url == CONNECTIONS[provider]["server"] + "/Users/user-two/Items"
        assert kwargs["headers"]["X-Emby-Token"] == CONNECTIONS[provider]["access_token"]
        assert kwargs["params"]["IncludeItemTypes"] == "Series"
        assert kwargs["params"]["Limit"] == 20
        return Response()
    monkeypatch.setattr(requests.Session, "get", get)
    result = search_candidates(cfg, row, "Monster")
    assert result["results"][0]["ids"] == {"tmdb": "113988", "imdb": "tt13207736"}


def test_kodi_search_is_bounded_read_only_rpc(monkeypatch):
    from providers.sync.kodi._common import KodiClient
    cfg, row = context("KODI")
    def rpc(self, method, params):
        assert self.cfg.server == "https://kodi.test"
        assert method == "VideoLibrary.GetTVShows"
        assert params["limits"] == {"start": 0, "end": 20}
        assert params["filter"]["value"] == "Monster"
        return {"tvshows": [{"title": "Monster", "year": 2022, "uniqueid": {"tmdb": "113988"}}]}
    monkeypatch.setattr(KodiClient, "rpc", rpc)
    assert search_candidates(cfg, row, "Monster")["results"][0]["ids"] == {"tmdb": "113988"}


def test_floppy_search_uses_catalog_source_ids(monkeypatch):
    from providers.auth._auth_FLOPPY import FloppyClient
    cfg, row = context("FLOPPY")
    def request(self, path, **kwargs):
        assert self.api_token == "floppy-token"
        assert path == "search/tv/" and kwargs["params"]["source"] == "tmdb"
        return {"results": [{"title": "Monster", "media_id": 113988, "source": "tmdb"}]}
    monkeypatch.setattr(FloppyClient, "request_json", request)
    assert search_candidates(cfg, row, "Monster")["results"][0]["ids"] == {"tmdb": "113988"}


def test_scrob_search_uses_instance_auth_helper(monkeypatch):
    from providers.auth import _auth_SCROB
    cfg, row = context("SCROB")
    class Response:
        status_code = 200
        def json(self):
            return {"results": [{"title": "Monster", "tmdb_id": 113988, "type": "series"}]}
    def request(client, method, url, **kwargs):
        assert method == "GET" and url == "https://scrob.test/media/search"
        assert kwargs["instance_id"] == "second"
        assert kwargs["params"] == {"q": "Monster", "type": "series"}
        return Response()
    monkeypatch.setattr(_auth_SCROB, "request_with_auth", request)
    assert search_candidates(cfg, row, "Monster")["results"][0]["ids"] == {"tmdb": "113988"}


def test_silo_search_uses_catalog_row_ids(monkeypatch):
    from providers.sync.silo import _common
    cfg, row = context("SILO")
    calls = []
    class Response:
        status_code = 200
        def json(self):
            return {"items": [{"content_id": "series-tvdb-399", "title": "Monster", "year": 2022, "tvdb_id": "399", "tmdb_id": "113988", "imdb_id": "tt13207736"}]}
    def request(session, method, url, **kwargs):
        calls.append(url)
        assert method == "GET" and url == "https://silo.test/api/v2/catalog"
        return Response()
    monkeypatch.setattr(_common, "request_with_auth", request)
    assert search_candidates(cfg, row, "Monster")["results"][0]["ids"] == {"tvdb": "399", "tmdb": "113988", "imdb": "tt13207736"}
    assert len(calls) == 1


def test_punchplay_catalog_does_not_mix_movies_and_shows(monkeypatch):
    cfg, row = context("PUNCHPLAY")
    class Response:
        status_code = 200
        def json(self):
            return {"items": [{"name": "Monster", "tmdbId": 113988, "type": "show"},
                              {"name": "Monster", "tmdbId": 1, "type": "movie"}]}
    def get(self, url, **kwargs):
        assert url == "https://punchplay.tv/api/public/v1/catalog/search"
        assert kwargs["params"] == {"q": "Monster", "type": "show"}
        assert "headers" not in kwargs
        return Response()
    monkeypatch.setattr(requests.Session, "get", get)
    result = search_candidates(cfg, row, "Monster")
    assert len(result["results"]) == 1 and result["results"][0]["ids"] == {"tmdb": "113988"}


def test_tmdb_sync_uses_sync_instance_key_not_metadata_key(monkeypatch):
    cfg, row = context("TMDB")
    keys = []
    class Response:
        status_code = 200
        def raise_for_status(self):
            return None
        def json(self):
            return {"results": [{"name": "Monster", "id": 113988}]}
    def get(self, url, **kwargs):
        keys.append(kwargs["params"]["api_key"])
        return Response()
    monkeypatch.setattr(requests.Session, "get", get)
    search_candidates(cfg, row, "Monster")
    result = search_candidates(cfg, row, "Monster", catalog="tmdb")
    assert keys == ["sync-key", "metadata-key"]
    assert "not been checked" in result["note"]


@pytest.mark.parametrize("provider, modern", [("JELLYFIN", True), ("EMBY", False)])
def test_media_server_library_search_sends_the_right_auth_headers(provider, modern):
    from services.interactive_sync_catalogs import destination_rows, provider_block

    cfg, row = context(provider)
    seen = {}

    class Response:
        status_code = 200
        headers = {}

        def json(self):
            return {"Items": [{"Name": "Movie", "ProductionYear": 2020, "ProviderIds": {"Tmdb": "1"}}]}

    class Client:
        def get(self, url, **kwargs):
            seen.update(url=url, headers=kwargs["headers"])
            return Response()

    rows = destination_rows(Client(), cfg, row, provider_block(cfg, provider, "second"), "Movie", "movie")
    token = CONNECTIONS[provider]["access_token"]
    assert rows == [{"title": "Movie", "year": 2020, "ids": {"tmdb": "1"}}]
    assert seen["headers"]["X-Emby-Token"] == token
    assert (f'Token="{token}"' in seen["headers"].get("Authorization", "")) is modern
    assert seen["headers"].get("Authorization", "").startswith("MediaBrowser ") is modern


def test_plex_local_library_is_first_and_keeps_discover():
    cfg = {"plex": {"server_url": "http://plex.test", "account_token": "token"}, "tmdb": {"api_key": "metadata"}}
    assert [x["id"] for x in search_catalogs(cfg, {"provider": "PLEX"})["catalogs"]] == ["plex_library", "destination", "tmdb"]

def test_plex_library_search_applies_user_and_pair_scope(monkeypatch):
    from types import SimpleNamespace
    from services.interactive_sync_catalogs import plex_library_rows
    from providers.sync import _mod_PLEX
    from providers.sync.plex import _common

    calls = []
    def section(key):
        return SimpleNamespace(key=key, type="movie", search=lambda **kw: calls.append((key, kw)) or [{"title": "Local film", "ids": {"tmdb": "2"}}])
    adapter = SimpleNamespace(client=SimpleNamespace(server=SimpleNamespace(library=SimpleNamespace(sections=lambda: [section("1"), section("2")]))))
    monkeypatch.setattr(_mod_PLEX, "PLEXModule", lambda cfg: adapter)
    monkeypatch.setattr(_common, "home_scope_enter", lambda ad: (True, True, None, None))
    monkeypatch.setattr(_common, "home_scope_exit", lambda ad, switched: calls.append(("exit", switched)))
    monkeypatch.setattr(_common, "normalize", lambda obj: obj)
    monkeypatch.setattr(_common, "plex_feature_library_ids", lambda *args: {"1"})
    cfg = {"pairs": [{"id": "p1", "features": {"history": {"libraries": {"PLEX#default": ["2"]}}}}]}
    row = {"provider": "PLEX", "feature": "history", "pair_id": "p1"}
    assert plex_library_rows(cfg, row, {}, "Local", "movie")[0]["ids"] == {"tmdb": "2"}
    assert calls[0][0] == "2"
    assert calls[-1] == ("exit", True)
    calls.clear()
    monkeypatch.setattr(_common, "home_scope_enter", lambda ad: (True, False, None, None))
    with pytest.raises(HTTPException):
        plex_library_rows(cfg, row, {}, "Local", "movie")
    assert calls == [("exit", False)]
