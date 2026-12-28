# CrossWatch test scripts
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

import pytest

SERVER = "http://silo.local:8090"
CFG = {"silo": {"server_url": SERVER, "access_token": "a", "refresh_token": "r", "profile_id": "p-1", "user_id": "1"}, "_cw_provider_instance": "default"}


@dataclass
class ResponseStub:
    status_code: int = 200
    payload: Any = None
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return "" if self.payload is None else "x"

    def json(self) -> Any:
        return self.payload


def _page(items: list[dict[str, Any]]) -> ResponseStub:
    return ResponseStub(200, {"items": items, "page": {"has_more": False}})


COLLECTIONS = [
    {"id": "c1", "name": "Mine", "collection_type": "manual", "creator_profile_id": "p-1", "item_count": 2},
    {"id": "c2", "name": "Smart one", "collection_type": "smart", "creator_profile_id": "p-1", "item_count": 9},
    {"id": "c3", "name": "Kid list", "collection_type": "manual", "creator_profile_id": "p-kid", "item_count": 1},
]


class FakeServer:
    def __init__(self) -> None:
        self.routes: dict[tuple[str, str], Callable[[dict[str, Any]], ResponseStub]] = {}
        self.calls: list[dict[str, Any]] = []
        self.members = [{"media_item_id": "series-tvdb-300", "position": 1}, {"media_item_id": "movie-tmdb-100", "position": 0}]
        self.favorites = [{"content_id": "movie-tmdb-100"}]
        catalog = {
            "movie": [{"content_id": "movie-tmdb-100", "title": "Alpha", "year": 2024}, {"content_id": "movie-tmdb-200", "title": "Beta", "year": 2021}],
            "series": [{"content_id": "series-tvdb-300", "title": "Gamma", "year": 2020}],
            "episode": [],
        }
        self.on("GET", "/catalog", lambda kw: _page(catalog[kw["params"]["type"]]))
        self.on("GET", "/collections", lambda kw: ResponseStub(200, {"groups": [], "items": COLLECTIONS, "page": {"has_more": False}}))
        for row in COLLECTIONS:
            self.on("GET", f"/collections/{row['id']}", lambda kw, row=row: ResponseStub(200, row, {"ETag": f'"{row["id"]}-v1"'}))
        self.on("GET", "/collections/c1/items", lambda kw: _page(list(self.members)))
        self.on("GET", "/favorites", lambda kw: _page(list(self.favorites)))

    def on(self, method: str, path: str, handler: Callable[[dict[str, Any]], ResponseStub]) -> None:
        self.routes[(method, path)] = handler

    def __call__(self, session: Any, method: str, url: str, **kwargs: Any) -> ResponseStub:
        path = url.split("/api/v2", 1)[1]
        self.calls.append({"method": method, "path": path, **kwargs})
        handler = self.routes.get((method, path))
        if handler is None:
            raise AssertionError(f"unexpected {method} {path}")
        return handler(kwargs)


@pytest.fixture()
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> FakeServer:
    from providers.sync.silo import _common

    fake = FakeServer()
    monkeypatch.setattr(_common, "request_with_auth", fake)
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    _common._LIBRARIES.clear()
    yield fake
    _common._LIBRARIES.clear()


def _ops() -> Any:
    from providers.sync._mod_SILO import OPS

    return OPS


def test_resources_list_favorites_own_shared_and_smart(server: FakeServer) -> None:
    from cw_platform.playlists import playlist_capabilities, supports_playlists

    assert supports_playlists(_ops())
    assert playlist_capabilities(_ops())["unordered_endpoint_types"] == ["favorites", "tag"]
    res = {r.id: r for r in _ops().list_playlist_resources(CFG, instance="default")}

    assert list(res)[0] == "favorites" and res["favorites"].writable and not res["favorites"].can_reorder
    assert res["collection:c1"].writable and res["collection:c1"].can_reorder
    assert res["collection:c2"].is_smart and not res["collection:c2"].writable
    assert not res["collection:c3"].writable and res["collection:c3"].extra["shared"] is True


def test_snapshot_orders_collection_by_position_and_maps_ids(server: FakeServer) -> None:
    snap = _ops().get_playlist_snapshot(CFG, "collection:c1", instance="default")

    assert snap.ordered_keys() == ["tmdb:100", "tvdb:300"]
    assert snap.items[0].item["title"] == "Alpha" and snap.items[0].position == 0
    fav = _ops().get_playlist_snapshot(CFG, "favorites", instance="default")
    assert fav.ordered_keys() == ["tmdb:100"] and fav.items[0].position is None


def test_add_appends_new_items_and_skips_existing(server: FakeServer) -> None:
    sent: list[Any] = []
    server.on("PUT", "/collections/c1/items/movie-tmdb-200", lambda kw: sent.append(kw["json"]) or ResponseStub(204, None))

    res = _ops().add_playlist_items(CFG, "collection:c1", [
        {"type": "movie", "ids": {"tmdb": "100"}}, {"type": "movie", "ids": {"tmdb": "200"}},
        {"type": "movie", "ids": {"tmdb": "999"}}, {"type": "episode", "show_ids": {"tvdb": "300"}, "season": 1, "episode": 1},
    ], instance="default")

    assert res["confirmed_keys"] == ["tmdb:100", "tmdb:200"]
    assert sent == [{"position": 2}]
    assert {u["hint"] for u in res["unresolved"]} == {"not_in_library", "unsupported_type"}


def test_remove_and_favorites_writes(server: FakeServer) -> None:
    server.on("DELETE", "/collections/c1/items/series-tvdb-300", lambda kw: ResponseStub(204, None))
    server.on("PUT", "/favorites/movie-tmdb-200", lambda kw: ResponseStub(204, None))
    server.on("DELETE", "/favorites/movie-tmdb-100", lambda kw: ResponseStub(204, None))

    assert _ops().remove_playlist_items(CFG, "collection:c1", [{"type": "show", "ids": {"tvdb": "300"}}], instance="default")["confirmed_keys"] == ["tvdb:300"]
    assert _ops().add_playlist_items(CFG, "favorites", [{"type": "movie", "ids": {"tmdb": "200"}}], instance="default")["confirmed_keys"] == ["tmdb:200"]
    assert _ops().remove_playlist_items(CFG, "favorites", [{"type": "movie", "ids": {"tmdb": "100"}}], instance="default")["confirmed_keys"] == ["tmdb:100"]


def test_read_only_collections_reject_writes(server: FakeServer) -> None:
    from providers.sync.silo._playlists import SiloPlaylistError

    with pytest.raises(SiloPlaylistError, match="read-only"):
        _ops().add_playlist_items(CFG, "collection:c3", [{"type": "movie", "ids": {"tmdb": "100"}}], instance="default")
    with pytest.raises(SiloPlaylistError, match="read-only"):
        _ops().remove_playlist_items(CFG, "collection:c2", [{"type": "movie", "ids": {"tmdb": "100"}}], instance="default")


def test_reorder_rename_create_use_validators(server: FakeServer) -> None:
    got: dict[str, Any] = {}
    server.on("GET", "/collections/c1/items/order", lambda kw: ResponseStub(200, {"ordered_ids": [], "has_more": False}, {"ETag": '"order-v3"'}))
    server.on("PUT", "/collections/c1/items/order", lambda kw: got.update(order=(kw["json"], kw["headers"])) or ResponseStub(200, {"ordered_ids": kw["json"]["ordered_ids"], "has_more": False}))
    server.on("PATCH", "/collections/c1", lambda kw: got.update(rename=(kw["json"], kw["headers"])) or ResponseStub(200, {**COLLECTIONS[0], "name": kw["json"]["name"]}))
    server.on("POST", "/collections", lambda kw: got.update(create=kw["json"]) or ResponseStub(201, {"id": "c9", "name": kw["json"]["name"], "collection_type": "manual", "creator_profile_id": "p-1"}))

    res = _ops().reorder_playlist_items(CFG, "collection:c1", ["tvdb:300", "tmdb:100"], instance="default")
    assert res["reordered"] == 2
    assert got["order"][0] == {"ordered_ids": ["series-tvdb-300", "movie-tmdb-100"]}
    assert got["order"][1]["If-Match"] == '"order-v3"'
    assert _ops().reorder_playlist_items(CFG, "collection:c1", ["tmdb:100", "tvdb:300"], instance="default")["reordered"] == 0

    renamed = _ops().rename_playlist(CFG, "collection:c1", "Renamed", instance="default")
    assert renamed.name == "Renamed" and got["rename"][1]["If-Match"] == '"c1-v1"'

    created = _ops().create_playlist(CFG, "From Trakt", instance="default")
    assert created.id == "collection:c9" and got["create"] == {"name": "From Trakt", "collection_type": "manual"}
    assert _ops().reorder_playlist_items(CFG, "favorites", ["tmdb:100"], instance="default")["unsupported"] is True


ADMIN_CFG = {"silo": {**CFG["silo"], "role": "admin"}, "_cw_provider_instance": "default"}
SERVER_COLLECTIONS = [
    {"id": "s1", "title": "Marvel", "collection_type": "manual", "library_ids": ["1", "2"], "visibility": "visible", "item_count": 2},
    {"id": "s2", "title": "Top rated", "collection_type": "smart", "library_ids": ["1"], "item_count": 50},
    {"id": "s3", "title": "Imported", "collection_type": "manual", "source_url": "https://mdblist.com/lists/x/y", "library_ids": ["1"]},
]


def _admin_routes(server: FakeServer) -> None:
    server.on("GET", "/admin/collections", lambda kw: ResponseStub(200, {"items": SERVER_COLLECTIONS, "groups": []}))
    for row in SERVER_COLLECTIONS:
        server.on("GET", f"/admin/collections/{row['id']}", lambda kw, row=row: ResponseStub(200, row, {"ETag": f'"{row["id"]}-v1"'}))
    server.on("GET", "/admin/collections/s1/items", lambda kw: _page([{"media_item_id": "movie-tmdb-100", "position": 0}]))


def test_create_choice_is_declared_for_collections() -> None:
    from cw_platform.playlists import create_privacy_options, resolve_create_privacy

    opts = create_privacy_options(_ops(), "collection")
    assert opts and opts["values"] == ["personal", "server"] and opts["default"] == "personal"
    assert resolve_create_privacy(_ops(), None, "collection") == "personal"


def test_admin_lists_server_collections_after_own(server: FakeServer) -> None:
    _admin_routes(server)

    res = _ops().list_playlist_resources(ADMIN_CFG, instance="default")
    ids = [r.id for r in res]

    assert ids == ["favorites", "collection:c1", "collection:c2", "server:s3", "server:s1", "server:s2", "collection:c3"]
    by_id = {r.id: r for r in res}
    marvel = by_id["server:s1"]
    assert marvel.name == "Marvel" and marvel.writable and marvel.can_reorder
    assert marvel.extra["privacy"] == "server" and marvel.extra["server"] is True and marvel.extra["visibility"] == "visible"
    assert marvel.extra["endpoint_type"] == "collection" and marvel.extra["library_ids"] == ["1", "2"]
    assert by_id["server:s2"].is_smart and not by_id["server:s2"].writable
    assert not by_id["server:s3"].writable
    assert by_id["collection:c1"].extra["privacy"] == "personal"


def test_non_admin_never_reads_server_collections(server: FakeServer) -> None:
    ids = [r.id for r in _ops().list_playlist_resources(CFG, instance="default")]

    assert not any(i.startswith("server:") for i in ids)
    assert not any(c["path"].startswith("/admin/") for c in server.calls)


def test_admin_denied_keeps_personal_list(server: FakeServer) -> None:
    server.on("GET", "/admin/collections", lambda kw: ResponseStub(403, {"type": "x/permission_denied"}))

    ids = [r.id for r in _ops().list_playlist_resources(ADMIN_CFG, instance="default")]

    assert ids[:3] == ["favorites", "collection:c1", "collection:c2"] and not any(i.startswith("server:") for i in ids)


@pytest.mark.parametrize("resp", [ResponseStub(404, {"type": "x/not_found"}), ResponseStub(503, None),
                                  ResponseStub(200, {"items": SERVER_COLLECTIONS, "page": {"has_more": True, "next_cursor": "n"}})])
def test_admin_list_failure_keeps_personal_list(server: FakeServer, resp: ResponseStub) -> None:
    server.on("GET", "/admin/collections", lambda kw: resp)

    ids = [r.id for r in _ops().list_playlist_resources(ADMIN_CFG, instance="default")]

    assert ids == ["favorites", "collection:c1", "collection:c2", "collection:c3"]


def test_server_collection_reads_and_writes_use_admin_paths(server: FakeServer) -> None:
    _admin_routes(server)
    got: dict[str, Any] = {}
    server.on("PUT", "/admin/collections/s1/items/series-tvdb-300", lambda kw: got.update(add=kw["json"]) or ResponseStub(204, None))
    server.on("PUT", "/admin/collections/s1/items/movie-tmdb-200", lambda kw: ResponseStub(404, {"type": "x/not_found", "detail": "Item not found in collection libraries"}))
    server.on("DELETE", "/admin/collections/s1/items/movie-tmdb-100", lambda kw: ResponseStub(204, None))
    server.on("GET", "/admin/collections/s1/items/order", lambda kw: ResponseStub(200, {"ordered_ids": [], "has_more": False}, {"ETag": '"order-s1"'}))
    server.on("PUT", "/admin/collections/s1/items/order", lambda kw: got.update(order=(kw["json"], kw["headers"])) or ResponseStub(200, {}))
    server.on("PATCH", "/admin/collections/s1", lambda kw: got.update(rename=(kw["json"], kw["headers"])) or ResponseStub(200, {**SERVER_COLLECTIONS[0], "title": kw["json"]["title"]}))

    snap = _ops().get_playlist_snapshot(ADMIN_CFG, "server:s1", instance="default")
    assert snap.ordered_keys() == ["tmdb:100"] and snap.resource.extra["server"] is True

    res = _ops().add_playlist_items(ADMIN_CFG, "server:s1", [{"type": "show", "ids": {"tvdb": "300"}}, {"type": "movie", "ids": {"tmdb": "200"}}], instance="default")
    assert res["confirmed_keys"] == ["tvdb:300"] and got["add"] == {"position": 1}
    assert res["unresolved"] == [{"item": {"key": "tmdb:200"}, "hint": "not_in_collection_libraries"}]

    assert _ops().remove_playlist_items(ADMIN_CFG, "server:s1", [{"type": "movie", "ids": {"tmdb": "100"}}], instance="default")["confirmed_keys"] == ["tmdb:100"]

    server.on("GET", "/admin/collections/s1/items", lambda kw: _page([{"media_item_id": "movie-tmdb-100", "position": 0}, {"media_item_id": "series-tvdb-300", "position": 1}]))
    assert _ops().reorder_playlist_items(ADMIN_CFG, "server:s1", ["tvdb:300", "tmdb:100"], instance="default")["reordered"] == 2
    assert got["order"] == ({"ordered_ids": ["series-tvdb-300", "movie-tmdb-100"]}, {"If-Match": '"order-s1"'})

    renamed = _ops().rename_playlist(ADMIN_CFG, "server:s1", "Marvel MCU", instance="default")
    assert renamed.id == "server:s1" and renamed.name == "Marvel MCU"
    assert got["rename"] == ({"title": "Marvel MCU"}, {"If-Match": '"s1-v1"'})
    assert not any(c["path"].startswith("/collections/s1") for c in server.calls)


def test_create_server_collection_spans_movie_and_series_libraries(server: FakeServer) -> None:
    got: dict[str, Any] = {}
    server.on("GET", "/user/libraries", lambda kw: ResponseStub(200, {"items": [
        {"id": "1", "name": "Movies", "type": "movies"}, {"id": "2", "name": "Series", "type": "series"}, {"id": "7", "name": "Music", "type": "music"}]}))
    server.on("POST", "/admin/collections", lambda kw: got.update(create=kw["json"]) or ResponseStub(201, {
        "id": "s9", "title": kw["json"]["title"], "collection_type": "manual", "library_ids": kw["json"]["library_ids"]}))
    server.on("GET", "/admin/collections/s9", lambda kw: ResponseStub(200, {"id": "s9", "title": "Marvel", "collection_type": "manual", "library_ids": ["1", "2"]}))
    server.on("GET", "/admin/collections/s9/items", lambda kw: _page([]))
    server.on("PUT", "/admin/collections/s9/items/movie-tmdb-100", lambda kw: ResponseStub(204, None))

    created = _ops().create_playlist(ADMIN_CFG, "Marvel", items=[{"type": "movie", "ids": {"tmdb": "100"}}], privacy="server", instance="default")

    assert created.id == "server:s9" and created.extra["privacy"] == "server"
    assert got["create"] == {"title": "Marvel", "collection_type": "manual", "library_ids": ["1", "2"]}
    assert ("PUT", "/admin/collections/s9/items/movie-tmdb-100") in [(c["method"], c["path"]) for c in server.calls]
    assert not any(c["method"] == "POST" and c["path"] == "/collections" for c in server.calls)


def test_server_scope_needs_an_admin_connection(server: FakeServer) -> None:
    from cw_platform.playlists import PlaylistPermissionError
    from services.playlists import _unavailable_error

    with pytest.raises(PlaylistPermissionError) as exc:
        _ops().create_playlist(CFG, "Marvel", privacy="server", instance="default")
    assert not server.calls
    assert _unavailable_error(exc.value, "Creating this list") == {"ok": False, "error": "Creating this list needs an admin connection on this provider"}
    with pytest.raises(PlaylistPermissionError):
        _ops().create_playlist(CFG, "Marvel", privacy="server", instance="default", dry_run=True)

    server.on("GET", "/user/libraries", lambda kw: ResponseStub(200, {"items": [{"id": "1", "type": "movies"}]}))
    server.on("POST", "/admin/collections", lambda kw: ResponseStub(403, {"type": "x/permission_denied"}))
    with pytest.raises(PlaylistPermissionError):
        _ops().create_playlist(ADMIN_CFG, "Marvel", privacy="server", instance="default")


def test_server_404_hint_and_library_ids_shape() -> None:
    from providers.sync.silo import _playlists as pl

    outside = ResponseStub(404, {"type": "x/not_found", "detail": "Item not found in collection libraries"})
    gone = ResponseStub(404, {"type": "x/not_found", "detail": "Collection not found"})
    assert pl._outside_libraries(outside) is True and pl._outside_libraries(gone) is False
    assert pl._outside_libraries(ResponseStub(409, {"detail": "collection libraries"})) is False

    class Adapter:
        config = ADMIN_CFG
        instance_id = "default"

    res = pl._server_resource(Adapter(), {"id": "s5", "title": "Odd", "collection_type": "manual", "library_ids": "12"})
    assert res is not None and res.extra["library_ids"] == []


def test_admin_list_network_error_keeps_personal_list(server: FakeServer) -> None:
    def boom(kw: dict[str, Any]) -> ResponseStub:
        raise TimeoutError("read timed out")
    server.on("GET", "/admin/collections", boom)

    ids = [r.id for r in _ops().list_playlist_resources(ADMIN_CFG, instance="default")]

    assert ids == ["favorites", "collection:c1", "collection:c2", "collection:c3"]


def test_pin_403_is_not_reported_as_admin_needed(server: FakeServer) -> None:
    from cw_platform.playlists import PlaylistPermissionError
    from providers.sync.silo._common import SiloSyncError

    server.on("GET", "/admin/collections/s1", lambda kw: ResponseStub(403, {"type": "x/profile_verification_required"}))
    with pytest.raises(SiloSyncError) as exc:
        _ops().get_playlist_snapshot(ADMIN_CFG, "server:s1", instance="default")
    assert not isinstance(exc.value, PlaylistPermissionError)

    server.on("GET", "/admin/collections/s1", lambda kw: ResponseStub(403, {"type": "x/permission_denied"}))
    with pytest.raises(PlaylistPermissionError):
        _ops().get_playlist_snapshot(ADMIN_CFG, "server:s1", instance="default")


def test_deleted_collection_counts_as_unavailable(server: FakeServer) -> None:
    from cw_platform.playlists import PlaylistUnavailableError

    server.on("GET", "/admin/collections/s1", lambda kw: ResponseStub(404, {"type": "x/not_found"}))
    server.on("GET", "/collections/c8", lambda kw: ResponseStub(404, {"type": "x/not_found"}))
    for pid in ("server:s1", "collection:c8"):
        with pytest.raises(PlaylistUnavailableError):
            _ops().get_playlist_snapshot(ADMIN_CFG, pid, instance="default")


def test_numeric_library_ids_are_kept() -> None:
    from providers.sync.silo import _playlists as pl

    class Adapter:
        config = ADMIN_CFG
        instance_id = "default"

    res = pl._server_resource(Adapter(), {"id": "s6", "title": "Zero", "collection_type": "manual", "library_ids": [0, 3, None, ""]})
    assert res is not None and res.extra["library_ids"] == ["0", "3"]
