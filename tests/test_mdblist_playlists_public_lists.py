# /tests/test_mdblist_playlists_public_lists.py
# MDBList playlist snapshots for own, liked and public lists
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from types import SimpleNamespace

import pytest

from cw_platform.playlists import PlaylistAuthError, PlaylistLinkError, PlaylistReadOnlyError, PlaylistUnavailableError
from providers.sync.mdblist import _playlists as pl

B = pl.BASE
OWN = [{"id": 37673, "name": "MCU", "slug": "mcu", "dynamic": False, "items": 1, "user_name": "me", "last_updated_at": "2026-10-01T00:00:00.000Z"}]
LIKED_ROW = {"id": 2194, "name": "Latest TV Shows", "slug": "latest-tv-shows", "dynamic": True, "mediatype": "show", "items": 300, "user_name": "gary", "last_updated_at": "2026-10-30T03:28:13.000Z"}
STATIC_LIKED = {"id": 121077, "name": "Noir", "slug": "noir", "dynamic": False, "items": 1, "user_name": "wave", "last_updated_at": "2026-09-01T00:00:00.000Z"}
PUBLIC = {"id": 555, "name": "Heists", "slug": "heists", "dynamic": False, "items": 1, "private": False, "user_name": "snoak", "updated": "2026-10-02T00:00:00.000Z"}
TOKEN = "0123456789abcdef0123456789abcdef"
SHARED = {"id": 4242, "name": "Capers", "slug": "capers", "dynamic": False, "items": 1, "private": True, "user_name": "snoak", "updated": "2026-10-03T00:00:00.000Z"}
ITEM = {"id": 949, "rank": 1, "mediatype": "movie", "title": "Heat", "release_year": 1995, "ids": {"imdb": "tt0113277", "tmdb": 949}}


class _Resp:
    def __init__(self, body, status=200, headers=None):
        self._body, self.status_code, self.text, self.headers = body, status, "x", dict(headers or {})

    def json(self):
        return self._body


def _liked(*rows):
    return {"lists": list(rows), "pagination": {"page": 1, "limit": 100, "offset": 0, "total": len(rows), "has_more": False}}


@pytest.fixture(autouse=True)
def _clear_memo(monkeypatch, tmp_path):
    from providers.sync import _playlist_memo as playlist_memo

    monkeypatch.setattr(playlist_memo, "_memo_dir", lambda: tmp_path / "playlist_memo")


def _adapter(monkeypatch, routes):
    table = {("GET", f"{B}/lists/user"): OWN, ("GET", f"{B}/lists/liked"): _liked(LIKED_ROW, STATIC_LIKED, OWN[0]), **routes}
    calls = []

    def fake(adapter, method, url, **kwargs):
        calls.append((method, url))
        body = table.get((method, url))
        if isinstance(body, _Resp):
            return body
        if body is None:
            if method != "GET":
                raise AssertionError(f"unexpected write {method} {url}")
            return _Resp({"error": "Not found"}, 404)
        return _Resp(body)

    monkeypatch.setattr(pl, "mdblist_request", fake)
    monkeypatch.setattr(pl, "has_auth", lambda cfg: True)
    monkeypatch.setattr(pl, "cfg_section", lambda adapter: {})
    return SimpleNamespace(instance_id="default"), calls


def test_liked_lists_are_listed_read_only(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {})
    res = {r.id: r for r in pl.list_resources(adapter)}
    assert list(res) == ["__watchlist__", "37673", "2194", "121077"]
    own = res["37673"]
    assert own.can_add and own.name == "MCU" and own.extra["updated_at"] == "2026-10-01T00:00:00.000Z"
    static = res["121077"]
    assert static.name == "Noir by wave" and not static.can_add and not static.can_remove
    assert static.extra["endpoint_type"] == "liked_list" and static.extra["public_list"] and not static.extra["can_delete"]
    dynamic = res["2194"]
    assert dynamic.is_smart and dynamic.is_discovery and dynamic.media_types == ("show",)
    assert dynamic.extra["endpoint_type"] == "liked_list" and not dynamic.can_add


def test_own_list_discovery_failure_raises(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/user"): _Resp({}, 500)})
    with pytest.raises(pl.MDBListPlaylistError):
        pl.list_resources(adapter)


def test_liked_failure_keeps_own_lists(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/liked"): _Resp({}, 500)})
    assert [r.id for r in pl.list_resources(adapter)] == ["__watchlist__", "37673"]


@pytest.mark.parametrize("ref", ["https://mdblist.com/lists/snoak/heists", "mdblist.com/lists/snoak/heists/", "snoak/heists"])
def test_resolve_website_link(monkeypatch, ref):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/snoak/heists"): [PUBLIC]})
    res = pl.resolve(adapter, ref)
    assert res.id == "555" and res.name == "Heists by snoak"
    assert res.extra["endpoint_type"] == "public_list" and not res.can_add


def test_resolve_numeric_id_and_own_list(monkeypatch):
    adapter, calls = _adapter(monkeypatch, {("GET", f"{B}/lists/555"): [PUBLIC]})
    assert pl.resolve(adapter, "555").name == "Heists by snoak"
    own = pl.resolve(adapter, "https://mdblist.com/lists/37673")
    assert own.can_add and own.name == "MCU"
    assert ("GET", f"{B}/lists/37673") not in calls


def test_resolve_liked_link_returns_listed_resource(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/gary/latest-tv-shows"): [LIKED_ROW]})
    assert pl.resolve(adapter, "https://mdblist.com/lists/gary/latest-tv-shows").extra["endpoint_type"] == "liked_list"


def test_resolve_private_or_missing(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/snoak/secret"): [{**PUBLIC, "id": 9, "private": True}]})
    with pytest.raises(PlaylistUnavailableError):
        pl.resolve(adapter, "mdblist.com/lists/snoak/secret")
    with pytest.raises(PlaylistUnavailableError):
        pl.resolve(adapter, "mdblist.com/lists/snoak/gone")


@pytest.mark.parametrize("ref", ["https://trakt.tv/lists/555", "https://mdblist.com/lists/user/snoak", "mdblist.com/lists/official/popular", "a/b/c", ""])
def test_resolve_rejects_unsupported_links(monkeypatch, ref):
    adapter, _ = _adapter(monkeypatch, {})
    with pytest.raises(PlaylistLinkError):
        pl.resolve(adapter, ref)


def test_snapshot_of_public_list_by_id(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/555"): [PUBLIC], ("GET", f"{B}/lists/555/items"): [ITEM]})
    snap = pl.get_snapshot(adapter, "555")
    assert snap.resource.name == "Heists by snoak" and not snap.resource.can_add
    assert [it.item.get("title") for it in snap.items] == ["Heat"]


def test_snapshot_unavailable_list(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {})
    with pytest.raises(PlaylistUnavailableError):
        pl.get_snapshot(adapter, "999")


def test_unchanged_list_is_not_read_again(monkeypatch):
    adapter, calls = _adapter(monkeypatch, {("GET", f"{B}/lists/121077/items"): [ITEM]})
    first = pl.get_snapshot(adapter, "121077")
    second = pl.get_snapshot(adapter, "121077")
    assert [it.item.get("title") for it in second.items] == [it.item.get("title") for it in first.items] == ["Heat"]
    assert calls.count(("GET", f"{B}/lists/121077/items")) == 1


def test_write_drops_memo(monkeypatch):
    routes = {("GET", f"{B}/lists/37673/items"): [ITEM], ("POST", f"{B}/lists/37673/items/add"): {"added": {"movies": 1}}}
    adapter, calls = _adapter(monkeypatch, routes)
    pl.get_snapshot(adapter, "37673")
    pl.add(adapter, "37673", [{"type": "movie", "title": "Se7en", "ids": {"tmdb": 807}}])
    pl.get_snapshot(adapter, "37673")
    assert calls.count(("GET", f"{B}/lists/37673/items")) == 2


@pytest.mark.parametrize("lid", ["121077", "2194"])
def test_writes_to_liked_lists_are_refused(monkeypatch, lid):
    adapter, _ = _adapter(monkeypatch, {})
    with pytest.raises(PlaylistReadOnlyError):
        pl.add(adapter, lid, [{"type": "movie", "ids": {"tmdb": 807}}])
    with pytest.raises(pl.MDBListNotOwnedError):
        pl.rename(adapter, lid, "Mine")


@pytest.mark.parametrize("ref", [f"https://mdblist.com/lists/share/{TOKEN}/", f"mdblist.com/lists/share/{TOKEN}", f"share:{TOKEN}"])
def test_resolve_share_link_reads_private_list(monkeypatch, ref):
    adapter, calls = _adapter(monkeypatch, {("GET", f"{B}/lists/share/{TOKEN}"): [SHARED]})
    res = pl.resolve(adapter, ref)
    assert res.id == f"share:{TOKEN}" and res.name == "Capers by snoak"
    assert "share_token" not in res.extra and res.extra["list_id"] == "4242" and res.extra["private"]
    assert res.extra["endpoint_type"] == "share_link" and res.extra["public_list"] and not res.can_add and not res.can_remove
    assert ("GET", f"{B}/lists/4242") not in calls


def test_resolve_share_link_to_own_list_returns_own_resource(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/share/{TOKEN}"): [{**SHARED, "id": 37673}]})
    res = pl.resolve(adapter, f"https://mdblist.com/lists/share/{TOKEN}")
    assert res.id == "37673" and res.can_add


def test_saved_share_id_of_own_list_stays_a_share_link(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/share/{TOKEN}"): [{**SHARED, "id": 37673}]})
    res = pl.resolve(adapter, f"share:{TOKEN}")
    assert res.id == f"share:{TOKEN}" and res.extra["endpoint_type"] == "share_link"


def test_own_list_with_expired_auth_asks_to_reconnect(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/user"): _Resp({}, 401)})
    with pytest.raises(PlaylistAuthError):
        pl.get_snapshot(adapter, "37673")
    with pytest.raises(PlaylistAuthError):
        pl.resolve(adapter, "37673")


def test_resolve_dead_share_link(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {})
    with pytest.raises(PlaylistUnavailableError):
        pl.resolve(adapter, f"https://mdblist.com/lists/share/{TOKEN}")


def test_snapshot_of_share_link_reads_share_items(monkeypatch):
    routes = {("GET", f"{B}/lists/share/{TOKEN}"): [SHARED], ("GET", f"{B}/lists/share/{TOKEN}/items"): [ITEM]}
    adapter, calls = _adapter(monkeypatch, routes)
    snap = pl.get_snapshot(adapter, f"share:{TOKEN}")
    assert snap.resource.id == f"share:{TOKEN}" and not snap.resource.can_add
    assert [it.item.get("title") for it in snap.items] == ["Heat"]
    assert not any(url.startswith(f"{B}/lists/4242") for _, url in calls)


def test_snapshot_of_revoked_share_link_hides_token(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {})
    with pytest.raises(PlaylistUnavailableError) as err:
        pl.get_snapshot(adapter, f"share:{TOKEN}")
    assert TOKEN not in str(err.value) and "no longer shared" in str(err.value)
    fallback = pl._public_list_resource(adapter, f"share:{TOKEN}")
    assert TOKEN not in fallback.name and fallback.extra["endpoint_type"] == "share_link"


def test_share_lookup_failure_does_not_log_token(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {})
    logged = []

    def boom(adapter, method, url, **kwargs):
        raise ConnectionError(f"Max retries exceeded with url: {url}")

    monkeypatch.setattr(pl, "mdblist_request", boom)
    monkeypatch.setattr(pl, "_warn", lambda event, **fields: logged.append((event, fields)))
    pl._public_list_resource(adapter, f"share:{TOKEN}")
    assert logged and all(TOKEN not in str(fields) for _, fields in logged)


def test_share_link_to_liked_list_keeps_share_reads(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/share/{TOKEN}"): [{**SHARED, "id": 121077}]})
    res = pl.resolve(adapter, f"https://mdblist.com/lists/share/{TOKEN}")
    assert res.id == f"share:{TOKEN}" and res.extra["endpoint_type"] == "share_link"


def test_share_prefix_is_case_insensitive(monkeypatch):
    routes = {("GET", f"{B}/lists/share/{TOKEN}"): [SHARED], ("GET", f"{B}/lists/share/{TOKEN}/items"): [ITEM]}
    adapter, _ = _adapter(monkeypatch, routes)
    assert pl.get_snapshot(adapter, f"SHARE:{TOKEN}").resource.id == f"share:{TOKEN}"


def test_writes_to_share_link_are_refused(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/share/{TOKEN}"): [SHARED]})
    with pytest.raises(pl.MDBListNotOwnedError):
        pl.add(adapter, f"share:{TOKEN}", [{"type": "movie", "ids": {"tmdb": 807}}])


def test_share_link_with_server_error_is_not_reported_as_revoked(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/share/{TOKEN}"): _Resp({}, 503)})
    with pytest.raises(pl.MDBListPlaylistError):
        pl.resolve(adapter, f"https://mdblist.com/lists/share/{TOKEN}")


def test_share_link_with_expired_auth_asks_to_reconnect(monkeypatch):
    adapter, _ = _adapter(monkeypatch, {("GET", f"{B}/lists/share/{TOKEN}"): _Resp({}, 401)})
    with pytest.raises(PlaylistAuthError):
        pl.resolve(adapter, f"https://mdblist.com/lists/share/{TOKEN}")


def test_share_link_add_fails_retryably_when_own_lists_fail(monkeypatch):
    routes = {
        ("GET", f"{B}/lists/user"): _Resp({}, 500),
        ("GET", f"{B}/lists/share/{TOKEN}"): [{**SHARED, "id": 37673}],
        ("GET", f"{B}/lists/share/{TOKEN}/items"): [ITEM],
    }
    adapter, _ = _adapter(monkeypatch, routes)
    with pytest.raises(pl.MDBListPlaylistError):
        pl.resolve(adapter, f"https://mdblist.com/lists/share/{TOKEN}")
    assert [it.item.get("title") for it in pl.get_snapshot(adapter, f"share:{TOKEN}").items] == ["Heat"]


def test_saved_share_link_with_expired_auth_asks_to_reconnect(monkeypatch):
    routes = {("GET", f"{B}/lists/share/{TOKEN}"): _Resp({}, 401), ("GET", f"{B}/lists/share/{TOKEN}/items"): _Resp({}, 401)}
    adapter, _ = _adapter(monkeypatch, routes)
    with pytest.raises(PlaylistAuthError):
        pl.get_snapshot(adapter, f"share:{TOKEN}")


def test_a_short_list_read_fails(monkeypatch, tmp_path):
    short = {"movies": [], "shows": [], "total_items": 10, "pagination": {"has_more": False}}
    adapter, _calls = _adapter(monkeypatch, {("GET", f"{B}/lists/121077/items"): short})
    with pytest.raises(pl.MDBListPlaylistError, match="incomplete"):
        pl.get_snapshot(adapter, "121077")
    assert not list(tmp_path.glob("playlist_memo/mdblist.*.json"))


def test_a_list_read_below_the_list_count_is_not_kept(monkeypatch):
    adapter, calls = _adapter(monkeypatch, {("GET", f"{B}/lists/121077/items"): []})
    assert pl.get_snapshot(adapter, "121077").items == []
    pl.get_snapshot(adapter, "121077")
    assert calls.count(("GET", f"{B}/lists/121077/items")) == 2


def test_an_odd_row_in_the_list_read_keeps_every_memo(monkeypatch):
    from providers.sync import _playlist_memo as playlist_memo
    from cw_platform.playlists import PlaylistItem

    adapter, _calls = _adapter(monkeypatch, {})
    stamp = ("2026-10-01T00:00:00.000Z", 1)
    item = [PlaylistItem(key="tmdb:949", item={"type": "movie", "ids": {"tmdb": "949"}})]
    pl.list_resources(adapter)
    playlist_memo.memo_put("mdblist", pl._instance_id(adapter), "37673", stamp, item)
    _adapter(monkeypatch, {("GET", f"{B}/lists/user"): [{"name": "no id"}]})
    pl.list_resources(adapter)
    assert playlist_memo.memo_get("mdblist", pl._instance_id(adapter), "37673", stamp) == item


def test_a_list_read_that_matches_its_page_total_but_not_the_list_count_is_not_kept(monkeypatch):
    page = {"movies": [ITEM], "shows": [], "total_items": 1, "pagination": {"has_more": False}}
    adapter, calls = _adapter(monkeypatch, {
        ("GET", f"{B}/lists/liked"): _liked(LIKED_ROW, {**STATIC_LIKED, "items": 2}, OWN[0]),
        ("GET", f"{B}/lists/121077/items"): page,
    })
    assert len(pl.get_snapshot(adapter, "121077").items) == 1
    pl.get_snapshot(adapter, "121077")
    assert calls.count(("GET", f"{B}/lists/121077/items")) == 2


def test_a_list_read_with_a_broken_row_fails(monkeypatch, tmp_path):
    page = {"movies": [ITEM, None], "shows": [], "pagination": {"has_more": False}}
    adapter, _calls = _adapter(monkeypatch, {("GET", f"{B}/lists/121077/items"): page})
    with pytest.raises(pl.MDBListPlaylistError, match="invalid"):
        pl.get_snapshot(adapter, "121077")
    assert not list(tmp_path.glob("playlist_memo/mdblist.*.json"))
