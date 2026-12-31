# tests/test_global_search.py
# CrossWatch - Global search finds Hub titles across history, watchlist, ratings and collection
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import profileAPI
from services import dashboard_widgets, profile_history


def _episode(number: int) -> dict[str, Any]:
    return {
        "type": "episode", "title": "Ted Lasso", "series_title": "Ted Lasso", "season": 1, "episode": number,
        "ids": {"tvdb": 9000 + number}, "show_ids": {"tmdb": 97546, "tvdb": 383203},
        "watched_at": f"2026-09-0{number}T20:00:00Z",
    }


LASSO_ROPE = {"type": "movie", "title": "Lasso Rope", "year": 2001, "ids": {"tmdb": 77}, "watched_at": "2026-08-01T10:00:00Z"}
HEAT = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": 949, "imdb": "tt0113277"}, "watched_at": "2026-09-10T20:00:00Z"}


def _history_index() -> dict[str, Any]:
    items = {f"tvdb:383203#s01e0{n}@2026-09-0{n}": _episode(n) for n in (1, 2)}
    items.update({"tmdb:77@2026-08-01": LASSO_ROPE, "tmdb:949@2026-09-10": HEAT})
    state = {"providers": {"TRAKT": {"history": {"baseline": {"items": items}}}}}
    return profile_history.build_history_index("synced", state=state, tracker_items={}, user_filter={})


def _watchlist_index() -> dict[str, Any]:
    items = [
        {"type": "show", "title": "Ted Lasso", "year": 2020, "ids": {"tmdb": 97546}, "sources": ["TRAKT"]},
        {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": 949}, "sources": ["TRAKT"]},
    ]
    return profile_history.build_history_index("watchlist", state=items)


def _ratings_index() -> dict[str, Any]:
    items = {"tmdb:949": {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": 949}, "rating": 9, "rated_at": "2026-09-10T20:00:00Z"}}
    state = {"providers": {"TRAKT": {"ratings": {"baseline": {"items": items}}}}}
    return profile_history.build_history_index("ratings", state=state, tracker_items={}, user_filter={})


class _AllSetUp(set):
    def __contains__(self, _item: object) -> bool:
        return True


def _collection_index(monkeypatch) -> Any:
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda _cfg: _AllSetUp())
    items = {
        "tmdb:949": {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "collected_at": "2026-01-01T00:00:00Z"},
        "tmdb:97546": {"type": "show", "title": "Ted Lasso", "year": 2020, "ids": {"tmdb": "97546"}, "collected_at": "2026-01-02T00:00:00Z"},
        "tmdb:97546#s01e01": {"type": "episode", "title": "Ted Lasso", "series_title": "Ted Lasso", "season": 1, "episode": 1,
                              "ids": {"tvdb": "9001"}, "show_ids": {"tmdb": "97546"}},
        "tmdb:555": {"type": "movie", "title": "Lassoed", "year": 2010, "ids": {"tmdb": "555"}, "library_title": "Heat Shelf"},
    }
    state = {"providers": {"PLEX": {"collection": {"baseline": {"items": items}}}}}
    return profileAPI._collection_index(state, {}, "", None)


@pytest.fixture(autouse=True)
def _isolate(monkeypatch):
    monkeypatch.setattr(dashboard_widgets, "_history_alias_representatives", lambda: {})
    monkeypatch.setattr(dashboard_widgets, "_metadata_manager", lambda: None)
    profile_history.clear_history_cache()
    yield
    profile_history.clear_history_cache()


def test_episodes_group_into_one_show_and_title_prefix_ranks_first() -> None:
    hits = profile_history.search_titles(_history_index(), "Lasso", 8)
    assert [(hit["title"], hit["kind"]) for hit in hits] == [("Lasso Rope", "movie"), ("Ted Lasso", "show")]
    show = hits[1]
    assert show["count"] == 2 and show["tmdb"] == 97546 and show["rating"] is None
    assert profile_history.search_titles(_history_index(), "  ", 8) == []
    assert profile_history.search_titles(_history_index(), "trakt", 8) == []
    assert profile_history.search_titles(_history_index(), "tmdb", 8) == []
    assert [hit["title"] for hit in profile_history.search_titles(_history_index(), "Lasso", 8, kind="show")] == ["Ted Lasso"]
    assert len(profile_history.search_titles(_history_index(), "a", 1)) == 1


def test_recently_watched_lists_the_latest_titles_with_their_last_episode() -> None:
    hits = profile_history.recent_titles(_history_index(), 5)
    assert [(hit["title"], hit["kind"]) for hit in hits] == [("Heat", "movie"), ("Ted Lasso", "show"), ("Lasso Rope", "movie")]
    assert hits[1]["view"] == {"season": 1, "episode": 2} and "view" not in hits[0]
    assert len(profile_history.recent_titles(_history_index(), 1)) == 1
    assert profile_history.recent_titles(_history_index(), 0) == []
    assert "view" not in profile_history.search_titles(_history_index(), "Lasso", 8)[1]


def _client(monkeypatch, *, user: dict[str, Any], uid: str = "admin", broken: str = "") -> tuple[TestClient, list[str]]:
    monkeypatch.setattr(profileAPI, "_profile_context", lambda request: ({}, {}, uid, {}, user, "session"))
    monkeypatch.setattr(profileAPI, "effective_user_profile_id", lambda cfg, token, requested: requested)
    indexes = {"synced": _history_index(), "watchlist": _watchlist_index(), "ratings": _ratings_index()}
    reads: list[str] = []

    def lookup(cfg, profile_id, source):
        reads.append(f"{profile_id}:{source}" if profile_id else source)
        if source == broken:
            raise RuntimeError("unreadable")
        return indexes[source]

    monkeypatch.setattr(profileAPI, "_search_history_index", lookup)
    monkeypatch.setattr(profileAPI, "_profile_history_index", lambda *_args, **_kw: pytest.fail("search must not build"))
    collection = _collection_index(monkeypatch)

    def ready(cfg, profile_id):
        reads.append(f"{profile_id}:collection" if profile_id else "collection")
        return collection

    monkeypatch.setattr(profileAPI, "_collection_ready", ready)
    app = FastAPI()
    app.include_router(profileAPI.router)
    return TestClient(app), reads


def test_search_merges_one_title_across_hub_lists(monkeypatch) -> None:
    client, reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID)
    items = client.get("/api/profile/search", params={"q": "heat"}).json()["items"]
    assert reads == ["synced", "watchlist", "ratings", "collection"]
    assert len(items) == 1
    heat = items[0]
    assert (heat["title"], heat["kind"], heat["year"], heat["tmdb"]) == ("Heat", "movie", 1995, 949)
    assert [source["tab"] for source in heat["sources"]] == ["history", "watchlist", "ratings", "collection"]
    assert all(source["type"] == "movie" for source in heat["sources"])
    assert heat["sources"][2]["rating"] == 9

    lasso = client.get("/api/profile/search", params={"q": "ted lasso"}).json()["items"]
    assert [(item["title"], [source["tab"] for source in item["sources"]]) for item in lasso] == [("Ted Lasso", ["history", "watchlist", "collection"])]
    assert [source["type"] for source in lasso[0]["sources"]] == ["show", "show", ""]


def test_short_query_reads_nothing(monkeypatch) -> None:
    client, reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID)
    assert client.get("/api/profile/search", params={"q": " h "}).json() == {"ok": True, "items": []}
    assert reads == []


def test_managed_user_without_watchlist_access_never_reads_the_watchlist(monkeypatch) -> None:
    client, reads = _client(monkeypatch, user={"permissions": {"watchlist": False}}, uid="user-1")
    items = client.get("/api/profile/search", params={"q": "heat"}).json()["items"]
    assert "watchlist" not in reads
    assert [source["tab"] for source in items[0]["sources"]] == ["history", "ratings", "collection"]


def test_an_unreadable_list_leaves_the_others_searchable(monkeypatch) -> None:
    client, _reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID, broken="synced")
    items = client.get("/api/profile/search", params={"q": "heat"}).json()["items"]
    assert [source["tab"] for source in items[0]["sources"]] == ["watchlist", "ratings", "collection"]


def test_view_as_searches_the_viewed_profile(monkeypatch) -> None:
    client, reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID)
    items = client.get("/api/profile/search", params={"q": "heat", "user_profile": "family"}).json()["items"]
    assert reads == ["family:synced", "family:watchlist", "family:ratings", "family:collection"]
    assert items[0]["title"] == "Heat"


def test_show_links_keep_every_rated_part_and_odd_watchlist_types() -> None:
    show = {"kind": "show", "type": "show"}
    assert profileAPI._search_link_type("history", show) == "show"
    assert profileAPI._search_link_type("watchlist", show) == "show"
    assert profileAPI._search_link_type("watchlist", {"kind": "show", "type": "anime"}) == "anime"
    assert profileAPI._search_link_type("watchlist", {"kind": "show", "type": "other"}) == ""
    assert profileAPI._search_link_type("ratings", show) == ""
    assert profileAPI._search_link_type("ratings", {"kind": "movie", "type": "movie"}) == "movie"


def test_episode_jumps_only_ask_for_shows(monkeypatch) -> None:
    client, _reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID)
    items = client.get("/api/profile/search", params={"q": "lasso", "kind": "show"}).json()["items"]
    assert [(item["title"], item["kind"]) for item in items] == [("Ted Lasso", "show")]


def test_collection_titles_match_on_title_only_and_skip_episodes(monkeypatch) -> None:
    index = _collection_index(monkeypatch)
    assert [(hit["title"], hit["kind"], hit["tmdb"]) for hit in index.search_titles("lasso", 8)] == [("Lassoed", "movie", "555"), ("Ted Lasso", "show", "97546")]
    assert [hit["title"] for hit in index.search_titles("lasso", 8, kind="show")] == ["Ted Lasso"]
    assert [hit["title"] for hit in index.search_titles("heat", 8)] == ["Heat"]
    assert index.search_titles("plex", 8) == []
    assert profileAPI._search_link_type("collection", {"kind": "show", "type": "show"}) == ""


def test_collection_search_only_uses_a_ready_index(monkeypatch) -> None:
    warmed: list[str] = []
    monkeypatch.setattr(profileAPI, "collection_cache_fingerprint", lambda: ("search", 1))
    monkeypatch.setattr(profileAPI, "_warm_once", lambda source, profile_id: warmed.append(f"{source}:{profile_id}"))
    monkeypatch.setattr(profileAPI, "_remember_index", lambda *_args: pytest.fail("search must not keep the collection warm"))
    monkeypatch.setattr(profileAPI, "_collection_state", lambda: pytest.fail("search must not build the collection"))
    profileAPI.clear_collection_indexes()
    assert profileAPI._collection_ready({}, "") is None
    assert warmed == ["collection:"]
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda _cfg: _AllSetUp())
    state = {"providers": {"PLEX": {"collection": {"baseline": {"items": {"tmdb:949": {"type": "movie", "title": "Heat", "ids": {"tmdb": "949"}}}}}}}}
    built = profileAPI._collection_index(state, {}, "", ("search", 1))
    assert profileAPI._collection_ready({}, "") is built
    with profileAPI._COLLECTION_CACHE_LOCK:
        profileAPI._COLLECTION_INDEXES.clear()
    assert profileAPI._collection_ready({}, "").search_titles("heat", 8)[0]["title"] == "Heat"
    profileAPI.clear_collection_indexes()


def test_recently_watched_reads_the_saved_history_of_the_viewed_profile(monkeypatch) -> None:
    client, reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID)
    items = client.get("/api/profile/search/recent", params={"user_profile": "family"}).json()["items"]
    assert reads == ["family:synced"]
    assert [item["title"] for item in items] == ["Heat", "Ted Lasso", "Lasso Rope"]
    assert items[1]["view"] == {"season": 1, "episode": 2}
    assert items[1]["sources"] == [{"tab": "history", "type": "show", "count": 2}]
    assert "view" not in items[0]


def test_recently_watched_is_empty_when_history_is_unreadable(monkeypatch) -> None:
    client, _reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID, broken="synced")
    assert client.get("/api/profile/search/recent").json() == {"ok": True, "items": [], "tracker": ""}


def _titles(client: TestClient, query: str) -> list[tuple[str, list[str]]]:
    items = client.get("/api/profile/search", params={"q": query}).json()["items"]
    return [(item["title"], [source["tab"] for source in item["sources"]]) for item in items]


def test_a_pasted_id_or_link_finds_the_title(monkeypatch) -> None:
    client, _reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID)
    assert _titles(client, "tmdb:949") == [("Heat", ["history", "watchlist", "ratings", "collection"])]
    assert _titles(client, "tt0113277") == [("Heat", ["history"])]
    assert _titles(client, "https://www.imdb.com/title/tt0113277/") == [("Heat", ["history"])]
    assert _titles(client, "https://www.themoviedb.org/tv/97546-ted-lasso") == [("Ted Lasso", ["history", "watchlist", "collection"])]
    assert _titles(client, "https://www.themoviedb.org/movie/97546") == []
    assert _titles(client, "tmdb:94") == []
    assert client.get("/api/profile/search", params={"q": "tvdb:383203"}).json()["match"] == "id"


def test_filter_words_narrow_the_titles(monkeypatch) -> None:
    client, _reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID)
    assert sorted(title for title, _tabs in _titles(client, "lasso movie")) == ["Lasso Rope", "Lassoed"]
    assert [title for title, _tabs in _titles(client, "ted lasso show")] == ["Ted Lasso"]
    assert [title for title, _tabs in _titles(client, "1995")] == ["Heat"]
    assert [title for title, _tabs in _titles(client, "8+")] == ["Heat"]
    assert _titles(client, "10+") == []
    assert sorted(title for title, _tabs in _titles(client, "lasso unrated")) == ["Lasso Rope", "Lassoed", "Ted Lasso"]
    assert _titles(client, "lasso rated") == []


def test_filter_words_keep_titles_that_contain_them() -> None:
    assert profileAPI._search_filters("the truman show") == ("the truman", {"kind": "show"})
    assert profileAPI._search_filters("blade runner 2049 8+") == ("blade runner", {"year": 2049, "min": 8, "rated": True})
    blade = {"kind": "movie", "title": "Blade Runner 2049", "year": 2017, "sources": [{"tab": "ratings", "rating": 9}]}
    assert profileAPI._search_keeps(blade, {"year": 2049, "min": 8, "rated": True})
    assert profileAPI._search_keeps({"kind": "movie", "title": "The Truman Show", "year": 1998, "sources": []}, {"kind": "show"})
    assert not profileAPI._search_keeps({"kind": "movie", "title": "Heat", "year": 1995, "sources": []}, {"kind": "show"})
    assert profileAPI._search_filters("2012") == ("", {"year": 2012})
    assert profileAPI._search_id_needles("heat") is None
    assert profileAPI._search_id_needles("https://simkl.com/movies/53536/heat") == (["simkl:53536"], "movie")


def test_recently_watched_names_the_tracker_only_when_its_store_exists(monkeypatch) -> None:
    client, _reads = _client(monkeypatch, user={"is_admin": True}, uid=profileAPI.ADMIN_USER_ID)
    monkeypatch.setattr(profileAPI.hub_tracker, "tracker_instance", lambda cfg, request, requested="", chosen="": "default")
    monkeypatch.setattr(profileAPI.hub_tracker, "tracker_store", lambda cfg, instance: object())
    assert client.get("/api/profile/search/recent").json()["tracker"] == "default"
    monkeypatch.setattr(profileAPI.hub_tracker, "tracker_store", lambda cfg, instance: None)
    assert client.get("/api/profile/search/recent").json()["tracker"] == ""


@pytest.fixture
def marks_client(monkeypatch):
    indices = {"synced": _history_index(), "watchlist": _watchlist_index(), "ratings": _ratings_index()}
    user = {"id": "u1", "permissions": {"watchlist": True}}
    seen: list[tuple[str, str]] = []

    def index(_cfg, profile_id, source):
        seen.append((source, profile_id))
        return indices.get(source)

    monkeypatch.setattr(profileAPI, "_profile_context", lambda _request: ({}, {}, "u1", {}, user, "token"))
    monkeypatch.setattr(profileAPI, "effective_user_profile_id", lambda _cfg, _token, wanted: wanted or "own")
    monkeypatch.setattr(profileAPI, "_search_history_index", index)
    monkeypatch.setattr(profileAPI, "_collection_ready", lambda _cfg, _profile_id: _collection_index(monkeypatch))
    app = FastAPI()
    app.include_router(profileAPI.router)
    return TestClient(app), indices, user, seen


def test_title_marks_reads_all_saved_lists_in_one_call(marks_client) -> None:
    client, _indices, _user, seen = marks_client
    movies = client.get("/api/profile/title-marks?type=movie&tmdb=949,77,12345").json()
    assert movies == {"ok": True, "titles": {
        "949": {"history": {"whole": True, "episodes": 0}, "watchlist": True, "rating": 9, "collection": True},
        "77": {"history": {"whole": True, "episodes": 0}},
    }}
    assert {profile for _source, profile in seen} == {"own"}
    shows = client.get("/api/profile/title-marks?type=show&tmdb=97546,949&user_profile=kids").json()
    assert shows["titles"] == {"97546": {"history": {"whole": False, "episodes": 2}, "watchlist": True, "collection": True}}
    assert seen[-1][1] == "kids"


def test_title_marks_counts_each_episode_once(marks_client) -> None:
    client, indices, _user, _seen = marks_client
    items = {f"tvdb:383203#s01e01@{n}": {**_episode(1), "watched_at": f"2026-09-0{n}T20:00:00Z"} for n in (1, 2, 3)}
    state = {"providers": {"TRAKT": {"history": {"baseline": {"items": items}}}}}
    indices["synced"] = profile_history.build_history_index("synced", state=state, tracker_items={}, user_filter={})
    shows = client.get("/api/profile/title-marks?type=show&tmdb=97546").json()
    assert shows["titles"]["97546"]["history"] == {"whole": False, "episodes": 1}


def test_title_marks_uses_the_newest_title_rating_and_skips_episode_ratings(marks_client) -> None:
    client, indices, _user, _seen = marks_client
    items = {
        "tmdb:949": {"type": "movie", "title": "Heat", "ids": {"tmdb": 949}, "rating": 9, "rated_at": "2026-09-10T20:00:00Z"},
        "tvdb:383203#s01e01": {**_episode(1), "rating": 4, "rated_at": "2026-09-10T20:00:00Z"},
    }
    state = {"providers": {"TRAKT": {"ratings": {"baseline": {"items": items}}}}}
    indices["ratings"] = profile_history.build_history_index("ratings", state=state, tracker_items={}, user_filter={})
    assert client.get("/api/profile/title-marks?type=movie&tmdb=949").json()["titles"]["949"]["rating"] == 9
    assert "rating" not in client.get("/api/profile/title-marks?type=show&tmdb=97546").json()["titles"]["97546"]


def test_title_marks_hides_the_watchlist_without_permission(marks_client) -> None:
    client, _indices, user, _seen = marks_client
    user["permissions"] = {"watchlist": False}
    assert "watchlist" not in client.get("/api/profile/title-marks?type=movie&tmdb=949").json()["titles"]["949"]


def test_title_marks_survive_a_missing_list(marks_client) -> None:
    client, indices, _user, _seen = marks_client
    indices.pop("synced")
    assert client.get("/api/profile/title-marks?type=movie&tmdb=949").json()["titles"]["949"] == {"watchlist": True, "rating": 9, "collection": True}


@pytest.mark.parametrize("ids", ["", "a", "1,", "0", "-1", ",".join(str(n) for n in range(1, 52))])
def test_title_marks_rejects_bad_ids(marks_client, ids) -> None:
    assert marks_client[0].get("/api/profile/title-marks", params={"type": "movie", "tmdb": ids}).status_code == 400
