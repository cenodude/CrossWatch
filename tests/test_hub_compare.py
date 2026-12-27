# /tests/test_hub_compare.py
# CrossWatch - Hub Compare tab: accounts, instances, differences, settings and access
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import threading
from datetime import datetime, timezone
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import profileAPI
from services import compare_store, dashboard_widgets, hub_compare, profile_history

DAY = 86400
BASE = 1_760_000_000
TRAKT, PLEX, LIVING = "TRAKT:default", "PLEX:default", "PLEX:P1"


def _stamp(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _movie(number: int, *epochs: int, title: str = "") -> dict[str, Any]:
    item = {"type": "movie", "title": title or f"Movie {number}", "year": 2000 + number, "ids": {"tmdb": number}}
    return {f"tmdb:{number}@{epoch}": {**item, "watched_at": _stamp(epoch)} for epoch in epochs}


def _episodes(show: int, season: int, numbers: Any, start: int = BASE, title: str = "Lost") -> dict[str, Any]:
    return {f"tmdb:{show}#s{season:02d}e{number:02d}@{start + number * DAY}": {
        "type": "episode", "title": f"Episode {number}", "series_title": title, "season": season, "episode": number,
        "ids": {}, "show_ids": {"tmdb": show}, "watched_at": _stamp(start + number * DAY)} for number in numbers}


def _state(feature: str, **accounts: dict[str, Any]) -> dict[str, Any]:
    providers: dict[str, Any] = {}
    for name, items in accounts.items():
        provider, _sep, instance = name.partition("_")
        node = providers.setdefault(provider, {})
        if instance:
            node = node.setdefault("instances", {}).setdefault(instance, {})
        node[feature] = {"baseline": {"items": items}}
    return {"providers": providers}


@pytest.fixture(autouse=True)
def _isolate(config_base, monkeypatch):
    monkeypatch.setattr(dashboard_widgets, "_history_alias_representatives", lambda: {})
    monkeypatch.setattr(dashboard_widgets, "_metadata_manager", lambda: None)
    monkeypatch.setattr(compare_store, "CONFIG_BASE", lambda: config_base)
    profile_history.clear_history_cache()
    yield
    profile_history.clear_history_cache()


def _index(state: dict[str, Any], source: str = "synced", **kw: Any) -> dict[str, Any]:
    return profile_history.build_history_index(source, state=state, tracker_items={}, user_filter={}, **kw)


def _page(index: Any, source: str = "history", settings: dict[str, Any] | None = None, **kw: Any) -> dict[str, Any]:
    return hub_compare.build_page(index, {}, source, "", compare_store.clean(settings or {}), resolve_art=False, **{"show": "all", **kw})


def _item(payload: dict[str, Any], title: str) -> dict[str, Any]:
    return next(item for item in payload["items"] if item["title"] == title)


def test_two_accounts_of_one_provider_are_compared_separately() -> None:
    index = _index(_state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE)}, PLEX=_movie(1, BASE), PLEX_P1={**_movie(1, BASE), **_movie(2, BASE)}))
    page = _page(index)
    assert [f"{row['provider']}:{row['instance']}" for row in page["accounts"]] == [PLEX, LIVING, TRAKT]
    assert [row["titles"] for row in page["accounts"]] == [1, 2, 2]
    assert [row["missing"] for row in page["accounts"]] == [1, 0, 0]
    assert [cell["state"] for cell in _item(page, "Movie 2")["cells"]] == ["gone", "held", "held"]
    assert page["counts"] == {"all": 2, "same": 1, "different": 1}
    only = _page(index, accounts=[LIVING, PLEX])
    assert only["groups"] == {"only:0": 1, "same": 1}
    assert [f"{row['provider']}:{row['instance']}" for row in only["accounts"]] == [LIVING, PLEX]


def test_shows_count_the_episodes_each_account_has() -> None:
    index = _index(_state("history", TRAKT=_episodes(9, 1, range(1, 11)), SIMKL=_episodes(9, 1, range(1, 9)), PLEX=_movie(5, BASE)))
    page = _page(index, accounts=[TRAKT, "SIMKL:default"])
    lost = _item(page, "Lost")
    assert lost["type"] == "show" and lost["group"] == "fewer"
    assert [(cell["have"], cell["of"], cell["diff"]) for cell in lost["cells"]] == [(10, 10, []), (8, 10, ["fewer"])]
    assert page["kinds"] == {"fewer": 1, "date": 0, "missing": 0}
    title = hub_compare.build_title(index, {}, "history", "", compare_store.clean({}), lost["key"], accounts=[TRAKT, "SIMKL:default"])
    assert title and [season["season"] for season in title["seasons"]] == [1] and not title["seasons"][0]["same"]
    assert [row["episode"] for row in title["seasons"][0]["episodes"] if row["cells"][1]["state"] == "gone"] == [9, 10]


def test_dates_follow_the_chosen_tolerance_and_rewatches_only_count_where_they_are_kept() -> None:
    index = _index(_state("history", TRAKT={**_movie(1, BASE, BASE + 200 * DAY), **_movie(2, BASE)},
                          SIMKL={**_movie(1, BASE), **_movie(2, BASE + 5 * DAY)}))
    page = _page(index)
    assert _item(page, "Movie 1")["group"] == "same"
    assert _item(page, "Movie 2")["group"] == "date"
    assert _item(page, "Movie 2")["cells"][0]["epoch"] != _item(page, "Movie 2")["cells"][1]["epoch"]
    assert _item(_page(index, settings={"dates": "week"}), "Movie 2")["group"] == "same"
    assert _item(_page(index, settings={"kinds": {"date": False}}), "Movie 2")["group"] == "same"

    both = _index(_state("history", TRAKT=_movie(1, BASE, BASE + 200 * DAY), MDBLIST={**_movie(1, BASE), **_movie(3, BASE, BASE + 90 * DAY)}))
    heat = _item(_page(both), "Movie 1")
    assert heat["group"] == "fewer"
    cells = dict(zip([row["provider"] for row in _page(both)["accounts"]], heat["cells"]))
    assert cells["MDBLIST"]["diff"] == ["plays"] and cells["MDBLIST"]["plays"] == 1 and cells["MDBLIST"]["most"] == 2


def test_times_within_a_day_are_the_same_watch() -> None:
    index = _index(_state("history", TRAKT=_movie(1, BASE), SIMKL=_movie(1, BASE + 20 * 3600)))
    assert _page(index)["counts"] == {"all": 1, "same": 1, "different": 0}


def test_server_gaps_can_be_left_out_of_the_count() -> None:
    state = _state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE)}, SIMKL={**_movie(1, BASE), **_movie(2, BASE)}, PLEX=_movie(1, BASE))
    index = _index(state, limited=lambda endpoints: {endpoint: None for endpoint in endpoints if endpoint[0] == "PLEX"})
    assert _item(_page(index), "Movie 2")["group"] == "missing"
    page = _page(index, settings={"servers": False})
    assert _item(page, "Movie 2")["group"] == "same"
    assert [cell["state"] for cell in _item(page, "Movie 2")["cells"]] == ["quiet", "held", "held"]


def test_server_gaps_that_do_not_count_are_not_copied() -> None:
    state = _state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE)}, SIMKL=_movie(1, BASE), PLEX=_movie(1, BASE))
    index = _index(state, limited=lambda endpoints: {endpoint: None for endpoint in endpoints if endpoint[0] == "PLEX"})
    key = _item(_page(index), "Movie 2")["key"]
    assert hub_compare.missing_keys(index, "history", "", [key], [PLEX], servers=True)[1] == 1
    assert hub_compare.missing_keys(index, "history", "", [key], [PLEX], servers=False)[1] == 0
    assert hub_compare.missing_keys(index, "history", "", [key], [PLEX, "SIMKL:default"], servers=False)[1] == 1


def test_titles_without_ids_stay_left_out_after_their_artwork_is_found(monkeypatch) -> None:
    bare = {f"heat@{BASE}": {"type": "movie", "title": "Heat", "year": 1995, "ids": {}, "watched_at": _stamp(BASE)}}
    state = _state("history", TRAKT={**bare, **_movie(1, BASE)}, SIMKL={**bare, **_movie(1, BASE)})
    index = profile_history.cached_history_index(("synced", "", "v1"), lambda: _index(state), group=("synced", ""))

    def found(rows: list[dict[str, Any]], **_kw: Any) -> list[dict[str, Any]]:
        for row in rows:
            if row["title"] == "Heat":
                row.update(tmdb=949, ids={**(row.get("ids") or {}), "tmdb": 949}, poster="/heat.jpg")
        return rows

    monkeypatch.setattr(dashboard_widgets, "_resolve_missing_art_rows", found)
    page = hub_compare.build_page(index, {}, "history", "", compare_store.clean({}), show="all")
    assert _item(_page(index), "Heat")["tmdb"] == 949
    left = hub_compare.title_items(index, "history", "", [_item(page, "Heat")["key"]])
    assert [item["title"] for item in _page(index, settings={"left_out": left})["items"]] == ["Movie 1"]


def test_scores_respect_provider_steps_unless_exact(monkeypatch) -> None:
    def rated(value: float) -> dict[str, Any]:
        return {"tmdb:1": {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": 1}, "rating": value, "rated_at": _stamp(BASE)}}

    index = _index(_state("ratings", TRAKT=rated(8), PLEX=rated(10)), "ratings")
    page = _page(index, "ratings", accounts=[TRAKT, PLEX])
    heat = _item(page, "Heat")
    assert heat["group"] == "score" and [cell["rating"] for cell in heat["cells"]] == [8, 10]
    assert heat["cells"][1]["delta"] == 2 and heat["cells"][1]["diff"] == ["score"]

    from cw_platform import rating_scales

    monkeypatch.setattr(rating_scales, "rating_comparator", lambda _cfg: lambda _ratings: True)
    assert _item(_page(index, "ratings"), "Heat")["group"] == "same"
    assert _item(_page(index, "ratings", settings={"exact": True}), "Heat")["group"] == "score"


def test_filters_search_sort_and_keys() -> None:
    index = _index(_state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE + DAY), **_movie(3, BASE)}, SIMKL={**_movie(1, BASE), **_movie(4, BASE)}))
    page = _page(index, show="different", sort="title", accounts=[TRAKT, "SIMKL:default"], include_keys=True)
    assert [item["title"] for item in page["items"]] == ["Movie 2", "Movie 3", "Movie 4"]
    assert page["keys"] == [item["key"] for item in page["items"]]
    assert [item["title"] for item in _page(index, missing=TRAKT)["items"]] == ["Movie 4"]
    assert [item["title"] for item in _page(index, search="movie 3")["items"]] == ["Movie 3"]
    assert [item["title"] for item in _page(index, settings={"group": False}, sort="recent")["items"]][0] == "Movie 2"
    assert _page(index, show="same")["total"] == 1
    small = _page(index, page_size=2, page=9)
    assert small["page"] == small["page_count"] == 2


def test_left_out_titles_disappear_from_every_count_and_come_back() -> None:
    index = _index(_state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE)}, SIMKL=_movie(1, BASE)))
    key = _item(_page(index), "Movie 2")["key"]
    added = compare_store.leave_out("anna", hub_compare.title_items(index, "history", "", [key]))
    assert added == [key] and compare_store.load("anna")["left_out"][0]["title"] == "Movie 2"
    assert _page(index, settings=compare_store.load("anna"))["counts"] == {"all": 1, "same": 1, "different": 0}
    assert compare_store.load("bob")["left_out"] == []
    assert compare_store.put_back("anna", added) == 1
    assert _page(index, settings=compare_store.load("anna"))["counts"]["all"] == 2


def test_settings_are_saved_while_other_requests_read_them() -> None:
    compare_store.update("anna", {"sort": "title"})
    stop = threading.Event()

    def read() -> None:
        while not stop.is_set():
            compare_store.load("anna")

    readers = [threading.Thread(target=read) for _ in range(4)]
    for reader in readers:
        reader.start()
    try:
        for turn in range(60):
            wanted = "year" if turn % 2 else "recent"
            assert compare_store.update("anna", {"sort": wanted})["sort"] == wanted
    finally:
        stop.set()
        for reader in readers:
            reader.join()


def test_rated_seasons_and_episodes_can_be_left_out() -> None:
    def rated(kind: str, own: int, rating: int, **place: int) -> dict[str, Any]:
        return {"type": kind, "title": "Lost", "series_title": "Lost", "ids": {"tmdb": own}, "show_ids": {"tmdb": 9}, "rating": rating, "rated_at": _stamp(BASE), **place}

    heat = {"tmdb:1": {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": 1}, "rating": 5, "rated_at": _stamp(BASE)}}
    index = _index(_state("ratings", TRAKT={"tmdb:9#s01": rated("season", 901, 8, season=1), "tmdb:9#s01e02": rated("episode", 902, 7, season=1, episode=2)}, PLEX=heat), "ratings")
    keys = [item["key"] for item in _page(index, "ratings")["items"]]
    assert len(keys) == 3
    added = compare_store.leave_out("anna", hub_compare.title_items(index, "ratings", "", keys))
    assert sorted(added) == sorted(keys) and _page(index, "ratings", settings=compare_store.load("anna"))["total"] == 0


def test_reviewed_gaps_no_longer_count(monkeypatch) -> None:
    index = _index(_state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE)}, SIMKL=_movie(1, BASE)))
    row = next(row for row in index["rows"] if row["title"] == "Movie 2")
    monkeypatch.setattr(profile_history, "acknowledged", lambda _index: {row["key"]: frozenset({("SIMKL", "default")})})
    page = _page(index, accounts=[TRAKT, "SIMKL:default"])
    movie = _item(page, "Movie 2")
    assert movie["cells"][1]["state"] == "reviewed" and movie["cells"][1]["diff"] == []
    assert page["counts"]["different"] == 0
    match = hub_compare.build_match(index, {}, "history", "", compare_store.clean({}))
    assert match["pairs"][0]["same"] == match["pairs"][0]["total"]


def test_match_gives_every_pair_of_accounts() -> None:
    index = _index(_state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE)}, PLEX=_movie(1, BASE), PLEX_P1={**_movie(1, BASE), **_movie(2, BASE)}))
    pairs = {(pair["left"]["instance"], pair["right"]["provider"], pair["right"]["instance"]): (pair["same"], pair["total"])
             for pair in hub_compare.build_match(index, {}, "history", "", compare_store.clean({}))["pairs"]}
    assert pairs == {("default", "PLEX", "P1"): (1, 2), ("default", "TRAKT", "default"): (1, 2), ("P1", "TRAKT", "default"): (2, 2)}


def test_missing_rows_name_the_episodes_an_account_lacks() -> None:
    index = _index(_state("history", TRAKT=_episodes(9, 1, range(1, 6)), SIMKL=_episodes(9, 1, range(1, 4))))
    key = _item(_page(index), "Lost")["key"]
    keys, total = hub_compare.missing_keys(index, "history", "", [key], ["SIMKL:default"])
    assert total == 2 and [row["episode"] for row in profile_history.rows_for_keys(index, keys)] == [5, 4]
    assert hub_compare.missing_keys(index, "history", "", [key], [TRAKT]) == ([], 0)


def test_only_what_a_compared_account_has_is_copied_or_listed() -> None:
    index = _index(_state("history", TRAKT=_episodes(9, 1, range(1, 4)), SIMKL=_episodes(9, 1, range(1, 3)), MDBLIST=_episodes(9, 1, range(1, 9))))
    simkl, shown = "SIMKL:default", [TRAKT, "SIMKL:default"]
    lost = _item(_page(index, accounts=shown), "Lost")
    assert [(cell["have"], cell["of"]) for cell in lost["cells"]] == [(3, 3), (2, 3)]
    assert hub_compare.missing_keys(index, "history", "", [lost["key"]], [simkl], shown=shown)[1] == 1
    assert hub_compare.missing_keys(index, "history", "", [lost["key"]], [TRAKT], shown=shown)[1] == 0
    assert hub_compare.missing_keys(index, "history", "", [lost["key"]], [simkl])[1] == 6
    title = hub_compare.build_title(index, {}, "history", "", compare_store.clean({}), lost["key"], accounts=shown)
    assert title and [row["episode"] for row in title["seasons"][0]["episodes"]] == [1, 2, 3]


def test_seasons_follow_what_counts_as_a_difference() -> None:
    index = _index(_state("history", TRAKT=_episodes(9, 1, range(1, 4)), SIMKL=_episodes(9, 1, range(1, 3))))
    key = _item(_page(index), "Lost")["key"]
    for kinds, same in (({"fewer": False}, True), ({"missing": False}, False)):
        settings = compare_store.clean({"kinds": kinds})
        title = hub_compare.build_title(index, {}, "history", "", settings, key)
        assert title and title["seasons"][0]["same"] is same
        assert (_item(_page(index, settings=settings), "Lost")["group"] == "same") is same


def test_only_gaps_that_can_be_reviewed_are_marked_so() -> None:
    state = _state("history", TRAKT=_movie(1, BASE), SIMKL=_movie(2, BASE), PLEX=_movie(2, BASE))
    index = _index(state, limited=lambda endpoints: {endpoint: None for endpoint in endpoints if endpoint[0] == "PLEX"})
    cells = dict(zip(["PLEX", "SIMKL", "TRAKT"], _item(_page(index), "Movie 1")["cells"]))
    assert cells["PLEX"]["state"] == cells["SIMKL"]["state"] == "gone"
    assert "reviewable" not in cells["PLEX"] and cells["SIMKL"]["reviewable"] is True


def test_saved_index_is_reused_and_replaced(tmp_path) -> None:
    state = _state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE)}, SIMKL=_movie(1, BASE))
    index = profile_history.cached_history_index(("synced", "p", "v1"), lambda: _index(state), group=("synced", "p"))
    first, _summary = hub_compare.open_compare(index, "history", "p")
    assert first.path and hub_compare.open_compare(index, "history", "p")[0].path == first.path
    newer = profile_history.cached_history_index(("synced", "p", "v2"), lambda: _index(state), group=("synced", "p"))
    second, _summary = hub_compare.open_compare(newer, "history", "p")
    assert second.path != first.path and not first.path.exists()
    assert hub_compare.build_page(newer, {}, "history", "p", compare_store.clean({}), resolve_art=False)["counts"]["all"] == 2


def _collection(**accounts: dict[str, Any]) -> Any:
    return profileAPI._collection_write(_state("collection", **accounts), {}, "", None)


def test_collection_compares_quality_and_whole_shows(monkeypatch) -> None:
    class Every(set):
        def __contains__(self, _item: object) -> bool:
            return True

    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda _cfg: Every())
    dune = {"type": "movie", "title": "Dune", "year": 2021, "ids": {"tmdb": 1}}
    episodes = {f"tmdb:9#s01e0{number}": {"type": "episode", "title": f"E{number}", "series_title": "Lost", "season": 1, "episode": number,
                                          "ids": {}, "show_ids": {"tmdb": 9}} for number in (1, 2, 3)}
    show = {"tmdb:9": {"type": "show", "title": "Lost", "year": 2004, "ids": {"tmdb": 9}}}
    index = _collection(
        PLEX={"tmdb:1": {**dune, "media_info": {"resolution": "uhd_4k", "hdr": "dolby_vision"}}, **episodes},
        JELLYFIN={"tmdb:1": {**dune, "media_info": {"resolution": "hd_1080p"}}, **{key: episodes[key] for key in list(episodes)[:2]}},
        TRAKT={"tmdb:1": dune, **show},
    )
    page = _page(index, "collection", accounts=[PLEX, "JELLYFIN:default", TRAKT])
    movie, lost = _item(page, "Dune"), _item(page, "Lost")
    assert movie["group"] == "quality" and movie["cells"][0]["quality"] == {"resolution": "uhd_4k", "hdr": "dolby_vision"}
    assert "quality" not in movie["cells"][2] and movie["cells"][2]["diff"] == []
    assert [cell["diff"] for cell in movie["cells"]] == [[], ["quality"], []]
    assert [(cell["have"], cell["of"]) for cell in lost["cells"]] == [(3, 3), (2, 3), (3, 3)]
    assert lost["type"] == "show" and lost["year"] == 2004 and lost["group"] == "fewer"


def test_settings_are_cleaned_and_kept_per_user() -> None:
    assert compare_store.clean({"accounts": ["plex:P1", "plex:P1", 4, "trakt"], "view": "x", "kinds": {"date": False, "zzz": True}, "dates": "year"}) == {
        **compare_store.clean({}), "accounts": [LIVING, TRAKT], "kinds": {**{kind: True for kind in hub_compare.KINDS}, "date": False}}
    compare_store.update("anna", {"view": "slider", "kinds": {"plays": False}, "left_out": [{"title": "no"}]})
    compare_store.update("anna", {"kinds": {"date": False}, "sides": [TRAKT, PLEX, LIVING]})
    saved = compare_store.load("anna")
    assert saved["view"] == "slider" and saved["left_out"] == [] and saved["sides"] == [TRAKT, PLEX]
    assert saved["kinds"]["plays"] is False and saved["kinds"]["date"] is False
    assert compare_store.load("bob")["view"] == "list"
    with pytest.raises(compare_store.CompareError):
        compare_store._path("../x")


@pytest.fixture
def client(monkeypatch):
    who: dict[str, Any] = {"uid": profileAPI.ADMIN_USER_ID, "user": {"is_admin": True, "permissions": {"write": True}}}
    cfg = {"plex": {"label": "Home", "instances": {"P1": {"label": "Living room"}}}, "trakt": {}}
    state = _state("history", TRAKT={**_movie(1, BASE), **_movie(2, BASE)}, PLEX=_movie(1, BASE), PLEX_P1=_movie(1, BASE))
    index = _index(state)
    monkeypatch.setattr(profileAPI, "_profile_context", lambda _request: (cfg, {}, who["uid"], {}, who["user"], "session"))
    monkeypatch.setattr(profileAPI, "effective_user_profile_id", lambda *_args: "")
    monkeypatch.setattr(profileAPI, "_origin_allowed", lambda _request: True)
    monkeypatch.setattr(profileAPI, "_profile_history_index", lambda _cfg, _profile, _source, **_kw: (index, "v1"))
    monkeypatch.setattr(profileAPI, "_fill_history_tmdb", lambda _cfg, _rows: None)
    app = FastAPI()
    app.include_router(profileAPI.router)
    return TestClient(app), who


def test_api_names_instances_and_reports_unchanged_pages(client) -> None:
    http, _who = client
    page = http.get("/api/profile/compare", params={"show": "all"}).json()
    names = {(row["provider"], row["instance"]): row.get("label") for row in page["accounts"]}
    assert names == {("PLEX", "default"): "Home", ("PLEX", "P1"): "Living room", ("TRAKT", "default"): None}
    assert page["can_write"] is True and page["settling"] is False
    assert http.get("/api/profile/compare", params={"known": page["version"]}).json()["not_modified"] is True
    match = http.get("/api/profile/compare/match").json()["pairs"][0]
    assert (match["left"]["label"], match["right"]["label"]) == ("Home", "Living room")
    key = next(item["key"] for item in page["items"] if item["title"] == "Movie 2")
    title = http.get("/api/profile/compare/title", params={"key": key}).json()
    assert [row.get("label") for row in title["accounts"]] == ["Home", "Living room", None]
    assert http.get("/api/profile/compare/title", params={"key": "movie:tmdb:404"}).status_code == 404
    rows = http.post("/api/profile/compare/rows", json={"source": "history", "keys": [key], "accounts": [LIVING]}).json()
    assert rows["total"] == 1 and rows["entries"][0]["title"] == "Movie 2"
    narrow = {"source": "history", "keys": [key], "accounts": [LIVING], "shown": [PLEX, LIVING]}
    assert http.post("/api/profile/compare/rows", json=narrow).json()["total"] == 0
    assert http.post("/api/profile/compare/rows", json={**narrow, "shown": [TRAKT, LIVING], "review": True}).json()["total"] == 1
    assert http.post("/api/profile/compare/rows", json={**narrow, "shown": "all"}).status_code == 400


def test_api_settings_and_left_out(client) -> None:
    http, _who = client
    first = http.get("/api/profile/compare", params={"show": "all"}).json()
    assert http.put("/api/profile/compare/settings", json={"accounts": [TRAKT, LIVING], "sort": "title"}).json()["settings"]["accounts"] == [TRAKT, LIVING]
    page = http.get("/api/profile/compare", params={"show": "all", "known": first["version"]}).json()
    assert [row["instance"] for row in page["accounts"]] == ["default", "P1"]
    key = next(item["key"] for item in page["items"] if item["title"] == "Movie 2")
    gone = http.post("/api/profile/compare/left-out", json={"source": "history", "keys": [key]}).json()
    assert gone["count"] == 1 and http.get("/api/profile/compare", params={"show": "all"}).json()["counts"]["all"] == 1
    assert http.post("/api/profile/compare/left-out", json={"put_back": gone["keys"]}).json()["count"] == 1
    for bad in ({"keys": []}, {"keys": ["x" * 500]}, {"put_back": "all"}):
        assert http.post("/api/profile/compare/left-out", json=bad).status_code == 400


def test_api_opens_with_what_the_user_chose_last(client) -> None:
    http, who = client
    http.put("/api/profile/compare/settings", json={"source": "watchlist", "show": "same", "view": "slider", "sides": [LIVING, TRAKT]})
    page = http.get("/api/profile/compare").json()
    assert (page["source"], page["show"], page["total"]) == ("watchlist", "same", 1)
    assert [f"{row['provider']}:{row['instance']}" for row in page["accounts"]] == [LIVING, TRAKT]
    assert len(http.get("/api/profile/compare", params={"source": "history", "view": "list"}).json()["accounts"]) == 3
    assert len(http.get("/api/profile/compare", params={"source": "history", "view": "slider"}).json()["accounts"]) == 2
    assert http.get("/api/profile/compare", params={"accounts": f"{PLEX},{TRAKT}"}).json()["accounts"][0]["label"] == "Home"
    who.update(user={"is_admin": False, "permissions": {"write": False, "watchlist": False}}, uid="anna")
    http.put("/api/profile/compare/settings", json={"source": "watchlist"})
    assert http.get("/api/profile/compare").json()["source"] == "history"


def test_api_guards_watchlist_unknown_sources_and_origin(client, monkeypatch) -> None:
    http, who = client
    who.update(uid="anna", user={"is_admin": False, "permissions": {"write": False, "watchlist": False}})
    assert http.get("/api/profile/compare", params={"source": "watchlist"}).status_code == 403
    assert http.get("/api/profile/compare", params={"source": "nope"}).status_code == 400
    page = http.get("/api/profile/compare").json()
    assert page["can_write"] is False
    assert http.put("/api/profile/compare/settings", json={"view": "grid"}).json()["settings"]["view"] == "grid"
    monkeypatch.setattr(profileAPI, "_origin_allowed", lambda _request: False)
    assert http.put("/api/profile/compare/settings", json={"view": "list"}).status_code == 403
