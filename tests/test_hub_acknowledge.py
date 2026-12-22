# tests/test_hub_acknowledge.py
# CrossWatch - Hub missing gaps share Mark reviewed with sync reports.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import profileAPI
from cw_platform.history_events import history_event_key
from cw_platform.id_map import canonical_key
from cw_platform.orchestrator._reviewed import item_signature, reviewed_keys
from cw_platform.review_store import ReviewedIssueStore
from services import dashboard_widgets, profile_history
from services.view_cache import CACHE

MONSTER = {
    "type": "episode",
    "title": "Monster",
    "series_title": "Monster",
    "season": 4,
    "episode": 8,
    "ids": {"tvdb": 9001},
    "show_ids": {"tmdb": 113988, "tvdb": 420040},
    "watched_at": "2026-09-21T21:34:00Z",
}
HEAT = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": 949, "imdb": "tt0113277"}, "watched_at": "2026-09-10T20:00:00Z"}


def _state() -> dict[str, Any]:
    return {
        "providers": {
            "SIMKL": {"history": {"baseline": {"items": {"tvdb:420040#s04e08@1790026440": MONSTER, "tmdb:949@1789070400": HEAT}}}},
            "TRAKT": {"history": {"baseline": {"items": {"tmdb:113988#s04e08@1790026440": MONSTER}}}},
            "CROSSWATCH": {"history": {"baseline": {"items": {"tmdb:1@1789070400": {**HEAT, "ids": {"tmdb": 1}, "title": "Other"}}}}},
        }
    }


@pytest.fixture(autouse=True)
def _isolate(config_base, monkeypatch):
    monkeypatch.setattr(dashboard_widgets, "_history_alias_representatives", lambda: {})
    monkeypatch.setattr(dashboard_widgets, "_metadata_manager", lambda: None)
    profile_history.clear_history_cache()
    yield
    profile_history.clear_history_cache()


def _index() -> dict[str, Any]:
    return profile_history.build_history_index("synced", state=_state(), tracker_items={}, user_filter={})


def _payload(index: dict[str, Any], **kw: Any) -> dict[str, Any]:
    return profile_history.build_history_payload(index, resolve_art=False, **kw)


def _row(payload: dict[str, Any], title: str) -> dict[str, Any]:
    return next(item for item in payload["items"] if item["title"] == title)


def _missing(payload: dict[str, Any], provider: str) -> int:
    return next(ref["missing"] for ref in payload["endpoints"] if ref["provider"] == provider)


def test_events_review_of_a_sync_item_hides_that_gap_in_the_hub() -> None:
    index = _index()
    before = _payload(index)
    assert {ref["provider"] for ref in _row(before, "Monster")["missing"]} == {"CROSSWATCH"}
    assert _missing(before, "CROSSWATCH") == 2 and before["stats"]["partial"] == 3

    event_key = history_event_key(MONSTER, "tvdb:420040#s04e08@1790026440")
    ReviewedIssueStore().review_items([{"signature": item_signature("history", "CROSSWATCH", "default", event_key), "title": "Monster"}])

    after = _payload(index)
    monster = _row(after, "Monster")
    assert monster["missing"] == [] and monster["acknowledged"] == [{"provider": "CROSSWATCH", "instance": "default"}]
    assert _missing(after, "CROSSWATCH") == 1
    assert after["stats"]["partial"] == 2 and after["stats"]["acknowledged"] == 1
    assert [item["title"] for item in _payload(index, missing="CROSSWATCH:default")["items"]] == ["Heat"]
    assert [item["title"] for item in _payload(index, coverage="acknowledged")["items"]] == ["Monster"]
    assert "Monster" not in [item["title"] for item in _payload(index, coverage="partial")["items"]]


@pytest.fixture
def client(monkeypatch):
    user = {"is_admin": True, "permissions": {"write": True}}
    monkeypatch.setattr(profileAPI, "_profile_context", lambda request: ({}, {}, "admin", {}, user, "session"))
    monkeypatch.setattr(profileAPI, "_origin_allowed", lambda request: True)
    monkeypatch.setattr(profileAPI, "managed_user_can_write", lambda user: True)
    monkeypatch.setattr(profileAPI, "effective_user_profile_id", lambda cfg, token, requested: requested)
    index = _index()
    profiles: list[str] = []

    def lookup(cfg, profile_id, source, *, settle=True):
        profiles.append(profile_id)
        return index, "v1"

    monkeypatch.setattr(profileAPI, "_profile_history_index", lookup)
    invalidations: list[Any] = []
    monkeypatch.setattr(CACHE, "invalidate", lambda base: pytest.fail("review must not wipe every view"))
    monkeypatch.setattr(CACHE, "drop", lambda views, match=None: invalidations.append((set(views), [match(arguments) for arguments in ({}, {"source": "synced"}, {"source": "scrobbles"})])))
    app = FastAPI()
    app.include_router(profileAPI.router)
    with TestClient(app) as session:
        yield session, index, invalidations, profiles


def _sync_keys(raw_key: str, item: dict[str, Any]) -> set[str]:
    return {raw_key, history_event_key(item, raw_key), canonical_key(item)}


def test_hub_review_silences_the_sync_report_for_each_source_key_and_undo_brings_it_back(client) -> None:
    session, index, invalidations, profiles = client
    key = _row(_payload(index), "Monster")["key"]
    res = session.post("/api/profile/history/acknowledge?user_profile=bob", json={"source": "synced", "keys": [key], "endpoint": "CROSSWATCH:default"})
    assert res.json() == {"ok": True, "count": 1} and profiles == ["bob"]
    assert invalidations == [({"/api/profile/history", "/api/profile/ratings", "/api/profile/watchlist"}, [True, True, False])]

    for raw_key, item in (("tvdb:420040#s04e08@1790026440", MONSTER), ("tmdb:113988#s04e08@1790026440", {**MONSTER, "show_ids": {"tmdb": 113988}})):
        assert reviewed_keys("history", "CROSSWATCH", None, _sync_keys(raw_key, item))
    assert not reviewed_keys("history", "TRAKT", None, _sync_keys("tvdb:420040#s04e08@1790026440", MONSTER))
    assert _missing(_payload(index), "CROSSWATCH") == 1

    session.post("/api/profile/history/acknowledge", json={"source": "synced", "keys": [key], "undo": True})
    assert not reviewed_keys("history", "CROSSWATCH", None, _sync_keys("tvdb:420040#s04e08@1790026440", MONSTER))
    assert _row(_payload(index), "Monster")["missing"] == [{"provider": "CROSSWATCH", "instance": "default"}]


def test_history_review_covers_the_reviewed_viewings_but_never_a_later_rewatch(client) -> None:
    session, index, _, _ = client
    session.post("/api/profile/history/acknowledge", json={"source": "synced", "keys": [_row(_payload(index), "Monster")["key"]]})
    rewatch = {**MONSTER, "watched_at": "2026-11-01T20:00:00Z"}
    assert not reviewed_keys("history", "CROSSWATCH", None, _sync_keys("tvdb:420040#s04e08@1793563200", rewatch))

    state = _state()
    state["providers"]["SIMKL"]["history"]["baseline"]["items"]["tvdb:420040#s04e08@1793563200"] = rewatch
    later = profile_history.build_history_index("synced", state=state, tracker_items={}, user_filter={})
    monster = _row(_payload(later), "Monster")
    assert monster["missing"] == [{"provider": "CROSSWATCH", "instance": "default"}] and "acknowledged" not in monster


def test_hub_review_matches_each_account_when_their_watch_times_differ(client) -> None:
    session, _, _, _ = client
    state = _state()
    trakt = {**MONSTER, "show_ids": {"tmdb": 113988}, "watched_at": "2026-09-21T21:34:40Z"}
    state["providers"]["TRAKT"]["history"]["baseline"]["items"] = {"tmdb:113988#s04e08@1790026480": trakt}
    index = profile_history.build_history_index("synced", state=state, tracker_items={}, user_filter={})
    monster = _row(_payload(index), "Monster")
    assert {ref["provider"] for ref in monster["present"]} == {"SIMKL", "TRAKT"}
    row = next(row for row in index["rows"] if row["key"] == monster["key"])
    ReviewedIssueStore().review_items([{"signature": sig, "title": "Monster"} for sig in profile_history.review_signatures(row, "history", [("CROSSWATCH", "default")])])
    assert reviewed_keys("history", "CROSSWATCH", None, _sync_keys("tvdb:420040#s04e08@1790026440", MONSTER))
    assert reviewed_keys("history", "CROSSWATCH", None, _sync_keys("tmdb:113988#s04e08@1790026480", trakt))


def test_hub_review_only_touches_gaps_and_rejects_bad_requests(client) -> None:
    session, index, _, _ = client
    heat = _row(_payload(index), "Heat")["key"]
    assert session.post("/api/profile/history/acknowledge", json={"source": "synced", "keys": [heat], "endpoint": "SIMKL:default"}).json()["count"] == 0
    assert session.post("/api/profile/history/acknowledge", json={"source": "scrobble", "keys": [heat]}).status_code == 400
    assert session.post("/api/profile/history/acknowledge", json={"source": "synced", "keys": []}).status_code == 400
    assert session.post("/api/profile/history/acknowledge", json={"source": "synced", "keys": [heat], "endpoint": "PLEX:default"}).status_code == 400


def test_a_damaged_review_database_leaves_the_hub_working(client) -> None:
    session, index, _, _ = client
    path = ReviewedIssueStore().path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"not a database" * 100)
    payload = _payload(index)
    assert _missing(payload, "CROSSWATCH") == 2 and "acknowledged" not in payload["stats"]
    res = session.post("/api/profile/history/acknowledge", json={"source": "synced", "keys": [_row(payload, "Monster")["key"]]})
    assert res.status_code == 500 and res.json()["error"] == "review_failed"


def test_sync_runs_do_not_change_the_hub_review_revision() -> None:
    ReviewedIssueStore().review_items([{"signature": "seen", "title": "Seen"}])
    revision = profile_history.review_revision()
    ReviewedIssueStore().record_issues("run-1", "", [{"signature": "new", "title": "New", "reason": "unresolved"}])
    assert profile_history.review_revision() == revision
    ReviewedIssueStore().review_items([{"signature": "new", "title": "New"}])
    assert profile_history.review_revision() != revision


def test_fast_signatures_match_the_sync_signature() -> None:
    row = next(row for row in _index()["rows"] if row["title"] == "Monster")
    keys = profile_history.review_keys(row, "history")
    expected = {item_signature("history", "CROSSWATCH", "default", key) for key in keys}
    assert set(profile_history.review_signatures(row, "history", [("CROSSWATCH", "default")])) == expected


def test_full_rows_keep_no_raw_keys_and_rewatches_stay_small() -> None:
    plays = {f"tmdb:949@{1789070400 + n * 86400}": {**HEAT, "watched_at": 1789070400 + n * 86400} for n in range(20)}
    state = {"providers": {"SIMKL": {"history": {"baseline": {"items": plays}}},
                           "TRAKT": {"history": {"baseline": {"items": {"tmdb:1@1789070400": {**HEAT, "ids": {"tmdb": 1}, "title": "Other"}}}}}}}
    index = profile_history.build_history_index("synced", state=state, tracker_items={}, user_filter={})
    heat = next(row for row in index["rows"] if row["title"] == "Heat")
    assert len(heat["_raw_keys"]) == 20
    assert len(profile_history.review_keys(heat, "history")) <= 24
    assert profile_history.review_keys(heat, "history", latest=True) == {"tmdb:949@1790712000", "imdb:tt0113277@1790712000"}
    full = profile_history.build_history_index("synced", state=_state(), tracker_items={}, user_filter={})
    assert all("_raw_keys" not in row for row in full["rows"] if len(row["_endpoints"]) == len(full["endpoints"]))


def test_a_hub_click_updates_only_its_rows_and_keeps_other_lists_cached(client, monkeypatch) -> None:
    session, index, _, _ = client
    ratings = profile_history.cached_history_index(("ratings", "test"), lambda: profile_history.build_history_index(
        "ratings", state={"providers": {"SIMKL": {"ratings": {"baseline": {"items": {"tmdb:949": {**HEAT, "rating": 8}}}}},
                                        "TRAKT": {"ratings": {"baseline": {"items": {}}}}}}, tracker_items={}, user_filter={}))
    ReviewedIssueStore().review_items([{"signature": "elsewhere", "title": "Elsewhere"}])
    _payload(index)
    profile_history.build_history_payload(ratings, resolve_art=False)
    calls: list[str] = []
    real = profile_history._row_acknowledged
    monkeypatch.setattr(profile_history, "_row_acknowledged", lambda row, *a: calls.append(row["title"]) or real(row, *a))
    session.post("/api/profile/history/acknowledge", json={"source": "synced", "keys": [_row(_payload(index), "Monster")["key"]]})
    assert calls == ["Monster"]
    assert _row(_payload(index), "Monster")["acknowledged"] == [{"provider": "CROSSWATCH", "instance": "default"}]
    profile_history.build_history_payload(ratings, resolve_art=False)
    assert calls == ["Monster"]


def test_ratings_and_watchlist_gaps_can_be_reviewed(client) -> None:
    session, _, _, _ = client
    ratings = profile_history.build_history_index("ratings", state={"providers": {
        "SIMKL": {"ratings": {"baseline": {"items": {"tmdb:949": {**HEAT, "rating": 8}}}}},
        "TRAKT": {"ratings": {"baseline": {"items": {"tmdb:1": {**HEAT, "ids": {"tmdb": 1}, "title": "Other", "rating": 6}}}}}}},
        tracker_items={}, user_filter={})
    watchlist = profile_history.build_history_index("watchlist", state=[
        {"key": "tmdb:949", "type": "movie", "title": "Heat", "ids": {"tmdb": 949, "imdb": "tt0113277"}, "sources_by_provider": {"SIMKL": ["default"]}},
        {"key": "tmdb:1", "type": "movie", "title": "Other", "ids": {"tmdb": 1}, "sources_by_provider": {"TRAKT": ["default"]}}],
        tracker_items={}, user_filter={})
    for feature, index in (("ratings", ratings), ("watchlist", watchlist)):
        row = next(row for row in index["rows"] if row["title"] == "Heat")
        ReviewedIssueStore().review_items([{"signature": item_signature(feature, "TRAKT", "default", "tmdb:949"), "title": "Heat"}])
        heat = _row(_payload(index), "Heat")
        assert heat["missing"] == [] and heat["acknowledged"] == [{"provider": "TRAKT", "instance": "default"}], feature
        assert set(profile_history.review_signatures(row, feature, [("TRAKT", "default")])) >= {item_signature(feature, "TRAKT", "default", "imdb:tt0113277")}


def test_a_failed_read_keeps_the_last_known_reviews_and_tries_again(monkeypatch) -> None:
    import sqlite3

    index = _index()
    event_key = history_event_key(MONSTER, "tvdb:420040#s04e08@1790026440")
    ReviewedIssueStore().review_items([{"signature": item_signature("history", "CROSSWATCH", "default", event_key), "title": "Monster"}])
    assert _row(_payload(index), "Monster")["missing"] == []
    real = ReviewedIssueStore.reviewed_signatures

    def locked(self):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(ReviewedIssueStore, "reviewed_signatures", locked)
    ReviewedIssueStore().record_issues("run-1", "", [{"signature": "new", "title": "New", "reason": "unresolved"}])
    assert _row(_payload(index), "Monster")["missing"] == []
    monkeypatch.setattr(ReviewedIssueStore, "reviewed_signatures", real)
    ReviewedIssueStore().unreview_items([item_signature("history", "CROSSWATCH", "default", event_key)])
    assert _row(_payload(index), "Monster")["missing"] == [{"provider": "CROSSWATCH", "instance": "default"}]
