# providers/tests/test_publicmetadb_manual.py
# CrossWatch PublicMetaDB adds and removals outside a sync pair
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform import manual_mode
from providers.sync.publicmetadb import _common, _history, _ratings, _watchlist


class Client:
    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}

    def post(self, _path: str, *, json: dict[str, Any]) -> Any:
        row = {"season": 0, "episode": 0, **json, "id": f"r{len(self.rows) + 1}"}
        self.rows[row["id"]] = row
        return SimpleNamespace(status_code=200, text="", payload={"item": row})

    bulk = 200

    def delete(self, path: str, params: dict[str, Any] | None = None) -> Any:
        if params is None:
            self.rows.pop(path.rsplit("/", 1)[-1])
            return SimpleNamespace(status_code=200, text="")
        if self.bulk != 200:
            return SimpleNamespace(status_code=self.bulk, text="", payload={})
        gone = [rid for rid, row in self.rows.items() if str(row.get("tmdb_id")) == str(params["tmdb_id"])
                and row.get("media_type") == params["media_type"]
                and all(row.get(k) == params[k] for k in ("season", "episode") if k in params)]
        for rid in gone:
            self.rows.pop(rid)
        return SimpleNamespace(status_code=200, text="", payload={"success": True, "deleted": len(gone)})

    @staticmethod
    def safe_json(resp: Any) -> Any:
        return resp.payload


@pytest.fixture
def adapter(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> Any:
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    for name in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        monkeypatch.delenv(name, raising=False)
    for module in (_history, _watchlist):
        monkeypatch.setattr(module, "paged_items", lambda adapter, *_a, **_k: list(adapter.client.rows.values()))
    with manual_mode.manual("PUBLICMETADB"):
        yield SimpleNamespace(client=Client(), cfg=SimpleNamespace(), config={"publicmetadb": {"watchlist_list_id": "L1"}})


MOVIE = {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club"}
EPISODE = {"type": "episode", "ids": {}, "show_ids": {"tmdb": "1396"}, "season": 1, "episode": 2}


@pytest.mark.parametrize("item", [MOVIE, EPISODE], ids=["movie", "episode"])
def test_history_removes_every_watch_of_a_title_without_a_stored_id(adapter: Any, item: dict[str, Any]) -> None:
    other = {**EPISODE, "episode": 3, "watched_at": "2021-03-04T12:00:00Z"}
    for day in ("2021-03-04", "2020-01-01"):
        assert _history.add(adapter, [{**item, "watched_at": f"{day}T12:00:00Z"}]) == (1, [])
    assert _history.add(adapter, [other]) == (1, [])
    with manual_mode.manual("TRAKT"):
        assert _history.remove(adapter, [item])[1][0]["hint"] == "missing_remote_history_id"
    assert len(adapter.client.rows) == 3

    assert _history.remove(adapter, [item]) == (1, [])

    assert [row["episode"] for row in adapter.client.rows.values()] == [3]
    assert _history.remove(adapter, [item]) == (1, [])


@pytest.mark.parametrize("bulk,reads,left", [(200, 0, 1), (404, 1, 1), (500, 0, 3)], ids=["bulk", "older_server", "failed"])
def test_a_title_removal_deletes_its_plays_without_reading_the_history(adapter: Any, monkeypatch: pytest.MonkeyPatch, bulk: int, reads: int, left: int) -> None:
    for day in ("2021-03-04", "2020-01-01"):
        _history.add(adapter, [{**MOVIE, "watched_at": f"{day}T12:00:00Z"}])
    _history.add(adapter, [{**EPISODE, "watched_at": "2021-03-04T12:00:00Z"}])
    calls = []
    rows = adapter.client.rows
    monkeypatch.setattr(_history, "paged_items", lambda *_a, **_k: calls.append(1) or list(rows.values()))
    adapter.client.bulk = bulk
    result = _history.remove(adapter, [MOVIE])
    assert result == ((1, []) if bulk != 500 else (0, [{"item": _history.id_minimal(MOVIE), "hint": "bulk_delete_failed"}]))
    assert (len(calls), len(rows)) == (reads, left)


def test_history_does_not_resend_a_watch_and_adds_it_again_after_a_removal(adapter: Any) -> None:
    item = {**MOVIE, "watched_at": "2021-03-04T12:00:00Z"}
    assert _history.add(adapter, [item]) == (1, [])
    assert _history.add(adapter, [item]) == (0, [])
    adapter.client.rows.clear()

    assert _history.add(adapter, [item]) == (1, [])
    assert len(adapter.client.rows) == 1


@pytest.mark.parametrize("module", [_history, _watchlist], ids=["history", "watchlist"])
def test_manual_adds_do_not_reuse_another_account(adapter: Any, module: Any) -> None:
    second = SimpleNamespace(client=Client(), cfg=SimpleNamespace(), config=adapter.config)
    item = {**MOVIE, "watched_at": "2021-03-04T12:00:00Z"}
    assert module.add(adapter, [item]) == (1, [])
    assert module.add(second, [item]) == (1, [])
    assert len(second.client.rows) == 1


def test_watchlist_adds_a_title_again_after_a_removal(adapter: Any) -> None:
    assert _watchlist.add(adapter, [MOVIE]) == (1, [])
    assert _watchlist.add(adapter, [MOVIE]) == (0, [])
    adapter.client.rows.clear()
    assert _watchlist.add(adapter, [MOVIE]) == (1, [])


class RatingsClient:
    def __init__(self, store: list[dict[str, Any]], user: str) -> None:
        self.store, self.user = store, user

    def post_once(self, _path: str, *, json: dict[str, Any]) -> Any:
        if any(row["contributor"] == self.user and row["tmdb_id"] == json["tmdb_id"] for row in self.store):
            return SimpleNamespace(status_code=409, text="", payload={})
        row = {**json, "id": f"{self.user}-{json['score']}", "contributor": self.user}
        self.store.append(row)
        return SimpleNamespace(status_code=201, text="", payload={"item": {key: row[key] for key in row if key != "contributor"}})

    def get_json(self, _path: str, *, params: dict[str, Any]) -> dict[str, Any]:
        return {"items": [row for row in self.store if row["tmdb_id"] == params["tmdb_id"]]}

    def delete(self, path: str) -> Any:
        row = next(row for row in self.store if row["id"] == path.rsplit("/", 1)[-1])
        assert row["contributor"] == self.user
        self.store.remove(row)
        return SimpleNamespace(status_code=200, text="")

    @staticmethod
    def safe_json(resp: Any) -> Any:
        return resp.payload


def _rater(store: list[dict[str, Any]], user: str) -> Any:
    return SimpleNamespace(client=RatingsClient(store, user), cfg=SimpleNamespace(ratings_submit_per_hour=200, ratings_update_per_hour=100),
                           config={"publicmetadb": {"api_key": user}})


def _rated(tmdb: int, rating: int) -> dict[str, Any]:
    return {"type": "movie", "ids": {"tmdb": str(tmdb)}, "rating": rating}


def test_ratings_remove_only_the_own_rating(adapter: Any) -> None:
    store = [{"id": "other-80", "tmdb_id": 550, "media_type": "movie", "score": 80, "label": "Overall", "contributor": "other"}]
    me = _rater(store, "me")
    assert _ratings.add(me, [_rated(550, 8)]) == (1, [])
    assert _ratings.remove(me, [_rated(550, 8)]) == (1, [])
    assert [row["id"] for row in store] == ["other-80"]


def test_ratings_set_on_the_website_are_changed_and_removed(adapter: Any) -> None:
    store = [{"id": f"{user}-20", "tmdb_id": 550, "media_type": "movie", "score": 20, "label": "Overall", "contributor": user} for user in ("other", "me")]
    me = _rater(store, "me")
    assert _ratings.remove(me, [_rated(550, 2)])[1][0]["hint"] == "missing_remote_rating_id"
    assert _ratings.add(me, [_rated(550, 2)])[1][0]["hint"] == "http:409"
    assert _ratings.add(me, [_rated(603, 7)]) == (1, [])
    assert _ratings.add(me, [_rated(550, 9)]) == (1, [])
    assert sorted((row["contributor"], row["score"]) for row in store if row["tmdb_id"] == 550) == [("me", 90), ("other", 20)]
    assert _ratings.remove(me, [_rated(550, 9)]) == (1, [])
    assert [row["id"] for row in store if row["tmdb_id"] == 550] == ["other-20"]


def test_ratings_of_two_accounts_stay_apart(adapter: Any) -> None:
    store: list[dict[str, Any]] = []
    first, second = _rater(store, "first"), _rater(store, "second")
    for rater in (first, second):
        assert _ratings.add(rater, [_rated(550, 8)]) == (1, [])
    assert _ratings.remove(second, [_rated(550, 8)]) == (1, [])
    assert [row["contributor"] for row in store] == ["first"]


def test_hub_and_editor_may_remove_publicmetadb_ratings() -> None:
    from cw_platform.modules_registry import load_sync_ops
    from services import editor_removal

    item = {"type": "movie", "ids": {"tmdb": "550"}}
    assert editor_removal._can_remove(load_sync_ops("PUBLICMETADB"), "ratings", "tmdb:550", item)
    assert not editor_removal._can_remove(load_sync_ops("PUBLICMETADB"), "ratings", "tmdb:550#season:1", {**item, "type": "season"})
