# tests/test_anilist_watchlist.py
# CrossWatch - AniList watchlist keeps watched list entries
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform import manual_mode
from providers.sync.anilist import _watchlist

ITEM = {"type": "show", "title": "SPY x FAMILY", "ids": {"tmdb": "120089"}}
EMPTY = {"progress": 0, "score": 0, "repeat": 0, "notes": None, "private": False, "startedAt": {"year": None}, "completedAt": {"year": None}}


class Client:
    def __init__(self, entry: dict[str, Any] | None, error: Exception | None = None) -> None:
        self.entry, self.error = entry, error
        self.writes: list[Any] = []

    def viewer(self) -> dict[str, Any]:
        return {"id": 1}

    def gql(self, query: str, variables: dict[str, Any], **_: Any) -> dict[str, Any]:
        if "DeleteMediaListEntry" in query:
            self.writes.append("delete")
            return {"DeleteMediaListEntry": {"deleted": True}}
        if "SaveMediaListEntry" in query:
            self.writes.append(variables["status"])
            return {"SaveMediaListEntry": {"id": 9}}
        if self.error:
            raise self.error
        if self.entry is None:
            missing = RuntimeError("AniList http:404")
            missing.status_code = 404
            raise missing
        return {"MediaList": {"id": 9, "mediaId": 140960, **EMPTY, **self.entry}}


@pytest.fixture
def run(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setattr(_watchlist, "_shadow_load", dict)
    monkeypatch.setattr(_watchlist, "_shadow_save", lambda *_: None)
    monkeypatch.setattr(_watchlist, "_anime_enrich", lambda _adapter, item: dict(item))
    monkeypatch.setattr(_watchlist, "_resolve_media_id", lambda _adapter, _item: (140960, {"anilist_id": 140960}))

    def call(operation: str, entry: dict[str, Any] | None, error: Exception | None = None, asked_by: str = "ANILIST") -> tuple[list[Any], int, list[Any]]:
        client = Client(entry, error)
        adapter = SimpleNamespace(client=client, key_of=lambda _item: "tmdb:120089#show")
        with manual_mode.manual(asked_by):
            count, unresolved = getattr(_watchlist, operation)(adapter, [ITEM])
        return client.writes, count, [row["_cw_unresolved_reason"] for row in unresolved]

    return call


@pytest.mark.parametrize("entry,writes", [
    ({"status": "PLANNING"}, ["delete"]),
    ({"status": "PLANNING", "progress": 2}, ["PAUSED"]),
    ({"status": "PLANNING", "score": 80}, ["PAUSED"]),
    ({"status": "PLANNING", "startedAt": {"year": 2021}}, ["PAUSED"]),
    ({"status": "CURRENT", "progress": 4}, []),
    ({"status": "COMPLETED", "progress": 25}, []),
])
def test_remove_never_deletes_a_watched_entry(run: Any, entry: dict[str, Any], writes: list[str]) -> None:
    assert run("remove", entry) == (writes, 1, [])


@pytest.mark.parametrize("entry,writes,reason", [
    (None, ["PLANNING"], []),
    ({"status": "PAUSED"}, ["PLANNING"], []),
    ({"status": "PLANNING"}, [], []),
    ({"status": "CURRENT", "progress": 4}, [], ["existing_watch_status_preserved"]),
    ({"status": "COMPLETED", "progress": 25}, [], ["existing_watch_status_preserved"]),
    ({"status": "PAUSED", "progress": 3}, [], ["existing_watch_status_preserved"]),
])
def test_add_keeps_an_existing_watch_status(run: Any, entry: dict[str, Any] | None, writes: list[str], reason: list[str]) -> None:
    assert run("add", entry) == (writes, 0 if reason else 1, reason)


def test_a_sync_keeps_a_paused_entry(run: Any) -> None:
    assert run("add", {"status": "PAUSED"}, asked_by="") == ([], 0, ["existing_watch_status_preserved"])


@pytest.mark.parametrize("operation", ["add", "remove"])
def test_a_failed_lookup_writes_nothing(run: Any, operation: str) -> None:
    assert run(operation, None, RuntimeError("timeout")) == ([], 0, ["lookup_failed:RuntimeError"])


def test_a_stale_entry_id_falls_back_to_the_title_lookup(monkeypatch: pytest.MonkeyPatch) -> None:
    class Stale(Client):
        def gql(self, query: str, variables: dict[str, Any], **kw: Any) -> dict[str, Any]:
            if "id" in variables and "mediaId" not in variables and "Delete" not in query:
                missing = RuntimeError("AniList http:404")
                missing.status_code = 404
                raise missing
            return super().gql(query, variables, **kw)

    monkeypatch.setattr(_watchlist, "_shadow_load", lambda: {"tmdb:120089#show": {"list_entry_id": 5}})
    monkeypatch.setattr(_watchlist, "_shadow_save", lambda *_: None)
    monkeypatch.setattr(_watchlist, "_anime_enrich", lambda _adapter, item: dict(item))
    monkeypatch.setattr(_watchlist, "_resolve_media_id", lambda _adapter, _item: (140960, {"anilist_id": 140960}))
    client = Stale({"status": "PLANNING"})
    with manual_mode.manual("ANILIST"):
        _watchlist.remove(SimpleNamespace(client=client, key_of=lambda _item: "tmdb:120089#show"), [ITEM])
    assert client.writes == ["delete"]
