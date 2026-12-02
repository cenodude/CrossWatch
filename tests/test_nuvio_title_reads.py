# tests/test_nuvio_title_reads.py
# CrossWatch - Nuvio history writes that read only the titles they change
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from urllib.parse import unquote

import pytest

from cw_platform import manual_mode
from providers.sync.nuvio import _common, _history

MOVIE = {"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}, "title": "Fight Club", "watched_at": "2021-03-04T12:00:00Z"}
OTHER = {"content_id": "tmdb:603", "content_type": "movie", "title": "The Matrix", "season": None, "episode": None, "watched_at": 1600000000000, "profile_id": 1}


class Server:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = [dict(OTHER)]
        self.calls: list[str] = []
        self.table: Any = None

    def request_json(self, method: str, path: str, *, payload: Any = None, **_kw: Any) -> Any:
        name = path.split("?", 1)[0].rsplit("/", 1)[-1]
        self.calls.append(name)
        if name == "watched_items":
            if self.table is not None:
                return self.table
            query = dict(part.split("=", 1) for part in unquote(path.split("?", 1)[1]).split("&"))
            wanted = set(query["content_id"][4:-1].split(","))
            return [dict(row) for row in self.rows if row["content_id"] in wanted]
        if name == "sync_pull_watched_items":
            return [dict(row) for row in self.rows] if payload["p_page"] == 1 else []
        if name == "sync_push_watched_items":
            self.rows += [{**item, "profile_id": 1} for item in payload["p_items"]]
            return None
        if name == "sync_delete_watched_items":
            gone = {key["content_id"] for key in payload["p_keys"]}
            self.rows = [row for row in self.rows if row["content_id"] not in gone]
            return None
        raise AssertionError(name)


@pytest.fixture
def adapter(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setattr(_history, "enrich_external_ids", lambda _adapter, item, **_kw: item)
    monkeypatch.setattr(_common, "resolve_content_id_for_item", lambda _adapter, item: _common.content_id_for_item(item))
    monkeypatch.setattr(_history, "resolve_content_id_for_item", lambda _adapter, item: _common.content_id_for_item(item))
    return SimpleNamespace(client=Server(), config={"nuvio": {"profile_id": 1}}, instance_id="default")


def test_a_manual_add_and_removal_read_only_their_title(adapter: Any) -> None:
    with manual_mode.manual("NUVIO"):
        assert _history.add(adapter, [MOVIE])["confirmed_keys"] == ["tmdb:550"]
        assert _history.add(adapter, [MOVIE])["skipped_keys"] == ["tmdb:550"]
        assert _history.remove(adapter, [MOVIE])["confirmed_keys"] == ["tmdb:550"]
    assert "sync_pull_watched_items" not in adapter.client.calls
    assert adapter.client.rows == [OTHER]


def test_a_sync_still_reads_the_whole_history(adapter: Any) -> None:
    assert _history.add(adapter, [MOVIE])["confirmed_keys"] == ["tmdb:550"]
    assert "watched_items" not in adapter.client.calls


@pytest.mark.parametrize("table", [RuntimeError("offline"), [{**OTHER, "profile_id": 2}], [OTHER]], ids=["fails", "other_profile", "other_title"])
def test_an_unclear_title_read_falls_back_to_the_whole_history(adapter: Any, monkeypatch: pytest.MonkeyPatch, table: Any) -> None:
    if isinstance(table, Exception):
        monkeypatch.setattr(_history, "pull_title_rows", lambda *_a: (_ for _ in ()).throw(table))
    else:
        adapter.client.table = table
    with manual_mode.manual("NUVIO"):
        assert _history.add(adapter, [MOVIE])["confirmed_keys"] == ["tmdb:550"]
    assert "sync_pull_watched_items" in adapter.client.calls


def test_title_ids_cover_both_id_forms_and_refuse_unknown_items() -> None:
    episode = {"type": "episode", "show_ids": {"tmdb": "1399", "imdb": "tt0944947"}, "season": 1, "episode": 1}
    assert _common.title_content_ids([MOVIE, episode]) == {"tmdb:550", "tt0137523", "tmdb:1399", "tt0944947"}
    assert _common.title_content_ids([{"type": "movie", "ids": {"title": "x"}}]) is None
