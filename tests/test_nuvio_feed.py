# tests/test_nuvio_feed.py
# CrossWatch - Nuvio change feed copies, their guards and their fallbacks
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import base64
import json
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform import capture_mode
from providers.auth._auth_NUVIO import NuvioAuthError, NuvioClient, NuvioInvalidResponse, NuvioServiceUnavailable
from providers.sync.nuvio import _common, _feed

PULLS = {"library": _common.pull_library_rows, "history": _common.pull_watched_rows, "progress": _common.pull_watch_progress_rows}


def token(account: str) -> str:
    return "h." + base64.urlsafe_b64encode(json.dumps({"sub": account}).encode()).decode().rstrip("=") + ".s"


def title(kind: str, number: int, **extra: Any) -> dict[str, Any]:
    base: dict[str, Any] = {"id": f"{number:06}", "user_id": "u", "profile_id": 1, "content_id": f"tmdb:{number}", "content_type": "movie"}
    if kind == "library":
        base |= {"name": f"Title {number}", "status": "watching", "status_updated_at": 1}
    elif kind == "history":
        base |= {"title": f"Title {number}", "season": None, "episode": None, "watched_at": 1700000000000 + number}
    else:
        base |= {"progress_key": f"tmdb:{number}", "video_id": "v", "season": None, "episode": None, "position": 5, "duration": 9, "last_watched": number}
    return base | extra


class Server:
    def __init__(self, kind: str) -> None:
        self.kind, self.feed = kind, _feed.FEEDS[kind]
        self.rows: dict[tuple[Any, ...], dict[str, Any]] = {}
        self.events: list[dict[str, Any]] = []
        self.next_id = 100
        self.calls: list[str] = []
        self.fail: dict[str, Exception] = {}
        self.before_count: Any = None

    def put(self, row: dict[str, Any], *, event_id: int | None = None, silent: bool = False) -> None:
        self.rows[_feed._key(self.feed, row)] = row
        self._event("upsert", row, event_id, silent)

    def drop(self, row: dict[str, Any], *, silent: bool = False) -> None:
        del self.rows[_feed._key(self.feed, row)]
        self._event("delete", row, None, silent)

    def _event(self, operation: str, row: dict[str, Any], event_id: int | None, silent: bool) -> None:
        if silent:
            return
        if event_id is None:
            self.next_id += 10
            event_id = self.next_id
        self.events.append({"event_id": event_id, "operation": operation, **{f: row[f] for f in self.feed.fields if f in row}})
        self.events.sort(key=lambda event: event["event_id"])

    def _call(self, name: str) -> None:
        self.calls.append(name)
        if name in self.fail:
            raise self.fail[name]

    def count_rows(self, path: str) -> int:
        assert path.startswith(f"/rest/v1/{self.feed.table}?") and "profile_id=eq." in path
        if self.before_count:
            self.before_count()
        self._call("count")
        return len(self.rows)

    def request_json(self, method: str, path: str, *, payload: Any = None, **_: Any) -> Any:
        name = path.rpartition("/")[2]
        if name.endswith("_cursor"):
            self._call("cursor")
            return max((event["event_id"] for event in self.events), default=0)
        if name.endswith("_delta"):
            self._call("events")
            return [event for event in self.events if event["event_id"] > payload["p_since_event_id"]][:payload["p_limit"]]
        self._call("page")
        rows = [dict(row) for row in self.rows.values()]
        if self.kind == "progress":
            after = path.partition("id=gt.")[2]
            return sorted((row for row in rows if row["id"] > after), key=lambda row: row["id"])[:PAGE]
        start = payload["p_offset"] if self.kind == "library" else (payload["p_page"] - 1) * payload["p_page_size"]
        return rows[start:start + PAGE]

    def take(self) -> list[str]:
        calls, self.calls = self.calls, []
        return calls


PAGE = 2


@pytest.fixture(params=list(PULLS))
def world(request, monkeypatch, tmp_path):
    return build(request.param, monkeypatch, tmp_path)


@pytest.fixture()
def history(monkeypatch, tmp_path):
    return build("history", monkeypatch, tmp_path)


def build(kind: str, monkeypatch: Any, tmp_path: Any) -> SimpleNamespace:
    monkeypatch.setattr(_feed, "state_dir", lambda: tmp_path)
    monkeypatch.setitem(_feed.FEEDS, kind, replace(_feed.FEEDS[kind], keep_above=3))
    server = Server(kind)
    adapter = SimpleNamespace(client=server, instance_id="default", config={"nuvio": {"access_token": token("a"), "profile_id": 1}})
    size = {"page_size" if kind == "history" else "limit": PAGE}
    server.feed = _feed.FEEDS[kind]

    def read() -> dict[tuple[Any, ...], dict[str, Any]]:
        return {_feed._key(server.feed, row): {f: row[f] for f in (*server.feed.fields, "profile_id") if f in row}
                for row in PULLS[kind](adapter, **size)}

    def truth() -> dict[tuple[Any, ...], dict[str, Any]]:
        return {key: {f: row[f] for f in (*server.feed.fields, "profile_id") if f in row} for key, row in server.rows.items()}

    def fill(count: int) -> None:
        for number in range(1, count + 1):
            server.put(title(kind, number))
    return SimpleNamespace(kind=kind, server=server, adapter=adapter, read=read, truth=truth, fill=fill, files=lambda: sorted(tmp_path.iterdir()))


def test_changes_and_removals_are_followed_without_a_full_read(world):
    world.fill(7)
    assert world.read() == world.truth()
    assert len(world.files()) == 1
    world.server.take()
    assert world.read() == world.truth()
    assert world.server.take() == ["cursor", "count"]
    world.server.put(title(world.kind, 3, content_type="series"))
    world.server.put(title(world.kind, 50))
    world.server.drop(title(world.kind, 1))
    assert world.read() == world.truth()
    assert world.server.take() == ["cursor", "events", "count"]
    assert world.read() == world.truth()
    assert world.server.take() == ["cursor", "count"]


def test_a_small_table_is_read_directly_and_saves_nothing(world):
    world.fill(3)
    assert world.read() == world.truth()
    assert world.server.take() == ["page", "page"]
    assert not world.files()


def test_a_table_that_becomes_small_drops_its_file(history):
    history.fill(5)
    history.read()
    for number in (1, 2):
        history.server.drop(title("history", number))
    assert history.read() == history.truth()
    assert not history.files()


def test_a_change_during_the_full_read_is_caught_on_the_next_read(history):
    history.fill(7)
    original, pages = history.server._call, []

    def call(name: str) -> None:
        original(name)
        pages.extend([name] if name == "page" else [])
        if name == "page" and len(pages) == 4:
            history.server.drop(title("history", 1))
    history.server._call = call
    assert history.read() != history.truth()
    history.server._call = original
    assert history.read() == history.truth()


def test_a_row_without_an_event_is_noticed_by_the_count(world):
    world.fill(7)
    world.read()
    world.server.put(title(world.kind, 60), silent=True)
    world.server.take()
    assert world.read() == world.truth()
    assert "page" in world.server.take()
    assert world.read() == world.truth()
    assert "page" not in world.server.take()


def test_an_event_that_shows_up_late_is_still_applied(history):
    history.fill(7)
    history.read()
    history.server.next_id += 100
    history.server.put(title("history", 2, watched_at=5))
    history.read()
    history.server.put(title("history", 3, watched_at=6), event_id=history.server.next_id - 5)
    history.server.put(title("history", 4, watched_at=7))
    history.server.take()
    assert history.read() == history.truth()
    assert "page" not in history.server.take()


def test_a_change_between_cursor_and_count_does_not_force_a_full_read(history):
    history.fill(7)
    history.read()

    def change() -> None:
        history.server.before_count = None
        history.server.put(title("history", 70))
    history.server.before_count = change
    history.server.take()
    assert history.read() == history.truth()
    assert history.server.take() == ["cursor", "count", "cursor", "events", "count"]


def test_a_cleared_profile_starts_over(history):
    history.fill(7)
    history.read()
    history.server.rows.clear()
    history.server.events.clear()
    history.fill(5)
    assert history.read() == history.truth()
    history.server.rows.clear()
    history.server.events.clear()
    assert history.read() == {}
    assert not history.files()


def test_many_events_are_read_in_pages_with_a_bounded_overlap(history, monkeypatch):
    monkeypatch.setattr(_feed, "EVENT_PAGE", 4)
    monkeypatch.setattr(_feed, "OVERLAP", 2)
    history.fill(7)
    history.read()
    for number in range(20, 30):
        history.server.put(title("history", number))
    history.server.take()
    assert history.read() == history.truth()
    assert history.server.take() == ["cursor", "events", "events", "events", "count"]
    history.server.put(title("history", 31))
    assert history.read() == history.truth()
    assert history.server.take() == ["cursor", "events", "count"]


def test_a_backlog_larger_than_the_table_uses_a_full_read(history, monkeypatch):
    monkeypatch.setattr(_feed, "EVENT_PAGE", 2)
    history.fill(7)
    history.read()
    for turn in range(20):
        history.server.put(title("history", 1, watched_at=turn))
    history.server.take()
    assert history.read() == history.truth()
    calls = history.server.take()
    assert calls.count("events") == _feed.MIN_EVENT_PAGES and "page" in calls


@pytest.mark.parametrize("content", ["", "{", "[]", '{"schema": 99}', '{"schema": 1, "cursor": 5, "since": 5, "rows": ["x"]}',
                                     '{"schema": 1, "cursor": "5", "since": 5, "rows": []}', '{"schema": 1, "cursor": 5, "since": 5, "rows": null}'])
def test_an_unreadable_file_counts_as_empty(history, content):
    history.fill(7)
    history.read()
    history.files()[0].write_text(content, encoding="utf-8")
    assert history.read() == history.truth()
    history.server.take()
    assert history.read() == history.truth()
    assert "page" not in history.server.take()


def test_a_failed_save_still_returns_current_rows(history, monkeypatch):
    history.fill(7)
    history.read()
    before = history.files()[0].read_bytes()

    def refuse(*_: Any) -> None:
        raise OSError("disk full")
    monkeypatch.setattr(_feed.os, "replace", refuse)
    history.server.put(title("history", 80))
    assert history.read() == history.truth()
    assert [path.read_bytes() for path in history.files()] == [before]
    monkeypatch.undo()


@pytest.mark.parametrize("call", ["cursor", "events", "count"])
@pytest.mark.parametrize("error", [NuvioServiceUnavailable("x", status_code=404), NuvioInvalidResponse("x")])
def test_an_unavailable_feed_falls_back_to_a_full_read(history, call, error):
    history.fill(7)
    history.read()
    history.server.put(title("history", 90))
    history.server.fail = {call: error}
    assert history.read() == history.truth()
    history.server.fail = {}
    assert history.read() == history.truth()


def test_a_failed_source_read_raises_and_keeps_the_file(history):
    history.fill(7)
    history.read()
    before = history.files()[0].read_bytes()
    history.server.put(title("history", 91))
    error = NuvioServiceUnavailable("x", status_code=503)
    history.server.fail = {"cursor": error, "page": error}
    with pytest.raises(NuvioServiceUnavailable):
        history.read()
    assert history.files()[0].read_bytes() == before
    history.server.fail = {"cursor": NuvioAuthError("x", status_code=401)}
    with pytest.raises(NuvioAuthError):
        history.read()


def test_a_malformed_event_is_never_applied(history):
    history.fill(7)
    history.read()
    history.server.events.append({"event_id": 9999, "operation": "truncate", "content_id": "tmdb:1"})
    assert history.read() == history.truth()


def test_accounts_and_profiles_never_share_a_file(history):
    history.fill(7)
    history.read()
    first = _feed.feed_path(history.adapter, "history")
    history.adapter.config = {"nuvio": {"access_token": token("b"), "profile_id": 1}}
    second = _feed.feed_path(history.adapter, "history")
    history.adapter.config = {"nuvio": {"access_token": token("a"), "profile_id": 2}}
    assert len({first, second, _feed.feed_path(history.adapter, "history")}) == 3
    history.adapter.config = {"nuvio": {"access_token": "opaque", "profile_id": 1}}
    assert _feed.feed_path(history.adapter, "history") is None
    history.server.take()
    assert history.read() == history.truth()
    assert set(history.server.take()) == {"page"}


def test_a_capture_reads_the_copy_but_writes_nothing(history):
    history.fill(7)
    with capture_mode.capture("NUVIO", capture_id="1"):
        assert history.read() == history.truth()
    assert not history.files()
    history.read()
    before = history.files()[0].read_bytes()
    history.server.put(title("history", 92))
    with capture_mode.capture("NUVIO", capture_id="2"):
        assert history.read() == history.truth()
    assert [path.read_bytes() for path in history.files()] == [before]


def test_clear_cache_removes_the_file_and_the_next_read_starts_over(history, monkeypatch, tmp_path):
    from api import maintenanceAPI
    history.fill(7)
    history.read()
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (tmp_path / "cache", tmp_path / "config", tmp_path))
    assert maintenanceAPI._clear_cw_state_files() == [_feed.feed_path(history.adapter, "history").name]
    assert not history.files()
    assert history.read() == history.truth()
    assert len(history.files()) == 1


def test_saved_copies_are_ignored_by_the_analyzer_and_the_event_importer(history, monkeypatch, tmp_path):
    from cw_platform.event_archive import importer
    from services import analyzer
    history.fill(7)
    history.read()
    monkeypatch.setattr(analyzer, "CWS_DIR", tmp_path)
    monkeypatch.setattr(analyzer, "CONFIG_DIR", tmp_path / "config")
    assert analyzer._artifact_diagnostics() == []
    assert analyzer._cw_state_semantic_diagnostics() == []
    assert importer._rows_for_file(history.files()[0]) == []


@pytest.mark.parametrize("header,expected", [("0-0/1535", 1535), ("*/0", 0), ("0-0/*", None), ("", None)])
def test_the_row_count_comes_from_the_response_header(monkeypatch, header, expected):
    sent = []

    def request(method: str, url: str, **kwargs: Any) -> Any:
        sent.append((method, kwargs["headers"]["Prefer"], kwargs["json"]))
        return SimpleNamespace(status_code=206, headers={"Content-Range": header})
    client = NuvioClient({}, session=SimpleNamespace(request=request))
    monkeypatch.setattr(client, "access_token", lambda *a, **k: "token")
    if expected is None:
        with pytest.raises(NuvioInvalidResponse):
            client.count_rows("/x")
    else:
        assert client.count_rows("/x") == expected
    assert sent == [("GET", "count=exact", None)]
