# tests/test_stremio_tmdb_only_writes.py
# Stremio writes TMDB-only titles under their IMDb id and keeps using a live record it already has
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
from typing import Any

import pytest

from providers.sync.stremio import _common, _history, _progress, _watchlist

MOVIE = {"type": "movie", "title": "Practical Magic", "year": 1998, "ids": {"tmdb": "6435"}}
EPISODE = {"type": "episode", "season": 1, "episode": 3, "series_title": "PLUTO", "ids": {}, "show_ids": {"tmdb": "91997"},
           "progress_ms": 600_000, "duration_ms": 3_000_000, "progress_at": "2026-12-05T10:00:00Z"}


@pytest.fixture(autouse=True)
def _isolated_cinemeta_cache(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_common, "cinemeta_cache_dir", lambda: tmp_path / "cinemeta")


class FakeClient:
    def __init__(self, records: list[dict[str, Any]]):
        self.records = {str(row["_id"]): copy.deepcopy(row) for row in records}
        self.puts: list[str] = []

    def request_json(self, path: str, payload: dict[str, Any] | None = None, **_kwargs: Any) -> dict[str, Any]:
        payload = dict(payload or {})
        if path == "datastoreGet":
            ids = [str(x) for x in payload.get("ids") or []]
            return {"result": [copy.deepcopy(self.records[x]) for x in ids if x in self.records]}
        if path == "datastorePut":
            for row in payload.get("changes") or []:
                self.puts.append(str(row["_id"]))
                self.records[str(row["_id"])] = copy.deepcopy(row)
            return {"result": {"success": True}}
        raise AssertionError(path)


class FakeAdapter:
    def __init__(self, records: list[dict[str, Any]] | None = None):
        self.client = FakeClient(records or [])


class Provider:
    def __init__(self, imdb: dict[str, str] | None = None, found_type: str | None = None):
        self.imdb = {"6435": "tt0120791", "91997": "tt26737616"} if imdb is None else imdb
        self.found_type = found_type
        self.calls: list[dict[str, Any]] = []

    def fetch(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        tmdb = str(kwargs["ids"].get("tmdb") or "")
        ids = {"tmdb": tmdb}
        if tmdb in self.imdb:
            ids["imdb"] = self.imdb[tmdb]
        out: dict[str, Any] = {"ids": ids, "images": {}, "runtime_minutes": 50}
        if self.found_type:
            out["type"] = self.found_type
        return out


def record(rid: str, typ: str = "movie", **extra: Any) -> dict[str, Any]:
    return {"_id": rid, "type": typ, "name": "Practical Magic", "removed": False, "temp": False, "state": {}, **extra}


def use(monkeypatch, provider: Provider) -> Provider:
    for module in (_common, _watchlist, _progress, _history):
        monkeypatch.setattr(module, "tmdb_metadata_provider", lambda _adapter: provider, raising=False)
    return provider


def test_watchlist_writes_tmdb_only_title_under_its_imdb_id(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter()
    res = _watchlist.add(adapter, [MOVIE])
    assert adapter.client.puts == ["tt0120791"]
    assert res["confirmed_keys"] == ["tmdb:6435"]


def test_watchlist_keeps_using_a_live_tmdb_record(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter([record("tmdb:6435")])
    _watchlist.add(adapter, [MOVIE])
    assert adapter.client.puts == ["tmdb:6435"]
    assert "tt0120791" not in adapter.client.records


def test_watchlist_ignores_a_removed_tmdb_record(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter([record("tmdb:6435", removed=True)])
    _watchlist.add(adapter, [MOVIE])
    assert adapter.client.puts == ["tt0120791"]


def test_watchlist_falls_back_to_tmdb_id_when_lookup_finds_no_imdb(monkeypatch):
    use(monkeypatch, Provider(imdb={}))
    adapter = FakeAdapter()
    _watchlist.add(adapter, [MOVIE])
    assert adapter.client.puts == ["tmdb:6435"]


def test_watchlist_title_with_imdb_is_written_without_lookup(monkeypatch):
    provider = use(monkeypatch, Provider())
    adapter = FakeAdapter()
    _watchlist.add(adapter, [{**MOVIE, "ids": {"tmdb": "6435", "imdb": "tt0120791"}}])
    assert adapter.client.puts == ["tt0120791"]
    assert provider.calls == []


def test_watchlist_read_does_not_look_up_tmdb_records(monkeypatch):
    provider = use(monkeypatch, Provider())
    _watchlist._metadata_enriched(FakeAdapter(), {**MOVIE, "_stremio_id": "tmdb:6435"}, "movie")
    assert provider.calls == []


def test_progress_writes_tmdb_only_episode_to_the_imdb_series(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter()
    _progress.add(adapter, [EPISODE])
    assert adapter.client.puts == ["tt26737616"]
    assert adapter.client.records["tt26737616"]["state"]["video_id"] == "tt26737616:1:3"


def test_progress_keeps_using_a_live_tmdb_series_record(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter([record("tmdb:91997", "series", name="PLUTO")])
    _progress.add(adapter, [EPISODE])
    assert adapter.client.puts == ["tmdb:91997"]
    assert adapter.client.records["tmdb:91997"]["state"]["video_id"] == "tmdb:91997:1:3"


def test_progress_read_does_not_look_up_tmdb_records(monkeypatch):
    provider = use(monkeypatch, Provider())
    _progress._metadata_enriched(FakeAdapter(), {**MOVIE, "_stremio_id": "tmdb:6435", "duration_ms": 6_000_000}, "movie")
    assert provider.calls == []


@pytest.mark.parametrize(("records", "written"), [([], "tt0120791"), ([record("tmdb:6435")], "tmdb:6435")])
def test_history_uses_imdb_id_unless_a_live_tmdb_record_exists(monkeypatch, records, written):
    use(monkeypatch, Provider())
    adapter = FakeAdapter(records)
    _history.add(adapter, [{**MOVIE, "watched_at": "2026-12-05T10:00:00Z"}])
    assert adapter.client.puts == [written]


@pytest.mark.parametrize("module", [_watchlist, _history])
def test_lookup_of_another_type_is_not_used_for_the_write_id(monkeypatch, module):
    use(monkeypatch, Provider(found_type="tv"))
    adapter = FakeAdapter()
    module.add(adapter, [{**MOVIE, "watched_at": "2026-12-05T10:00:00Z"}])
    assert adapter.client.puts == ["tmdb:6435"]


def test_progress_lookup_of_another_type_is_not_used_for_the_write_id(monkeypatch):
    use(monkeypatch, Provider(found_type="movie"))
    adapter = FakeAdapter()
    _progress.add(adapter, [EPISODE])
    assert adapter.client.puts == ["tmdb:91997"]


@pytest.mark.parametrize("module", [_watchlist, _history])
def test_live_tmdb_record_wins_over_a_removed_imdb_record(monkeypatch, module):
    use(monkeypatch, Provider())
    adapter = FakeAdapter([record("tmdb:6435"), record("tt0120791", removed=True)])
    module.add(adapter, [{**MOVIE, "watched_at": "2026-12-05T10:00:00Z"}])
    assert adapter.client.puts == ["tmdb:6435"]
    assert adapter.client.records["tt0120791"]["removed"] is True


def test_watchlist_remove_reaches_the_live_tmdb_record_next_to_a_removed_imdb_record(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter([record("tmdb:6435"), record("tt0120791", removed=True)])
    _watchlist.remove(adapter, [MOVIE])
    assert adapter.client.puts == ["tmdb:6435"]
    assert adapter.client.records["tmdb:6435"]["removed"] is True


def test_progress_live_tmdb_record_wins_over_a_removed_imdb_record(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter([record("tmdb:91997", "series", name="PLUTO"), record("tt26737616", "series", name="PLUTO", removed=True)])
    _progress.add(adapter, [EPISODE])
    assert adapter.client.puts == ["tmdb:91997"]


def test_history_batch_writes_a_shared_series_record_once_with_every_episode(monkeypatch):
    provider = use(monkeypatch, Provider())
    original = provider.fetch
    state = {"calls": 0}

    def flaky_fetch(**kwargs):
        state["calls"] += 1
        if state["calls"] == 1:
            raise RuntimeError("tmdb down")
        return original(**kwargs)

    provider.fetch = flaky_fetch
    monkeypatch.setattr(_history, "_apply_episode", lambda _a, rec, item, _w: rec["state"].setdefault("episodes", []).append(item["episode"]) and None)
    monkeypatch.setattr(_history, "_apply_series_history_timestamp", lambda *_a: None)
    adapter = FakeAdapter([record("tmdb:91997", "series", name="PLUTO")])
    episodes = [{**EPISODE, "episode": n, "watched_at": f"2026-12-05T1{n}:00:00Z"} for n in (1, 2)]

    res = _history.add(adapter, episodes)

    assert adapter.client.puts == ["tmdb:91997"]
    assert len(res["confirmed_keys"]) == 2
    assert adapter.client.records["tmdb:91997"]["state"]["episodes"] == [1, 2]


class CountingClient(FakeClient):
    def __init__(self, records: list[dict[str, Any]], fail_ids: set[str] | None = None):
        super().__init__(records)
        self.calls: list[tuple[str, int]] = []
        self.fail_ids = fail_ids or set()

    def request_json(self, path: str, payload: dict[str, Any] | None = None, **kwargs: Any) -> dict[str, Any]:
        rows = (payload or {}).get("ids" if path == "datastoreGet" else "changes") or []
        self.calls.append((path, len(rows)))
        if path == "datastorePut" and any(str(row["_id"]) in self.fail_ids for row in rows):
            raise RuntimeError("put failed")
        return super().request_json(path, payload, **kwargs)


def movies(*imdb: str) -> list[dict[str, Any]]:
    return [{"type": "movie", "title": rid, "ids": {"tmdb": str(n), "imdb": rid}} for n, rid in enumerate(imdb, start=1)]


def test_watchlist_writes_many_titles_in_one_read_and_one_write(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter()
    adapter.client = CountingClient([record("tt0000002", removed=True)])
    res = _watchlist.add(adapter, movies("tt0000001", "tt0000002", "tt0000003"))
    assert adapter.client.calls == [("datastoreGet", 3), ("datastorePut", 3)]
    assert len(res["confirmed_keys"]) == 3
    assert all(adapter.client.records[rid]["removed"] is False for rid in ("tt0000001", "tt0000002", "tt0000003"))


def test_watchlist_remove_skips_absent_titles_and_writes_the_rest_at_once(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter()
    adapter.client = CountingClient([record("tt0000001"), record("tt0000002")])
    res = _watchlist.remove(adapter, movies("tt0000001", "tt0000002", "tt0000003"))
    assert adapter.client.calls == [("datastoreGet", 3), ("datastorePut", 2)]
    assert [row["status"] for row in res["results"]] == ["skipped", "applied", "applied"]
    assert adapter.client.records["tt0000001"]["removed"] is True and "tt0000003" not in adapter.client.records


def test_watchlist_retries_a_failed_batch_one_title_at_a_time(monkeypatch):
    use(monkeypatch, Provider())
    adapter = FakeAdapter()
    adapter.client = CountingClient([], fail_ids={"tt0000002"})
    res = _watchlist.add(adapter, movies("tt0000001", "tt0000002", "tt0000003"))
    assert adapter.client.calls == [("datastoreGet", 3), ("datastorePut", 3), ("datastorePut", 1), ("datastorePut", 1), ("datastorePut", 1)]
    assert res["ok"] is False and len(res["confirmed_keys"]) == 2
    assert res["unresolved"][0]["reason"] == "stremio_watchlist_write_failed"


def test_watchlist_reads_and_writes_in_chunks_and_a_failed_read_only_fails_its_chunk(monkeypatch):
    use(monkeypatch, Provider())
    monkeypatch.setattr(_watchlist, "WRITE_CHUNK", 2)
    adapter = FakeAdapter()
    adapter.client = CountingClient([])
    original = adapter.client.request_json

    def request_json(path, payload=None, **kwargs):
        if path == "datastoreGet" and "tt0000003" in (payload or {}).get("ids", []):
            adapter.client.calls.append((path, len(payload["ids"])))
            raise RuntimeError("read failed")
        return original(path, payload, **kwargs)

    adapter.client.request_json = request_json
    res = _watchlist.add(adapter, movies("tt0000001", "tt0000002", "tt0000003", "tt0000004", "tt0000005"))
    assert adapter.client.calls == [("datastoreGet", 2), ("datastorePut", 2), ("datastoreGet", 2), ("datastoreGet", 1), ("datastorePut", 1)]
    assert len(res["confirmed_keys"]) == 3
    assert [row["reason"] for row in res["unresolved"]] == ["stremio_watchlist_write_failed"] * 2
