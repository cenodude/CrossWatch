# tests/test_silo_rewatch_and_batches.py
# CrossWatch - Silo rewatches in progress and batched writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from cw_platform.id_map import canonical_key
from test_silo_sync import SERVER, FakeServer, ResponseStub, _page, silo  # noqa: F401

FINISHED = "2026-10-01T20:00:00Z"
RESTARTED = "2026-10-27T18:00:00Z"
MOVIE = "movie-tmdb-100"


def _row(position: float, stamp: str, cid: str = MOVIE, completed: bool = True) -> dict[str, Any]:
    return {"media_item_id": cid, "completed": completed, "position_seconds": position, "duration_seconds": 6000, "updated_at": stamp}


def _serve(server: FakeServer, rows: dict[str, dict[str, Any]]) -> None:
    def progress(kw: dict[str, Any]) -> ResponseStub:
        wanted = kw["params"].get("status")
        return _page([dict(r) for r in rows.values() if (r["completed"] if wanted == "completed" else r["position_seconds"] > 0)])

    server.on("GET", "/progress", progress)


def test_rewatch_resume_point_is_read(silo: Any) -> None:
    adapter, server = silo
    _serve(server, {MOVIE: _row(600, RESTARTED), "movie-imdb-tt0000200": _row(0, FINISHED, "movie-imdb-tt0000200")})
    index = adapter.build_index("progress")
    assert list(index) == ["tmdb:100"]
    assert index["tmdb:100"]["progress_ms"] == 600_000 and index["tmdb:100"]["progress_at"] == RESTARTED


def test_resume_point_written_to_a_watched_title_is_confirmed(silo: Any) -> None:
    adapter, server = silo
    rows = {MOVIE: _row(0, FINISHED)}
    _serve(server, rows)

    def write(kw: dict[str, Any]) -> ResponseStub:
        rows[MOVIE].update(position_seconds=kw["json"]["items"][0]["position_ms"] / 1000, updated_at=RESTARTED)
        return ResponseStub(200, {"items": [{"media_item_id": MOVIE, "status": "success"}]})

    server.on("POST", "/sync/progress", write)
    result = adapter.add("progress", [{"type": "movie", "ids": {"tmdb": "100"}, "progress_ms": 600_000, "duration_ms": 6_000_000, "progress_at": RESTARTED}])
    assert result["confirmed_keys"] == ["tmdb:100"] and not result.get("skipped_keys")


def test_rewatch_start_is_not_a_watched_date(silo: Any) -> None:
    adapter, server = silo
    _serve(server, {MOVIE: _row(600, RESTARTED)})
    item = adapter.build_index("history")["tmdb:100"]
    assert item["watched"] is True and item["_cw_watched_state"] is True and "watched_at" not in item


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_rewatch_keeps_the_saved_date_and_removes_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    from cw_platform.orchestrator import Orchestrator
    from providers.sync._mod_SILO import OPS
    from providers.sync.silo import _common
    from test_orchestrator_dry_run_no_side_effects import FakeOps, _cfg, _install

    server = FakeServer()
    monkeypatch.setattr(_common, "request_with_auth", server)
    monkeypatch.setattr(_common, "STATE_DIR", config_base)
    _common._LIBRARIES.clear()
    rows = {MOVIE: _row(0, FINISHED)}
    _serve(server, rows)
    other = FakeOps("PLEX", {})
    removed: list[str] = []
    other.features = lambda: {"history": True}
    other.capabilities = lambda: {"features": {"history": True}, "index_semantics": "present"}
    other.health = lambda *_a, **_kw: {"ok": True, "status": "ok", "features": {"history": True}}
    other.remove = lambda cfg, items, **kw: removed.extend(canonical_key(i) for i in items) or {"ok": True, "count": 0}
    monkeypatch.setattr(type(OPS), "health", lambda *_a, **_kw: {"ok": True, "status": "ok", "features": {"history": True}})
    _install(monkeypatch, other, other, config_base / ".cw_state")
    monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {"PLEX": other, "SILO": OPS})
    cfg = _cfg(False)
    cfg["silo"] = {"server_url": SERVER, "access_token": "a", "refresh_token": "r", "profile_id": "p-1", "user_id": "1"}
    cfg["sync"].update(enable_remove=True, include_observed_deletes=True, drop_guard=False)
    cfg["pairs"][0].update(source="SILO", target="PLEX", mode=mode, feature="history",
                           features={"history": {"enable": True, "add": True, "remove": True}})

    def run(times: int = 2) -> None:
        for _ in range(times):
            assert not Orchestrator(cfg).run()["errors"]

    run()
    assert [i["watched_at"] for batch in other.add_calls for i in batch] == [FINISHED]
    rows[MOVIE].update(position_seconds=600, updated_at=RESTARTED)
    rows["movie-imdb-tt0000200"] = _row(300, RESTARTED, "movie-imdb-tt0000200")
    run()
    assert len(other.add_calls) == 1 and not removed
    other.index.pop("tmdb:100")
    if mode == "one-way":
        run(1)
        assert [i["watched_at"] for i in other.add_calls[-1]] == [FINISHED]
    _common._LIBRARIES.clear()


def _ids(count: int) -> list[str]:
    return [f"movie-tmdb-{n}" for n in range(1000, 1000 + count)]


def _library(server: FakeServer, count: int) -> list[dict[str, Any]]:
    movies = [{"content_id": cid, "type": "movie", "title": cid, "year": 2024, "runtime": 100} for cid in _ids(count)]
    server.on("GET", "/catalog", lambda kw: _page(movies if kw["params"]["type"] == "movie" and not kw["params"].get("sort") else []))
    return [{"type": "movie", "ids": {"tmdb": cid.rsplit("-", 1)[1]}, "rating": 7} for cid in _ids(count)]


def _calls(server: FakeServer, *methods: str) -> list[tuple[str, str]]:
    return [(c["method"], c["path"]) for c in server.calls if c["method"] in methods]


@pytest.mark.parametrize("clear", [False, True])
def test_ratings_are_written_in_batches(silo: Any, clear: bool) -> None:
    adapter, server = silo
    items = _library(server, 150)
    sent: list[Any] = []
    server.on("PATCH", "/ratings", lambda kw: sent.append(kw["json"]) or ResponseStub(204, None))
    result = (adapter.remove if clear else adapter.add)("ratings", items)
    field = "remove" if clear else "set"
    assert [len(body[field]) for body in sent] == [100, 50] and all(set(body) == {field} for body in sent)
    if not clear:
        assert sent[0]["set"][0] == {"item_id": "movie-tmdb-1000", "rating": 7}
    assert len(result["confirmed_keys"]) == 150 and not _calls(server, "PUT", "DELETE")


@pytest.mark.parametrize("status", [404, 405, 422, 500])
def test_refused_batch_falls_back_to_single_writes(silo: Any, status: int) -> None:
    adapter, server = silo
    items = _library(server, 3)
    server.on("PATCH", "/ratings", lambda kw: ResponseStub(status, None))
    for cid in _ids(3):
        server.on("PUT", f"/ratings/{cid}", lambda kw, cid=cid: ResponseStub(404 if cid.endswith("1001") else 204, None))
    result = adapter.add("ratings", items)
    assert result["confirmed_keys"] == ["tmdb:1000", "tmdb:1002"]
    assert [(u["key"], u["status"]) for u in result["unresolved"]] == [("tmdb:1001", "http_404")]


def test_expired_login_stops_batched_writes(silo: Any) -> None:
    from providers.sync.silo._common import SiloSyncError

    adapter, server = silo
    items = _library(server, 3)
    server.on("PATCH", "/ratings", lambda kw: ResponseStub(401, None))
    with pytest.raises(SiloSyncError, match="silo_ratings_unauthorized"):
        adapter.add("ratings", items)
    assert not _calls(server, "PUT")


def test_watched_marks_are_written_in_batches(silo: Any) -> None:
    adapter, server = silo
    items = [{k: v for k, v in item.items() if k != "rating"} for item in _library(server, 120)]
    rows: dict[str, dict[str, Any]] = {}
    sent: list[Any] = []

    def patch(kw: dict[str, Any]) -> ResponseStub:
        sent.append(kw["json"])
        for cid in kw["json"].get("watched", []):
            rows[cid] = _row(0, FINISHED, cid)
        for cid in kw["json"].get("unwatched", []):
            rows.pop(cid)
        return ResponseStub(204, None)

    server.on("PATCH", "/watched", patch)
    server.on("POST", "/history/remove", lambda kw: ResponseStub(204, None))
    _serve(server, rows)
    added = adapter.add("history", [{**item, "watched": True, "_cw_watched_state": True} for item in items])
    assert len(added["confirmed_keys"]) == 120 and [len(b["watched"]) for b in sent] == [100, 20]
    sent.clear()
    removed = adapter.remove("history", items)
    assert len(removed["confirmed_keys"]) == 120 and [len(b["unwatched"]) for b in sent] == [100, 20] and not rows
    assert not _calls(server, "DELETE")


def test_batched_writes_are_labelled_by_direction() -> None:
    from providers.sync.silo._common import label_silo

    def label(path: str, body: dict[str, Any]) -> str:
        return label_silo("PATCH", f"{SERVER}/api/v2/{path}", {"json": body})

    assert label("ratings", {"set": [1]}) == "ratings:add" and label("ratings", {"remove": ["a"]}) == "ratings:remove"
    assert label("watched", {"watched": ["a"]}) == "history:add" and label("watched", {"unwatched": ["a"]}) == "history:remove"
