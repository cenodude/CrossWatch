# tests/test_publicmetadb_bulk_writes.py
# CrossWatch - PublicMetaDB list PUT, resume batches, undated plays and the same-watch window.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync import _mod_PUBLICMETADB as mod
from providers.sync.publicmetadb import _common, _history, _playlists, _progress, _watchlist


class Resp:
    def __init__(self, status: int, data: Any) -> None:
        self.status_code, self._data = status, data
        self.text = json.dumps(data)

    def json(self) -> Any:
        return self._data


class Server:
    def __init__(self) -> None:
        self.lists: dict[str, list[dict[str, Any]]] = {}
        self.watched: list[dict[str, Any]] = []
        self.resume: list[dict[str, Any]] = []
        self.calls: list[tuple[str, str, Any]] = []
        self.put_status = 200
        self.batch_status = 200
        self.seq = 0

    def _id(self) -> str:
        self.seq += 1
        return f"id{self.seq}"

    def _page(self, rows: list[dict[str, Any]], params: dict[str, Any]) -> dict[str, Any]:
        page, per = int(params.get("page", 1)), int(params.get("perPage", 100))
        pages = (len(rows) + per - 1) // per
        return {"items": rows[(page - 1) * per:page * per], "page": page, "perPage": per, "total": len(rows), "totalPages": pages}

    def request(self, method: str, path: str, **kw: Any) -> Resp:
        body: Any = kw.get("json")
        params = kw.get("params") or {}
        self.calls.append((method, path, body if body is not None else params))
        if path.startswith("/api/external/lists/"):
            lid = path.split("/")[4]
            rows = self.lists.setdefault(lid, [])
            if method == "GET":
                return Resp(200, self._page(rows, params))
            if method == "PUT":
                if self.put_status != 200:
                    return Resp(self.put_status, {"error": "no"})
                before = {(r["tmdb_id"], r["media_type"]) for r in rows}
                keep = {(r["tmdb_id"], r["media_type"]): r for r in rows}
                target = [(i["tmdb_id"], i["media_type"]) for i in body["items"]]
                self.lists[lid] = [keep.get(t) or {"id": self._id(), "tmdb_id": t[0], "media_type": t[1]} for t in target]
                return Resp(200, {"success": True, "added": len(set(target) - before), "removed": len(before - set(target))})
            if method == "POST":
                row = {"id": self._id(), "tmdb_id": body["tmdb_id"], "media_type": body["media_type"]}
                rows.append(row)
                return Resp(200, {"success": True, "item": row})
            if method == "DELETE":
                item = path.split("/")[-1]
                self.lists[lid] = [r for r in rows if r["id"] != item]
                return Resp(200, {"success": True})
        if path == "/api/external/resume" and method == "GET":
            return Resp(200, self._page(self.resume, params))
        if path == "/api/external/resume/batch" and self.batch_status != 200:
            return Resp(self.batch_status, {"error": "no"})
        if path == "/api/external/resume" and method == "POST":
            row = {"id": self._id(), **body}
            self.resume.append(row)
            return Resp(200, {"success": True, "action": "saved", "item": row})
        if path == "/api/external/resume/batch":
            results = []
            for item in body["items"]:
                if "runtime_ms" not in item:
                    results.append({"input": item, "action": "error", "error": "Missing required fields"})
                    continue
                self.resume.append({"id": self._id(), **item})
                results.append({"tmdb_id": item["tmdb_id"], "action": "saved"})
            return Resp(200, {"results": results})
        if path == "/api/external/watched" and method == "GET":
            return Resp(200, self._page(self.watched, params))
        if path == "/api/external/watched" and method == "POST":
            row = {"id": self._id(), **body, "watched_at": body.get("watched_at") or ""}
            self.watched.append(row)
            return Resp(200, {"success": True, "item": row})
        return Resp(404, {"error": "not found"})


class Client:
    def __init__(self, server: Server) -> None:
        self.server = server

    def request(self, method: str, path: str, **kw: Any) -> Resp:
        kw.pop("max_retries", None)
        return self.server.request(method, path, **kw)

    def get(self, path: str, **kw: Any) -> Resp:
        return self.request("GET", path, **kw)

    def post(self, path: str, **kw: Any) -> Resp:
        return self.request("POST", path, **kw)

    def delete(self, path: str, **kw: Any) -> Resp:
        return self.request("DELETE", path, **kw)

    def read_json(self, path: str, **kw: Any) -> Any:
        r = self.get(path, **kw)
        if r.status_code != 200:
            raise mod.PUBLICMETADBError(f"publicmetadb_read_http_{r.status_code}:{path}")
        return r.json()

    def post_json(self, path: str, **kw: Any) -> Any:
        return self.post(path, **kw).json()

    @staticmethod
    def safe_json(resp: Resp) -> Any:
        return resp.json()


@pytest.fixture
def env(monkeypatch, tmp_path):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "test-pair")
    server = Server()
    cfg = {"publicmetadb": {"watchlist_list_id": "wl"}}
    adapter = SimpleNamespace(client=Client(server), config=cfg, raw_cfg=cfg, instance_id="default",
                              cfg=SimpleNamespace(watchlist_page_size=500, history_per_page=500, progress_per_page=500, watchlist_name="Watchlist"))
    return SimpleNamespace(server=server, adapter=adapter)


def movie(tmdb: int, **extra: Any) -> dict[str, Any]:
    return {"type": "movie", "ids": {"tmdb": str(tmdb)}, **extra}


def methods(server: Server, *names: str) -> list[str]:
    return [m for m, _, _ in server.calls if m in names]


def test_watchlist_adds_three_or_more_with_one_put_and_keep_existing_rows(env):
    env.server.lists["wl"] = [{"id": "old", "tmdb_id": 1, "media_type": "movie"}]
    count, unresolved = _watchlist.add(env.adapter, [movie(2), movie(3), {"type": "show", "ids": {"tmdb": "4"}}])
    assert (count, unresolved) == (3, [])
    assert methods(env.server, "PUT", "POST") == ["PUT"]
    put = next(body for m, _, body in env.server.calls if m == "PUT")
    assert put["items"][0] == {"tmdb_id": 1, "media_type": "movie"}
    assert {(r["tmdb_id"], r["media_type"]) for r in env.server.lists["wl"]} == {(1, "movie"), (2, "movie"), (3, "movie"), (4, "tv")}


def test_watchlist_falls_back_to_single_adds_when_put_is_refused(env):
    env.server.put_status = 400
    count, unresolved = _watchlist.add(env.adapter, [movie(2), movie(3), movie(5)])
    assert (count, unresolved) == (3, [])
    assert methods(env.server, "POST") == ["POST", "POST", "POST"]


def test_watchlist_small_changes_stay_single_requests(env):
    count, _ = _watchlist.add(env.adapter, [movie(2), movie(3)])
    assert count == 2 and methods(env.server, "PUT") == []


def test_watchlist_removes_three_with_one_put(env):
    env.server.lists["wl"] = [{"id": f"r{t}", "tmdb_id": t, "media_type": "movie"} for t in (1, 2, 3, 4)]
    _watchlist.build_index(env.adapter)
    count, unresolved = _watchlist.remove(env.adapter, [movie(1), movie(2), movie(3)])
    assert (count, unresolved) == (3, [])
    assert methods(env.server, "PUT", "DELETE") == ["PUT"]
    assert [r["tmdb_id"] for r in env.server.lists["wl"]] == [4]


def test_put_is_skipped_when_a_current_row_cannot_be_kept(env):
    env.server.lists["wl"] = [{"id": "odd", "tmdb_id": 9, "media_type": "person"}]
    count, _ = _watchlist.add(env.adapter, [movie(2), movie(3), movie(5)])
    assert count == 3 and methods(env.server, "PUT") == [] and len(methods(env.server, "POST")) == 3


def test_playlist_add_uses_put_and_confirms_by_read_back(env, monkeypatch):
    monkeypatch.setattr(_playlists, "_writable", lambda adapter, lid: str(lid))
    out = _playlists.add(env.adapter, "pl", [movie(10), movie(11), movie(12)])
    assert out["count"] == 3 and out["unresolved"] == []
    assert methods(env.server, "PUT", "POST") == ["PUT"]


def test_progress_batches_resume_points_and_reports_item_errors(env):
    items = [movie(n, progress_percent=30, duration_ms=6_000_000) for n in (1, 2)]
    count, unresolved = _progress.add(env.adapter, items)
    assert count == 2 and unresolved == []
    assert [p for m, p, _ in env.server.calls if m == "POST"] == ["/api/external/resume/batch"]
    shadow = _progress._shadow_load()["items"]
    assert len(shadow) == 2


def test_progress_batch_error_rows_stay_unresolved(env, monkeypatch):
    payloads = [{"tmdb_id": 1, "media_type": "movie", "position_ms": 1, "runtime_ms": 10}, {"tmdb_id": 2, "media_type": "tv", "season": 1, "episode": 1, "position_ms": 1}]
    monkeypatch.setattr(_progress, "_payload_for_item", lambda item: (payloads[int(item["ids"]["tmdb"]) - 1], None))
    count, unresolved = _progress.add(env.adapter, [movie(1), movie(2)])
    assert count == 1 and unresolved[0]["hint"] == "batch_error:Missing required fields"


@pytest.mark.parametrize("status,single_posts", [(400, 2), (429, 2), (502, 0), (408, 0)])
def test_only_a_refused_resume_batch_is_sent_again_one_by_one(env, status, single_posts):
    env.server.batch_status = status
    items = [movie(n, progress_percent=30, duration_ms=6_000_000) for n in (1, 2)]

    count, unresolved = _progress.add(env.adapter, items)

    posts = [p for m, p, _ in env.server.calls if m == "POST" and p == "/api/external/resume"]
    assert len(posts) == single_posts
    if single_posts:
        assert count == 2 and unresolved == []
    else:
        assert count == 0 and [row["hint"] for row in unresolved] == [f"batch_uncertain:http:{status}"] * 2


def test_undated_plays_read_and_write_as_unknown_dates(env):
    env.server.watched = [{"id": "u1", "tmdb_id": 603, "media_type": "movie", "season": 0, "episode": 0, "watched_at": ""}]
    index = _history.build_index(env.adapter)
    row = next(iter(index.values()))
    assert row["_cw_watched_state"] is True and row["watched"] is True and "watched_at" not in row
    undated = movie(603, watched=True, _cw_watched_state=True)
    assert _history.add(env.adapter, [undated]) == (0, [])
    count, _ = _history.add(env.adapter, [movie(604, watched=True, _cw_watched_state=True)])
    assert count == 1
    sent = [body for m, p, body in env.server.calls if m == "POST" and p == "/api/external/watched"]
    assert sent == [{"tmdb_id": 604, "media_type": "movie", "watched_at": None}]
    assert mod.get_manifest()["capabilities"]["history"]["unknown_dates"]["write"] is True


def test_an_undated_play_with_a_source_history_id_is_sent_once(env):
    env.server.watched = [{"id": "u1", "tmdb_id": 603, "media_type": "movie", "season": 0, "episode": 0, "watched_at": ""}]
    _history.build_index(env.adapter)
    assert _history.add(env.adapter, [movie(603, watched=True, _cw_watched_state=True, history_id="555")]) == (0, [])
    fresh = movie(604, watched=True, _cw_watched_state=True, history_id="777")
    assert _history.add(env.adapter, [fresh])[0] == 1
    assert _history.add(env.adapter, [fresh]) == (0, [])
    sent = [body for m, p, body in env.server.calls if m == "POST" and p == "/api/external/watched"]
    assert sent == [{"tmdb_id": 604, "media_type": "movie", "watched_at": None}]


def test_same_watch_window_uses_stored_plays_without_new_reads(env):
    env.server.watched = [{"id": "p1", "tmdb_id": 9, "media_type": "movie", "season": 0, "episode": 0, "watched_at": "2026-12-01T20:00:00Z"},
                          {"id": "p2", "tmdb_id": 5, "media_type": "tv", "season": 1, "episode": 2, "watched_at": "2026-12-01T20:00:00Z"}]
    _history.build_index(env.adapter)
    calls = len(env.server.calls)
    near = movie(9, watched_at="2026-12-01T23:00:00Z")
    far = movie(9, watched_at="2026-12-03T20:00:00Z")
    far_twin = movie(9, watched_at="2026-12-03T21:00:00Z")
    episode = {"type": "episode", "show_ids": {"tmdb": "5"}, "season": 1, "episode": 2, "watched_at": "2026-12-01T10:00:00Z"}
    kept, merged = _history.same_watch_adds(env.adapter, [near, far, far_twin, episode], 12 * 3600)
    assert kept == [far] and merged == [near, far_twin, episode]
    assert len(env.server.calls) == calls


def test_module_exposes_the_same_watch_hook_for_history_only(monkeypatch):
    seen: list[int] = []
    monkeypatch.setattr(_history, "same_watch_adds", lambda adapter, items, window: (seen.append(window), (items, []))[1])
    monkeypatch.setattr(mod._PUBLICMETADBOPS, "_adapter", lambda self, cfg: SimpleNamespace())
    assert mod.OPS.same_watch_adds({}, [movie(1)], feature="watchlist") == ([movie(1)], [])
    mod.OPS.same_watch_adds({}, [movie(1)], feature="history")
    assert seen == [12 * 3600]


def test_put_warns_when_the_server_removed_rows_it_was_not_asked_to(monkeypatch):
    logged = []
    monkeypatch.setattr(_common, "cw_log", lambda provider, feature, level, event, **fields: logged.append((level, event, fields)))
    reply = SimpleNamespace(status_code=200, text="")
    client = SimpleNamespace(request=lambda *a, **kw: reply, safe_json=lambda r: {"success": True, "added": 3, "removed": 1})
    rows = [{"tmdb_id": 1, "media_type": "movie"}]
    data = _common.put_list(SimpleNamespace(client=client), "abc", rows, add=((2, "movie"), (3, "movie"), (4, "tv")))
    assert data is not None
    assert [(level, event) for level, event, _ in logged] == [("warn", "list_put_removed_unexpected")]
    assert logged[0][2]["expected_removed"] == 0
