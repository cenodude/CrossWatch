# tests/test_tmdb_lookup_destinations.py
# IMDb-only items reach TMDb-only destinations through a TMDb lookup on write
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from copy import deepcopy
from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform.id_map import canonical_key
from providers.sync import _tmdb_lookup
from providers.sync._tmdb_lookup import restore_imdb, tmdb_resolver

MOVIE = {"type": "movie", "title": "Practical Magic", "year": 1998, "ids": {"imdb": "tt0120791"}}
EPISODE = {"type": "episode", "season": 1, "episode": 3, "ids": {"imdb": "tt26737616"}, "show_ids": {"imdb": "tt26737616"},
           "watched_at": "2026-12-01T10:00:00Z"}
TABLE = {("tt0120791", "movie"): {"tmdb": "6435"}, ("tt26737616", "tv"): {"tmdb": "253905", "tvdb": "429310"}}


class FakeTmdb:
    def __init__(self, table: dict[tuple[str, str], dict[str, str]] | None = None, fail: bool = False) -> None:
        self.table = TABLE if table is None else table
        self.fail = fail
        self.calls: list[tuple[str, str]] = []

    def find_imdb(self, imdb: str, entity: str) -> dict[str, str]:
        self.calls.append((imdb, entity))
        if self.fail:
            raise RuntimeError("tmdb down")
        return dict(self.table.get((imdb, entity), {}))


class Resp:
    def __init__(self, status_code: int = 200, payload: Any = None) -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = json.dumps(payload) if payload is not None else ""
        self.headers: dict[str, str] = {}

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


@pytest.fixture(autouse=True)
def _isolated_links(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_tmdb_lookup, "_links_path", lambda: tmp_path / "tmdb_imdb_links.json")


def _with_tmdb(adapter: Any, tmdb: FakeTmdb) -> Any:
    setattr(adapter, "_cw_tmdb_lookup_provider", tmdb)
    return adapter


def test_resolver_fills_movie_ids_and_episode_show_ids() -> None:
    tmdb = FakeTmdb()
    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), tmdb))

    movie = resolve(MOVIE)
    episode = resolve(EPISODE)

    assert movie["ids"] == {"imdb": "tt0120791", "tmdb": "6435"}
    assert episode["show_ids"] == {"imdb": "tt26737616", "tmdb": "253905"}
    assert episode["ids"] == {"imdb": "tt26737616"}
    assert MOVIE["ids"] == {"imdb": "tt0120791"}
    assert tmdb.calls == [("tt0120791", "movie"), ("tt26737616", "tv")]


def test_resolver_leaves_items_with_tmdb_or_without_imdb_untouched() -> None:
    tmdb = FakeTmdb()
    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), tmdb))
    items = [
        {"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}},
        {"type": "episode", "season": 1, "episode": 1, "ids": {"imdb": "tt1"}, "show_ids": {"tmdb": "1396", "imdb": "tt0903747"}},
        {"type": "movie", "ids": {"tvdb": "123"}},
        {"type": "movie", "ids": {"imdb": "nm0000001"}},
    ]

    assert [resolve(item) is item for item in items] == [True, True, True, True]
    assert tmdb.calls == []


def test_resolver_asks_once_per_title_and_stops_after_a_failure() -> None:
    tmdb = FakeTmdb()
    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), tmdb))
    for episode in (3, 4, 5):
        assert resolve({**EPISODE, "episode": episode})["show_ids"]["tmdb"] == "253905"
    assert tmdb.calls == [("tt26737616", "tv")]

    down = FakeTmdb(fail=True)
    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), down))
    assert resolve(MOVIE) is MOVIE
    assert resolve(EPISODE) is EPISODE
    assert down.calls == [("tt0120791", "movie")]


def test_resolver_without_tmdb_key_changes_nothing() -> None:
    adapter = SimpleNamespace(config={"tmdb": {"api_key": ""}})
    resolve = tmdb_resolver(adapter)

    assert resolve(MOVIE) is MOVIE
    assert not hasattr(adapter, "_cw_tmdb_lookup_provider")


def test_resolver_reads_only_the_expected_type() -> None:
    tmdb = FakeTmdb({("tt0120791", "tv"): {"tmdb": "999"}})
    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), tmdb))

    assert resolve(MOVIE) is MOVIE
    assert tmdb.calls == [("tt0120791", "movie")]


def test_scrob_history_writes_imdb_only_movie_and_episode_under_the_source_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.scrob import _history

    sent: list[dict[str, Any]] = []
    monkeypatch.setattr(_history, "scrob_request", lambda _a, method, path, **kw: sent.append(kw.get("json") or {}) or Resp(201, {}))
    tmdb = FakeTmdb()
    adapter = _with_tmdb(SimpleNamespace(config={}, instance_id="default"), tmdb)

    res = _history.add(adapter, [{**MOVIE, "watched_at": "2026-12-01T09:00:00Z"}, EPISODE])

    assert sent[0]["media_type"] == "movie" and sent[0]["tmdb_id"] == 6435
    assert sent[1]["series_tmdb_id"] == 253905 and sent[1]["season_number"] == 1 and sent[1]["episode_number"] == 3
    assert "series_tvdb_id" not in sent[1]
    assert res["unresolved"] == []
    assert res["confirmed_keys"][0].startswith("imdb:tt0120791")
    assert res["confirmed_keys"][1].startswith("imdb:tt26737616#s01e03")


def test_scrob_history_with_tmdb_does_not_look_up(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.scrob import _history

    monkeypatch.setattr(_history, "scrob_request", lambda *_a, **_k: Resp(201, {}))
    tmdb = FakeTmdb()
    adapter = _with_tmdb(SimpleNamespace(config={}, instance_id="default"), tmdb)
    item = {"type": "episode", "season": 1, "episode": 1, "ids": {"tmdb": "62085"}, "show_ids": {"tmdb": "1396", "imdb": "tt0903747"},
            "watched_at": "2026-12-01T09:00:00Z"}

    assert _history.add(adapter, [item])["unresolved"] == []
    assert tmdb.calls == []


def test_publicmetadb_watchlist_writes_tmdb_and_keeps_the_source_item_when_unresolved(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    from providers.sync.publicmetadb import _watchlist

    monkeypatch.setattr(_watchlist, "state_file", lambda name: tmp_path / name)
    monkeypatch.setattr(_watchlist, "_ensure_watchlist", lambda _a: "list-1")
    posts: list[dict[str, Any]] = []
    client = SimpleNamespace(
        post=lambda path, json=None: posts.append({"path": path, "json": json}) or Resp(200, {"item": {"id": "row-1"}}),
        safe_json=lambda r: r.json(),
    )
    tmdb = FakeTmdb()
    adapter = _with_tmdb(SimpleNamespace(client=client, config={}, instance_id="default"), tmdb)
    unknown = {"type": "movie", "ids": {"imdb": "tt0000404"}}

    ok, unresolved = _watchlist.add(adapter, [MOVIE, unknown])

    assert ok == 1
    assert posts == [{"path": "/api/external/lists/list-1/items", "json": {"tmdb_id": 6435, "media_type": "movie"}}]
    assert unresolved == [{"item": {"type": "movie", "title": None, "year": None, "ids": {"imdb": "tt0000404"}}, "hint": "missing_tmdb_id"}]
    assert _watchlist._shadow_load()["items"] == {"tmdb:6435": "row-1"}


def test_publicmetadb_history_episode_uses_show_tmdb(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    from providers.sync.publicmetadb import _history

    monkeypatch.setattr(_history, "state_file", lambda name: tmp_path / name)
    posts: list[dict[str, Any]] = []
    client = SimpleNamespace(
        post=lambda path, json=None: posts.append(json) or Resp(200, {"item": {"id": "h-1"}}),
        safe_json=lambda r: r.json(),
    )
    adapter = _with_tmdb(SimpleNamespace(client=client, config={}, instance_id="default"), FakeTmdb())

    ok, unresolved = _history.add(adapter, [EPISODE])

    assert ok == 1 and unresolved == []
    assert posts == [{"tmdb_id": 253905, "media_type": "tv", "season": 1, "episode": 3, "watched_at": "2026-12-01T10:00:00Z"}]


def test_tofa_watchlist_looks_up_only_titles_it_cannot_place(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.tofa import _watchlist

    lib = SimpleNamespace(movies={"m-1": {"ids": {"tmdb": "100", "imdb": "tt0100"}}}, shows={})
    monkeypatch.setattr(_watchlist, "library", lambda _a: lib)
    monkeypatch.setattr(_watchlist, "resolve_item", lambda _lib, item: ("m-1" if (item.get("ids") or {}).get("imdb") == "tt0100" else None, "movie"))
    batches: list[list[dict[str, Any]]] = []
    monkeypatch.setattr(_watchlist, "tofa_request", lambda _a, method, path, json_body=None, **_k: batches.append(json_body["items"]) or Resp(204))
    tmdb = FakeTmdb()
    adapter = _with_tmdb(SimpleNamespace(config={}, instance_id="default"), tmdb)

    res = _watchlist.add(adapter, [{"type": "movie", "ids": {"imdb": "tt0100"}, "title": "Owned"}, MOVIE])

    assert [e["tmdb_id"] for e in batches[0]] == [100, 6435]
    assert tmdb.calls == [("tt0120791", "movie")]
    assert res["confirmed_keys"] == ["imdb:tt0100", "imdb:tt0120791"]


def test_punchplay_collection_sends_tmdb_source_id_under_the_source_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _collection, _common

    calls: list[dict[str, Any]] = []

    def request(_adapter: Any, method: str, url: str, **kw: Any) -> Resp:
        calls.append({"method": method, "url": url, **kw})
        return Resp(200, {"id": 7})

    monkeypatch.setattr(_common, "punchplay_request", request)
    monkeypatch.setattr(_collection, "punchplay_request", request)
    tmdb = FakeTmdb()
    adapter = _with_tmdb(SimpleNamespace(config={"punchplay": {"access_token": "at"}}, instance_id="default", session=None), tmdb)

    res = _collection.add(adapter, [MOVIE, {"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"}}])

    assert [c["json"]["sourceId"] for c in calls] == [6435, 550]
    assert res["confirmed_keys"] == ["imdb:tt0120791", "tmdb:550"]
    assert tmdb.calls == [("tt0120791", "movie")]


def test_lookups_are_remembered_and_restored_on_read_without_changing_keys() -> None:
    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), FakeTmdb()))
    resolve(MOVIE)
    resolve(EPISODE)
    read = {
        "tmdb:6435": {"type": "movie", "ids": {"tmdb": "6435"}},
        "tmdb:253905#s01e03": {"type": "episode", "season": 1, "episode": 3, "ids": {}, "show_ids": {"tmdb": "253905"}},
        "tmdb:550": {"type": "movie", "ids": {"tmdb": "550"}},
    }

    out = restore_imdb(read)

    assert list(out) == list(read)
    assert out["tmdb:6435"]["ids"] == {"tmdb": "6435", "imdb": "tt0120791"}
    assert out["tmdb:253905#s01e03"]["show_ids"] == {"tmdb": "253905", "imdb": "tt26737616"}
    assert out["tmdb:253905#s01e03"]["ids"] == {}
    assert out["tmdb:550"] is read["tmdb:550"]
    assert [canonical_key(v) for v in out.values()] == [canonical_key(v) for v in read.values()]


def test_restore_reads_the_movie_and_show_links_apart() -> None:
    tmdb = FakeTmdb({("tt0120791", "movie"): {"tmdb": "6435"}})
    tmdb_resolver(_with_tmdb(SimpleNamespace(), tmdb))(MOVIE)

    out = restore_imdb({"tmdb:6435#show": {"type": "show", "ids": {"tmdb": "6435"}}})

    assert out["tmdb:6435#show"]["ids"] == {"tmdb": "6435"}


class _Planned(BaseException):
    pass


class _Store:
    def __init__(self, state: dict[str, Any]) -> None:
        self.state, self.tomb = state, {}

    def load_state(self) -> dict[str, Any]:
        return self.state

    def load_tomb(self) -> dict[str, Any]:
        return self.tomb

    def save_tomb(self, data: dict[str, Any]) -> None:
        self.tomb = data


class _Ops:
    def capabilities(self) -> dict[str, Any]:
        return {"index_semantics": "present", "observed_deletes": True, "features": {"watchlist": True}}

    def activities(self, config: Any) -> dict[str, Any]:
        return {"updated_at": "2026-01-01T00:00:00Z"}


def _plan(monkeypatch: pytest.MonkeyPatch, two_way: bool, previous: dict[str, Any], snapshots: dict[str, Any]) -> dict[str, Any]:
    from cw_platform.orchestrator import _pairs_oneway, _pairs_twoway

    module = _pairs_twoway if two_way else _pairs_oneway
    event = "two:plan" if two_way else "one:plan"
    state = {"providers": {n: {"watchlist": {"baseline": {"items": i}, "checkpoint": "2026-01-01T00:00:00Z"}} for n, i in previous.items()}}
    out: dict[str, Any] = {}

    def emit(name: str, **data: Any) -> None:
        if name == event:
            out.update(data)
            raise _Planned()

    ctx = SimpleNamespace(
        config={"sync": {"enable_add": True, "enable_remove": True, "include_observed_deletes": True, "allow_mass_delete": True},
                "runtime": {"suspect_min_prev": 1, "suspect_shrink_ratio": 0.1}},
        providers={"PLEX": _Ops(), "PUBLICMETADB": _Ops()}, emit=emit, emit_info=lambda *_: None, dbg=lambda *a, **k: None,
        dry_run=True, snap_cache={}, snap_ttl_sec=0, state_store=_Store(state), stats_manual_blocked=0, apply_chunk_pause_ms=0,
    )
    monkeypatch.setattr(module, "build_snapshots_for_feature", lambda **k: deepcopy(snapshots))
    fcfg = {"enable": True, "add": True, "remove": True}
    with pytest.raises(_Planned):
        if two_way:
            _pairs_twoway._two_way_sync(ctx, "PLEX", "PUBLICMETADB", feature="watchlist", fcfg=fcfg, health_map={})
        else:
            _pairs_oneway.run_one_way_feature(ctx, "PLEX", "PUBLICMETADB", feature="watchlist", fcfg=fcfg, health_map={})
    return out


@pytest.mark.parametrize("two_way", [False, True])
def test_next_run_after_a_lookup_write_plans_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, two_way: bool) -> None:
    tmdb_resolver(_with_tmdb(SimpleNamespace(), FakeTmdb()))(MOVIE)
    src = {canonical_key(MOVIE): dict(MOVIE)}
    read_back = restore_imdb({"tmdb:6435": {"type": "movie", "title": "Practical Magic", "year": 1998, "ids": {"tmdb": "6435"}}})

    data = _plan(monkeypatch, two_way, {"PLEX": src, "PUBLICMETADB": src}, {"PLEX": src, "PUBLICMETADB": read_back})

    planned = {k: v for k, v in data.items() if k.startswith(("add", "rem", "upd")) and isinstance(v, int)}
    assert planned and not any(planned.values())


def test_removal_at_the_source_still_reaches_the_lookup_destination(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    tmdb_resolver(_with_tmdb(SimpleNamespace(), FakeTmdb()))(MOVIE)
    read_back = restore_imdb({"tmdb:6435": {"type": "movie", "title": "Practical Magic", "year": 1998, "ids": {"tmdb": "6435"}}})

    data = _plan(monkeypatch, False, {"PLEX": {canonical_key(MOVIE): dict(MOVIE)}, "PUBLICMETADB": read_back}, {"PLEX": {}, "PUBLICMETADB": read_back})

    assert data["removes"] == 1 and data["adds"] == 0


def test_lookup_is_not_used_when_its_link_cannot_be_saved(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_tmdb_lookup, "_links_path", lambda: tmp_path / "missing" / "tmdb_imdb_links.json")
    tmdb = FakeTmdb()
    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), tmdb))

    assert resolve(MOVIE) is MOVIE
    assert resolve(MOVIE) is MOVIE
    assert tmdb.calls == [("tt0120791", "movie")]


def test_lookup_that_conflicts_with_a_saved_link_is_not_used() -> None:
    first = tmdb_resolver(_with_tmdb(SimpleNamespace(), FakeTmdb({("tt9000001", "movie"): {"tmdb": "6435"}})))
    assert first({"type": "movie", "ids": {"imdb": "tt9000001"}})["ids"]["tmdb"] == "6435"

    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), FakeTmdb()))

    assert resolve(MOVIE) is MOVIE
    assert restore_imdb({"tmdb:6435": {"type": "movie", "ids": {"tmdb": "6435"}}})["tmdb:6435"]["ids"]["imdb"] == "tt9000001"


def test_unreadable_link_file_is_never_replaced(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "tmdb_imdb_links.json"
    path.write_text(json.dumps({"tv:253905": "tt26737616"}), "utf-8")
    monkeypatch.setattr(_tmdb_lookup, "_links_path", lambda: path)
    real_read = type(path).read_text

    def flaky_read(self: Any, *args: Any, **kwargs: Any) -> str:
        if self == path:
            raise PermissionError("locked")
        return real_read(self, *args, **kwargs)

    monkeypatch.setattr(type(path), "read_text", flaky_read)
    resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), FakeTmdb()))

    assert resolve(MOVIE) is MOVIE
    monkeypatch.setattr(type(path), "read_text", real_read)
    assert json.loads(path.read_text("utf-8")) == {"tv:253905": "tt26737616"}


class _ListOps:
    def __init__(self, name: str, items: list[dict[str, Any]], *, tmdb_only: bool = False) -> None:
        self.name, self.items, self.tmdb_only = name, items, tmdb_only

    def _resource(self, pid: str) -> Any:
        from cw_platform.playlists import PlaylistResource

        return PlaylistResource(provider=self.name, id=pid, name=pid, can_add=True, can_remove=True, can_reorder=False)

    def list_playlist_resources(self, cfg: Any, *, instance: Any = None) -> list[Any]:
        return [self._resource("L")]

    def get_playlist_snapshot(self, cfg: Any, playlist_id: Any, *, instance: Any = None) -> Any:
        from cw_platform.playlists import PlaylistItem, PlaylistSnapshot

        rows = restore_imdb({str(i): m for i, m in enumerate(self.items)}).values() if self.tmdb_only else self.items
        return PlaylistSnapshot(resource=self._resource(playlist_id), items=[PlaylistItem.from_media(m, position=i) for i, m in enumerate(rows)])

    def add_playlist_items(self, cfg: Any, playlist_id: Any, items: Any, *, instance: Any = None, dry_run: bool = False) -> dict[str, Any]:
        resolve = tmdb_resolver(_with_tmdb(SimpleNamespace(), FakeTmdb()))
        for it in items:
            stored = resolve(it)
            self.items.append({"type": "movie", "title": it.get("title"), "ids": {"tmdb": stored["ids"]["tmdb"]}})
        return {"ok": True, "count": len(items), "unresolved": [], "confirmed_keys": [canonical_key(it) for it in items]}

    def create_playlist(self, *_args: Any, **_kwargs: Any) -> Any:
        return self._resource("L")

    def reorder_playlist_items(self, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {"ok": True, "reordered": 0}

    def remove_playlist_items(self, cfg: Any, playlist_id: Any, items: Any, *, instance: Any = None, dry_run: bool = False) -> dict[str, Any]:
        gone = {canonical_key(it) for it in items}
        self.items[:] = [m for m in self.items if canonical_key(m) not in gone]
        return {"ok": True, "count": len(gone), "unresolved": [], "confirmed_keys": sorted(gone)}


def test_managed_playlist_removal_reaches_a_title_written_through_the_lookup(config_base: Any) -> None:
    from cw_platform import playlists_runner

    manual = {"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"}}
    source = _ListOps("TRAKT", [dict(MOVIE)])
    target = _ListOps("PLEX", [manual], tmdb_only=True)
    mapping = {"id": "MAP-LOOKUP", "membership": "managed_only", "order": "ignore", "enabled": True,
               "source": {"provider": "TRAKT", "instance": "default", "playlist_id": "L"},
               "target": {"provider": "PLEX", "instance": "default", "playlist_id": "L"},
               "targets": [{"provider": "PLEX", "instance": "default", "playlist_id": "L"}]}
    providers = {"TRAKT": source, "PLEX": target}

    first = playlists_runner.run_mapping({"runtime": {}}, mapping, providers=providers)
    second = playlists_runner.run_mapping({"runtime": {}}, mapping, providers=providers)
    source.items.clear()
    third = playlists_runner.run_mapping({"runtime": {}}, mapping, providers=providers)

    assert (first["added"], second["added"], second["removed"]) == (1, 0, 0)
    assert third["removed"] == 1
    assert target.items == [manual]


def test_scrob_collection_counts_looked_up_episodes_before_collecting_whole_shows(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.scrob import _collection

    posts: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(_collection, "scrob_request", lambda _a, method, path, **kw: posts.append((path, kw.get("json") or {})) or Resp(201, {}))
    monkeypatch.setattr(_collection, "_live_coverage", lambda _a: {})
    adapter = _with_tmdb(SimpleNamespace(config={}, instance_id="default"), FakeTmdb())
    show_ids = {"imdb": "tt26737616"}
    episode = {"type": "episode", "season": 1, "episode": 3, "ids": {"tmdb": "4242"}, "show_ids": show_ids}
    show = {"type": "show", "title": "PLUTO", "ids": show_ids}
    season = {"type": "season", "season": 1, "ids": {}, "show_ids": show_ids}

    res = _collection.add(adapter, [show, season, episode])

    assert [body for _path, body in posts] == [{"tmdb_id": 4242, "media_type": "episode", "series_tmdb_id": 253905, "season_number": 1, "episode_number": 3}]
    assert len(res["skipped_keys"]) == 2 and res["unresolved"] == []
