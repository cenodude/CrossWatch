from __future__ import annotations

from types import SimpleNamespace

import pytest

from cw_platform.log_context import log_run_id
from providers.sync.plex import _common as common, _history as history


@pytest.fixture
def isolated_state(monkeypatch, tmp_path):
    monkeypatch.setenv("CW_PAIR_KEY", "cw2_history_options")
    monkeypatch.setattr(common, "STATE_DIR", tmp_path)
    monkeypatch.setattr(common, "_FBGUID_MEMO", {})
    monkeypatch.setattr(common, "_FBGUID_MEMO_PATH", None)
    monkeypatch.setattr(common, "_FBGUID_MEMO_DIRTY", False)
    monkeypatch.setattr(common, "plex_context", lambda: {"baseurl": "http://plex", "token": "token", "account_token": "token"})
    monkeypatch.setattr(common, "hydrate_external_ids", lambda *args: {})
    monkeypatch.setattr(history, "_dbg", lambda *args, **kwargs: None)
    monkeypatch.setattr(history, "_info", lambda *args, **kwargs: None)
    monkeypatch.setattr(history, "_emit", lambda *args, **kwargs: None)
    history._clear_guid_index()
    token = log_run_id.set("options-run1")
    yield
    log_run_id.reset(token)
    history._clear_guid_index()


@pytest.mark.parametrize("legacy_key", ["fallback_GUID", "fallback_guid"])
def test_legacy_fallback_flag_is_ignored_but_saved_matches_remain(isolated_state, monkeypatch, legacy_key):
    raw = SimpleNamespace(type="movie", ratingKey="42", title="Old movie", year=1990, viewedAt=1787093918)
    server = SimpleNamespace(baseurl="http://plex", _token="token", machineIdentifier="server", history=lambda **kwargs: [raw])
    config = {"_cw_pair_scope": "cw2_history_options", "plex": {
        legacy_key: False, "history_workers": 1, "history": {"include_marked_watched": False},
    }}
    ad = SimpleNamespace(client=SimpleNamespace(server=server), config=config, libraries=lambda **kwargs: [])
    searches = []

    def discover(*args, **kwargs):
        searches.append(1)
        return {"type": "movie", "title": "Old movie", "year": 1990, "Guid": [{"id": "tmdb://123"}]}

    monkeypatch.setattr(common, "_discover_search_title", discover)
    assert history.build_index(ad) == {}
    assert not searches
    config["plex"][legacy_key] = True
    assert history.build_index(ad) == {}
    assert not searches
    common.minimal_from_history_row(raw, allow_discover=True)
    common._fb_cache_flush()
    recovered = history.build_index(ad)
    assert len(recovered) == 1
    assert next(iter(recovered.values()))["ids"]["tmdb"] == "123"
    assert next(iter(recovered.values()))["watched_at"] == history._iso(1787093918)
    assert searches == [1]
    assert common._fbguid_cache_path().exists()

    # Simulate another run/process, with recovery switched off. The persistent
    # fallback memo must survive retirement of the separate library GUID index.
    log_run_id.set("options-run2")
    config["plex"][legacy_key] = False
    common._FBGUID_MEMO.clear()
    monkeypatch.setattr(common, "_FBGUID_MEMO_PATH", None)
    history._clear_guid_index()
    assert history.build_index(ad) == recovered
    assert searches == [1]


@pytest.mark.parametrize("legacy_enabled", [False, True])
def test_ratings_reuse_saved_matches_without_discover_and_flush_memo(isolated_state, monkeypatch, legacy_enabled):
    from providers.sync.plex import _ratings as ratings
    raw = {"type":"movie", "ratingKey":"42", "title":"Old movie", "year":1990, "userRating":8}
    def get(url, *, params=None, **kwargs):
        rows = [raw] if (params or {}).get("type") == 1 else []
        return SimpleNamespace(ok=True, status_code=200, headers={"Content-Type":"application/json"},
                               json=lambda: {"MediaContainer":{"Metadata":rows,"totalSize":len(rows)}})
    server = SimpleNamespace(baseurl="http://plex", _token="token", _session=SimpleNamespace(headers={},get=get))
    adapter = SimpleNamespace(client=SimpleNamespace(server=server), libraries=lambda **kw: [],
                              config={"plex":{"fallback_GUID":legacy_enabled,"rating_workers":1}})
    monkeypatch.setattr(ratings,"home_scope_enter",lambda _: (False,False,None,None))
    monkeypatch.setattr(ratings,"home_scope_exit",lambda *a: None)
    monkeypatch.setattr(ratings,"normalize_discover_row",lambda *a,**kw: {"type":"movie","title":"Old movie","ids":{}})
    calls=[]; flushed=[]
    def cached(row, **kwargs):
        calls.append(kwargs["allow_discover"])
        return {"ids":{"tmdb":"123"}}
    monkeypatch.setattr(ratings,"minimal_from_history_row",cached)
    monkeypatch.setattr(ratings,"_fb_cache_flush",lambda:flushed.append(True))
    result=ratings.build_index(adapter)
    assert result["tmdb:123"]["rating"]==8
    assert calls==[False]
    assert flushed==[True]


def test_a_state_read_never_shares_its_adapter_with_a_normal_read():
    from providers.sync._mod_PLEX import _adapter_identity

    config = {"plex": {"server_url": "http://plex", "account_token": "a"}}
    assert _adapter_identity({**config, "_cw_history_state_only": True}) != _adapter_identity(config)
    assert _adapter_identity({**config, "_cw_history_state_only": False}) == _adapter_identity(config)
    other = {"plex": {**config["plex"], "username": "kids", "account_id": "7"}}
    assert _adapter_identity({**other, "_cw_history_state_only": True}) != _adapter_identity({**config, "_cw_history_state_only": True})


def test_a_state_read_skips_the_play_history_but_keeps_every_watched_title(isolated_state, tmp_path):
    row = {"type": "movie", "ratingKey": "42", "title": "Movie", "year": 1990, "Guid": [{"id": "tmdb://123"}],
           "viewCount": 1, "lastViewedAt": 1787093918}
    reads = []

    def get(url, *, params=None, **kwargs):
        return SimpleNamespace(ok=True, status_code=200, headers={"content-type": "application/json"},
                               json=lambda: {"MediaContainer": {"Metadata": [dict(row)], "totalSize": 1}})

    server = SimpleNamespace(baseurl="http://plex", _token="token", machineIdentifier="server",
                             history=lambda **kwargs: reads.append(1) or [], _session=SimpleNamespace(headers={}, get=get))
    config = {"_cw_pair_scope": "cw2_history_options", "plex": {"history": {"include_marked_watched": True}}}
    ad = SimpleNamespace(client=SimpleNamespace(server=server), config=config,
                         libraries=lambda **kwargs: [SimpleNamespace(key="1", type="movie", title="Movies")])
    config["_cw_history_state_only"] = True
    quick = history.build_index(ad)
    assert len(quick) == 1 and not reads
    assert not list(tmp_path.glob("plex_history.playback*"))
    config.pop("_cw_history_state_only")
    assert history.build_index(ad) == quick
    assert reads


@pytest.mark.parametrize("timestamp", [1787093918, None])
def test_manual_watched_changes_survive_cached_guid_index(isolated_state, timestamp):
    row = {"type": "movie", "ratingKey": "42", "title": "Manual movie", "year": 1990,
           "Guid": [{"id": "tmdb://123"}], "viewCount": 0}
    if timestamp is not None:
        row["lastViewedAt"] = timestamp
    index_reads = []

    def get(url, *, params=None, **kwargs):
        params = params or {}
        if params.get("X-Plex-Container-Size") == 1000:
            index_reads.append(1)
        rows = [] if "unwatched" in params and not row["viewCount"] else [dict(row)]
        return SimpleNamespace(ok=True, status_code=200, headers={"content-type": "application/json"},
                               json=lambda: {"MediaContainer": {"Metadata": rows, "totalSize": len(rows)}})

    server = SimpleNamespace(baseurl="http://plex", _token="token", machineIdentifier="server",
                             history=lambda **kwargs: [], _session=SimpleNamespace(headers={}, get=get))
    ad = SimpleNamespace(client=SimpleNamespace(server=server),
                         config={"_cw_pair_scope": "cw2_history_options", "plex": {"history": {"include_marked_watched": True}}},
                         libraries=lambda **kwargs: [SimpleNamespace(key="1", type="movie", title="Movies")])
    assert history.build_index(ad) == {}
    row["viewCount"] = 1
    watched = history.build_index(ad)
    assert len(watched) == 1
    item = next(iter(watched.values()))
    assert item["watched"] is True
    if timestamp is not None:
        assert item["watched_at"] == history._iso(timestamp)
    else:
        assert not item.get("watched_at")
    assert history.build_index(ad) == watched
    row["viewCount"] = 0
    assert history.build_index(ad) == {}
    assert len(index_reads) == 1


@pytest.mark.parametrize("catalog_kind", ["current", "missing", "id_only", "no_external_ids", "wrong_user_scope"])
@pytest.mark.parametrize("include_marked", [False, True])
def test_history_metadata_selection_preserves_fallback_and_watched_dates(
    isolated_state, monkeypatch, catalog_kind, include_marked,
):
    played_at = 1787093918
    live_at = played_at + 3600
    raw = SimpleNamespace(type="movie", ratingKey="42", title="Historical title", year=2020, viewedAt=played_at)
    server = SimpleNamespace(history=lambda **kwargs: [raw])
    adapter = SimpleNamespace(client=SimpleNamespace(server=server), config={"plex": {
        "history_workers": 1, "history": {"include_marked_watched": include_marked},
    }})
    catalog = history.HistoryCatalog()
    catalog.live_complete = True
    if catalog_kind != "missing":
        catalog.add({
            "rk": "42", "type": "movie", "title": None if catalog_kind == "id_only" else "Current title",
            "watched": True,
            "ids": {"plex": "42"} if catalog_kind == "no_external_ids" else {"plex": "42", "tmdb": "123"},
        })
    fallback_calls = []

    def fallback(*args, **kwargs):
        fallback_calls.append(1)
        return {"type": "movie", "title": "Historical title", "ids": {"plex": "42", "tmdb": "123"}}

    monkeypatch.setattr(history, "home_scope_enter", lambda _: (catalog_kind == "wrong_user_scope", False, None, None))
    monkeypatch.setattr(history, "home_scope_exit", lambda *_: None)
    monkeypatch.setattr(history, "plex_feature_library_ids", lambda *_: set())
    monkeypatch.setattr(history, "_history_force_full", lambda _: False)
    monkeypatch.setattr(history, "_build_history_catalog", lambda *a, **k: catalog)
    monkeypatch.setattr(history, "_store_history_catalog", lambda *_: None)
    monkeypatch.setattr(history, "_keep_in_snapshot", lambda *_: True)
    monkeypatch.setattr(history, "minimal_from_history_row", fallback)
    monkeypatch.setattr(history, "_pms_fetch_metadata_rows", lambda _, keys: {key: {"viewCount": 1, "lastViewedAt": live_at} for key in keys})
    monkeypatch.setattr(history, "_iter_marked_watched_from_library", lambda *a, **k: [])

    result = history.build_index(adapter)
    assert len(result) == 1
    item = next(iter(result.values()))
    assert item["watched_at"] == history._iso(played_at)
    assert item["title"] == ("Current title" if catalog_kind == "current" else "Historical title")
    assert len(fallback_calls) == (0 if catalog_kind == "current" else 1)


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_marked_watched_and_strict_ids_are_isolated_between_pairs(config_base, monkeypatch, mode):
    from copy import deepcopy

    from api import syncAPI as api
    from cw_platform.orchestrator import Orchestrator
    from test_orchestrator_dry_run_no_side_effects import FakeOps, _cfg, _install

    src, dst = FakeOps("PLEX", {}), FakeOps("JELLYFIN", {})
    _install(monkeypatch, src, dst, config_base / ".cw_state")
    monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {"PLEX": src, "JELLYFIN": dst})
    seen = []

    def snapshot(cfg, *, feature):
        seen.append(deepcopy(cfg["plex"]))
        return {}

    src.build_index = snapshot
    for ops in (src, dst):
        ops.features = lambda: {"history": True}
        ops.capabilities = lambda: {"features": {"history": True}, "index_semantics": "present"}
        ops.health = lambda *_a, **_kw: {"ok": True, "status": "ok", "features": {"history": True}}
    cfg = _cfg(False)
    cfg["plex"] = {"strict_id_matching": True, "history": {"include_marked_watched": True, "libraries": ["1"]}}
    original = deepcopy(cfg["plex"])
    cfg["pairs"] = []
    monkeypatch.setattr(api, "_env", lambda: (lambda: cfg, lambda value: None))
    for enabled in (False, True):
        result = api.api_pairs_add(api.PairIn(
            source="PLEX", target="JELLYFIN", mode=mode, enabled=True,
            features={"history": {"enable": True, "add": True, "remove": False}},
            providers={"plex": {"strict_id_matching": enabled, "history": {"include_marked_watched": enabled,
                                                                          "discover_fallback": enabled, "read_cloud_history": enabled}}},
        ))
        assert result["ok"]
    assert not Orchestrator(cfg).run()["errors"]
    assert [row["history"]["include_marked_watched"] for row in seen] == [False, True]
    assert [row["history"]["discover_fallback"] for row in seen] == [False, True]
    assert [row["history"]["read_cloud_history"] for row in seen] == [False, True]
    assert [row["strict_id_matching"] for row in seen] == [False, True]
    assert all(row["history"]["libraries"] == ["1"] for row in seen)
    assert cfg["plex"] == original


@pytest.mark.parametrize("strict", [False, True])
def test_history_add_prefers_ids_then_paths_over_matching_title(isolated_state, monkeypatch, strict):
    adapter = SimpleNamespace(path_matching=True, config={"plex": {"strict_id_matching": strict}},
                              cfg=SimpleNamespace(strict_id_matching=strict),
                              client=SimpleNamespace(server=SimpleNamespace()))
    catalog = history.HistoryCatalog()
    catalog.add({"rk": "title", "type": "movie", "title": "Alien", "year": 1979,
                 "ids": {"plex": "title"}, "watched": True})
    catalog.add({"rk": "path", "type": "movie", "title": "Different metadata", "year": 1979,
                 "ids": {"plex": "path", "tmdb": "999"}, "watched": True})
    calls = []
    monkeypatch.setattr(history, "home_scope_enter", lambda _: (False, False, None, None))
    monkeypatch.setattr(history, "home_scope_exit", lambda *_: None)
    monkeypatch.setattr(history, "plex_feature_library_ids", lambda *_: set())
    monkeypatch.setattr(history, "_history_force_full", lambda _: False)
    monkeypatch.setattr(history, "_get_history_catalog", lambda *a, **k: catalog)
    monkeypatch.setattr(history, "_shadow_add_batch", lambda *_: None)
    monkeypatch.setattr(history, "resolve_path", lambda *a: calls.append("path") or ("path", "path_match"))
    item = {"type": "movie", "title": "Alien", "year": 1979, "ids": {},
            "media_paths": ["/movies/Alien/Alien.mkv"], "watched_at": "2025-01-01T00:00:00Z"}
    assert history.add(adapter, [item]) == (1, [])
    assert calls == ["path"]
    calls.clear()
    assert history.add(adapter, [{**item, "ids": {"tmdb": "999"}}]) == (1, [])
    assert not calls


def test_cloud_history_merges_after_server_scan_without_polluting_catalog(isolated_state, monkeypatch):
    from providers.sync.plex import _cloud_history

    server = SimpleNamespace(baseurl="http://plex", _token="token", machineIdentifier="server", history=lambda **kwargs: [])
    adapter = SimpleNamespace(client=SimpleNamespace(server=server),
                              config={"plex":{"history_workers":1,"history":{"include_marked_watched":False,"read_cloud_history":True}}},
                              libraries=lambda **kwargs: [])
    cloud_row = dict(type="movie", title="Cloud only", ids={"tmdb":"123"}, watched_at="2020-01-01T00:00:00Z", _plex_cloud_history=True)
    calls = []
    monkeypatch.setattr(_cloud_history, "read", lambda adapter: (calls.append(1) or [cloud_row], 0))
    result = history.build_index(adapter)
    assert list(result.values()) == [cloud_row]
    assert not history._get_history_catalog(adapter, set()).presence()
    adapter.config["plex"]["history"]["read_cloud_history"] = False
    assert history.build_index(adapter) == {}
    assert calls == [1]
