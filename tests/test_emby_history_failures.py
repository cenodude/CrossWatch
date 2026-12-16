from types import SimpleNamespace

import pytest

from cw_platform.orchestrator import _snapshots
from providers.sync.emby import _history as history


@pytest.fixture
def history_adapter(monkeypatch):
    monkeypatch.setattr(history, "emby_read_parents", lambda adapter, selected: (sorted(selected) or [None], None))
    monkeypatch.setattr(history, "_shadow_load", lambda: {})
    monkeypatch.setattr(history, "_bb_load", lambda: {})
    monkeypatch.setattr(history, "_history_page_size", lambda *a: 2)
    for name in ("_dbg", "_info", "_warn"):
        monkeypatch.setattr(history, name, lambda *a, **k: None)
    ad = SimpleNamespace(cfg=SimpleNamespace(user_id="user"), client=None)
    return "emby", history, ad


def response(status, body):
    return SimpleNamespace(status_code=status, json=lambda: body)


def watched_rows():
    return [{"Id": str(n), "Type": "Movie", "Name": f"Movie {n}", "ProviderIds": {"Tmdb": str(n)},
             "UserData": {"Played": True, "LastPlayedDate": "2026-09-01T12:00:00Z"}} for n in (1, 2)]


@pytest.mark.parametrize("status", [401, 500])
@pytest.mark.parametrize("fail_start", [0, 2])
def test_http_failure_cannot_publish_empty_or_partial_history(history_adapter, status, fail_start):
    _, history, ad = history_adapter
    calls = []

    def get(path, *, params):
        start = params.get("StartIndex", 0)
        calls.append(start)
        return response(status, {"error": "failed"}) if start == fail_start else response(200, {"Items": watched_rows()})

    ad.client = SimpleNamespace(get=get)
    with pytest.raises(RuntimeError, match=f"history_http_{status}"):
        history.build_index(ad)
    assert calls == ([0] if fail_start == 0 else [0, 2])


@pytest.mark.parametrize("body", [{}, {"Items": None}, {"Items": [None]}, {"Items": [{"Name": "Missing ID"}]}])
@pytest.mark.parametrize("fail_start", [0, 2])
def test_malformed_history_is_not_an_empty_library(history_adapter, body, fail_start):
    _, history, ad = history_adapter
    ad.client = SimpleNamespace(get=lambda path, *, params: response(
        200, body if params.get("StartIndex", 0) == fail_start else {"Items": watched_rows()}))
    with pytest.raises(ValueError, match="history_invalid"):
        history.build_index(ad)


@pytest.mark.parametrize("fail_start", [0, 2])
def test_invalid_json_cannot_publish_empty_or_partial_history(history_adapter, fail_start):
    _, history, ad = history_adapter

    def invalid_json():
        raise ValueError("Invalid JSON")

    def get(path, *, params):
        if params.get("StartIndex", 0) == fail_start:
            return SimpleNamespace(status_code=200, json=invalid_json)
        return response(200, {"Items": watched_rows()})

    ad.client = SimpleNamespace(get=get)
    with pytest.raises(ValueError, match="history_invalid_response"):
        history.build_index(ad)


def test_repeated_history_page_is_a_failure(history_adapter):
    _, history, ad = history_adapter
    ad.client = SimpleNamespace(get=lambda *a, **k: response(200, {"Items": watched_rows()}))
    with pytest.raises(RuntimeError, match="history_repeated_page"):
        history.build_index(ad)


def test_valid_empty_history_remains_supported(history_adapter):
    _, history, ad = history_adapter
    ad.client = SimpleNamespace(get=lambda *a, **k: response(200, {"Items": []}))
    assert history.build_index(ad) == {}


def test_failed_history_does_not_reach_snapshot_callback_or_cache(history_adapter, monkeypatch):
    provider, history, ad = history_adapter
    ad.client = SimpleNamespace(get=lambda *a, **k: response(500, {"error": "failed"}))
    ops = SimpleNamespace(features=lambda: {"history": True}, build_index=lambda *a, **k: history.build_index(ad))
    monkeypatch.setattr(_snapshots, "provider_configured", lambda *a: True)
    monkeypatch.setattr(_snapshots, "allowed_providers_for_feature", lambda *a: set())
    callbacks, cache = [], {}
    with pytest.raises(RuntimeError, match="history_http_500"):
        _snapshots.build_snapshots_for_feature(feature="history", config={}, providers={provider.upper(): ops},
            snap_cache=cache, snap_ttl_sec=300, dbg=lambda *a, **k: None, emit_info=lambda *a: None,
            on_snapshot=lambda *args: callbacks.append(args))
    assert callbacks == []
    assert cache == {}


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("timed", [False, True])
def test_path_matching_retains_native_history_id_for_enrichment(history_adapter, monkeypatch, enabled, timed):
    from cw_platform.path_matching import PathIndex
    from providers.sync import _path_matching as paths

    _, history, ad = history_adapter
    ad.path_matching = enabled
    monkeypatch.setattr(history, "retaining", lambda: False)
    monkeypatch.setattr(history, "_played_ts_backfill", lambda *a: None)
    row = watched_rows()[0]
    if not timed:
        row["UserData"].pop("LastPlayedDate")
    ad.client = SimpleNamespace(get=lambda path, *, params: response(200, {"Items": [row] if params.get("IncludeItemTypes") == "Movie,Video" else []}))
    catalog = PathIndex([("1", {"type": "movie", "ids": {"tmdb": "1"}, "media_paths": ["/movies/Movie 1/Movie 1.mkv"]})])
    monkeypatch.setattr(paths, "_catalog", lambda *a: catalog)
    snapshot = paths.enrich_snapshot(ad, history.build_index(ad), "EMBY", "history")
    assert len(snapshot) == 1
    item = next(iter(snapshot.values()))
    assert bool(item.get("media_paths")) is enabled
    assert (item.get("emby_item_id") == "1") is enabled


@pytest.mark.parametrize("item_ids,requests", [(["1", "2"], 1), ([], 0), ([str(n) for n in range(150)], 2)])
def test_a_title_read_asks_only_for_its_items(history_adapter, item_ids, requests):
    _, history, ad = history_adapter
    sent = []

    def get(path, *, params):
        if "Filters" not in params:
            return response(200, {"Items": []})
        sent.append(params.get("Ids"))
        first = params.get("Ids") == "1,2" and not params.get("StartIndex")
        return response(200, {"Items": watched_rows() if first else []})

    ad.client = SimpleNamespace(get=get)
    rows = history.build_index(ad, item_ids=item_ids)
    assert len([ids for ids in sent if ids]) == len(sent) >= requests
    assert len({ids for ids in sent}) == requests
    assert len(rows) == (2 if item_ids == ["1", "2"] else 0)


def test_title_read_finds_every_copy_of_the_title(history_adapter, monkeypatch):
    _, history, ad = history_adapter
    asked = []

    def query(http, uid, pairs, kind, scope):
        asked.append((kind, tuple(pairs)))
        if kind == "Series":
            return [{"Id": "S1"}, {"Id": "S2"}]
        return [{"Id": "M1"}, {"Id": "M2"}]

    episodes = {"S1": [{"Id": "E1", "ParentIndexNumber": 2, "IndexNumber": 1}, {"Id": "E2", "ParentIndexNumber": 2, "IndexNumber": 2}],
                "S2": [{"Id": "E3", "ParentIndexNumber": 2, "IndexNumber": 1}]}
    monkeypatch.setattr(history, "_direct_query_by_pairs", query)
    monkeypatch.setattr(history, "get_series_episodes", lambda http, uid, sid, start=0, limit=500: {"Items": episodes[sid]})
    monkeypatch.setattr(history, "emby_library_scope", lambda *a: {})
    monkeypatch.setattr(history, "_merged_guid_priority", lambda *a: ["tmdb", "imdb", "tvdb"])
    episode = {"type": "episode", "show_ids": {"tmdb": "99"}, "season": 2, "episode": 1}
    assert history.title_item_ids(ad, [episode, {"type": "movie", "ids": {"tmdb": "550"}}]) == ["E1", "E3", "M1", "M2"]
    assert [kind for kind, _ in asked] == ["Series", "Movie,Video"]
    assert history.title_item_ids(ad, [{"type": "show", "ids": {"tmdb": "99"}}]) is None
    monkeypatch.setattr(history, "_direct_query_by_pairs", lambda *a: None)
    assert history.title_item_ids(ad, [episode]) is None
    assert history.title_item_ids(ad, [{"type": "movie", "ids": {"tmdb": "550"}}]) is None
