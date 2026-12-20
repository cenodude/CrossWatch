# tests/test_analyzer_memory.py
# CrossWatch - Analyzer keeps small results in RAM and the item list in a cache file
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sqlite3

import pytest

import services.analyzer as A
from cw_platform.local_db import statistics as sqlite_statistics
from cw_platform.orchestrator._state_store import StateStore
from cw_platform.pair_scope import pair_feature_scope
from services import analyzer_rows_store as rows_store


@pytest.fixture
def setup(config_base, monkeypatch):
    monkeypatch.setattr(A, "CONFIG_DIR", config_base)
    monkeypatch.setattr(A, "CWS_DIR", config_base / ".cw_state")
    for cache in ("_STATE_CACHE", "_STATE_USERS", "_ANALYSIS_CACHE"):
        monkeypatch.setattr(A, cache, {})
    cfg = {"pairs": [dict(id=pid, source="PLEX", target=target, enabled=True, mode="one-way",
                          features={"watchlist": True})
                     for pid, target in (("plex-simkl", "SIMKL"), ("plex-mdblist", "MDBLIST"))]}
    monkeypatch.setattr(A, "_cfg", lambda: cfg)
    store = StateStore(config_base)

    def save(pid, provider, items):
        pair = next(pair for pair in cfg["pairs"] if pair["id"] == pid)
        scope = pair_feature_scope(cfg, pair, "watchlist")
        store.for_pair(scope).save_feature_blocks({(provider, "default", "watchlist"): {"baseline": {"items": items}}})

    movies = {f"tmdb:{n}": {"type": "movie", "title": f"Movie {n:03d}", "ids": {"tmdb": str(n)}} for n in range(30)}
    for pid in ("plex-simkl", "plex-mdblist"):
        save(pid, "PLEX", movies)
        save(pid, pid.split("-")[1].upper(), dict(list(movies.items())[:20]))
    return save, config_base


def _count_loads(monkeypatch) -> list[str]:
    calls: list[str] = []
    real = A._load_state_handles

    def spy(pairs_raw, features=None):
        calls.append(str(pairs_raw))
        return real(pairs_raw, features)

    monkeypatch.setattr(A, "_load_state_handles", spy)
    return calls


def test_no_state_stays_in_ram_after_an_analysis(setup) -> None:
    A._cached_analysis(None, include_hints=True)
    assert A._STATE_CACHE == {}
    assert A._STATE_USERS == {}


def test_unrelated_database_writes_keep_the_cached_analysis(setup) -> None:
    _, base = setup
    first = A._cached_analysis("plex-simkl")
    sqlite_statistics.record(base, events=[{"ts": 1, "action": "add", "feature": "history", "key": "x"}])
    second = A._cached_analysis("plex-simkl")
    assert first["timings_ms"]["cache_hit"] is False
    assert second["timings_ms"]["cache_hit"] is True


def test_a_pair_state_change_runs_a_new_analysis(setup) -> None:
    save, _ = setup
    A._cached_analysis("plex-simkl")
    save("plex-simkl", "SIMKL", {})
    assert A._cached_analysis("plex-simkl")["timings_ms"]["cache_hit"] is False


def test_a_detail_click_after_the_analysis_loads_no_state(setup, monkeypatch) -> None:
    result = A._cached_analysis("plex-simkl", include_hints=True)
    row = next(row for row in result["problems"] if row["type"] == "missing_peer")
    calls = _count_loads(monkeypatch)
    detail = A._detail_for_item("plex-simkl", row["provider"], row["feature"], row["key"])
    assert calls == []
    rows_store._drop(rows_store.store_path())
    assert A._detail_for_item("plex-simkl", row["provider"], row["feature"], row["key"]) == detail
    assert calls == ["plex-simkl"]
    assert detail["targets"] == ["SIMKL"]


def test_item_list_pages_come_from_the_cache_file(setup, monkeypatch) -> None:
    _, base = setup
    first = A._build_state_page(None, offset=0, limit=500, q="", feature="", sort="", direction="asc")
    assert (base / "cache" / "analyzer" / "rows.sqlite3").exists()
    assert first["items"] == A._scoped_rows(None)
    assert first["total"] == 100
    calls = _count_loads(monkeypatch)
    page = A._build_state_page(None, offset=5, limit=10, q="movie 02", feature="watchlist", sort="title", direction="desc")
    assert calls == []
    expected = A._page_from_rows(A._scoped_rows(None), {}, None, start=5, page_size=10, terms=["movie", "02"],
                                 feature="watchlist", sort="title", direction="desc")
    assert page["items"] == expected["items"]
    assert page["total"] == expected["total"]
    assert page["counts"] == A._counts_from_rows(A._scoped_rows(None))


def test_a_state_change_rebuilds_the_item_list(setup) -> None:
    save, _ = setup
    assert A._build_state_page("plex-simkl", offset=0, limit=0, q="", feature="", sort="", direction="asc")["total"] == 50
    save("plex-simkl", "SIMKL", {})
    assert A._build_state_page("plex-simkl", offset=0, limit=0, q="", feature="", sort="", direction="asc")["total"] == 30


def test_a_broken_cache_file_still_serves_the_page(setup) -> None:
    path = rows_store.store_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"not a database" * 100)
    page = A._build_state_page("plex-simkl", offset=0, limit=500, q="", feature="", sort="", direction="asc")
    assert page["total"] == 50
    assert A._build_state_page("plex-simkl", offset=0, limit=0, q="", feature="", sort="", direction="asc")["total"] == 50


def test_details_from_before_a_state_change_are_not_kept_as_current(setup, monkeypatch) -> None:
    save, _ = setup
    real = A._problem_details

    def write_during_analysis(*args, **kwargs):
        out = real(*args, **kwargs)
        save("plex-simkl", "SIMKL", {})
        return out

    monkeypatch.setattr(A, "_problem_details", write_during_analysis)
    result = A._cached_analysis("plex-simkl", include_hints=True)
    row = next(row for row in result["problems"] if row["type"] == "missing_peer")
    ref = A._detail_ref(row["provider"], row["feature"], row["key"])
    assert rows_store.detail(*A._details_target(A._details_key("plex-simkl")), ref) is None


def test_an_episode_group_change_of_the_same_size_is_seen(setup) -> None:
    from cw_platform.local_db import episode_groups

    _, base = setup
    episode_groups.save(base, "scope", {"g1": {"held": True, "n": 1}})
    before = A._state_signature("plex-simkl")
    episode_groups.save(base, "scope", {"g1": {"held": True, "n": 2}})
    assert A._state_signature("plex-simkl") != before


def test_admin_and_user_views_of_one_pair_share_the_item_list(setup, monkeypatch) -> None:
    A._build_state_page("plex-simkl", offset=0, limit=0, q="", feature="", sort="", direction="asc")
    calls = _count_loads(monkeypatch)
    page = A._build_state_page(A._STRICT_PAIRS_PREFIX + "plex-simkl", offset=0, limit=0, q="", feature="", sort="",
                               direction="asc")
    assert page["total"] == 50
    assert calls == []


def test_an_analysis_without_missing_titles_reads_no_hint_files(setup, monkeypatch) -> None:
    save, _ = setup
    movies = {f"tmdb:{n}": {"type": "movie", "title": f"Movie {n:03d}", "ids": {"tmdb": str(n)}} for n in range(30)}
    save("plex-simkl", "SIMKL", movies)
    reads: list[object] = []
    monkeypatch.setattr(A, "_unresolved_index", lambda allowed: reads.append(allowed) or {})
    result = A._cached_analysis("plex-simkl")
    assert not [row for row in result["problems"] if row["type"] == "missing_peer"]
    assert reads == []


def test_one_request_reads_the_change_stamps_once(setup, monkeypatch) -> None:
    calls: list[int] = []
    real = A._db_signature
    monkeypatch.setattr(A, "_db_signature", lambda: calls.append(1) or real())
    A._cached_analysis(None, include_hints=True)
    assert len(calls) == 1
    calls.clear()
    A._build_state_page(None, offset=0, limit=10, q="", feature="", sort="", direction="asc")
    assert len(calls) == 1


def test_a_page_open_loads_each_pair_once(setup, monkeypatch) -> None:
    from concurrent.futures import ThreadPoolExecutor

    calls = _count_loads(monkeypatch)
    with ThreadPoolExecutor(2) as pool:
        analysis = pool.submit(A._cached_analysis, None, include_hints=True)
        counts = pool.submit(A._build_state_page, None, offset=0, limit=0, q="", feature="", sort="", direction="asc")
        assert counts.result()["total"] == 100
        assert len(analysis.result()["problems"]) == 20
    assert sorted(calls) == ["plex-mdblist", "plex-simkl"]
    assert A._STATE_CACHE == {}


def test_details_are_kept_in_the_cache_file_not_in_ram(setup) -> None:
    result = A._cached_analysis("plex-simkl", include_hints=True)
    rows = [row for row in result["problems"] if row["type"] == "missing_peer"]
    scope, sig = A._details_target(A._details_key("plex-simkl"))
    assert all(rows_store.detail(scope, sig, A._detail_ref(r["provider"], r["feature"], r["key"])) for r in rows)
    assert not hasattr(A, "_DETAILS")


def test_one_broken_detail_does_not_fail_the_analysis(setup, monkeypatch) -> None:
    real = A._item_detail

    def flaky(state, context, allowed, provider, feature, key, **kw):
        if key == "tmdb:25":
            raise ValueError("bad item")
        return real(state, context, allowed, provider, feature, key, **kw)

    monkeypatch.setattr(A, "_item_detail", flaky)
    result = A._cached_analysis("plex-simkl", include_hints=True)
    assert len([row for row in result["problems"] if row["type"] == "missing_peer"]) == 10
    scope, sig = A._details_target(A._details_key("plex-simkl"))
    assert rows_store.detail(scope, sig, A._detail_ref("PLEX", "watchlist", "tmdb:25")) is None
    assert rows_store.detail(scope, sig, A._detail_ref("PLEX", "watchlist", "tmdb:26")) is not None


def test_the_item_list_opens_when_the_analysis_fails(setup, monkeypatch) -> None:
    def broken(*args, **kwargs):
        raise ValueError("bad item")

    monkeypatch.setattr(A, "_problems", broken)
    page = A._build_state_page("plex-simkl", offset=0, limit=0, q="", feature="", sort="", direction="asc")
    assert page["total"] == 50


def test_an_unwritable_cache_folder_keeps_the_analyzer_working(setup, monkeypatch) -> None:
    _, base = setup
    blocker = base / "blocked"
    blocker.write_text("x")
    monkeypatch.setattr(rows_store, "store_path", lambda: blocker / "analyzer" / "rows.sqlite3")
    result = A._cached_analysis("plex-simkl", include_hints=True)
    row = next(row for row in result["problems"] if row["type"] == "missing_peer")
    assert A._detail_for_item("plex-simkl", row["provider"], row["feature"], row["key"])["targets"] == ["SIMKL"]
    page = A._build_state_page("plex-simkl", offset=0, limit=0, q="", feature="", sort="", direction="asc")
    assert page["total"] == 50


def test_only_the_page_analysis_writes_details(setup, monkeypatch) -> None:
    writes: list[str] = []
    monkeypatch.setattr(rows_store, "save_details", lambda scope, *a, **k: writes.append(scope))
    A._cached_analysis("plex-simkl")
    assert writes == []
    A._cached_analysis("plex-simkl", include_hints=True)
    assert writes == [repr(("plex-simkl",))]


def test_a_broken_item_list_row_does_not_fail_the_analysis(setup, monkeypatch) -> None:
    def broken(*args, **kwargs):
        raise TypeError("odd row")

    monkeypatch.setattr(A, "_row_sort_values", broken)
    monkeypatch.setattr(A, "_problem_details", broken)
    result = A._cached_analysis("plex-simkl", include_hints=True)
    assert len([row for row in result["problems"] if row["type"] == "missing_peer"]) == 10


def test_a_new_app_version_or_mapping_file_rebuilds_the_cached_lists(setup, monkeypatch) -> None:
    from cw_platform import app_version
    from cw_platform.anime_mapping import history_coords

    A._build_state_page("plex-simkl", offset=0, limit=0, q="", feature="", sort="", direction="asc")
    before_rows = A._rows_target("plex-simkl")[2]
    before_details = A._details_target(A._details_key("plex-simkl"))[1]
    monkeypatch.setattr(app_version, "app_version", lambda *a, **k: "v99.0.0")
    assert A._rows_target("plex-simkl")[2] != before_rows
    assert A._details_target(A._details_key("plex-simkl"))[1] != before_details
    monkeypatch.undo()
    monkeypatch.setattr(history_coords, "alias_stamp", lambda cfg: ("v3", ("mapping.db", 2, 2)))
    assert A._rows_target("plex-simkl")[2] != before_rows


def test_an_unreadable_database_never_reuses_a_cached_analysis(setup, monkeypatch) -> None:
    def unavailable():
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(A, "_db_signature", unavailable)
    A._cached_analysis("plex-simkl")
    assert A._cached_analysis("plex-simkl")["timings_ms"]["cache_hit"] is False


def test_only_the_first_details_are_built_ahead(setup, monkeypatch) -> None:
    monkeypatch.setattr(A, "_DETAIL_PRECOMPUTE_LIMIT", 3)
    result = A._cached_analysis("plex-simkl", include_hints=True)
    rows = sorted((row for row in result["problems"] if row["type"] == "missing_peer"), key=A._page_title)
    scope, sig = A._details_target(A._details_key("plex-simkl"))
    stored = [rows_store.detail(scope, sig, A._detail_ref(r["provider"], r["feature"], r["key"])) for r in rows]
    assert [bool(detail) for detail in stored] == [True] * 3 + [False] * (len(rows) - 3)
    calls = _count_loads(monkeypatch)
    late = rows[-1]
    assert A._detail_for_item("plex-simkl", late["provider"], late["feature"], late["key"])["targets"] == ["SIMKL"]
    assert calls == ["plex-simkl"]


def test_an_anime_mapping_update_runs_a_new_analysis(setup, monkeypatch) -> None:
    from cw_platform.anime_mapping import history_coords

    A._cached_analysis("plex-simkl")
    monkeypatch.setattr(history_coords, "alias_stamp", lambda cfg: ("v3", ("mapping.db", 9, 9)))
    assert A._cached_analysis("plex-simkl")["timings_ms"]["cache_hit"] is False


def test_details_are_built_ahead_in_the_page_title_order(setup, monkeypatch) -> None:
    save, _ = setup
    titles = ["Zulu", "Alpha", "Mike", "Bravo", "Yankee"]
    movies = {f"tmdb:{n}": {"type": "movie", "title": title, "ids": {"tmdb": str(n)}} for n, title in enumerate(titles)}
    save("plex-simkl", "PLEX", movies)
    save("plex-simkl", "SIMKL", {})
    monkeypatch.setattr(A, "_DETAIL_PRECOMPUTE_LIMIT", 2)
    result = A._cached_analysis("plex-simkl", include_hints=True)
    scope, sig = A._details_target(A._details_key("plex-simkl"))
    built = {row["title"] for row in result["problems"] if row["type"] == "missing_peer"
             and rows_store.detail(scope, sig, A._detail_ref(row["provider"], row["feature"], row["key"]))}
    assert built == {"Alpha", "Bravo"}


def test_the_page_title_matches_the_analyzer_page_label() -> None:
    assert A._page_title({"title": "Movie"}) == "movie"
    assert A._page_title({"item": {"type": "episode", "series_title": "Show", "season": 1, "episode": 2}, "key": "k"}) == "show \u00b7 s01e02"
    assert A._page_title({"key": "tmdb:9"}) == "tmdb:9"
