# tests/test_local_db_state_reads.py
# CrossWatch - State reads run beside state writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading

from cw_platform.local_db import get_conn
from cw_platform.local_db import state as sqlite_state

ITEM = {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}
KEY = ("PLEX", "default", "watchlist")


def _seed(base) -> None:
    sqlite_state.save_feature_baseline(base, provider="PLEX", feature="watchlist", items={"tmdb:1": ITEM}, last_sync_epoch=100)
    sqlite_state.save_pair_blocks(base, "pair_a", {KEY: {"baseline": {"items": {"tmdb:1": ITEM}}}})


def _titles(state) -> list[str]:
    items = state["providers"]["PLEX"]["watchlist"]["baseline"]["items"]
    return sorted(item["title"] for item in items.values())


def test_state_reads_do_not_wait_for_a_save_in_progress(tmp_path) -> None:
    _seed(tmp_path)
    started = threading.Event()
    release = threading.Event()

    def writer() -> None:
        with sqlite_state._LOCK:
            conn = get_conn(tmp_path)
            assert conn is not None
            with conn:
                conn.execute("UPDATE baseline_items SET title='Uncommitted'")
                started.set()
                assert release.wait(10)
                raise RuntimeError("roll back")

    results: dict[str, object] = {}

    def reader() -> None:
        results["features"] = _titles(sqlite_state.load_state_features(tmp_path, {"watchlist"}))
        results["state"] = _titles(sqlite_state.load_state(tmp_path))
        results["pair"] = _titles(sqlite_state.load_pair_state(tmp_path, "pair_a"))
        results["fingerprint"] = sqlite_state.fingerprint(tmp_path) is not None
        results["counts"] = sqlite_state.pair_state_counts(tmp_path, "pair_a")
        results["matching"] = [key for key, _ in sqlite_state.baseline_rows_matching(tmp_path, ["watchlist"], ["tmdb:1"], {}, None)]
        results["epoch"] = sqlite_state.last_sync_epoch(tmp_path)
        results["updated"] = sqlite_state.pair_state_updated_at(tmp_path, "pair_a", ["watchlist"]) > 0
        results["moves"] = sqlite_state.pending_scope_moves(tmp_path)

    write = threading.Thread(target=lambda: _swallow(writer), daemon=True)
    write.start()
    try:
        assert started.wait(10)
        read = threading.Thread(target=reader, daemon=True)
        read.start()
        read.join(5)
        assert not read.is_alive()
    finally:
        release.set()
        write.join(10)

    assert results == {
        "features": ["One"],
        "state": ["One"],
        "pair": ["One"],
        "fingerprint": True,
        "counts": (1, 1),
        "matching": ["tmdb:1"],
        "epoch": 100,
        "updated": True,
        "moves": [],
    }


def test_loaded_state_and_its_cache_come_from_one_snapshot(tmp_path, monkeypatch) -> None:
    _seed(tmp_path)
    build = sqlite_state._build_state_from_feature_rows
    saved = threading.Event()

    def save_changed() -> None:
        sqlite_state.save_feature_baseline(tmp_path, provider="PLEX", feature="watchlist", items={"tmdb:1": {**ITEM, "title": "Two"}})
        saved.set()

    def build_after_save(conn, rows, **kwargs):
        if not saved.is_set():
            thread = threading.Thread(target=save_changed, daemon=True)
            thread.start()
            thread.join(5)
            assert saved.is_set()
        return build(conn, rows, **kwargs)

    monkeypatch.setattr(sqlite_state, "_build_state_from_feature_rows", build_after_save)

    assert _titles(sqlite_state.load_state(tmp_path)) == ["One"]
    assert _titles(sqlite_state.load_state(tmp_path)) == ["Two"]
    assert _titles(sqlite_state.load_state(tmp_path)) == ["Two"]


def test_read_inside_an_open_write_keeps_the_write(tmp_path) -> None:
    _seed(tmp_path)
    conn = get_conn(tmp_path)
    assert conn is not None
    with conn:
        conn.execute("UPDATE baseline_items SET title='Pending'")
        assert _titles(sqlite_state.load_state_features(tmp_path, {"watchlist"})) == ["Pending"]
        assert conn.in_transaction
    assert _titles(sqlite_state.load_state_features(tmp_path, {"watchlist"})) == ["Pending"]


def _swallow(function) -> None:
    try:
        function()
    except RuntimeError:
        pass
