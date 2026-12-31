# tests/test_provider_copies_reset.py
# CrossWatch - Sync resets also remove saved provider data
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import importlib

import pytest

from api import maintenanceAPI
from cw_platform.orchestrator._state_store import StateStore
from cw_platform.pair_scope import pair_feature_scope
from services import provider_copies

DIGEST = "0123456789abcdef"
PROTECTED = (
    "state/movieparadise/0123.merged.json", "state/movieparadise/0123.refused.json",
    ".cw_state/simkl.watchlist.history_cover.cw2_other.json", ".cw_state/mdblist_history.acknowledged.cw2_other.json",
    ".cw_state/stremio_ratings.0123.json", ".cw_state/floppy.stamp.0123.json", ".cw_state/plex_fallback_memo.cw2_other.json",
    ".cw_state/anime_mapping_overrides.json",
)


def pair(pair_id, source, target):
    return {"id": pair_id, "source": source, "target": target, "mode": "one-way", "features": {"history": {"enable": True}}}


def write(root, names):
    for name in names:
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}", encoding="utf-8")


def account_files():
    return {provider: [f"{folder}/{pattern.replace('*', DIGEST)}" for folder, pattern in entries]
            for provider, entries in provider_copies.ACCOUNT_COPIES.items()}


@pytest.fixture
def reset(config_base, monkeypatch):
    cfg = {"pairs": [pair("p1", "WETRAKR", "CROSSWATCH"), pair("p2", "BINGEBASE", "MDBLIST"), pair("p3", "TRAKT", "SIMKL")]}
    state_dir = config_base / ".cw_state"
    state_dir.mkdir(exist_ok=True)
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (config_base / "cache", config_base, state_dir, None))
    monkeypatch.setattr(maintenanceAPI, "_load_config_for_state_prune", lambda _dir: cfg)
    everything = [name for names in account_files().values() for name in names]
    write(config_base, [*everything, *PROTECTED])
    return config_base, cfg, everything


def left(root, names):
    return {name for name in names if (root / name).exists()}


def test_reset_all_removes_every_saved_copy_and_keeps_protective_files(reset):
    root, _, everything = reset
    scoped = [f".cw_state/{pattern.replace('*', 'cw2_any')}" for pattern in provider_copies.PAIR_COPIES]
    write(root, scoped)
    StateStore(root).clear_state()

    result = maintenanceAPI.clear_state_minimal()

    assert result["ok"]
    assert not left(root, [*everything, *scoped])
    assert left(root, PROTECTED) == set(PROTECTED)
    assert {name.rsplit("/", 1)[1] for name in [*everything, *scoped]} <= set(result["removed_sync_state"])
    assert result["summary"]["removed_files"] >= len(everything) + len(scoped)


def test_pair_reset_removes_only_the_copies_of_its_own_providers(reset):
    root, _, everything = reset
    files = account_files()

    result = maintenanceAPI.clear_pair_state_route(pair_id="p1", features=None, clear_retry=True)

    assert result["ok"]
    assert left(root, everything) == set(everything) - set(files["WETRAKR"])
    assert left(root, PROTECTED) == set(PROTECTED)
    assert result["removed"]["files"] == [f"{DIGEST}.json"]
    assert result["summary"]["removed_files"] == 1 and result["summary"]["freed_bytes"] == 2


@pytest.mark.parametrize("clear_retry", [True, False])
def test_pair_reset_removes_its_own_pair_copies_and_no_others(reset, clear_retry):
    root, cfg, _ = reset
    mine = pair_feature_scope(cfg, cfg["pairs"][1], "history", 2)
    copies = [f".cw_state/{pattern.replace('*', mine)}" for pattern in provider_copies.PAIR_COPIES]
    others = [f".cw_state/{pattern.replace('*', 'cw2_other')}" for pattern in provider_copies.PAIR_COPIES]
    write(root, [*copies, *others])

    assert maintenanceAPI.clear_pair_state_route(pair_id="p2", features=["history"], clear_retry=clear_retry)["ok"]

    assert not left(root, copies)
    assert left(root, others) == set(others)


@pytest.mark.parametrize("shared", [True, False])
def test_bingebase_copy_stays_while_another_pair_needs_it(reset, shared):
    root, cfg, _ = reset
    if shared:
        cfg["pairs"].append(pair("p4", "PLEX", "BINGEBASE"))
    name = account_files()["BINGEBASE"]

    assert maintenanceAPI.clear_pair_state_route(pair_id="p2", features=None, clear_retry=True)["ok"]

    assert left(root, name) == (set(name) if shared else set())


def test_unknown_pair_and_empty_selection_remove_nothing(reset):
    root, _, everything = reset

    assert not maintenanceAPI.clear_pair_state_route(pair_id="nope", features=None, clear_retry=True)["ok"]
    assert not maintenanceAPI.clear_pair_state_route(pair_id="p1", features=["bogus"], clear_retry=True)["ok"]

    assert left(root, everything) == set(everything)


def test_a_file_that_cannot_be_removed_is_reported(reset, monkeypatch):
    root, _, _ = reset
    monkeypatch.setattr(type(root), "unlink", lambda *_a, **_k: (_ for _ in ()).throw(PermissionError("locked")))

    result = maintenanceAPI.clear_pair_state_route(pair_id="p1", features=["ratings"], clear_retry=True)

    assert not result["ok"] and result["error"] == "clear_pair_state_failed"
    assert result["summary"]["removed_files"] == 0


@pytest.mark.parametrize("features,kept", [(["ratings"], True), (["history"], True), (["history", "ratings"], False), (None, False)])
def test_bingebase_copy_stays_while_the_same_pair_needs_it_for_another_feature(reset, features, kept):
    root, cfg, _ = reset
    cfg["pairs"][1]["features"] = {"history": {"enable": True}, "ratings": {"enable": True}, "watchlist": {"enable": False}}
    files = account_files()["BINGEBASE"]

    assert maintenanceAPI.clear_pair_state_route(pair_id="p2", features=features, clear_retry=True)["ok"]

    assert left(root, files) == (set(files) if kept else set())


@pytest.mark.parametrize("provider,row", [("emby", 1), ("jellyfin", {"iid": "m99", "hint": {"type": "movie", "title": "Unwatched"}})])
@pytest.mark.parametrize("button", ["all", "pair"])
def test_a_reset_forgets_titles_marked_as_watched_earlier(reset, monkeypatch, provider, row, button):
    root, cfg, _ = reset
    module = importlib.import_module(f"providers.sync.{provider}._history")
    common = importlib.import_module(f"providers.sync.{provider}._common")
    monkeypatch.setattr(common, "_STATE_DIR" if provider == "emby" else "STATE_DIR", root / ".cw_state")
    monkeypatch.setenv("CW_PAIR_SCOPE", pair_feature_scope(cfg, cfg["pairs"][0], "history", 1))
    module._shadow_save({"tmdb:99": row})
    if provider == "emby":
        module._bb_save({"tmdb:99": {"reason": "presence:shadow", "since": "2026-01-01T00:00:00Z"}})
        assert module._bb_load()
    assert module._shadow_load()

    assert (maintenanceAPI.clear_state_minimal() if button == "all" else
            maintenanceAPI.clear_pair_state_route(pair_id="p1", features=None, clear_retry=False))["ok"]

    assert not module._shadow_load()
    assert provider == "jellyfin" or not module._bb_load()


@pytest.mark.parametrize("name", ["jellyfin_ratings.shadow", "mdblist_dropped.index", "simkl_dropped.index"])
def test_reset_all_removes_saved_ratings_and_dropped_shows(reset, name):
    root, _, _ = reset
    write(root, [f".cw_state/{name}.cw2_any.json"])

    assert maintenanceAPI.clear_state_minimal()["ok"]

    assert not left(root, [f".cw_state/{name}.cw2_any.json"])
