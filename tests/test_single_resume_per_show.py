# tests/test_single_resume_per_show.py
# CrossWatch progress planning for providers that keep one resume point per show
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
from types import SimpleNamespace

import pytest

from cw_platform.id_map import canonical_key
from cw_platform.orchestrator import _pairs_oneway, _pairs_twoway
from cw_platform.orchestrator._planner import diff_progress
from cw_platform.orchestrator._progress_completion import fcfg_for_progress_target, resume_moved_keys
from providers.sync import _mod_NUVIO, _mod_STREMIO

SHOW = {"imdb": "tt26737616", "tmdb": "91997"}
OTHER = {"imdb": "tt0903747", "tmdb": "1396"}


def episode(n: int, at: str, show: dict | None = None, ms: int = 900000) -> dict:
    return {"type": "episode", "season": 1, "episode": n, "ids": {}, "show_ids": dict(show or SHOW),
            "progress_ms": ms, "duration_ms": 3000000, "progress_at": at}


def movie(at: str) -> dict:
    return {"type": "movie", "ids": {"imdb": "tt0120791", "tmdb": "6435"}, "progress_ms": 900000,
            "duration_ms": 6000000, "progress_at": at}


def index(*items: dict) -> dict:
    return {canonical_key(it): it for it in items}


SINGLE = {"target_single_resume_per_show": True}


def keys(items: list[dict]) -> list[str]:
    return sorted(canonical_key(it) for it in items)


def test_only_newest_episode_per_show_is_planned():
    e3, e4, other, film = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z"), episode(2, "2026-12-01T10:00:00Z", OTHER), movie("2026-12-02T10:00:00Z")
    up, _ = diff_progress(index(e3, e4, other, film), {}, fcfg=SINGLE)
    assert keys(up) == keys([e4, other, film])


def test_nothing_is_planned_when_destination_holds_newest_episode():
    e3, e4 = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z")
    up, _ = diff_progress(index(e3, e4), index(e4), fcfg=SINGLE)
    assert up == []


def test_other_destinations_still_get_every_episode():
    e3, e4 = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z")
    up, _ = diff_progress(index(e3, e4), index(e4), fcfg={})
    assert keys(up) == keys([e3])


def test_older_episode_does_not_replace_a_newer_resume_on_the_destination():
    e3, e4 = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z")
    up, _ = diff_progress(index(e3), index(e4), fcfg=SINGLE)
    assert up == []


def test_newer_episode_still_moves_the_destination_resume_forward():
    e4, e5 = episode(4, "2026-12-05T10:00:00Z"), episode(5, "2026-12-06T10:00:00Z")
    up, _ = diff_progress(index(e5), index(e4), fcfg=SINGLE)
    assert keys(up) == keys([e5])


def test_undated_episode_does_not_replace_another_destination_episode():
    e3, e4 = episode(3, ""), episode(4, "")
    up, _ = diff_progress(index(e3), index(e4), fcfg=SINGLE)
    assert up == []


def test_same_episode_under_another_key_still_gets_its_progress_update():
    held = episode(4, "2026-12-05T10:00:00Z", {"imdb": SHOW["imdb"]}, ms=600000)
    newer = episode(4, "2026-12-05T11:00:00Z", ms=1200000)
    up, _ = diff_progress(index(newer), {}, fcfg=SINGLE, target_idx=index(held))
    assert keys(up) == keys([newer])


@pytest.mark.parametrize("newest_first", [True, False])
def test_episodes_with_uneven_show_ids_share_one_slot(newest_first):
    e3 = episode(3, "2026-12-04T10:00:00Z", {"imdb": SHOW["imdb"]})
    e4 = episode(4, "2026-12-05T10:00:00Z")
    src = index(e4, e3) if newest_first else index(e3, e4)
    up, _ = diff_progress(src, {}, fcfg=SINGLE)
    assert keys(up) == keys([e4])
    up, _ = diff_progress(src, index(e4), fcfg=SINGLE)
    assert up == []


def test_only_stremio_declares_single_resume_per_show():
    stremio = fcfg_for_progress_target({}, target_caps=_mod_STREMIO.get_manifest()["capabilities"]["progress"])
    nuvio = fcfg_for_progress_target({}, target_caps=_mod_NUVIO.get_manifest()["capabilities"]["progress"])
    assert stremio.get("target_single_resume_per_show") is True
    assert "target_single_resume_per_show" not in nuvio


def test_moved_resume_is_not_a_deletion():
    e3, e4, other = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z"), episode(2, "2026-12-01T10:00:00Z", OTHER)
    prev = index(e3, other)
    assert resume_moved_keys(prev, set(prev), index(e4)) == {canonical_key(e3)}
    assert resume_moved_keys(prev, set(prev), {}) == set()


class Planned(BaseException):
    def __init__(self, data):
        self.data = data


class Store:
    def __init__(self, state):
        self.state = state
        self.tomb = {}

    def load_state(self):
        return self.state

    def load_tomb(self):
        return self.tomb

    def save_tomb(self, data):
        self.tomb = data


class Ops:
    def __init__(self, single: bool):
        self.single = single

    def capabilities(self):
        progress = {"index_semantics": "present", "observed_deletes": True}
        if self.single:
            progress["single_resume_per_show"] = True
        return {"index_semantics": "present", "observed_deletes": True, "features": {"progress": True}, "progress": progress}

    def activities(self, config):
        return {"updated_at": "2026-01-01T00:00:00Z"}


def plan(monkeypatch, module, event, previous, snapshots, *, removals=True, one_way=("STREMIO", "JELLYFIN")):
    state = {"providers": {
        name: {"progress": {"baseline": {"items": items}, "checkpoint": "2026-01-01T00:00:00Z"}}
        for name, items in previous.items()
    }}
    sync = {"enable_add": True, "enable_remove": removals, "include_observed_deletes": True, "allow_mass_delete": True}
    out: dict = {}

    def emit(name, **data):
        if name == event:
            out.update(data)
            raise Planned(data)

    store = Store(state)
    ctx = SimpleNamespace(
        config={"sync": sync, "runtime": {"suspect_min_prev": 1, "suspect_shrink_ratio": 0.1}},
        providers={"JELLYFIN": Ops(False), "STREMIO": Ops(True)}, emit=emit, emit_info=lambda *_: None,
        dbg=lambda *args, **kwargs: None, dry_run=True, snap_cache={}, snap_ttl_sec=0, state_store=store,
        stats_manual_blocked=0, apply_chunk_pause_ms=0,
    )
    monkeypatch.setattr(module, "build_snapshots_for_feature", lambda **kwargs: deepcopy(snapshots))
    fcfg = {"enable": True, "add": True, "remove": removals, "mode": "all", "types": ["all"]}
    with pytest.raises(Planned):
        if module is _pairs_twoway:
            _pairs_twoway._two_way_sync(ctx, "JELLYFIN", "STREMIO", feature="progress", fcfg=fcfg, health_map={})
        else:
            _pairs_oneway.run_one_way_feature(ctx, *one_way, feature="progress", fcfg=fcfg, health_map={})
    return out, store


def test_two_way_moved_stremio_resume_neither_clears_nor_rewrites(config_base, monkeypatch):
    e3, e4 = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z")
    previous = {"JELLYFIN": index(e3, e4), "STREMIO": index(e3)}
    snapshots = {"JELLYFIN": index(e3, e4), "STREMIO": index(e4)}
    data, store = plan(monkeypatch, _pairs_twoway, "two:plan", previous, snapshots)
    assert data["add_to_B"] == 0
    assert data["rem_from_A"] == 0
    assert not any(canonical_key(e3) in key for key in (store.tomb.get("keys") or {}))


def test_two_way_stale_episode_is_not_written_back_over_a_moved_stremio_resume(config_base, monkeypatch):
    e3, e4 = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z")
    previous = {"JELLYFIN": index(e3), "STREMIO": index(e3)}
    snapshots = {"JELLYFIN": index(e3), "STREMIO": index(e4)}
    data, _store = plan(monkeypatch, _pairs_twoway, "two:plan", previous, snapshots)
    assert data["add_to_B"] == 0
    assert data["add_to_A"] == 1
    assert data["rem_from_A"] == 0


def test_two_way_clear_for_an_episode_stremio_no_longer_holds_is_not_sent(config_base, monkeypatch):
    e3, e4 = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z")
    previous = {"JELLYFIN": index(e3), "STREMIO": index(e3)}
    snapshots = {"JELLYFIN": {}, "STREMIO": index(e4)}
    data, _store = plan(monkeypatch, _pairs_twoway, "two:plan", previous, snapshots)
    assert data["rem_from_B"] == 0
    assert data["add_to_A"] == 1


def test_two_way_clear_for_the_held_stremio_episode_is_still_sent(config_base, monkeypatch):
    e3 = episode(3, "2026-12-04T10:00:00Z")
    previous = {"JELLYFIN": index(e3), "STREMIO": index(e3)}
    snapshots = {"JELLYFIN": {}, "STREMIO": index(e3)}
    data, _store = plan(monkeypatch, _pairs_twoway, "two:plan", previous, snapshots)
    assert data["rem_from_B"] == 1


def test_two_way_emptied_stremio_slot_is_still_a_deletion(config_base, monkeypatch):
    e3 = episode(3, "2026-12-04T10:00:00Z")
    previous = {"JELLYFIN": index(e3), "STREMIO": index(e3)}
    snapshots = {"JELLYFIN": index(e3), "STREMIO": {}}
    _data, store = plan(monkeypatch, _pairs_twoway, "two:plan", previous, snapshots)
    assert any(canonical_key(e3) in key for key in (store.tomb.get("keys") or {}))


def test_one_way_moved_stremio_resume_is_not_removed(config_base, monkeypatch):
    e3, e4 = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z")
    previous = {"STREMIO": index(e3), "JELLYFIN": index(e3)}
    snapshots = {"STREMIO": index(e4), "JELLYFIN": index(e3)}
    data, _store = plan(monkeypatch, _pairs_oneway, "one:plan", previous, snapshots)
    assert data["removes"] == 0


def test_one_way_emptied_stremio_slot_is_still_removed(config_base, monkeypatch):
    e3 = episode(3, "2026-12-04T10:00:00Z")
    previous = {"STREMIO": index(e3), "JELLYFIN": index(e3)}
    snapshots = {"STREMIO": {}, "JELLYFIN": index(e3)}
    data, _store = plan(monkeypatch, _pairs_oneway, "one:plan", previous, snapshots)
    assert data["removes"] == 1


def test_one_way_stale_episode_is_not_written_over_a_newer_stremio_resume(config_base, monkeypatch):
    e3, e4 = episode(3, "2026-12-04T10:00:00Z"), episode(4, "2026-12-05T10:00:00Z")
    previous = {"JELLYFIN": index(e3), "STREMIO": index(e3)}
    snapshots = {"JELLYFIN": index(e3), "STREMIO": index(e4)}
    data, _store = plan(monkeypatch, _pairs_oneway, "one:plan", previous, snapshots, one_way=("JELLYFIN", "STREMIO"))
    assert data["adds"] == 0


def test_one_way_saved_show_id_copy_does_not_replace_destination_episode_id():
    current = {"type": "episode", "season": 1, "episode": 3, "ids": {"imdb": "tt28306753", "tmdb": "4560455"}, "show_ids": dict(SHOW)}
    saved = {"type": "episode", "season": 1, "episode": 3, "ids": {"imdb": SHOW["imdb"]}, "show_ids": dict(SHOW)}
    key = canonical_key(current)
    merged = _pairs_oneway._enrich_index_payload({key: current}, {key: saved}, "progress")[key]
    assert merged["ids"] == current["ids"]
