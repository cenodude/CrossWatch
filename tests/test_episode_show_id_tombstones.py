# tests/test_episode_show_id_tombstones.py
# CrossWatch episode tombstones ignore show ids copied into episode ids
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
from types import SimpleNamespace

import pytest

from cw_platform.id_map import canonical_key
from cw_platform.orchestrator import _pairs_twoway
from cw_platform.orchestrator._tombstones import filter_with, media_tombstone_tokens

SHOW = {"imdb": "tt26737616", "tmdb": "91997", "tvdb": "431093"}
JELLYFIN_SHOW = {"imdb": "tt26737616", "tmdb": "91997"}
JELLYFIN_EPISODES = {
    3: {"imdb": "tt28306753", "tmdb": "4560455", "tvdb": "9876568"},
    4: {"imdb": "tt28306752", "tmdb": "4560457", "tvdb": "9876569"},
}


def nuvio_episode(episode: int) -> dict:
    return {"type": "episode", "season": 1, "episode": episode, "ids": {"imdb": SHOW["imdb"]}, "show_ids": dict(SHOW),
            "_nuvio_content_id": SHOW["imdb"], "progress_ms": 900000, "duration_ms": 3000000,
            "progress_at": "2026-12-05T00:23:00Z"}


def stremio_episode(episode: int) -> dict:
    return {"type": "episode", "season": 1, "episode": episode, "ids": {"imdb": SHOW["imdb"]}, "show_ids": dict(SHOW),
            "_stremio_id": SHOW["imdb"], "progress_ms": 900000, "duration_ms": 3000000,
            "progress_at": "2026-12-05T00:23:00Z"}


def jellyfin_episode(episode: int, progress_ms: int = 600000) -> dict:
    return {"type": "episode", "season": 1, "episode": episode, "ids": dict(JELLYFIN_EPISODES[episode]),
            "show_ids": dict(JELLYFIN_SHOW), "progress_ms": progress_ms, "duration_ms": 3000000,
            "progress_at": "2026-12-04T12:00:00Z"}


SOURCE_SHAPES = {"nuvio": nuvio_episode, "stremio": stremio_episode}


@pytest.mark.parametrize("shape", sorted(SOURCE_SHAPES))
def test_show_id_copies_are_not_episode_tokens(shape):
    tokens = media_tombstone_tokens(SOURCE_SHAPES[shape](3))
    assert tokens == {"tmdb:91997#s01e03"}


def test_own_episode_ids_keep_their_tokens():
    tokens = media_tombstone_tokens(jellyfin_episode(3))
    assert tokens == {"tmdb:91997#s01e03", "imdb:tt28306753#episode", "tmdb:4560455#episode", "tvdb:9876568#episode"}


@pytest.mark.parametrize("shape", sorted(SOURCE_SHAPES))
def test_tombstone_blocks_only_its_own_episode(shape):
    make = SOURCE_SHAPES[shape]
    block = media_tombstone_tokens(make(3))
    assert filter_with(None, [make(3)], extra_block=block) == []
    assert filter_with(None, [make(4)], extra_block=block) == [make(4)]


@pytest.mark.parametrize("shape", sorted(SOURCE_SHAPES))
def test_contaminated_destination_tombstone_blocks_only_its_own_episode(shape):
    contaminated = jellyfin_episode(3)
    contaminated["ids"] = {**JELLYFIN_EPISODES[3], "imdb": SHOW["imdb"]}
    contaminated["show_ids"] = dict(SHOW)
    block = media_tombstone_tokens(contaminated)
    assert filter_with(None, [SOURCE_SHAPES[shape](4)], extra_block=block) == [SOURCE_SHAPES[shape](4)]
    assert filter_with(None, [jellyfin_episode(3)], extra_block=block) == []


@pytest.mark.parametrize("shape", sorted(SOURCE_SHAPES))
def test_saved_show_id_copy_does_not_replace_destination_episode_id(shape):
    key = canonical_key(jellyfin_episode(3))
    saved = {key: {**SOURCE_SHAPES[shape](3), "show_ids": dict(SHOW)}}
    current = {key: jellyfin_episode(3)}
    merged = _pairs_twoway._enrich_index_payload(current, saved, "progress")[key]
    assert merged["ids"] == JELLYFIN_EPISODES[3]
    assert merged["show_ids"]["imdb"] == SHOW["imdb"]


def test_saved_own_episode_ids_are_still_carried_forward():
    key = canonical_key(jellyfin_episode(3))
    current = {key: {**jellyfin_episode(3), "ids": {}}}
    merged = _pairs_twoway._enrich_index_payload(current, {key: jellyfin_episode(3)}, "progress")[key]
    assert merged["ids"] == JELLYFIN_EPISODES[3]


def test_saved_movie_ids_are_unchanged():
    movie = {"type": "movie", "ids": {"imdb": "tt0120791", "tmdb": "6435"}}
    key = canonical_key(movie)
    merged = _pairs_twoway._enrich_index_payload({key: {"type": "movie", "ids": {}}}, {key: movie}, "progress")[key]
    assert merged["ids"] == movie["ids"]


class Planned(BaseException):
    def __init__(self, data):
        self.data = data


class Store:
    def __init__(self, state, tomb):
        self.state = state
        self.tomb = tomb

    def load_state(self):
        return self.state

    def load_tomb(self):
        return self.tomb

    def save_tomb(self, data):
        self.tomb = data


class Ops:
    def capabilities(self):
        return {"index_semantics": "present", "observed_deletes": True, "features": {"progress": True}}

    def activities(self, config):
        return {"updated_at": "2026-01-01T00:00:00Z"}


def progress_plan(monkeypatch, previous, snapshots, tomb=None):
    state = {"providers": {
        name: {"progress": {"baseline": {"items": items}, "checkpoint": "2026-01-01T00:00:00Z"}}
        for name, items in previous.items()
    }}
    sync = {"enable_add": True, "enable_remove": False, "include_observed_deletes": True, "tombstone_ttl_days": 1}
    plans: list[dict] = []

    def emit(event, **data):
        if event == "two:plan":
            plans.append(data)
            raise Planned(data)

    ctx = SimpleNamespace(
        config={"sync": sync, "runtime": {"suspect_min_prev": 1, "suspect_shrink_ratio": 0.1}},
        providers={"JELLYFIN": Ops(), "NUVIO": Ops()}, emit=emit, emit_info=lambda *_: None,
        dbg=lambda *args, **kwargs: None, dry_run=True, snap_cache={}, snap_ttl_sec=0,
        state_store=Store(state, tomb or {}), stats_manual_blocked=0, apply_chunk_pause_ms=0,
    )
    monkeypatch.setattr(_pairs_twoway, "build_snapshots_for_feature", lambda **kwargs: deepcopy(snapshots))
    monkeypatch.setattr(_pairs_twoway, "load_unresolved_keys", lambda *args, **kwargs: [], raising=False)
    with pytest.raises(Planned):
        _pairs_twoway._two_way_sync(ctx, "JELLYFIN", "NUVIO", feature="progress",
                                    fcfg={"enable": True, "add": True, "remove": False}, health_map={})
    return plans[-1]


@pytest.mark.parametrize("shape", sorted(SOURCE_SHAPES))
def test_finished_episode_does_not_block_next_episode(config_base, monkeypatch, shape):
    make = SOURCE_SHAPES[shape]
    e3_key = canonical_key(jellyfin_episode(3))
    contaminated = {**make(3), "show_ids": dict(SHOW)}
    previous = {"JELLYFIN": {e3_key: contaminated}, "NUVIO": {e3_key: make(3)}}
    snapshots = {"JELLYFIN": {}, "NUVIO": {e3_key: make(3), canonical_key(make(4)): make(4)}}
    plan = progress_plan(monkeypatch, previous, snapshots)
    assert plan["add_to_A"] == 1
