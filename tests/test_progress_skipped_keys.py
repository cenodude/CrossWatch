# tests/test_progress_skipped_keys.py
# CrossWatch - Progress skip reporting tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform.id_map import canonical_key
from providers.sync import _mod_common


def _movie(tmdb: str, **extra: Any) -> dict[str, Any]:
    return {"type": "movie", "title": f"Movie {tmdb}", "ids": {"tmdb": tmdb}, **extra}


def test_skipped_rows_become_skipped_keys_and_stay_out_of_presence() -> None:
    result = _mod_common.build_op_result(
        ok=False,
        count=1,
        confirmed_keys=["movie:tmdb:1"],
        unresolved_keys=["movie:tmdb:3"],
        results=[
            {"status": "skipped", "reason": "progress_unchanged", "canonical_key": "movie:tmdb:2"},
            {"status": "skipped", "reason": "newer_position", "key": "movie:tmdb:4"},
            {"status": "skipped", "reason": "late", "canonical_key": "movie:tmdb:3"},
            {"status": "skipped", "reason": "odd", "canonical_key": "movie:tmdb:1"},
            {"status": "failed", "canonical_key": "movie:tmdb:5"},
        ],
    )
    out = _mod_common.with_skipped_keys(result)
    assert out["skipped_keys"] == ["movie:tmdb:2", "movie:tmdb:4"]
    assert out["presence_confirmed_keys"] == ["movie:tmdb:1"]


def test_results_without_skips_and_dry_runs_are_left_alone() -> None:
    plain = _mod_common.build_op_result(confirmed_keys=["movie:tmdb:1"], results=[{"status": "applied", "canonical_key": "movie:tmdb:1"}])
    assert _mod_common.with_skipped_keys(dict(plain)) == plain
    skipped = [{"status": "skipped", "canonical_key": "movie:tmdb:2"}]
    dry = _mod_common.build_op_result(results=skipped, dry_run=True)
    assert "skipped_keys" not in _mod_common.with_skipped_keys(dict(dry))
    assert "skipped_keys" not in _mod_common.with_skipped_keys(_mod_common.build_op_result(results=skipped), dry_run=True)


def test_replay_and_existing_presence_are_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    skipped = [{"status": "skipped", "canonical_key": "movie:tmdb:2"}]
    kept = _mod_common.with_skipped_keys(_mod_common.build_op_result(confirmed_keys=["movie:tmdb:1"], results=skipped, presence_confirmed_keys=["movie:tmdb:9"]))
    assert kept["presence_confirmed_keys"] == ["movie:tmdb:9"]
    monkeypatch.setattr(_mod_common, "replaying", lambda: True)
    replay = _mod_common.with_skipped_keys(_mod_common.build_op_result(confirmed_keys=["movie:tmdb:1"], results=skipped))
    assert replay["skipped_keys"] == ["movie:tmdb:2"] and replay["presence_confirmed_keys"] == []


def test_engine_counts_reported_skips_as_handled_and_keeps_them_out_of_the_baseline() -> None:
    from cw_platform.orchestrator._pairs_oneway import compute_effective_add, select_baseline_keys

    attempted = ["movie:tmdb:1", "movie:tmdb:2"]
    before = compute_effective_add(attempted_keys=attempted, prov_confirmed=1, confirmed_keys=["movie:tmdb:1"], still_unresolved=set(),
                                   skipped_keys=set(), have_exact_keys=True, verify_after_write=False, provider_skipped=True)
    assert before["failed_keys"] == ["movie:tmdb:2"]
    result = _mod_common.with_skipped_keys(_mod_common.build_op_result(
        count=1, confirmed_keys=["movie:tmdb:1"], results=[{"status": "skipped", "canonical_key": "movie:tmdb:2"}]))
    after = compute_effective_add(attempted_keys=attempted, prov_confirmed=1, confirmed_keys=result["confirmed_keys"], still_unresolved=set(),
                                  skipped_keys=set(result["skipped_keys"]), have_exact_keys=True, verify_after_write=False, provider_skipped=True)
    assert after["failed_keys"] == []
    assert select_baseline_keys(after["success_keys"], result) == ["movie:tmdb:1"]


def test_trakt_progress_add_reports_unchanged_items_as_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.trakt import _progress

    item = _movie("11", progress_ms=5000, duration_ms=10000, progress_at="2026-12-01T10:00:00Z")
    key = canonical_key(item)
    monkeypatch.setattr(_progress, "build_index", lambda adapter, **_kw: {key: {**item, "progress_percent": 50.0}})
    adapter = SimpleNamespace(client=SimpleNamespace(BASE="https://example.invalid", post=lambda *a, **k: pytest.fail("no write expected")))
    result = _progress.add(adapter, [item])
    assert result["confirmed_keys"] == []
    assert result["skipped_keys"] == [key]
    assert result["presence_confirmed_keys"] == []


class _StateStore:
    def load_state(self) -> dict[str, Any]:
        return {}

    def save_state(self, _value: dict[str, Any]) -> None:
        return None

    def load_tomb(self) -> dict[str, Any]:
        return {}

    def save_tomb(self, _value: dict[str, Any]) -> None:
        return None


class _SkippingOps:
    def __init__(self) -> None:
        self.added: list[dict[str, Any]] = []

    def add(self, _cfg: dict[str, Any], items, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        rows = [dict(item) for item in items]
        self.added.extend(rows)
        return _mod_common.with_skipped_keys(_mod_common.build_op_result(
            ok=True, count=0, confirmed_keys=[], skipped=len(rows),
            results=[{"status": "skipped", "reason": "progress_unchanged", "canonical_key": canonical_key(row)} for row in rows]))

    def remove(self, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {"ok": True, "count": 0}

    def update(self, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {"ok": True, "count": 0}

    def capabilities(self) -> dict[str, Any]:
        return {"progress": {"observed_deletes": False}}


_ENGINE_HOOKS = (
    ("_supports_feature", lambda _ops, _feature: True),
    ("_health_feature_ok", lambda _health, _feature: True),
    ("_health_status", lambda _health: "up"),
    ("_resolve_flags", lambda _fcfg, _sync: {"allow_adds": True, "allow_removals": False}),
    ("_anime_pair_feature_options", lambda *_args, **_kwargs: {"use_anime_mapping": False}),
    ("_anime_config_with_pair_feature_options", lambda cfg, _opts: cfg),
    ("_index_semantics", lambda *_args, **_kwargs: "full"),
    ("prev_checkpoint", lambda *_args, **_kwargs: None),
    ("module_checkpoint", lambda *_args, **_kwargs: None),
    ("keys_for_feature", lambda *_args, **_kwargs: {}),
    ("_manual_policy", lambda *_args, **_kwargs: ([], set())),
    ("_provider_ignore_dropped_enabled", lambda *_args, **_kwargs: False),
    ("apply_blocklist", lambda _state, items, **_kwargs: list(items)),
    ("_maybe_block_massdelete", lambda items, **_kwargs: list(items)),
    ("effective_chunk_size", lambda *_args, **_kwargs: 100),
    ("load_blackbox_keys", lambda *_args, **_kwargs: set()),
    ("record_attempts", lambda *_args, **_kwargs: {"ok": True, "count": 0}),
    ("record_success", lambda *_args, **_kwargs: {"ok": True, "count": 0}),
)


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_skips_missing_on_the_destination_are_kept_for_the_analyzer(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    from cw_platform.orchestrator import _pairs_oneway as oneway, _pairs_twoway as twoway

    module = oneway if mode == "one-way" else twoway
    for name, val in _ENGINE_HOOKS:
        if hasattr(module, name):
            monkeypatch.setattr(module, name, val)
    recorded: list[Any] = []
    monkeypatch.setattr(module, "record_pair_skips", lambda _store, feature, endpoints, **kwargs: recorded.append((feature, kwargs.get("skipped"))))
    missing = _movie("5", year=2020, progress_ms=3_000_000, duration_ms=6_000_000, progress_at="2026-07-28T21:00:00Z")
    present = _movie("6", year=2020, progress_ms=4_200_000, duration_ms=6_000_000, progress_at="2026-07-28T21:00:00Z")
    older = {**present, "progress_ms": 3_000_000, "progress_at": "2026-07-27T21:00:00Z"}
    aliased = {"type": "movie", "title": "Movie 7", "year": 2020, "ids": {"imdb": "tt7"}, "progress_ms": 4_200_000,
               "duration_ms": 6_000_000, "progress_at": "2026-07-28T21:00:00Z"}
    aliased_older = {**aliased, "ids": {"imdb": "tt7", "tmdb": "7"}, "progress_ms": 3_000_000, "progress_at": "2026-07-27T21:00:00Z"}
    assert canonical_key(aliased) != canonical_key(aliased_older)
    monkeypatch.setattr(module, "build_snapshots_for_feature", lambda **_kwargs: {
        "KODI": {canonical_key(missing): missing, canonical_key(present): present, canonical_key(aliased): aliased},
        "TRAKT": {canonical_key(present): older, canonical_key(aliased_older): aliased_older}})
    trakt = _SkippingOps()
    ctx = SimpleNamespace(
        config={"sync": {"include_observed_deletes": False, "blackbox": {"enabled": False}}, "runtime": {}},
        providers={"KODI": _SkippingOps(), "TRAKT": trakt},
        emit=lambda *_args, **_kwargs: None,
        emit_info=lambda *_args, **_kwargs: None,
        dbg=lambda *_args, **_kwargs: None,
        dry_run=False,
        snap_cache={},
        snap_ttl_sec=0,
        state_store=_StateStore(),
        stats_manual_blocked=0,
        apply_chunk_pause_ms=0,
    )

    if mode == "one-way":
        oneway.run_one_way_feature(ctx, "KODI", "TRAKT", feature="progress", fcfg={}, health_map={})
    else:
        twoway._two_way_sync(ctx, "KODI", "TRAKT", feature="progress", fcfg={}, health_map={})

    assert sorted(canonical_key(item) for item in trakt.added) == ["imdb:tt7", "tmdb:5", "tmdb:6"]
    [(feature, skipped)] = recorded
    assert feature == "progress"
    assert skipped[("TRAKT", "default")] == {"tmdb:5"}
    assert all(not keys for endpoint, keys in skipped.items() if endpoint != ("TRAKT", "default"))


def test_two_way_progress_counts_reported_skips_as_handled(monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.orchestrator import _pairs_twoway as twoway

    for name, val in (
        ("_supports_feature", lambda _ops, _feature: True),
        ("_health_feature_ok", lambda _health, _feature: True),
        ("_health_status", lambda _health: "up"),
        ("_resolve_flags", lambda _fcfg, _sync: {"allow_adds": True, "allow_removals": False}),
        ("_anime_pair_feature_options", lambda *_args, **_kwargs: {"use_anime_mapping": False}),
        ("_anime_config_with_pair_feature_options", lambda cfg, _opts: cfg),
        ("_index_semantics", lambda *_args, **_kwargs: "full"),
        ("prev_checkpoint", lambda *_args, **_kwargs: None),
        ("module_checkpoint", lambda *_args, **_kwargs: None),
        ("keys_for_feature", lambda *_args, **_kwargs: {}),
        ("_manual_policy", lambda *_args, **_kwargs: ([], set())),
        ("_provider_ignore_dropped_enabled", lambda *_args, **_kwargs: False),
        ("apply_blocklist", lambda _state, items, **_kwargs: list(items)),
        ("_maybe_block_massdelete", lambda items, **_kwargs: list(items)),
        ("effective_chunk_size", lambda *_args, **_kwargs: 100),
        ("load_blackbox_keys", lambda *_args, **_kwargs: set()),
    ):
        monkeypatch.setattr(twoway, name, val)
    failed: list[tuple[str, list[str]]] = []
    handled: list[tuple[str, list[str]]] = []
    baseline: list[list[str]] = []
    resolve = twoway.resolve_baseline_writes
    monkeypatch.setattr(twoway, "record_attempts", lambda dst, _feature, keys, **_kw: failed.append((dst, list(keys))) or {"ok": True, "count": 0})
    monkeypatch.setattr(twoway, "record_success", lambda dst, _feature, keys, **_kw: handled.append((dst, list(keys))) or {"ok": True, "count": 0})
    monkeypatch.setattr(twoway, "resolve_baseline_writes", lambda keys, *args, **kwargs: baseline.append(sorted(keys)) or resolve(keys, *args, **kwargs))

    older = _movie("1", year=2016, progress_ms=3_000_000, duration_ms=6_000_000, progress_at="2026-07-27T21:00:00Z")
    newer = {**older, "progress_ms": 4_200_000, "progress_at": "2026-07-28T21:00:00Z"}
    key = canonical_key(older)
    monkeypatch.setattr(twoway, "build_snapshots_for_feature", lambda **_kwargs: {"KODI": {key: older}, "TRAKT": {key: newer}})
    kodi, trakt = _SkippingOps(), _SkippingOps()
    ctx = SimpleNamespace(
        config={"sync": {"include_observed_deletes": False, "blackbox": {"enabled": False}}, "runtime": {}},
        providers={"KODI": kodi, "TRAKT": trakt},
        emit=lambda *_args, **_kwargs: None,
        emit_info=lambda *_args, **_kwargs: None,
        dbg=lambda *_args, **_kwargs: None,
        dry_run=False,
        snap_cache={},
        snap_ttl_sec=0,
        state_store=_StateStore(),
        stats_manual_blocked=0,
        apply_chunk_pause_ms=0,
    )

    result = twoway._two_way_sync(ctx, "KODI", "TRAKT", feature="progress", fcfg={}, health_map={})

    assert len(kodi.added) == 1 and trakt.added == []
    assert failed == []
    assert handled == [("KODI", [key])]
    assert baseline == [[]]
    assert result["unresolved"] == 0 and result["errors"] == 0
