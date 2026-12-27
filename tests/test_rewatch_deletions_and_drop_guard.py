# tests/test_rewatch_deletions_and_drop_guard.py
# CrossWatch - Rewatch deletions with different play times and drop guard without provider change times
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from cw_platform.history_events import history_sync_key
from cw_platform.id_map import canonical_key
from cw_platform.orchestrator import Orchestrator
from cw_platform.orchestrator._interactive import InteractivePlan
from cw_platform.orchestrator._snapshots import coerce_suspect_snapshot
from test_orchestrator_dry_run_no_side_effects import _install

START = datetime(2026, 9, 12, 14, 47, 58, tzinfo=timezone.utc)


class Ops:
    def __init__(self, name: str, feature: str, items: Iterable[Mapping[str, Any]], *, rewatches: bool = False,
                 history: Mapping[str, Any] | None = None) -> None:
        self.provider, self.feature, self.rewatches = name, feature, rewatches
        self.extra = dict(history or {})
        self.index = {self.key(item): dict(item) for item in items}
        self.added: list[dict[str, Any]] = []
        self.removed: list[dict[str, Any]] = []
        self.fail_removes = False

    def key(self, item: Mapping[str, Any]) -> str:
        return history_sync_key(item, event_mode=self.rewatches) if self.feature == "history" else canonical_key(item)

    def name(self) -> str:
        return self.provider

    label = name

    def features(self) -> Mapping[str, bool]:
        return {self.feature: True}

    def capabilities(self) -> Mapping[str, Any]:
        history = {"rewatches": {"read": True, "write": True}} if self.rewatches else {}
        return {"features": self.features(), "index_semantics": "present", "history": {**history, **self.extra}}

    def is_configured(self, _cfg: Mapping[str, Any]) -> bool:
        return True

    def health(self, _cfg: Mapping[str, Any], **_: Any) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": self.features(), "api": {}}

    def build_index(self, _cfg: Mapping[str, Any], *, feature: str) -> dict[str, dict[str, Any]]:
        return deepcopy(self.index)

    def add(self, _cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        batch = [dict(item) for item in items]
        if not dry_run:
            self.added += batch
            self.index.update({self.key(item): item for item in batch})
        return {"ok": True, "count": len(batch), "confirmed_keys": [self.key(item) for item in batch]}

    def remove(self, _cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        batch = [dict(item) for item in items]
        if self.fail_removes:
            raise RuntimeError("remove failed")
        if not dry_run:
            self.removed += batch
            for item in batch:
                self.index.pop(self.key(item), None)
        return {"ok": True, "count": len(batch), "confirmed_keys": [self.key(item) for item in batch]}


def play(number: int, offset: int, kind: str = "movie", ids: tuple[str, ...] = ("tmdb", "imdb")) -> dict[str, Any]:
    shared = {name: value for name, value in {"tmdb": str(500 + number), "imdb": f"tt{7000000 + number}"}.items() if name in ids}
    row: dict[str, Any] = {"type": kind, "title": f"Title {number}", "ids": shared,
                           "watched_at": (START + timedelta(seconds=offset)).strftime("%Y-%m-%dT%H:%M:%SZ")}
    if kind == "episode":
        row.update(ids={}, show_ids=shared, season=1, episode=2)
    return row


def config(feature: str, mode: str = "two-way", *, rewatches: bool = False, remove: bool = True, **sync: Any) -> dict[str, Any]:
    options: dict[str, Any] = {"enable": True, "add": True, "remove": remove}
    if feature == "history":
        options["rewatches"] = rewatches
    return {
        "runtime": {"debug": False, "snapshot_ttl_sec": 0, "apply_chunk_size": 0, "apply_chunk_pause_ms": 0},
        "sync": {"dry_run": False, "enable_add": True, "enable_remove": True, "include_observed_deletes": True, "tombstone_ttl_days": 1, **sync},
        "pairs": [{"id": "p1", "enabled": True, "source": "SRC", "target": "DST", "mode": mode, "features": {feature: options}}],
    }


def rewatch_pair(config_base: Any, monkeypatch: pytest.MonkeyPatch, source: list[dict[str, Any]], target: list[dict[str, Any]],
                 rewatches: bool = True, **history: Any) -> tuple[Ops, Ops]:
    src = Ops("SRC", "history", source, rewatches=rewatches, history=history)
    dst = Ops("DST", "history", target, rewatches=rewatches, history=history)
    _install(monkeypatch, src, dst, config_base / ".cw_state")  # type: ignore[arg-type]
    return src, dst


def times(ops: Ops) -> list[int]:
    return sorted(int((datetime.fromisoformat(row["watched_at"].replace("Z", "+00:00")) - START).total_seconds()) for row in ops.index.values())


@pytest.mark.parametrize("side", ["SRC", "DST"])
@pytest.mark.parametrize("rewatches,kind,gap,lean", [
    (True, "movie", 0, False), (True, "movie", 30, False), (True, "episode", 30, False), (True, "movie", 600, False),
    (True, "movie", 0, True), (True, "episode", 30, True), (False, "movie", 30, False), (False, "episode", 30, True),
])
def test_deleted_play_is_removed_from_the_other_side(config_base, monkeypatch, rewatches, side, kind, gap, lean):
    ids = ("imdb",) if lean else ("tmdb", "imdb")
    src, dst = rewatch_pair(config_base, monkeypatch, [play(n, n * 90000, kind) for n in range(3)],
                            [play(n, n * 90000 + gap, kind, ids) for n in range(3)], rewatches)
    cfg = config("history", rewatches=rewatches)
    Orchestrator(cfg).run()
    assert not (src.added or dst.added or src.removed or dst.removed)

    own, other = (src, dst) if side == "SRC" else (dst, src)
    own.index = {key: row for key, row in own.index.items() if row["title"] != "Title 1"}
    for _ in range(3):
        Orchestrator(cfg).run()

    assert {row["title"] for row in src.index.values()} == {row["title"] for row in dst.index.values()} == {"Title 0", "Title 2"}
    assert [row["title"] for row in other.removed] == ["Title 1"]
    assert not (own.removed or src.added or dst.added)


def test_only_the_deleted_play_of_a_title_is_removed(config_base, monkeypatch):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(1, 0), play(1, 400), play(1, 90000)], [play(1, 30), play(1, 430), play(1, 90030)])
    cfg = config("history", rewatches=True)
    Orchestrator(cfg).run()

    dst.index.pop(dst.key(play(1, 430)))
    for _ in range(2):
        Orchestrator(cfg).run()

    assert times(src) == [0, 90000]
    assert times(dst) == [30, 90030]
    assert not (src.added or dst.added)


def test_new_play_close_to_a_deleted_one_is_kept_and_sent(config_base, monkeypatch):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(1, 0)], [play(1, 30)])
    cfg = config("history", rewatches=True)
    Orchestrator(cfg).run()

    dst.index.clear()
    src.index[src.key(play(1, 200))] = play(1, 200)
    for _ in range(2):
        Orchestrator(cfg).run()

    assert times(src) == times(dst) == [200]


def test_new_play_after_both_sides_deleted_the_old_one_is_kept(config_base, monkeypatch):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(1, 0)], [play(1, 30)])
    cfg = config("history", rewatches=True)
    Orchestrator(cfg).run()

    dst.index.clear()
    src.index = {src.key(play(1, 200)): play(1, 200)}
    for _ in range(2):
        Orchestrator(cfg).run()

    assert times(src) == times(dst) == [200]


def test_play_outside_the_time_window_is_a_separate_play(config_base, monkeypatch):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(1, 0)], [play(1, 601)])
    cfg = config("history", rewatches=True)
    Orchestrator(cfg).run()
    assert times(src) == times(dst) == [0, 601]

    dst.index.pop(dst.key(play(1, 601)))
    for _ in range(2):
        Orchestrator(cfg).run()

    assert times(src) == times(dst) == [0]


def test_corrected_date_replaces_the_old_play_on_the_other_side(config_base, monkeypatch):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(1, 0)], [play(1, 30)])
    cfg = config("history", rewatches=True)
    Orchestrator(cfg).run()

    dst.index = {dst.key(play(1, 500000)): play(1, 500000)}
    for _ in range(3):
        Orchestrator(cfg).run()

    assert times(src) == times(dst) == [500000]


@pytest.mark.parametrize("blocked_by", ["failure", "mass_delete"])
def test_deleted_play_stays_away_when_the_removal_did_not_happen_yet(config_base, monkeypatch, blocked_by):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(n, n * 90000) for n in range(3)], [play(n, n * 90000 + 30) for n in range(3)])
    Orchestrator(config("history", rewatches=True)).run()

    dst.index.pop(dst.key(play(1, 90030)))
    src.fail_removes = blocked_by == "failure"
    held = config("history", rewatches=True, allow_mass_delete=blocked_by != "mass_delete")
    for _ in range(2):
        try:
            Orchestrator(held).run()
        except RuntimeError:
            pass
    assert len(src.index) == 3
    assert len(dst.index) == 2 and not dst.added

    src.fail_removes = False
    Orchestrator(config("history", rewatches=True)).run()
    assert len(src.index) == len(dst.index) == 2
    assert not (src.added or dst.added)


@pytest.mark.parametrize("option", ["feature_remove", "observed", "drop_guard"])
def test_safety_settings_still_stop_the_removal(config_base, monkeypatch, option):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(n, n * 90000) for n in range(25)], [play(n, n * 90000 + 30) for n in range(25)])
    Orchestrator(config("history", rewatches=True)).run()

    dst.index.clear()
    sync: dict[str, Any] = {"observed": {"include_observed_deletes": False}, "drop_guard": {"drop_guard": True}}.get(option, {})
    Orchestrator(config("history", rewatches=True, remove=option != "feature_remove", **sync)).run()

    assert len(src.index) == 25
    assert not src.removed


def test_preview_and_dry_run_show_the_removal_without_changing_anything(config_base, monkeypatch):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(n, n * 90000) for n in range(3)], [play(n, n * 90000 + 30) for n in range(3)])
    cfg = config("history", rewatches=True)
    Orchestrator(cfg).run()
    dst.index.pop(dst.key(play(1, 90030)))

    plan = InteractivePlan()
    Orchestrator(cfg, interactive=plan).run(dry_run=True, write_state_json=False)
    assert [(row["operation"], row["provider"]) for row in plan.rows.values()] == [("remove", "SRC")]
    Orchestrator(cfg).run(dry_run=True, write_state_json=False)
    assert len(src.index) == 3 and len(dst.index) == 2

    Orchestrator(cfg).run()
    assert len(src.index) == len(dst.index) == 2


def test_deleted_play_is_removed_after_a_dry_run_saw_it_first(config_base, monkeypatch):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(n, n * 90000) for n in range(3)], [play(n, n * 90000 + 30) for n in range(3)])
    cfg = config("history", rewatches=True)
    Orchestrator(cfg).run()
    dst.index.pop(dst.key(play(1, 90030)))

    Orchestrator(config("history", rewatches=True, dry_run=True)).run()
    assert len(src.index) == 3 and len(dst.index) == 2

    Orchestrator(cfg).run()
    assert len(src.index) == len(dst.index) == 2
    assert not (src.added or dst.added)


@pytest.mark.parametrize("gap", [0, 30])
@pytest.mark.parametrize("side", ["SRC", "DST"])
def test_removal_left_unticked_in_the_review_is_offered_again(config_base, monkeypatch, gap, side):
    src, dst = rewatch_pair(config_base, monkeypatch, [play(n, n * 90000) for n in range(3)], [play(n, n * 90000 + gap) for n in range(3)])
    cfg = config("history", rewatches=True)
    Orchestrator(cfg).run()
    own, other = (src, dst) if side == "SRC" else (dst, src)
    own.index = {key: row for key, row in own.index.items() if row["title"] != "Title 1"}

    for _ in range(2):
        preview = InteractivePlan()
        Orchestrator(cfg, interactive=preview).run(dry_run=True, write_state_json=False)
        assert [(row["operation"], row["provider"]) for row in preview.rows.values()] == [("remove", other.provider)]
        Orchestrator(cfg, interactive=InteractivePlan(preview=False)).run()
        assert (len(own.index), len(other.index)) == (2, 3)

    Orchestrator(cfg).run()
    assert len(src.index) == len(dst.index) == 2
    assert not (src.added or dst.added)


def titles(count: int, feature: str) -> list[dict[str, Any]]:
    field = {"collection": "collected_at", "history": "watched_at", "watchlist": "listed_at"}[feature]
    return [{"type": "movie", "title": f"Title {n}", "ids": {"tmdb": str(500 + n)}, field: "2026-09-12T14:47:58Z"} for n in range(count)]


@pytest.mark.parametrize("feature,mode", [("collection", "one-way"), ("history", "one-way"), ("history", "two-way"), ("watchlist", "two-way")])
@pytest.mark.parametrize("left", [0, 3])
def test_drop_guard_holds_a_sudden_drop_without_change_times(config_base, monkeypatch, feature, mode, left):
    src, dst = Ops("SRC", feature, titles(30, feature)), Ops("DST", feature, titles(400, feature) if mode == "one-way" else titles(30, feature))
    _install(monkeypatch, src, dst, config_base / ".cw_state")  # type: ignore[arg-type]
    cfg = config(feature, mode, drop_guard=True, allow_mass_delete=False)
    Orchestrator(cfg).run()
    full, before = deepcopy(src.index), len(dst.index)

    src.index = dict(list(full.items())[:left])
    for _ in range(3):
        Orchestrator(cfg).run()
    assert len(dst.index) == before and not dst.removed

    src.index = full
    Orchestrator(cfg).run()
    assert len(dst.index) == before and not dst.removed


@pytest.mark.parametrize("feature", ["collection", "history"])
def test_drop_guard_still_refills_an_emptied_one_way_target(config_base, monkeypatch, feature):
    src, dst = Ops("SRC", feature, titles(30, feature)), Ops("DST", feature, titles(30, feature))
    _install(monkeypatch, src, dst, config_base / ".cw_state")  # type: ignore[arg-type]
    cfg = config(feature, "one-way", drop_guard=True, allow_mass_delete=False)
    Orchestrator(cfg).run()

    dst.index.clear()
    Orchestrator(cfg).run()

    assert len(src.index) == len(dst.index) == 30


def test_drop_guard_lets_a_normal_removal_through(config_base, monkeypatch):
    src, dst = Ops("SRC", "collection", titles(30, "collection")), Ops("DST", "collection", titles(30, "collection"))
    _install(monkeypatch, src, dst, config_base / ".cw_state")  # type: ignore[arg-type]
    cfg = config("collection", "one-way", drop_guard=True, allow_mass_delete=False)
    Orchestrator(cfg).run()

    src.index.pop("tmdb:500")
    Orchestrator(cfg).run()

    assert len(dst.index) == 29


@pytest.mark.parametrize("before,now,held", [
    (None, None, True), ("", "", True), ("2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z", True), ("2026-01-01T00:00:00Z", None, True),
    ("2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", False), (None, "2026-01-02T00:00:00Z", False), ("first", "second", False),
])
def test_drop_guard_uses_change_times_when_the_provider_has_them(before, now, held):
    previous = {str(n): {"title": str(n)} for n in range(30)}
    items, suspect, _ = coerce_suspect_snapshot(
        provider="SRC", ops=Ops("SRC", "collection", []), prev_idx=previous, cur_idx={}, feature="collection",  # type: ignore[arg-type]
        suspect_min_prev=20, suspect_shrink_ratio=0.1, emit=lambda *_a, **_k: None, emit_info=lambda *_a: None, prev_cp=before, now_cp=now,
    )
    assert suspect is held
    assert len(items) == (30 if held else 0)
