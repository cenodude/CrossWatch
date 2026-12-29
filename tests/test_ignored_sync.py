# tests/test_ignored_sync.py
# CrossWatch - Tests that a sync leaves ignored items alone and that an undo never deletes
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from cw_platform.history_events import history_sync_key
from cw_platform.id_map import canonical_key
from cw_platform.ignored_items import ITEM, SHOW, WATCH
from cw_platform.local_db import ignored_items as store
from cw_platform.orchestrator._interactive import InteractivePlan
from cw_platform.orchestrator.facade import Orchestrator
from services.ignored_items import ignore, undo

HEAT = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}}
RAN = {"type": "movie", "title": "Ran", "year": 1985, "ids": {"tmdb": "11645"}}
MODES = pytest.mark.parametrize("mode", ["one-way", "two-way"])


class Ops:
    def __init__(self, provider: str, *items: dict[str, Any], features: tuple[str, ...] = ("watchlist", "history", "ratings"), semantics: str = "present") -> None:
        self.provider, self.supported, self.semantics = provider, features, semantics
        self.items = [dict(item) for item in items]
        self.calls: list[tuple[str, str]] = []

    def key(self, item: Any, feature: str) -> str:
        return history_sync_key(item, event_mode=self.events) if feature == "history" else canonical_key(item)

    events = False

    def name(self) -> str:
        return self.provider

    label = name

    def features(self) -> dict[str, bool]:
        return dict.fromkeys(self.supported, True)

    def capabilities(self) -> dict[str, Any]:
        return {"bidirectional": True, "provides_ids": True, "index_semantics": self.semantics, "observed_deletes": True}

    def is_configured(self, _cfg: Any) -> bool:
        return True

    def health(self, _cfg: Any, **_kw: Any) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": self.features()}

    def activities(self, _cfg: Any) -> dict[str, Any]:
        return {}

    def build_index(self, _cfg: Any, *, feature: str) -> dict[str, Any]:
        return {self.key(item, feature): dict(item) for item in self.items}

    def add(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        keys = [self.key(item, feature) for item in items]
        self.calls += [("add", item.get("title") or canonical_key(item)) for item in items]
        self.items = [item for item in self.items if self.key(item, feature) not in keys] + [dict(item) for item in items]
        return {"ok": True, "count": len(keys), "confirmed_keys": keys, "unresolved": []}

    def remove(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        keys = [self.key(item, feature) for item in items]
        self.calls += [("remove", item.get("title") or canonical_key(item)) for item in items]
        self.items = [item for item in self.items if self.key(item, feature) not in keys]
        return {"ok": True, "count": len(keys), "confirmed_keys": keys, "unresolved": []}

    def titles(self) -> set[str]:
        return {str(item["title"]) for item in self.items}


class World:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, base: Any, left: Ops, right: Ops, mode: str, feature: str = "watchlist", **options: Any) -> None:
        self.base, self.left, self.right, self.feature = base, left, right, feature
        monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {left.provider: left, right.provider: right})
        monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda _cfg, _name: True)
        monkeypatch.setattr("cw_platform.orchestrator._pairs.record_health", lambda *_a, **_k: None)
        pair = {"id": "p1", "enabled": True, "source": left.provider, "target": right.provider, "mode": mode, "feature": feature,
                "features": {feature: {"enable": True, "add": True, "remove": True, **options}}}
        self.cfg: dict[str, Any] = {"runtime": {"snapshot_ttl_sec": 0}, "pairs": [pair],
                                    "sync": {"enable_add": True, "enable_remove": True, "include_observed_deletes": True, "allow_mass_delete": True}}
        self.lines: list[Any] = []

    def sync(self, plan: InteractivePlan | None = None) -> dict[str, Any]:
        preview = bool(plan and plan.preview)
        self.lines = []
        self.left.calls.clear()
        self.right.calls.clear()
        return Orchestrator(self.cfg, interactive=plan).run(dry_run=preview, pair_scope_ids=["p1"], write_state_json=not preview, progress=self.lines.append)

    def ignore(self, item: dict[str, Any], kind: str = ITEM, **options: Any) -> dict[str, Any]:
        return ignore(self.base, [(item, {"kind": kind, "provider": self.right.provider, "pair_id": "p1", **options})])

    def undo(self, found: dict[str, Any]) -> None:
        assert undo(self.base, self.cfg, batch=found["batch"])


@MODES
def test_an_ignored_title_is_not_added_until_the_undo(config_base, monkeypatch, mode) -> None:
    world = World(monkeypatch, config_base, Ops("CROSSWATCH", HEAT, RAN), Ops("SIMKL"), mode)
    found = world.ignore(HEAT)
    for _ in range(2):
        result = world.sync()
        assert not result.get("unresolved") and not result.get("blocked")
    assert world.right.titles() == {"Ran"} and world.left.titles() == {"Heat", "Ran"}
    world.undo(found)
    world.sync()
    assert world.right.titles() == {"Heat", "Ran"} and world.left.titles() == {"Heat", "Ran"}


@pytest.mark.parametrize("semantics", ["present", "delta"])
@pytest.mark.parametrize("synced_between", [False, True])
@MODES
def test_a_title_deleted_while_ignored_is_never_deleted_after_the_undo(config_base, monkeypatch, mode, synced_between, semantics) -> None:
    world = World(monkeypatch, config_base, Ops("CROSSWATCH", HEAT, RAN, semantics=semantics), Ops("SIMKL", HEAT, RAN), mode)
    world.sync()
    found = world.ignore(HEAT)
    world.left.items = [item for item in world.left.items if item["title"] != "Heat"]
    if synced_between:
        world.sync()
        world.sync()
        assert world.right.titles() == {"Heat", "Ran"} and not world.left.calls and not world.right.calls
    world.undo(found)
    for _ in range(3):
        world.sync()
        assert "Heat" in world.right.titles() and not world.right.calls
    assert world.left.titles() == ({"Heat", "Ran"} if mode == "two-way" else {"Ran"})
    assert store.get_conn(config_base).execute("SELECT COUNT(*) FROM ignored_releases WHERE feature='watchlist'").fetchone()[0] == 0


def test_a_delete_seen_before_the_ignore_is_forgotten_by_the_undo(config_base, monkeypatch) -> None:
    world = World(monkeypatch, config_base, Ops("CROSSWATCH", HEAT, RAN), Ops("SIMKL", HEAT, RAN), "two-way")
    world.sync()
    keep, world.right.remove = world.right.remove, lambda *_a, **_k: {"ok": False, "count": 0, "confirmed_keys": [], "unresolved": []}
    world.left.items = [item for item in world.left.items if item["title"] != "Heat"]
    world.sync()
    world.right.remove = keep
    found = world.ignore(HEAT)
    world.sync()
    world.undo(found)
    world.sync()
    world.sync()
    assert world.left.titles() == world.right.titles() == {"Heat", "Ran"}


def test_deletes_of_other_titles_still_sync(config_base, monkeypatch) -> None:
    world = World(monkeypatch, config_base, Ops("CROSSWATCH", HEAT, RAN), Ops("SIMKL", HEAT, RAN), "two-way")
    world.sync()
    found = world.ignore(HEAT)
    world.left.items = []
    world.sync()
    assert world.right.titles() == {"Heat"}
    world.undo(found)
    world.sync()
    assert world.left.titles() == world.right.titles() == {"Heat"}


def _episode(number: int, when: str) -> dict[str, Any]:
    return {"type": "episode", "title": f"E{number}", "series_title": "Monk", "season": 1, "episode": number, "ids": {},
            "show_ids": {"tmdb": "1695"}, "watched_at": when, "watched": True}


@pytest.mark.parametrize("rewatches", [False, True])
@MODES
def test_history_only_this_watch_and_whole_show(config_base, monkeypatch, mode, rewatches) -> None:
    monkeypatch.setattr(Ops, "events", rewatches)
    one, two = _episode(1, "2026-11-01T20:00:00Z"), _episode(2, "2026-11-02T20:00:00Z")
    world = World(monkeypatch, config_base, Ops("CROSSWATCH", one, two), Ops("SIMKL"), mode, "history", history_rewatches=rewatches)
    found = world.ignore(one, WATCH, feature="history")
    world.sync()
    assert world.right.titles() == {"E2"}
    world.undo(found)
    show = world.ignore(two, SHOW)
    world.left.items.append(_episode(3, "2026-11-03T20:00:00Z"))
    world.sync()
    assert world.right.titles() == {"E2"}
    world.undo(show)
    world.sync()
    assert world.right.titles() == world.left.titles() == {"E1", "E2", "E3"}


@MODES
def test_ratings_leave_an_ignored_title_and_its_conflict_alone(config_base, monkeypatch, mode) -> None:
    left = {**HEAT, "rating": 8, "rated_at": "2026-11-02T20:00:00Z"}
    right = {**HEAT, "rating": 5, "rated_at": "2026-11-01T20:00:00Z"}
    world = World(monkeypatch, config_base, Ops("CROSSWATCH", left), Ops("SIMKL", right), mode, "ratings")
    found = world.ignore(left, feature="ratings")
    plan = InteractivePlan()
    world.sync(plan)
    [row] = plan.rows.values()
    assert (row["result"], row["operation"], row["selectable"], row["ignored_id"]) == ("ignored", "update", False, store.find(config_base, batch=found["batch"])[0]["id"])
    assert not plan.conflicts
    world.sync()
    assert world.right.items[0]["rating"] == 5
    world.undo(found)
    world.sync()
    assert world.right.items[0]["rating"] == 8


def test_an_account_rule_covers_only_pairs_with_that_account(config_base, monkeypatch) -> None:
    world = World(monkeypatch, config_base, Ops("CROSSWATCH", HEAT, RAN), Ops("SIMKL"), "one-way")
    world.ignore(HEAT, pair_id="", provider="TRAKT")
    world.ignore(RAN, pair_id="")
    world.sync()
    assert world.right.titles() == {"Heat"}


def test_the_log_and_events_name_an_ignored_title_once(config_base, monkeypatch) -> None:
    world = World(monkeypatch, config_base, Ops("CROSSWATCH", HEAT), Ops("SIMKL"), "one-way")
    world.ignore(HEAT)
    for named in (True, False):
        world.sync()
        text = "\n".join(str(line) for line in world.lines)
        assert "1 ignored item left unchanged" in text
        assert ("ignored:skipped" in text) is named
