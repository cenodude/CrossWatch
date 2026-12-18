# tests/test_status_conflict_default_migration.py
# CrossWatch - Upgrade migration of status conflict policy to source wins
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import pytest

from cw_platform import config_base


def pair(pid, conflict, mode="one-way"):
    return {"id": pid, "mode": mode, "source": "CROSSWATCH", "target": "MDBLIST",
            "status_mapping": {"version": 1, "conflict": conflict, "directions": {}}}


def conflicts(cfg):
    return [p.get("status_mapping", {}).get("conflict") for p in cfg["pairs"]]


def test_upgrade_moves_one_way_leave_unchanged_to_source_wins():
    old = {"version": "0.16.5", "pairs": [pair("p1", "leave_unchanged"), pair("p2", "leave_unchanged", "two-way"),
                                         pair("p3", "prefer_a"), {"id": "p4", "mode": "one-way"}]}
    migrated, applied = config_base.apply_migration_overrides(old)
    assert conflicts(migrated) == ["prefer_a", "leave_unchanged", "prefer_a", None]
    assert [path for path in applied if "status_mapping" in path] == ["pairs.p1.status_mapping.conflict"]
    assert old["pairs"][0]["status_mapping"]["conflict"] == "leave_unchanged"


@pytest.mark.parametrize("cfg", [
    {"version": "0.16.6-dev"},
    {"version": "v0.16.4"},
    {},
    {"version": "0.16.7", "ui": {"_pending_upgrade_from_version": "0.16.5"}},
])
def test_upgrade_from_before_source_wins_default_migrates(cfg):
    migrated, _ = config_base.apply_migration_overrides({**cfg, "pairs": [pair("p1", "leave_unchanged")]})
    assert conflicts(migrated) == ["prefer_a"]


@pytest.mark.parametrize("cfg", [
    {"version": "0.16.6"},
    {"version": "0.16.7"},
    {"version": "0.16.7", "ui": {"_pending_upgrade_from_version": "0.16.6"}},
])
def test_upgrade_keeps_a_choice_made_on_the_source_wins_default(cfg):
    migrated, applied = config_base.apply_migration_overrides({**cfg, "pairs": [pair("p1", "leave_unchanged")]})
    assert conflicts(migrated) == ["leave_unchanged"]
    assert not [path for path in applied if "status_mapping" in path]
