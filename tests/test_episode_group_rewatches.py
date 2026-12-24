# tests/test_episode_group_rewatches.py
# CrossWatch - Episode groups and shifts as rules on History rewatch pairs
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import pytest

from cw_platform.history_events import history_event_key
from cw_platform.local_db import manual_policy
from test_mapping_blocks import rewatch_sync
from test_mapping_scopes import editor_client

PILOT = 1419804660


def play(episode, epoch, show=None, **extra):
    row = dict(type="episode", series_title="Monk", show_ids=show or {"tmdb": "1695"}, season=1, episode=episode,
               watched_at=epoch, **extra)
    return history_event_key(row), row


def member(episode, show=None):
    return dict(type="episode", title="Monk", show_ids=show or {"tmdb": "1695"}, season=1, episode=episode)


def rule(rule_id, source, target, show=None):
    return dict(id=rule_id, name=f"Monk {rule_id}", scrobble=False,
                source=dict(provider="SRC", instance="default", episodes=[member(n) for n in source]),
                target=dict(provider="DST", instance="default", episodes=[member(n, show) for n in target]))


def save_rules(config_base, *rules):
    def apply(policy):
        node = policy.setdefault("pairs", {}).setdefault("p1", {"version": 1, "providers": {}})
        node["episode_groups"] = list(rules)
    manual_policy.update_policy(config_base, apply)


def planned(rows):
    return sorted((row["operation"], row["item"]["episode"], row["item"].get("watched_at")) for row in rows)


@pytest.fixture
def pair(config_base, monkeypatch, editor_client):
    _, _, cfg = editor_client

    def run(source, target, *, mode="one-way"):
        return list(rewatch_sync(config_base, monkeypatch, cfg, mode, source, target))
    return run


@pytest.fixture
def live_pair(config_base, monkeypatch, editor_client):
    from cw_platform.local_db import state as database
    from cw_platform.orchestrator import Orchestrator
    from cw_platform.pair_scope import pair_feature_scope
    from test_orchestrator_dry_run_no_side_effects import FakeOps, _install

    class HistoryOps(FakeOps):
        removed: list = []

        def features(self):
            return {"history": True}

        def capabilities(self):
            return {"features": {"history": True}, "index_semantics": "present",
                    "history": {"rewatches": {"read": True, "write": True}}}

        def health(self, cfg, **_):
            return {"ok": True, "status": "ok", "features": {"history": True}, "api": {}}

        def add(self, cfg, items, *, feature, dry_run=False):
            batch = [dict(item) for item in items]
            self.add_calls.append(batch)
            for item in batch:
                self.index[history_event_key(item, item.get("_cw_event_key"))] = item
            return {"ok": True, "count": len(batch)}

        def remove(self, cfg, items, *, feature, dry_run=False):
            batch = [dict(item) for item in items]
            self.removed = [*self.removed, *batch]
            for item in batch:
                self.index.pop(history_event_key(item, item.get("_cw_event_key")), None)
            return {"ok": True, "count": len(batch)}

    _, _, cfg = editor_client
    source, target = HistoryOps("SRC", {}), HistoryOps("DST", {})
    _install(monkeypatch, source, target, config_base / ".cw_state")
    cfg["sync"]["enable_remove"] = True
    cfg["pairs"][0].update(mode="one-way", feature="history",
                           features={"history": {"enable": True, "add": True, "remove": True, "rewatches": True}})

    def run():
        target.add_calls.clear()
        assert Orchestrator(cfg).run(dry_run=False, pair_scope_ids=["p1"])["ok"]
        return [item for batch in target.add_calls for item in batch]

    def baseline(provider):
        loaded = database.load_pair_state(config_base, pair_feature_scope(cfg, cfg["pairs"][0], "history", 1), {"history"})
        return set(((loaded["providers"].get(provider) or {}).get("history") or {}).get("baseline", {}).get("items") or {})

    return source, target, run, baseline


def test_real_run_keeps_native_source_keys_and_sends_once(config_base, live_pair):
    source, target, run, baseline = live_pair
    save_rules(config_base, rule("pilot", [1], [1, 2]))
    first, second = play(1, PILOT), play(1, PILOT + 86400)
    source.index.update([first, second])

    assert sorted((item["episode"], item["watched_at"]) for item in run()) == [(1, PILOT), (1, PILOT + 86400), (2, PILOT), (2, PILOT + 86400)]
    assert baseline("SRC") == {first[0], second[0]}
    assert run() == []

    del source.index[second[0]]
    assert run() == []
    assert sorted((item["episode"], int(item["watched_at"])) for item in target.removed) == [(1, PILOT + 86400), (2, PILOT + 86400)]
    assert baseline("SRC") == {first[0]}



def test_one_play_under_two_keys_does_not_leave_its_translation_in_the_source_baseline(config_base, live_pair):
    source, _, run, baseline = live_pair
    save_rules(config_base, rule("e5", [5], [6]))
    key, row = play(5, PILOT, show={"tmdb": "1695", "imdb": "tt0312172"})
    alias = key.replace("tmdb:1695", "imdb:tt0312172")
    source.index.update({key: row, alias: dict(row)})

    run()

    assert baseline("SRC") == {key, alias}

def test_dated_block_on_a_native_play_is_not_translated(config_base, pair):
    save_rules(config_base, rule("e3", [3], [4]))
    blocked, kept = play(3, PILOT), play(3, PILOT + 86400)

    def apply(policy):
        node = policy["pairs"]["p1"]["providers"].setdefault("SRC", {}).setdefault("history", {})
        node["blocks"] = [blocked[0]]
    manual_policy.update_policy(config_base, apply)

    assert planned(pair(dict([blocked, kept]), {})) == [("add", 4, PILOT + 86400)]


def test_dated_block_on_a_grouped_play_is_not_removed_from_the_target_in_mirror_mode(config_base, live_pair, editor_client):
    source, target, run, _ = live_pair
    editor_client[2]["pairs"][0]["features"]["history"]["remove_mode"] = "mirror"
    save_rules(config_base, rule("e3", [3], [4]))
    blocked, kept = play(3, PILOT), play(3, PILOT + 86400)
    source.index.update([blocked, kept])

    assert [(item["episode"], item["watched_at"]) for item in run()] == [(4, PILOT), (4, PILOT + 86400)]

    def apply(policy):
        node = policy["pairs"]["p1"]["providers"].setdefault("SRC", {}).setdefault("history", {})
        node["blocks"] = [blocked[0]]
    manual_policy.update_policy(config_base, apply)

    assert run() == []
    assert target.removed == []


def test_combined_play_becomes_one_play_per_part(config_base, pair):
    save_rules(config_base, rule("pilot", [1], [1, 2]))
    source = dict([play(1, PILOT), play(1, PILOT + 86400)])

    rows = pair(source, {})

    assert planned(rows) == [("add", 1, PILOT), ("add", 1, PILOT + 86400), ("add", 2, PILOT), ("add", 2, PILOT + 86400)]
    assert all(row["item"]["show_ids"] == {"tmdb": "1695"} and not row["item"].get("ids") for row in rows)


def test_parts_already_on_the_target_are_not_sent_again(config_base, pair):
    save_rules(config_base, rule("pilot", [1], [1, 2]))
    source = dict([play(1, PILOT), play(1, PILOT + 86400)])
    target = dict([play(1, PILOT), play(2, PILOT + 60), play(1, PILOT + 86400), play(2, PILOT + 86400)])

    assert pair(source, target) == []


def test_shift_applies_to_later_viewings(config_base, pair):
    save_rules(config_base, rule("e3", [3], [4]))
    source = dict([play(3, PILOT), play(3, PILOT + 7 * 86400)])
    target = dict([play(4, PILOT)])

    assert planned(pair(source, target)) == [("add", 4, PILOT + 7 * 86400)]


def test_ordinary_episodes_still_sync_and_cannot_write_into_a_grouped_part(config_base, pair):
    save_rules(config_base, rule("pilot", [1], [1, 2]))
    source = dict([play(1, PILOT), play(2, PILOT + 3000), play(5, PILOT + 6000)])

    assert planned(pair(source, {})) == [("add", 1, PILOT), ("add", 2, PILOT), ("add", 5, PILOT + 6000)]


def test_episode_ids_of_the_source_play_are_not_sent(config_base, pair):
    save_rules(config_base, rule("e3", [3], [4]))
    source = dict([play(3, PILOT, ids={"tmdb": "111", "tvdb": "222"}, title="Mr. Monk Meets Dale the Whale")])

    rows = pair(source, {})

    assert [(row["item"]["episode"], row["item"].get("ids") or {}) for row in rows] == [(4, {})]


def test_same_show_keeps_every_show_id_of_the_source_play(config_base, pair):
    save_rules(config_base, rule("e3", [3], [4]))
    source = dict([play(3, PILOT, show={"tmdb": "1695", "tvdb": "78490", "imdb": "tt0312172"})])

    rows = pair(source, {})

    assert rows[0]["item"]["show_ids"] == {"tmdb": "1695", "tvdb": "78490", "imdb": "tt0312172"}


def test_the_rule_target_show_wins_over_a_conflicting_source_show_id(config_base, pair):
    split = rule("e1", [1], [1], show={"tmdb": "90000", "tvdb": "78490"})
    split["source"]["episodes"] = [member(1, {"tmdb": "1695", "tvdb": "78490"})]
    save_rules(config_base, split)
    source = dict([play(1, PILOT, show={"tmdb": "1695", "tvdb": "78490"})])

    rows = pair(source, {})

    assert rows[0]["item"]["show_ids"] == {"tmdb": "90000", "tvdb": "78490"}


def test_split_source_into_combined_target_stays_blocked(config_base, pair):
    save_rules(config_base, rule("pilot", [1, 2], [1]))
    source = dict([play(1, PILOT), play(2, PILOT + 3000), play(3, PILOT + 6000)])

    assert planned(pair(source, {})) == [("add", 3, PILOT + 6000)]


def test_two_way_rewatch_pairs_keep_groups_blocked(config_base, pair):
    save_rules(config_base, rule("pilot", [1], [1, 2]))
    source = dict([play(1, PILOT), play(3, PILOT + 6000)])

    assert planned(pair(source, {}, mode="two-way")) == [("add", 3, PILOT + 6000)]


def test_shift_rules_have_their_own_limit_next_to_groups():
    from cw_platform.episode_groups import check_group_limits, validate_groups

    shifts = validate_groups([rule(f"s{number}", [number], [number + 1]) for number in range(1, 1202, 2)])
    pairs = [rule(f"g{number}", [number], [number, number + 1]) for number in range(1, 1003, 2)]

    check_group_limits(shifts)
    check_group_limits([*shifts, *pairs[:500]])
    with pytest.raises(ValueError, match="500 episode groups"):
        check_group_limits(pairs)
    with pytest.raises(ValueError, match="5000 shifted episodes"):
        check_group_limits([rule(f"s{number}", [number], [number]) for number in range(1, 5002)])


def test_viewing_corrections_count_as_corrections_of_the_grouped_episode():
    from cw_platform.episode_groups import check_corrections, validate_groups

    key, row = play(5, PILOT)
    fixed = {**row, "episode": 9}
    target = history_event_key(fixed)
    node = {"adds": {"items": {target: fixed}}, "mappings": {target: {"original_key": key}}, "blocks": [key]}
    policy = {"version": 1, "providers": {}, "pairs": {"p1": {"providers": {"SRC": {"history": node}}}}}

    groups = validate_groups([rule("e5", [5], [6])])
    with pytest.raises(ValueError, match="Remove ordinary History corrections"):
        check_corrections(policy, "p1", groups)
    check_corrections(policy, "p1", groups, viewings=False)
