# CrossWatch - unified mapping and block rules
from copy import deepcopy
from typing import Any

import pytest

from cw_platform.id_map import canonical_key
from cw_platform.local_db import manual_policy
from cw_platform.mapping_policy import effective_policy
from cw_platform.orchestrator import Orchestrator
from cw_platform.orchestrator._interactive import InteractivePlan
from test_interactive_sync import item, setup_ops
from test_mapping_scopes import editor_client, save


def rule(key="imdb:tt0000001", pair_id="p1", **extra):
    return dict(provider="SRC", instance="default", feature="watchlist", pair_id=pair_id,
                key=key, blocked=True, **extra)


def test_block_manager_is_scoped_and_unblock_preserves_other_rules(editor_client, config_base):
    client, api, cfg = editor_client
    cfg["pairs"].append({**deepcopy(cfg["pairs"][0]), "id":"p2"})
    for pair in ("", "p1", "p2"):
        assert client.post("/api/editor/mapping-block", json=rule(pair_id=pair)).status_code == 200
    before = manual_policy.fingerprint(config_base)
    for pair in ("shared", "p1", "p2"):
        viewed = client.get("/api/editor/mappings", params=dict(entry_type="block", pair_id=pair, provider="SRC", instance="default", feature="watchlist")).json()
        assert viewed["total"] == 1
        assert viewed["items"][0]["corrected"]["title"] == item(1)["title"]
    assert client.post("/api/editor/mapping-block", json={**rule(), "blocked":False}).status_code == 200
    assert manual_policy.fingerprint(config_base) != before
    policy = api._load_policy()
    assert not policy["pairs"]["p1"]["providers"]["SRC"]["watchlist"]["blocks"]
    assert policy["pairs"]["p2"]["providers"]["SRC"]["watchlist"]["blocks"]
    assert policy["providers"]["SRC"]["watchlist"]["blocks"]


def test_correction_blocks_stay_with_mapping_but_corrected_item_can_be_blocked(editor_client):
    client, api, cfg = editor_client
    save(api, item(1), item(2), "p1")
    assert client.get("/api/editor/mappings?entry_type=block&pair_id=p1").json()["total"] == 0
    assert client.post("/api/editor/mapping-block", json={**rule(), "blocked":False}).status_code == 409
    target = canonical_key(item(2))
    assert client.post("/api/editor/mapping-block", json=rule(target)).status_code == 200
    node = effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["watchlist"]
    assert target in node["blocks"]
    viewed = client.get("/api/editor?source=state&provider=SRC&pair_id=p1").json()
    assert target in viewed["preserved_blocks"]
    assert client.post("/api/editor/mapping-block", json={**rule(target), "blocked":False}).status_code == 200
    node = effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["watchlist"]
    assert target not in node["blocks"]
    assert canonical_key(item(1)) in node["blocks"]
    assert target in node["mappings"]


def test_deliberate_block_inside_a_correction_chain_is_kept_and_can_be_lifted(editor_client):
    client, api, cfg = editor_client
    save(api, item(1), item(2), "p1")
    save(api, item(3), item(1), "p1")
    middle = canonical_key(item(1))
    blocks = lambda: effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["watchlist"]["blocks"]
    saved = lambda: {row["key"]: row["excluded"] for row in client.get("/api/editor/mappings?pair_id=p1").json()["items"]}
    assert middle not in blocks() and canonical_key(item(3)) in blocks()
    assert saved()[middle] is False
    listed = lambda: [row["key"] for row in client.get("/api/editor/mappings?entry_type=block&pair_id=p1").json()["items"]]
    assert listed() == []
    assert client.post("/api/editor/mapping-block", json=rule(middle)).status_code == 200
    assert middle in blocks() and saved()[middle] is True
    assert listed() == [middle]
    exported = client.get("/api/editor/mappings/export").content
    manual_policy.save_policy(api._STATE_BASE, dict(version=1, providers={}, pairs={}))
    upload = lambda: client.post("/api/editor/mappings/import", files={"file": ("rules.json", exported, "application/json")}).json()
    assert upload()["imported"] == 3
    assert middle in blocks() and listed() == [middle]
    assert upload()["imported"] == 0
    assert client.post("/api/editor/mapping-block", json={**rule(middle), "blocked": False}).status_code == 200
    assert middle not in blocks() and saved()[middle] is False and listed() == []
    assert client.post("/api/editor/mapping-block", json={**rule(middle), "blocked": False}).status_code == 409
    identity = {key: value for key, value in rule(middle).items() if key != "blocked"} | {"entry_type": "block"}
    assert client.post("/api/editor/mappings/delete", json=identity).status_code == 409
    assert client.post("/api/editor/mapping-block", json=rule(middle)).status_code == 200
    assert client.post("/api/editor/mappings/delete", json=identity).status_code == 200
    assert middle not in blocks() and listed() == []
    assert middle in api._load_policy()["pairs"]["p1"]["providers"]["SRC"]["watchlist"]["blocks"]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_blocked_correction_is_excluded_in_real_sync(config_base, monkeypatch, editor_client, mode):
    client, api, cfg = editor_client
    setup_ops(config_base, monkeypatch, [item(1)])
    cfg["pairs"][0]["mode"] = mode
    cfg["pairs"].append({**deepcopy(cfg["pairs"][0]), "id":"p2"})
    save(api, item(1), item(2), "p1")

    def planned(pair, result="add"):
        plan = InteractivePlan()
        assert Orchestrator(cfg, interactive=plan).run(dry_run=True, pair_scope_ids=[pair], write_state_json=False)["ok"]
        return [row["item"]["ids"] for row in plan.rows.values() if row["result"] == result]

    assert planned("p1") == [item(2)["ids"]]
    assert client.post("/api/editor/mapping-block", json=rule(canonical_key(item(2)))).status_code == 200
    assert planned("p1") == []
    assert planned("p1", "ignored") == [item(2)["ids"]]
    assert planned("p2") == [item(1)["ids"]]
    assert client.post("/api/editor/mapping-block", json={**rule(canonical_key(item(2))), "blocked":False}).status_code == 200
    assert planned("p1") == [item(2)["ids"]]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_block_survives_a_correction_that_keeps_the_same_key(config_base, monkeypatch, editor_client, mode):
    client, api, cfg = editor_client
    setup_ops(config_base, monkeypatch, [item(1)])
    cfg["pairs"][0]["mode"] = mode
    key = canonical_key(item(1))
    api._save_policy_manual_batch([("watchlist", "SRC", {key: item(1, year=2001)}, [], "default")], pair_id="p1",
        mappings={("watchlist", "SRC", "default"): {key: dict(original_key=key, original=item(1), origin="interactive_sync")}})
    assert client.post("/api/editor/mapping-block", json=rule(key)).status_code == 200
    node = effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["watchlist"]
    assert key in node["blocks"] and key in node["mappings"]
    plan = InteractivePlan()
    assert Orchestrator(cfg, interactive=plan).run(dry_run=True, pair_scope_ids=["p1"], write_state_json=False)["ok"]
    assert [row["result"] for row in plan.rows.values()] == ["ignored"]
    assert client.post("/api/editor/mapping-block", json={**rule(key), "blocked": False}).status_code == 200
    assert key not in effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["watchlist"]["blocks"]


def test_orphan_block_is_listed_and_preserved_when_editor_saves(editor_client):
    client, api, cfg = editor_client
    key = canonical_key(item(99))
    assert client.post("/api/editor/mapping-block", json=rule(key)).status_code == 200
    data = client.get("/api/editor/mappings?entry_type=block&pair_id=p1").json()
    assert data["items"][0]["key"] == key
    assert data["items"][0]["corrected"] is None
    viewed = client.get("/api/editor?source=state&provider=SRC&pair_id=p1").json()
    assert viewed["preserved_blocks"] == [key]
    payload = dict(source="state", provider="SRC", pair_id="p1", kind="watchlist", items={}, blocks=viewed["preserved_blocks"])
    assert client.post("/api/editor", json=payload).status_code == 200
    assert client.get("/api/editor/mappings?entry_type=block&pair_id=p1").json()["total"] == 1


def test_block_updates_reject_foreign_scopes_and_read_only_users(editor_client, monkeypatch):
    from services import editor_mapping
    client, api, cfg = editor_client
    assert client.post("/api/editor/mapping-block", json=rule(pair_id="missing")).status_code == 404
    monkeypatch.setattr(editor_mapping, "request_user", lambda request: {"permissions":{"write":False}})
    assert client.post("/api/editor/mapping-block", json=rule()).status_code == 403
    monkeypatch.setattr(editor_mapping, "request_user", lambda request: None)
    monkeypatch.setattr(editor_mapping, "user_can_access_pair", lambda *args: False)
    assert client.post("/api/editor/mapping-block", json=rule()).status_code == 404
    assert not list(manual_policy.load_policy(api._STATE_BASE).get("pairs", {}))


def test_blocks_list_respects_pair_and_profile_access(editor_client, monkeypatch):
    from cw_platform import access_policy
    client, api, cfg = editor_client
    for pair in ("", "p1"):
        assert client.post("/api/editor/mapping-block", json=rule(pair_id=pair)).status_code == 200
    monkeypatch.setattr(access_policy, "user_can_access_pair", lambda *args: False)
    data = client.get("/api/editor/mappings?entry_type=block").json()
    assert data["total"] == 1 and data["items"][0]["scope"] == "shared"
    monkeypatch.setattr(api, "user_can_access_instance", lambda *args: False)
    data = client.get("/api/editor/mappings?entry_type=block").json()
    assert data["total"] == 0 and data["sources"] == []


def test_select_all_matching_returns_every_rule_and_deletes_them_in_one_save(editor_client):
    client, api, cfg = editor_client
    keys = [f"imdb:tt000000{n}" for n in range(1, 4)]
    for key in keys:
        assert client.post("/api/editor/mapping-block", json=rule(key, pair_id="")).status_code == 200
    params = dict(entry_type="block", provider="SRC", instance="default", feature="watchlist", limit=1)
    picked = client.get("/api/editor/mappings", params={**params, "rules_only": "true"}).json()
    assert picked["total"] == 3 and sorted(row["key"] for row in picked["rules"]) == keys
    gone = {**picked["rules"][0], "key": "imdb:tt0000009"}
    result = client.post("/api/editor/mappings/delete-many", json={"rules": [*picked["rules"], gone]}).json()
    assert (result["deleted"], result["skipped"]) == (3, 1)
    assert client.get("/api/editor/mappings", params=params).json()["total"] == 0


def history_viewing(episode, epoch, **ids) -> tuple[str, dict[str, Any]]:
    from cw_platform.history_events import history_event_key

    row = dict(type="episode", series_title="Monk", show_ids={"tmdb": "1695"}, season=1, episode=episode,
               watched_at=epoch, ids=ids)
    return history_event_key(row), row


def rewatch_sync(config_base, monkeypatch, cfg, mode, source, target):
    from test_orchestrator_dry_run_no_side_effects import FakeOps, _install

    class HistoryOps(FakeOps):
        def features(self):
            return {"history": True}

        def capabilities(self):
            return {"features": {"history": True}, "index_semantics": "present",
                    "history": {"rewatches": {"read": True, "write": True}}}

        def health(self, cfg, **_):
            return {"ok": True, "status": "ok", "features": {"history": True}, "api": {}}

    _install(monkeypatch, HistoryOps("SRC", dict(source)), HistoryOps("DST", dict(target)), config_base / ".cw_state")
    cfg["pairs"][0].update(mode=mode, feature="history",
                           features={"history": {"enable": True, "add": True, "remove": False, "rewatches": True}})
    plan = InteractivePlan()
    assert Orchestrator(cfg, interactive=plan).run(dry_run=True, pair_scope_ids=["p1"], write_state_json=False)["ok"]
    return plan.rows.values()


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_shifted_history_corrections_do_not_propose_the_original_viewings(config_base, monkeypatch, editor_client, mode):
    _, api, cfg = editor_client
    times = {episode: 1419804660 + episode * 3000 for episode in (3, 4, 5)}
    source = dict(history_viewing(episode, epoch) for episode, epoch in times.items())
    target = dict(history_viewing(episode + 1, epoch) for episode, epoch in times.items())
    additions = {canonical_key({**row, "episode": row["episode"] + 1}): {**row, "episode": row["episode"] + 1} for row in source.values()}
    records = {key: dict(original_key=history_viewing(row["episode"] - 1, row["watched_at"])[0], origin="alignment")
               for key, row in additions.items()}
    api._save_policy_manual_batch([("history", "SRC", additions, list(source), "default")], pair_id="p1",
                                  mappings={("history", "SRC", "default"): records})

    assert [row["item"] for row in rewatch_sync(config_base, monkeypatch, cfg, mode, source, target)] == []


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_history_correction_on_the_same_viewing_still_syncs(config_base, monkeypatch, editor_client, mode):
    _, api, cfg = editor_client
    key, row = history_viewing(2, 1700000000, tvdb="111")
    fixed = {**row, "ids": {"tvdb": "222"}, "_cw_rewatch_sync": True}
    api._save_policy_manual_batch([("history", "SRC", {canonical_key(fixed): fixed}, [key], "default")], pair_id="p1",
                                  mappings={("history", "SRC", "default"): {canonical_key(fixed): dict(original_key=key, origin="interactive_sync")}})

    rows = list(rewatch_sync(config_base, monkeypatch, cfg, mode, {key: row}, {}))

    assert [entry["item"]["ids"] for entry in rows] == [{"tvdb": "222"}]
    node = effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["history"]
    assert list(node["mappings"]) == list(node["adds"]["items"])
    assert [record["original_key"] for record in node["mappings"].values()] == [key]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("year", [1966, 2016])
def test_saved_history_correction_is_respected_for_any_watch_date(config_base, monkeypatch, editor_client, mode, year):
    _, api, cfg = editor_client
    wrong, row = history_viewing(2, f"{year}-10-18T12:00:00Z")
    right, fixed = history_viewing(1, f"{year}-10-18T12:00:00Z")
    api._save_policy_manual_batch([("history", "SRC", {right: fixed}, [wrong], "default")], pair_id="p1",
                                  mappings={("history", "SRC", "default"): {right: dict(original_key=wrong, origin="alignment")}})

    assert [entry for entry in rewatch_sync(config_base, monkeypatch, cfg, mode, {wrong: row}, {right: fixed}) if entry["result"] != "ignored"] == []
    planned = list(rewatch_sync(config_base, monkeypatch, cfg, mode, {wrong: row}, {}))
    assert [entry["item"]["episode"] for entry in planned if entry["result"] != "ignored"] == [1]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_block_on_a_watch_before_1970_keeps_the_other_viewing(config_base, monkeypatch, editor_client, mode):
    _, api, cfg = editor_client
    old, first = history_viewing(2, "1966-10-18T12:00:00Z")
    new, again = history_viewing(2, "2016-10-18T12:00:00Z")
    api._save_policy_manual_batch([("history", "SRC", {}, [old], "default")], pair_id="p1")

    planned = list(rewatch_sync(config_base, monkeypatch, cfg, mode, {old: first, new: again}, {}))
    assert {entry["item"]["watched_at"]: entry["result"] for entry in planned} == {"1966-10-18T12:00:00Z": "ignored", "2016-10-18T12:00:00Z": "add"}


def test_block_view_lists_configured_accounts_before_the_first_block(editor_client, monkeypatch):
    from cw_platform import modules_registry, provider_instances

    client, api, cfg = editor_client

    class Ops:
        def __init__(self, name):
            self.name = name

        def is_configured(self, view):
            if self.name == "BROKEN":
                raise RuntimeError("adapter failed")
            return self.name != "EMPTY"

    monkeypatch.setattr(modules_registry, "sync_provider_names", lambda: ["SRC", "DST", "EMPTY", "BROKEN"])
    monkeypatch.setattr(modules_registry, "load_sync_ops", Ops)
    monkeypatch.setattr(provider_instances, "list_instance_ids", lambda cfg, name: ["default", "second"] if name == "SRC" else ["default"])
    listed = lambda **params: [(row["provider"], row["instance"]) for row in client.get("/api/editor/mappings", params=params).json()["sources"]]
    assert listed(entry_type="block") == [("DST", "default"), ("SRC", "default"), ("SRC", "second")]
    assert listed() == []
    assert client.post("/api/editor/mapping-block", json=rule(pair_id="")).status_code == 200
    assert listed(entry_type="block") == [("DST", "default"), ("SRC", "default"), ("SRC", "second")]
    monkeypatch.setattr(api, "user_can_access_instance", lambda cfg, user, provider, instance: (provider, instance) == ("SRC", "second"))
    assert listed(entry_type="block") == [("SRC", "second")]


def test_block_pair_choices_only_offer_pairs_where_the_block_works(editor_client):
    client, api, cfg = editor_client
    cfg["pairs"][0].update(mode="one-way", source="SRC", target="DST")
    base = cfg["pairs"][0]
    cfg["pairs"] += [{**deepcopy(base), "id": "both", "mode": "two-way"},
                     {**deepcopy(base), "id": "other", "source_instance": "second"},
                     {**deepcopy(base), "id": "ratings", "features": {"ratings": {"enable": True}}}]

    def choices(provider, feature="watchlist", entry_type="block"):
        params = dict(entry_type=entry_type, provider=provider, instance="default", feature=feature)
        return [row["id"] for row in client.get("/api/editor/mappings", params=params).json()["block_scopes"]]

    assert choices("SRC") == ["p1", "both"]
    assert choices("DST") == ["both"]
    assert choices("SRC", "ratings") == ["ratings"]
    assert choices("SRC", "") == choices("", "watchlist") == choices("SRC", entry_type="mapping") == []


@pytest.mark.parametrize("pair_id", ["", "p1"])
def test_blocks_on_a_destination_only_account_are_refused_but_can_be_removed(editor_client, pair_id):
    from cw_platform.mapping_policy import feature_node

    client, api, cfg = editor_client
    cfg["pairs"][0].update(mode="one-way")
    target = {**rule(pair_id=pair_id), "provider": "DST"}
    view = lambda provider: client.get("/api/editor/mappings", params=dict(entry_type="block", provider=provider, instance="default",
                                                                           feature="watchlist")).json()["destination_only"]
    assert view("DST") is True and view("SRC") is False
    assert client.post("/api/editor/mapping-block", json=target).status_code == 409
    policy = api._load_policy()
    scoped = policy.setdefault("pairs", {}).setdefault(pair_id, {"version": 1, "providers": {}}) if pair_id else policy
    feature_node(scoped, "DST", "default", "watchlist")["blocks"] = [target["key"]]
    manual_policy.save_policy(api._STATE_BASE, policy)
    assert client.post("/api/editor/mapping-block", json={**target, "blocked": False}).status_code == 200
    assert client.get("/api/editor/mappings?entry_type=block&provider=DST").json()["total"] == 0
    cfg["pairs"].append({**deepcopy(cfg["pairs"][0]), "id": "back", "source": "DST", "target": "SRC"})
    assert view("DST") is False
    assert client.post("/api/editor/mapping-block", json=target).status_code == (409 if pair_id else 200)
    cfg["pairs"].clear()
    assert view("DST") is False


def test_pairs_with_the_feature_switched_off_do_not_count_for_blocks(editor_client):
    client, api, cfg = editor_client
    off, on = {"enable": False, "add": True, "remove": False}, {"enable": True, "add": True, "remove": False}
    base = {**cfg["pairs"][0], "mode": "one-way"}
    cfg["pairs"][:] = [{**base, "id": "in", "source": "SRC", "target": "DST", "features": {"history": on, "watchlist": off}},
                       {**base, "id": "out", "source": "DST", "target": "THIRD", "features": {"history": off, "watchlist": on}}]

    def view(provider, feature):
        data = client.get("/api/editor/mappings", params=dict(entry_type="block", provider=provider, instance="default", feature=feature)).json()
        return [row["id"] for row in data["block_scopes"]], data["destination_only"]

    assert view("SRC", "history") == (["in"], False)
    assert view("DST", "history") == ([], True)
    assert view("DST", "watchlist") == (["out"], False)
    assert view("SRC", "watchlist") == ([], False)
    block = {**rule(pair_id=""), "provider": "DST"}
    assert client.post("/api/editor/mapping-block", json={**block, "feature": "history"}).status_code == 409
    assert client.post("/api/editor/mapping-block", json=block).status_code == 200
    assert client.post("/api/editor/mapping-block", json={**block, "pair_id": "in"}).status_code == 409
