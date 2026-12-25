from copy import deepcopy
from contextlib import nullcontext
from datetime import datetime, timezone
from types import SimpleNamespace
import json
import sys
import threading
from typing import Any

import pytest
from fastapi import HTTPException

from api import editorAPI as api
from cw_platform.history_events import history_event_key
from cw_platform.id_map import canonical_key
from cw_platform.local_db import manual_policy, state as database
from cw_platform.modules_registry import load_sync_ops
from cw_platform.pair_scope import pair_feature_scope
from cw_platform.tracker_store import TrackerStore
from services import editor_removal as removal

NO_REQUEST: Any = None


def movie(number=1, **extra) -> dict[str, Any]:
    return dict(type="movie", title=f"Movie {number}", ids={"tmdb": str(number)}, **extra)


def episode(number, **extra) -> dict[str, Any]:
    return dict(type="episode", title=f"Episode {number}", show_ids={"tmdb": "99"},
                ids={"tmdb": "99"}, season=1, episode=number, **extra)


class Ops:
    def __init__(self, provider):
        self.provider = provider
        self.live = {}
        self.calls = []
        self.fail = set()

    def features(self):
        return {feature: True for feature in removal.FEATURES}

    def capabilities(self):
        return {feature: {"remove": True}
                for feature in removal.FEATURES}

    def is_configured(self, cfg):
        return True

    def label(self):
        return self.provider.title()

    def build_index(self, cfg, *, feature):
        return deepcopy(self.live.get((cfg["instance"], feature), {}))

    def remove(self, cfg, items, *, feature, dry_run):
        self.calls.append((cfg["instance"], feature, deepcopy(items), dry_run))
        keys = []
        for item in items:
            key = item.get("_cw_event_key") or canonical_key(item)
            if key not in self.fail:
                if not dry_run:
                    self.live[(cfg["instance"], feature)].pop(key, None)
                keys.append(key)
        return dict(ok=True, confirmed_keys=keys, count=len(keys), unresolved=[])


@pytest.fixture
def setup(config_base, monkeypatch):
    cfg = {"pairs": [
        {"id": "p1", "source": "PLEX", "target": "TRAKT",
         "features": {f: {} for f in removal.FEATURES}},
        {"id": "p2", "source": "PLEX", "target": "TRAKT", "target_instance": "second",
         "features": {f: {} for f in removal.FEATURES}},
    ], "trakt": {"instances": {"second": {"label": "Family"}}}}
    ops = {name: Ops(name) for name in ("PLEX", "TRAKT", "MDBLIST")}
    monkeypatch.setattr(api, "_STATE_BASE", config_base)
    monkeypatch.setattr(api, "load_config", lambda: cfg)
    monkeypatch.setattr(api, "sync_provider_names", lambda **kwargs: list(ops))
    monkeypatch.setattr(api, "load_sync_ops", ops.get)
    monkeypatch.setattr(removal, "load_sync_ops", ops.get)
    monkeypatch.setattr(removal, "build_provider_config_view",
                        lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    monkeypatch.setattr(removal, "_sync_guard", nullcontext)
    scopes = {}

    def seed(pair_id, provider, instance, feature, items):
        pair = next(p for p in cfg["pairs"] if p["id"] == pair_id)
        scope = pair_feature_scope(cfg, pair, feature, cfg["pairs"].index(pair) + 1)
        scopes[(pair_id, feature)] = scope
        database.save_pair_blocks(config_base, scope, {
            (provider, instance, feature): {"baseline": {"items": deepcopy(items)}, "checkpoint": 123}
        })
        ops[provider].live[(instance, feature)] = deepcopy(items)

    def execute(payload, providers=None, **extra):
        preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
        chosen = providers if providers is not None else [
            {k: p[k] for k in ("provider", "instance")} for p in preview["providers"]]
        return api.api_editor_send({**payload, "operation": "remove", "confirmed": True,
                                    "preview_id": preview["preview_id"], "providers": chosen, **extra}, request=NO_REQUEST)

    return SimpleNamespace(cfg=cfg, ops=ops, seed=seed, execute=execute, root=config_base, scopes=scopes)


def test_targets_use_pair_baselines_and_friendly_instances_without_live_reads(setup):
    s = setup
    s.seed("p1", "PLEX", "default", "history", {"tmdb:1": movie()})
    s.seed("p1", "TRAKT", "default", "history", {"tmdb:1": movie()})
    s.seed("p2", "PLEX", "default", "history", {"tmdb:1": movie()})
    s.seed("p2", "TRAKT", "second", "history", {"tmdb:2": movie(2)})
    database.save_feature_baseline(s.root, provider="MDBLIST", feature="history", items={"tmdb:1": movie()})
    for ops in s.ops.values():
        ops.build_index = lambda *a, **k: pytest.fail("Preview must be local")
    payload = dict(kind="history", items=[movie(), movie(2)], source_provider="PLEX")
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    targets = {(p["provider"], p["instance"]): p for p in preview["providers"]}
    assert set(targets) == {("PLEX", "default"), ("TRAKT", "default"), ("TRAKT", "second")}
    assert targets[("PLEX", "default")]["count"] == 1
    assert targets[("TRAKT", "second")]["instance_label"] == "Family"
    assert targets[("TRAKT", "second")]["display"] == "Trakt · Family"
    scoped = api.api_editor_remove_preview({**payload, "pair_id": "p1"}, request=NO_REQUEST)
    assert all(p["instance"] == "default" for p in scoped["providers"])


def test_shared_state_without_pair_baselines_reports_missing_sync_evidence(setup):
    for provider in ("PLEX", "TRAKT", "MDBLIST"):
        database.save_feature_baseline(setup.root, provider=provider, feature="watchlist", items={"tmdb:1": movie()})
    preview = api.api_editor_remove_preview(dict(kind="watchlist", items=[movie()]), request=NO_REQUEST)
    assert not preview["providers"]
    assert preview["empty_reason"] == "pair_baseline_unavailable"
    assert preview["missing_baselines"] > 0


def test_empty_saved_pair_is_distinct_from_a_missing_baseline(setup):
    setup.seed("p1", "PLEX", "default", "watchlist", {})
    setup.seed("p1", "TRAKT", "default", "watchlist", {})
    preview = api.api_editor_remove_preview(dict(kind="watchlist", pair_id="p1", items=[movie()]), request=NO_REQUEST)
    assert not preview["providers"]
    assert preview["empty_reason"] == "no_matching_records"
    assert preview["missing_baselines"] == 0


@pytest.mark.parametrize("selector", ["watchlist", "multi"])
def test_targets_use_the_orchestrators_feature_selection_defaults(setup, selector):
    pair = setup.cfg["pairs"][0]
    pair.pop("features")
    pair["feature"] = selector
    setup.seed("p1", "TRAKT", "default", "watchlist", {"tmdb:1": movie()})
    preview = api.api_editor_remove_preview(dict(kind="watchlist", pair_id="p1", items=[movie()]), request=NO_REQUEST)
    assert [p["provider"] for p in preview["providers"]] == ["TRAKT"]


def test_selective_removal_preserves_pair_history_checkpoint_and_policy(setup):
    s = setup
    rows = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    s.seed("p1", "TRAKT", "default", "history", rows)
    policy = {"version": 1, "providers": {"TRAKT": {"history": {"blocks": ["tmdb:1"]}}}}
    manual_policy.save_policy(s.root, policy)
    result = s.execute(dict(kind="history", items=[movie()]))
    assert result["confirmed"] == 1
    assert list(s.ops["TRAKT"].live[("default", "history")]) == ["tmdb:2"]
    global_state = database.load_state_features(s.root, {"history"})
    assert list(removal._items(global_state, "TRAKT", "default", "history")) == ["tmdb:2"]
    assert global_state["providers"]["TRAKT"]["history"]["checkpoint"] == 123
    pair_state = database.load_pair_state(s.root, s.scopes[("p1", "history")], {"history"})
    assert len(removal._items(pair_state, "TRAKT", "default", "history")) == 2
    assert manual_policy.load_policy(s.root)["providers"]["TRAKT"]["history"]["blocks"] == ["tmdb:1"]
    again = s.execute(dict(kind="history", items=[movie()]))
    assert again["skipped"] == 1
    assert len(s.ops["TRAKT"].calls) == 1


@pytest.mark.parametrize("item", [movie(), episode(1)], ids=["movie", "episode"])
@pytest.mark.parametrize("outcome", ["cleared", "still_watched", "unchanged", "failed", "read_failed"])
@pytest.mark.parametrize("cached_dates", [False, True])
def test_floppy_history_removal_reuses_adapter_and_preserves_remaining_watches(setup, monkeypatch, item, outcome, cached_dates):
    from providers.sync._mod_FLOPPY import OPS
    from providers.sync.floppy import _history
    from test_floppy_sync import AdapterStub, ResponseStub
    s = setup
    s.cfg["pairs"][0]["target"] = "FLOPPY"
    ops: Any = Ops("FLOPPY")
    s.ops["FLOPPY"] = ops
    ops.capabilities = OPS.capabilities
    latest = {**item, "watched_at": "2026-09-02T12:00:00Z", "_floppy_consumption_id": "42"}
    earlier_id = "42" if item["type"] == "movie" else "41"
    earlier = {**item, "watched_at": "2026-09-01T12:00:00Z", "_floppy_consumption_id": earlier_id}
    key = canonical_key(item)
    rows = {key: latest, "tmdb:2": movie(2)}
    s.seed("p1", "FLOPPY", "default", "history", rows)
    if cached_dates:
        database.save_feature_baseline(s.root, provider="FLOPPY", feature="history", checkpoint=123,
                                       items={history_event_key(v): v for v in (earlier, latest)} | {"tmdb:2": movie(2)})
    is_movie = item["type"] == "movie"
    path = "media/movie/tmdb/1/watch" if is_movie else "media/tv/tmdb/99/1/1/history/42"
    def delete(call):
        if outcome == "failed":
            return ResponseStub(500, {})
        if outcome == "cleared":
            ops.live[("default", "history")].pop(key)
        elif outcome == "still_watched":
            ops.live[("default", "history")][key] = earlier
        elif outcome == "read_failed":
            def failed_read(*args, **kwargs):
                raise RuntimeError("Provider unavailable")
            ops.build_index = failed_read
        return ResponseStub(204, {})
    remaining = [{"consumption_id": 41, "end_date": None if outcome == "cleared" else earlier["watched_at"]}]
    adapter = AdapterStub({
        ("DELETE", path): delete,
        ("GET", "media/movie/tmdb/1/history"): {"results": remaining, "count": len(remaining)},
        ("PATCH", "media/movie/tmdb/1"): {"id": 1},
    })
    def remove(cfg, items, *, feature, dry_run):
        assert not cfg.get("_cw_history_rewatches")
        assert items[0]["_floppy_consumption_id"] == "42"
        adapter.config = cfg
        return _history.remove(adapter, items, dry_run=dry_run)
    monkeypatch.setattr(ops, "remove", remove)
    payload = dict(kind="history", items=[item], source_provider="FLOPPY")
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    assert [p["provider"] for p in preview["providers"]] == ["FLOPPY"]
    result = s.execute(payload)
    success = outcome != "failed"
    kept = success and (cached_dates or outcome == "still_watched")
    assert result["ok"] is success
    assert result["confirmed"] == int(success)
    assert result["results"][0]["result"].get("still_watched", 0) == int(kept)
    expected = [("DELETE", path)]
    if is_movie and outcome != "failed":
        expected.append(("GET", "media/movie/tmdb/1/history"))
        if outcome == "cleared":
            expected.append(("PATCH", "media/movie/tmdb/1"))
    assert [(c["method"], c["path"]) for c in adapter.client.session.calls] == expected
    state = database.load_state_features(s.root, {"history"})
    saved = removal._items(state, "FLOPPY", "default", "history")
    assert saved["tmdb:2"] == movie(2)
    assert state["providers"]["FLOPPY"]["history"]["checkpoint"] == 123
    if not success:
        assert any(v.get("watched_at") == latest["watched_at"] for v in saved.values())
    elif kept:
        assert [v["watched_at"] for k, v in saved.items() if k != "tmdb:2"] == [earlier["watched_at"]]
    else:
        assert set(saved) == {"tmdb:2"}
    pair_state = database.load_pair_state(s.root, s.scopes[("p1", "history")], {"history"})
    assert removal._items(pair_state, "FLOPPY", "default", "history")[key]["_floppy_consumption_id"] == "42"


@pytest.mark.parametrize("feature", ["watchlist", "ratings", "progress", "collection"])
def test_floppy_still_allows_other_editor_removals(feature):
    from providers.sync._mod_FLOPPY import OPS
    assert removal._can_remove(OPS, feature, "tmdb:1", movie())


def test_partial_failure_never_prunes_unconfirmed_rows(setup):
    s = setup
    rows = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    s.seed("p1", "TRAKT", "default", "history", rows)
    s.ops["TRAKT"].fail.add("tmdb:2")
    result = s.execute(dict(kind="history", items=list(rows.values())))
    assert result["ok"] is False
    assert result["confirmed"] == 1
    assert result["unresolved"] == 1
    assert list(removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")) == ["tmdb:2"]


@pytest.mark.parametrize("provider", ["MDBLIST", "PLEX", "SIMKL", "TRAKT"])
@pytest.mark.parametrize("outcome", ["removed", "still_present", "wrong_confirmation"])
def test_removal_confirmation_uses_the_provider_write_identity(setup, provider, outcome):
    s = setup
    s.cfg["pairs"][0]["target"] = provider
    ops = s.ops.setdefault(provider, Ops(provider))
    item = movie()
    item["ids"].update(imdb="tt39316472", **{provider.lower(): "501"})
    assert canonical_key(item) == "tmdb:1"
    rows = {"tmdb:1": item, **{f"tmdb:{i}": movie(i) for i in range(2, 7)}}
    s.seed("p1", provider, "default", "watchlist", rows)
    def remove(cfg, items, *, feature, dry_run):
        # Production adapter confirmations use canonical_key while capture mode
        # prefers the destination's native ID over the usual TMDB ID.
        confirmed = canonical_key(items[0])
        assert confirmed == f"{provider.lower()}:501"
        ops.calls.append(confirmed)
        if outcome != "still_present":
            ops.live[("default", feature)].pop("tmdb:1")
        return dict(ok=True, count=1, confirmed_keys=[confirmed if outcome != "wrong_confirmation" else "tmdb:999"])
    ops.remove = remove
    result = s.execute(dict(kind="watchlist", items=[item], source_provider=provider))
    assert result["errors"] == 0
    assert ops.calls == [f"{provider.lower()}:501"]
    removed = outcome == "removed" or (outcome == "still_present" and provider not in removal.DIRECT_REMOVE_LIVE_MATCH)
    assert result["confirmed"] == int(removed)
    assert result["unresolved"] == int(not removed)
    saved = removal._items(database.load_state_features(s.root, {"watchlist"}), provider, "default", "watchlist")
    assert ("tmdb:1" in saved) is (not removed)
    assert set(saved) - {"tmdb:1"} == {f"tmdb:{i}" for i in range(2, 7)}


@pytest.mark.parametrize("event_field", ["key", "_cw_event_key"])
@pytest.mark.parametrize("item", [movie(), episode(1)], ids=["movie", "episode"])
def test_dated_history_selection_never_clears_a_status_only_title(setup, item, event_field):
    s = setup
    dated = {**item, "watched_at": "2026-09-01T12:00:00Z", "_trakt_history_id": "101"}
    s.seed("p1", "TRAKT", "default", "history", {canonical_key(item): dated, "tmdb:2": movie(2)})
    selected = {**dated, event_field: history_event_key(dated)}
    preview = api.api_editor_remove_preview(dict(kind="history", items=[selected, selected], source_provider="TRAKT"), request=NO_REQUEST)
    assert preview["selected"] == 1
    assert not preview["providers"]


def _viewing_setup(s, provider="TRAKT", play_ids=True):
    ids = lambda value: {"_trakt_history_id": value} if play_ids else {}
    first = movie(watched_at="2026-09-01T12:00:00Z", **ids("101"))
    second = movie(watched_at="2026-09-02T12:00:00Z", **ids("102"))
    baseline = {history_event_key(v): v for v in (first, second)}
    s.seed("p1", provider, "default", "history", baseline)
    database.save_feature_baseline(s.root, provider=provider, feature="history", items=deepcopy(baseline))
    return first, second, baseline


@pytest.mark.parametrize("offset", ["00", "30"], ids=["exact", "within_tolerance"])
def test_selected_viewing_removes_only_that_watch(setup, offset):
    s = setup
    first, second, baseline = _viewing_setup(s)
    selected = {**first, "watched_at": f"2026-09-01T12:00:{offset}Z", "key": history_event_key(first)}
    preview = api.api_editor_remove_preview(dict(kind="history", items=[selected], source_provider="TRAKT"), request=NO_REQUEST)
    assert [(p["provider"], p["count"], p["viewings"]) for p in preview["providers"]] == [("TRAKT", 1, 1)]
    result = s.execute(dict(kind="history", items=[selected], source_provider="TRAKT"))
    assert result["confirmed"] == 1
    sent = s.ops["TRAKT"].calls[0][2]
    assert [v["_trakt_history_id"] for v in sent] == ["101"]
    assert list(s.ops["TRAKT"].live[("default", "history")]) == [history_event_key(second)]
    saved = removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")
    assert list(saved) == [history_event_key(second)]


@pytest.mark.parametrize("remove", ["first", "second"])
def test_one_watch_saved_without_event_key_is_removed_alone_and_the_saved_row_follows(setup, remove):
    s = setup
    first, second, _ = _viewing_setup(s)
    saved = {"tmdb:1": {**first}, history_event_key(second): {**second}, "tmdb:2": movie(2, watched_at="2026-09-01T12:00:00Z")}
    if remove == "second":
        saved = {"tmdb:1": {**second}, "tmdb:2": movie(2, watched_at="2026-09-01T12:00:00Z")}
    database.save_feature_baseline(s.root, provider="TRAKT", feature="history", items=deepcopy(saved))
    gone, left = (first, second) if remove == "first" else (second, first)
    selected = {**gone, "key": history_event_key(gone)}
    payload = dict(kind="history", items=[selected], live_check=[{"provider": "TRAKT", "instance": "default"}])
    assert s.execute(payload)["confirmed"] == 1
    assert list(s.ops["TRAKT"].live[("default", "history")]) == [history_event_key(left)]
    rows = removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")
    assert "tmdb:2" in rows
    assert rows["tmdb:1"]["watched_at"] == left["watched_at"]
    assert not any(row.get("watched_at") == gone["watched_at"] for key, row in rows.items() if key != "tmdb:2")


@pytest.mark.parametrize("provider,expected", [("MDBLIST", ["101"]), ("TRAKT", [])])
def test_unwatching_clears_the_plays_the_provider_keeps(setup, monkeypatch, provider, expected):
    kept = movie(watched_at="2026-09-01T12:00:00Z", _trakt_history_id="101")
    other = movie(2, watched_at="2026-09-01T12:00:00Z", _trakt_history_id="102")
    live = {history_event_key(row): {**row, "_cw_event_key": history_event_key(row)} for row in (kept, other)}
    sent = []
    monkeypatch.setattr(removal, "_supports_viewings", lambda *a: True)
    monkeypatch.setattr(removal, "load_sync_ops", load_sync_ops)
    monkeypatch.setattr(removal, "_read_viewings", lambda *a, **k: live)
    monkeypatch.setattr(removal, "apply_remove", lambda **kw: sent.extend(row["_trakt_history_id"] for row in kw["items"]) or {"ok": True})
    removal._clear_kept_plays({}, provider, "default", "history", [("tmdb:1", movie())])
    assert sent == expected


def test_unwatching_a_whole_show_clears_the_plays_of_its_episodes(setup, monkeypatch):
    ids = {"tmdb": "900"}
    rows = [{"type": "episode", "ids": {}, "show_ids": show, "season": 1, "episode": n, "watched_at": "2026-09-01T12:00:00Z", "_trakt_history_id": hid}
            for show, n, hid in ((ids, 1, "201"), (ids, 2, "202"), ({"tmdb": "901"}, 1, "203"))]
    live = {history_event_key(row): {**row, "_cw_event_key": history_event_key(row)} for row in rows}
    sent = []
    monkeypatch.setattr(removal, "_supports_viewings", lambda *a: True)
    monkeypatch.setattr(removal, "load_sync_ops", load_sync_ops)
    monkeypatch.setattr(removal, "_read_viewings", lambda *a, **k: live)
    monkeypatch.setattr(removal, "apply_remove", lambda **kw: sent.extend(row["_trakt_history_id"] for row in kw["items"]) or {"ok": True})
    removal._clear_kept_plays({}, "MDBLIST", "default", "history", [("tmdb:900#show", {"type": "show", "ids": ids})])
    assert sorted(sent) == ["201", "202"]


def test_unwatching_a_whole_season_clears_only_the_plays_of_that_season(setup, monkeypatch):
    rows = [{"type": "episode", "ids": {}, "show_ids": {"tmdb": show}, "season": season, "episode": 1, "watched_at": "2026-09-01T12:00:00Z", "_mdblist_play_id": pid}
            for show, season, pid in (("900", 1, "301"), ("900", 2, "302"), ("901", 1, "303"))]
    live = {history_event_key(row): {**row, "_cw_event_key": history_event_key(row)} for row in rows}
    sent = []
    monkeypatch.setattr(removal, "_supports_viewings", lambda *a: True)
    monkeypatch.setattr(removal, "load_sync_ops", lambda _p: SimpleNamespace(capabilities=lambda: {"history": {"keeps_plays_on_remove": True}}, clear_titles=lambda *a, **k: None))
    monkeypatch.setattr(removal, "_title_index", lambda *a, **k: None)
    monkeypatch.setattr(removal, "_read_viewings", lambda *a, **k: live)
    monkeypatch.setattr(removal, "apply_remove", lambda **kw: sent.extend(row["_mdblist_play_id"] for row in kw["items"]) or {"ok": True})
    removal._clear_kept_plays({}, "MDBLIST", "default", "history", [("tmdb:900#season:1", {"type": "season", "season": 1, "show_ids": {"tmdb": "900"}})])
    assert sent == ["301"]


@pytest.mark.parametrize("unhandled,expected", [([], []), ([1], ["102"]), (None, ["101", "102"])])
def test_unwatching_clears_titles_server_side_before_reading_plays(setup, monkeypatch, unhandled, expected):
    rows = [movie(n, watched_at="2026-09-01T12:00:00Z", _trakt_history_id=f"10{n}") for n in (1, 2)]
    live = {history_event_key(row): {**row, "_cw_event_key": history_event_key(row)} for row in rows}
    cleared, sent = [], []
    ops = load_sync_ops("MDBLIST")
    monkeypatch.setattr(removal, "_supports_viewings", lambda *a: True)
    monkeypatch.setattr(removal, "load_sync_ops", load_sync_ops)
    monkeypatch.setattr(ops, "clear_titles", lambda cfg, items, *, feature: cleared.append([i["ids"]["tmdb"] for i in items]) or (
        None if unhandled is None else {"ok": not unhandled, "unhandled": unhandled}), raising=False)
    monkeypatch.setattr(removal, "_read_viewings", lambda *a, **k: live)
    monkeypatch.setattr(removal, "apply_remove", lambda **kw: sent.extend(row["_trakt_history_id"] for row in kw["items"]) or {"ok": True})
    removal._clear_kept_plays({}, "MDBLIST", "default", "history", [("tmdb:1", movie()), ("tmdb:2", movie(2))])
    assert cleared == [["1", "2"]]
    assert sorted(sent) == expected


@pytest.mark.parametrize("provider,result,removed", [
    ("TRAKT", {"ok": True, "confirmed": 1, "confirmed_keys": ["tmdb:1"], "unresolved": 0, "errors": 0}, 1),
    ("TRAKT", {"ok": True, "confirmed": 0, "confirmed_keys": [], "unresolved": 1, "errors": 0}, 0),
    ("TRAKT", {"ok": True, "confirmed": 1, "confirmed_keys": ["tmdb:1"], "unresolved": 1, "errors": 0}, 0),
    ("WETRAKR", {"ok": True, "confirmed": 1, "confirmed_keys": ["tmdb:1"], "unresolved": 0, "errors": 0}, 0),
])
def test_a_confirmed_viewing_removal_counts_when_the_reads_of_the_account_lag(setup, monkeypatch, provider, result, removed):
    first, second = movie(watched_at="2026-09-01T12:00:00Z"), movie(watched_at="2026-09-05T12:00:00Z")
    live = {history_event_key(row): {**row, "_cw_event_key": history_event_key(row)} for row in (first, second)}
    chosen = history_event_key(second)
    monkeypatch.setattr(removal, "load_sync_ops", load_sync_ops)
    monkeypatch.setattr(removal, "_read_viewings", lambda *a, **k: dict(live))
    monkeypatch.setattr(removal, "apply_remove", lambda **kw: result)
    out = removal._remove_viewings({}, "history", {"provider": provider, "instance": "default", "viewings": {chosen: live[chosen]}}, dry_run=False)
    assert (out["removed"], out["unresolved"]) == (removed, 1 - removed)


@pytest.mark.parametrize("provider,watched,offered", [
    ("MDBLIST", "2026-09-01T12:00:00Z", True), ("MDBLIST", "2026-09-05T12:00:00Z", False), ("TRAKT", "2026-09-01T12:00:00Z", False),
])
def test_a_watch_missing_from_the_play_list_is_only_unwatched_when_it_is_the_watched_date(setup, monkeypatch, provider, watched, offered):
    first = movie(watched_at="2026-09-01T12:00:00Z")
    status = {"tmdb:1": movie(watched_at=watched)}
    monkeypatch.setattr(removal, "load_sync_ops", load_sync_ops)
    monkeypatch.setattr(removal, "_supports_viewings", lambda *a: True)
    monkeypatch.setattr(removal, "_can_remove", lambda *a, **k: True)
    monkeypatch.setattr(removal, "_read_viewings", lambda *a, **k: {})
    monkeypatch.setattr(removal, "_read_current", lambda *a, **k: status)
    targets = {}
    removal._add_live_records({}, "history", [(history_event_key(first), {**first, "_cw_event_key": history_event_key(first)})], targets,
                              {"provider": provider, "instance": "default"})
    assert [list(row["records"]) for row in targets.values()] == ([["tmdb:1"]] if offered else [])


def test_simkl_keeps_an_original_movie_watch_while_it_has_rewatches():
    original = {**movie(watched_at="2026-09-01T12:00:00Z"), "_cw_event_key": "tmdb:1@1"}
    rewatch = {**movie(watched_at="2026-09-02T12:00:00Z", _simkl_rewatch_id="7"), "_cw_event_key": "tmdb:1@2"}
    live = {"tmdb:1@1": original, "tmdb:1@2": rewatch}
    check = removal._originals_with_rewatches
    simkl, trakt = load_sync_ops("SIMKL"), load_sync_ops("TRAKT")
    assert check(simkl, {"a": "tmdb:1@1"}, live) == {"a": "tmdb:1@1"}
    assert check(simkl, {"a": "tmdb:1@2"}, live) == {}
    assert check(simkl, {"a": "tmdb:1@1", "b": "tmdb:1@2"}, live) == {}
    assert check(simkl, {"a": "tmdb:1@1"}, {"tmdb:1@1": original}) == {}
    assert check(trakt, {"a": "tmdb:1@1"}, live) == {}
    shows = {"tmdb:1#s01e01@1": {**episode(1), "_cw_event_key": "tmdb:1#s01e01@1"}, "tmdb:1#s01e01@2": {**episode(1), "_cw_event_key": "tmdb:1#s01e01@2"}}
    assert check(simkl, {"a": "tmdb:1#s01e01@1"}, shows) == {}


@pytest.mark.parametrize("provider,feature,item,gone", [
    ("SIMKL", "history", movie(watched_at="2026-01-05T12:00:00Z"), True),
    ("SIMKL", "history", episode(1, watched_at="2026-01-05T12:00:00Z"), True),
    ("MOVIEPARADISE", "history", episode(1, watched_at="2026-01-05T12:00:00Z"), True),
    ("SILO", "history", movie(watched_at="2026-01-05T12:00:00Z"), True),
    ("KITSU", "history", movie(watched_at="2026-01-05T12:00:00Z"), True),
    ("ANILIST", "history", episode(1, watched_at="2026-01-05T12:00:00Z"), False),
    ("TRAKT", "history", episode(1, watched_at="2026-01-05T12:00:00Z"), True),
    ("MDBLIST", "history", movie(watched_at="2026-01-05T12:00:00Z"), True),
    ("MDBLIST", "history", episode(1, watched_at="2026-01-05T12:00:00Z"), False),
    ("WETRAKR", "history", movie(watched_at="2026-01-05T12:00:00Z"), False),
    ("TMDB", "ratings", movie(rating=8, rated_at="2026-01-05T12:00:00Z"), True),
    ("TMDB", "ratings", episode(1, rating=8, rated_at="2026-01-05T12:00:00Z"), False),
    ("SIMKL", "ratings", movie(rating=8, rated_at="2026-01-05T12:00:00Z"), False),
])
def test_a_title_the_account_takes_off_the_watchlist_leaves_the_saved_watchlist(setup, monkeypatch, provider, feature, item, gone):
    monkeypatch.setattr(api, "load_sync_ops", load_sync_ops)
    monkeypatch.setattr(api, "_merge_sent_items_into_state", lambda *a, **k: None)
    show = item["type"] == "episode"
    listed = {"type": "show" if show else "movie", "ids": dict(item.get("show_ids") or item["ids"])}
    other = {"type": "movie", "ids": {"tmdb": "777"}}
    rows = {canonical_key(row): row for row in (listed, other)}
    removed = []
    monkeypatch.setattr(removal, "_items", lambda state, p, i, f: rows if (p, i, f) == (provider, "P01", "watchlist") else {})
    monkeypatch.setattr(removal.sqlite_state, "remove_baseline_items", lambda base, p, i, f, keys: removed.append((p, i, f, list(keys))))
    api.remember_sent_items(provider, "P01", feature, [item], {"ok": True, "confirmed": 1, "confirmed_keys": [canonical_key(item)]})
    assert removed == ([(provider, "P01", "watchlist", [canonical_key(listed)])] if gone else [])


@pytest.mark.parametrize("listed,provider,kept", [(True, "SIMKL", True), (False, "SIMKL", False), (True, "WETRAKR", False)])
def test_a_watch_that_only_moved_the_title_off_the_watchlist_is_saved(setup, monkeypatch, listed, provider, kept):
    monkeypatch.setattr(api, "load_sync_ops", load_sync_ops)
    if listed:
        database.save_feature_baseline(setup.root, provider=provider, feature="watchlist", items={"tmdb:1": movie()})
    api.remember_sent_items(provider, "default", "history", [movie(watched_at="2026-01-05T12:00:00Z")],
                            {"ok": True, "count": 0, "confirmed_keys": [], "skipped_keys": ["tmdb:1"]})
    state = database.load_state_features(setup.root, {"watchlist", "history"})
    assert bool(removal._items(state, provider, "default", "history").get("tmdb:1")) is kept
    assert bool(removal._items(state, provider, "default", "watchlist")) is (listed and not kept)


def test_the_saved_watchlist_changes_but_the_pair_history_stays(setup, monkeypatch):
    monkeypatch.setattr(api, "load_sync_ops", load_sync_ops)
    rows = {"tmdb:1": movie(), "tmdb:777": {"type": "movie", "ids": {"tmdb": "777"}}}
    for instance in ("default", "P01"):
        database.save_feature_baseline(setup.root, provider="SIMKL", instance=instance, feature="watchlist", items=deepcopy(rows))
    database.save_pair_blocks(setup.root, "pair", {("SIMKL", "P01", "watchlist"): {"baseline": {"items": deepcopy(rows)}}})
    api.remember_sent_items("SIMKL", "P01", "history", [movie(watched_at="2026-01-05T12:00:00Z")], {"ok": True, "confirmed": 1, "confirmed_keys": ["tmdb:1"]})
    state = database.load_state_features(setup.root, {"watchlist"})
    assert set(removal._items(state, "SIMKL", "P01", "watchlist")) == {"tmdb:777"}
    assert set(removal._items(state, "SIMKL", "default", "watchlist")) == set(rows)
    pair = database.load_pair_state(setup.root, "pair")
    assert set(removal._items(pair, "SIMKL", "P01", "watchlist")) == set(rows)


@pytest.mark.parametrize("provider,item,saved", [
    ("PLEX", movie(watched_at="2026-01-05T12:00:00Z"), "now"),
    ("STREMIO", episode(1, watched_at="2026-01-05T12:00:00Z"), "now"),
    ("STREMIO", movie(watched_at="2026-01-05T12:00:00Z"), "kept"),
    ("JELLYFIN", movie(watched_at="2026-01-05T12:00:00Z"), "kept"),
    ("KITSU", movie(watched_at="2026-01-05T12:00:00Z"), "undated"),
])
def test_a_sent_watch_is_saved_with_the_date_the_account_really_stores(setup, monkeypatch, provider, item, saved):
    monkeypatch.setattr(api, "load_sync_ops", load_sync_ops)
    merged = []
    monkeypatch.setattr(api, "_merge_sent_items_into_state", lambda p, i, f, rows, **k: merged.extend(rows))
    before = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    api.remember_sent_items(provider, "default", "history", [item], {"ok": True, "confirmed": 1, "confirmed_keys": [canonical_key(item)]})
    assert len(merged) == 1
    stamp = merged[0].get("watched_at")
    if saved == "kept":
        assert stamp == item["watched_at"]
    elif saved == "undated":
        assert not stamp and merged[0]["watched"] is True
    else:
        assert stamp >= before


def test_sending_a_watch_again_keeps_the_saved_date_of_an_account_without_dates(setup, monkeypatch):
    monkeypatch.setattr(api, "load_sync_ops", load_sync_ops)
    item = movie(watched_at="2026-01-05T12:00:00Z")
    send = lambda **extra: api.remember_sent_items("PLEX", "default", "history", [item], {"ok": True, "confirmed": 1, "confirmed_keys": ["tmdb:1"], **extra})
    stored = lambda: api._load_state_items("history", "PLEX", "default")["tmdb:1"]["watched_at"]
    send()
    first = stored()
    assert first > "2026-06"
    database.save_feature_baseline(setup.root, provider="PLEX", feature="history", items={"tmdb:1": movie(watched_at="2026-07-01T12:00:00Z")})
    send()
    assert stored() == "2026-07-01T12:00:00Z"
    send(date_confirmed_keys=["tmdb:1"])
    assert stored() == item["watched_at"]


def _state_reader(s, monkeypatch, *, state, full):
    ops = s.ops["MDBLIST"]
    ops.capabilities = lambda: {"history": {"remove": True, "state_read": True}}
    reads = []

    def build_index(cfg, *, feature):
        only = bool(cfg.get("_cw_history_state_only"))
        reads.append("state" if only else "full")
        rows = ops.live.get((cfg["instance"], feature), {})
        return {key: deepcopy(row) for key, row in rows.items() if key in (state if only else full)}

    monkeypatch.setattr(ops, "build_index", build_index)
    ops.live[("default", "history")] = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    return ops, reads


def _remove_with_live_check(item):
    base = dict(kind="history", items=[item], live_check=[{"provider": "MDBLIST", "instance": "default"}])
    preview = api.api_editor_remove_preview(base, request=NO_REQUEST)
    return api.api_editor_send({**base, "operation": "remove", "confirmed": True, "preview_id": preview["preview_id"],
                                "providers": [{"provider": "MDBLIST", "instance": "default"}]}, request=NO_REQUEST)


def test_removing_a_watch_reads_only_the_watched_state_and_only_once(setup, monkeypatch):
    ops, reads = _state_reader(setup, monkeypatch, state={"tmdb:1", "tmdb:2"}, full={"tmdb:1", "tmdb:2"})
    assert _remove_with_live_check(movie())["removed"] == 1
    assert reads == ["state"]
    assert list(ops.live[("default", "history")]) == ["tmdb:2"]


def test_a_title_the_state_read_cannot_find_is_still_removed_after_a_full_read(setup, monkeypatch):
    ops, reads = _state_reader(setup, monkeypatch, state={"tmdb:2"}, full={"tmdb:1", "tmdb:2"})
    assert _remove_with_live_check(movie())["removed"] == 1
    assert set(reads) == {"state", "full"} and reads[-1] == "full"
    assert list(ops.live[("default", "history")]) == ["tmdb:2"]


def test_removing_from_one_instance_leaves_the_other_instance_alone(setup, monkeypatch):
    s = setup
    ops = s.ops["TRAKT"]
    ops.capabilities = lambda: {"history": {"remove": True, "state_read": True}}
    reads = []

    def build_index(cfg, *, feature):
        reads.append((cfg["instance"], bool(cfg.get("_cw_history_state_only"))))
        return deepcopy(ops.live.get((cfg["instance"], feature), {}))

    monkeypatch.setattr(ops, "build_index", build_index)
    for instance in ("default", "second"):
        ops.live[(instance, "history")] = {"tmdb:1": movie()}
        database.save_feature_baseline(s.root, provider="TRAKT", instance=instance, feature="history", items={"tmdb:1": movie()})
    removal._live_index(ops, {"instance": "default"}, "TRAKT", "default", "history")
    second = {"provider": "TRAKT", "instance": "second"}
    base = dict(kind="history", items=[movie()], live_check=[second])
    preview = api.api_editor_remove_preview(base, request=NO_REQUEST)
    result = api.api_editor_send({**base, "operation": "remove", "confirmed": True, "preview_id": preview["preview_id"], "providers": [second]}, request=NO_REQUEST)
    assert result["removed"] == 1
    assert ops.live[("second", "history")] == {} and list(ops.live[("default", "history")]) == ["tmdb:1"]
    assert reads == [("default", True)]
    assert list(api._load_state_items("history", "TRAKT", "default")) == ["tmdb:1"]
    assert not api._load_state_items("history", "TRAKT", "second")


def test_a_saved_watch_without_date_support_stays_per_instance(setup, monkeypatch):
    monkeypatch.setattr(api, "load_sync_ops", load_sync_ops)
    database.save_feature_baseline(setup.root, provider="PLEX", feature="history", items={"tmdb:1": movie(watched_at="2026-07-01T12:00:00Z")})
    api.remember_sent_items("PLEX", "second", "history", [movie(watched_at="2026-01-05T12:00:00Z")], {"ok": True, "confirmed": 1, "confirmed_keys": ["tmdb:1"]})
    stored = lambda instance: api._load_state_items("history", "PLEX", instance)["tmdb:1"]["watched_at"]
    assert stored("default") == "2026-07-01T12:00:00Z"
    assert stored("second") > "2026-07-01T12:00:00Z"


def test_reads_are_shared_only_inside_one_removal_until_a_write():
    reads = []

    class Reader:
        def capabilities(self):
            return {}

        def build_index(self, cfg, *, feature):
            reads.append(feature)
            return {"tmdb:1": movie()}

    ops = Reader()
    removal._live_index(ops, {}, "MDBLIST", "default", "history")
    removal._live_index(ops, {}, "MDBLIST", "default", "history")
    assert len(reads) == 2

    @removal._read_scope
    def one_removal():
        removal._live_index(ops, {}, "MDBLIST", "default", "history")
        removal._live_index(ops, {}, "MDBLIST", "default", "history")
        removal.forget_live_reads("MDBLIST", "default", "history")
        removal._live_index(ops, {}, "MDBLIST", "default", "history")

    one_removal()
    assert len(reads) == 4


def test_the_last_watch_removed_by_date_drops_the_saved_row(setup):
    s = setup
    first, second, _ = _viewing_setup(s)
    s.ops["TRAKT"].live[("default", "history")] = {history_event_key(first): first}
    database.save_feature_baseline(s.root, provider="TRAKT", feature="history", items={"tmdb:1": {**first}})
    payload = dict(kind="history", items=[{**first, "key": history_event_key(first)}], live_check=[{"provider": "TRAKT", "instance": "default"}])
    assert s.execute(payload)["confirmed"] == 1
    assert not removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")


def test_selected_viewing_skips_providers_without_rewatch_writes(setup):
    s = setup
    first, _, _ = _viewing_setup(s, provider="PLEX")
    selected = {**first, "key": history_event_key(first)}
    preview = api.api_editor_remove_preview(dict(kind="history", items=[selected], source_provider="PLEX"), request=NO_REQUEST)
    assert not preview["providers"]


def test_a_watch_with_a_saved_play_id_is_removed_by_that_id_without_reading_the_provider(setup, monkeypatch):
    s = setup
    first, second, _ = _viewing_setup(s)
    reads = _title_reader(s.ops["TRAKT"], monkeypatch)
    selected = {**first, "key": history_event_key(first)}
    payload = dict(kind="history", items=[selected], live_check=[{"provider": "TRAKT", "instance": "default"}])
    result = s.execute(payload)
    assert result["confirmed"] == 1
    assert reads == []
    sent = s.ops["TRAKT"].calls[0][2]
    assert [(row["_trakt_history_id"], row["_cw_event_key"], row["_cw_rewatch_sync"]) for row in sent] == [("101", history_event_key(first), True)]
    assert list(s.ops["TRAKT"].live[("default", "history")]) == [history_event_key(second)]
    saved = removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")
    assert list(saved) == [history_event_key(second)]


def test_a_play_id_the_provider_does_not_confirm_falls_back_to_one_read_and_one_retry(setup, monkeypatch):
    s = setup
    first, second, _ = _viewing_setup(s)
    reads = _title_reader(s.ops["TRAKT"], monkeypatch)
    remove = s.ops["TRAKT"].remove
    answers = []

    def stale_once(cfg, items, *, feature, dry_run):
        if not answers:
            answers.append("unresolved")
            keys = [item["_cw_event_key"] for item in items]
            return dict(ok=False, confirmed_keys=[], count=0, unresolved=[{"key": k, "hint": "stale"} for k in keys], unresolved_keys=keys)
        return remove(cfg, items, feature=feature, dry_run=dry_run)

    monkeypatch.setattr(s.ops["TRAKT"], "remove", stale_once)
    result = s.execute(dict(kind="history", items=[{**first, "key": history_event_key(first)}], source_provider="TRAKT"))
    assert result["confirmed"] == 1
    assert reads == ["title", "title"]
    assert list(s.ops["TRAKT"].live[("default", "history")]) == [history_event_key(second)]


def test_selected_viewing_is_unresolved_when_the_provider_reads_no_viewings(setup):
    s = setup
    first, second, _ = _viewing_setup(s, play_ids=False)
    s.ops["TRAKT"].live[("default", "history")] = {"tmdb:1": second}
    selected = {**first, "key": history_event_key(first)}
    result = s.execute(dict(kind="history", items=[selected], source_provider="TRAKT"))
    assert result["confirmed"] == 0
    assert result["unresolved"] == 1
    assert not s.ops["TRAKT"].calls
    assert s.ops["TRAKT"].live[("default", "history")] == {"tmdb:1": second}


def test_rewatch_baseline_offers_the_title_and_clears_every_watch(setup):
    s = setup
    first = movie(watched_at="2026-09-01T12:00:00Z", _trakt_history_id="101")
    second = movie(watched_at="2026-09-02T12:00:00Z", _trakt_history_id="102")
    baseline = {history_event_key(v): v for v in (first, second)}
    assert all("@" in key for key in baseline)
    s.seed("p1", "TRAKT", "default", "history", baseline)
    s.ops["TRAKT"].live[("default", "history")] = {"tmdb:1": second}
    database.save_feature_baseline(s.root, provider="TRAKT", feature="history", items=deepcopy(baseline))
    preview = api.api_editor_remove_preview(dict(kind="history", items=[movie()]), request=NO_REQUEST)
    assert [(p["provider"], p["count"]) for p in preview["providers"]] == [("TRAKT", 1)]
    result = s.execute(dict(kind="history", items=[movie()]))
    assert result["confirmed"] == 1
    assert not removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")


def test_a_whole_show_removed_from_a_selection_drops_its_saved_episodes(setup):
    s = setup
    show = {"type": "show", "title": "Show", "ids": {"tmdb": "99"}}
    other = {**episode(1), "show_ids": {"tmdb": "98"}, "ids": {"tmdb": "98"}}
    rows = {canonical_key(row): row for row in (show, episode(1), other)}
    s.seed("p1", "TRAKT", "default", "history", rows)
    result = s.execute(dict(kind="history", items=[show]))
    assert result["confirmed"] == 1
    left = removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")
    assert list(left) == [canonical_key(other)]


@pytest.mark.parametrize("direct", [False, True])
def test_a_whole_season_removed_drops_only_the_saved_episodes_of_that_season(setup, direct):
    s = setup
    season = {"type": "season", "title": "Show", "season": 1, "ids": {"tmdb": "500"}, "show_ids": {"tmdb": "99"}}
    kept = [{**episode(1), "season": 2}, {**episode(1), "show_ids": {"tmdb": "98"}, "ids": {"tmdb": "98"}}, {"type": "show", "title": "Show", "ids": {"tmdb": "99"}}]
    s.seed("p1", "TRAKT", "default", "history", {canonical_key(row): row for row in (season, episode(1), *kept)})
    payload = dict(kind="history", items=[{key: value for key, value in season.items() if key != "ids"}])
    if direct:
        result = api.api_editor_send({**payload, "operation": "remove", "direct": True, "providers": [{"provider": "TRAKT", "instance": "default"}]}, request=NO_REQUEST)
    else:
        result = s.execute(payload)
    assert result["confirmed"] == 1
    left = removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")
    assert sorted(left) == sorted(canonical_key(row) for row in kept)


def test_server_rechecks_scope_confirmation_and_preview(setup):
    s = setup
    s.seed("p1", "TRAKT", "default", "history", {"tmdb:1": movie()})
    payload = dict(kind="history", items=[movie()])
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    base = {**payload, "operation": "remove", "providers": [{"provider": "TRAKT", "instance": "default"}],
            "preview_id": preview["preview_id"]}
    with pytest.raises(HTTPException) as exc:
        api.api_editor_send(base, request=NO_REQUEST)
    assert exc.value.status_code == 400
    with pytest.raises(HTTPException):
        api.api_editor_send({**base, "confirmed": True, "providers": [{"provider": "MDBLIST"}]}, request=NO_REQUEST)
    s.seed("p1", "TRAKT", "default", "history", {})
    with pytest.raises(HTTPException) as exc:
        api.api_editor_send({**base, "confirmed": True}, request=NO_REQUEST)
    assert exc.value.status_code == 409
    assert not s.ops["TRAKT"].calls


@pytest.mark.parametrize("feature", ["history", "ratings", "progress", "collection"])
def test_removal_does_not_require_add_values_and_dry_run_does_not_mutate(setup, feature):
    s = setup
    s.seed("p1", "TRAKT", "default", feature, {"tmdb:1": movie()})
    before = database.load_state_features(s.root, {feature})
    result = s.execute(dict(kind=feature, items=[movie()]), dry_run=True)
    assert result["dry_run"] is True
    assert result["confirmed"] == 0
    assert database.load_state_features(s.root, {feature}) == before
    assert "tmdb:1" in s.ops["TRAKT"].live[("default", feature)]


def test_provider_read_failure_is_reported_without_removing_or_pruning(setup):
    s = setup
    s.seed("p1", "PLEX", "default", "history", {"tmdb:1": movie()})
    s.ops["PLEX"].build_index = lambda *a, **k: None
    result = s.execute(dict(kind="history", items=[movie()]))
    assert result["errors"] == 1
    assert not s.ops["PLEX"].calls
    assert "tmdb:1" in removal._items(database.load_state_features(s.root, {"history"}), "PLEX", "default", "history")


def test_unauthorized_pairs_and_read_only_users_cannot_preview(setup, monkeypatch):
    setup.seed("p1", "TRAKT", "default", "history", {"tmdb:1": movie()})
    monkeypatch.setattr(removal, "user_can_access_pair", lambda *args: False)
    assert not api.api_editor_remove_preview(dict(kind="history", items=[movie()]), request=NO_REQUEST)["providers"]
    monkeypatch.setattr(removal, "request_user", lambda request: {"permissions": {"write": False}})
    with pytest.raises(HTTPException) as exc:
        api.api_editor_remove_preview(dict(kind="history", items=[movie()]), request=NO_REQUEST)
    assert exc.value.status_code == 403


def test_sync_guard_reuses_runtime_coordination(monkeypatch):
    from api import syncAPI
    lock = threading.Lock()
    monkeypatch.setattr(syncAPI, "_rt", lambda: ({}, {}, lock))
    monkeypatch.setattr(syncAPI, "_is_sync_running", lambda: True)
    with pytest.raises(HTTPException) as exc:
        with removal._sync_guard():
            pytest.fail("An active sync must block removal")
    assert exc.value.status_code == 409
    assert not lock.locked()


def test_crosswatch_watched_status_preserves_unrelated_repeat_viewings(config_base, monkeypatch):
    from providers.sync._mod_CROSSWATCH import OPS
    rows = {history_event_key(item): item for number in (1, 2) for day in (1, 2)
            for item in [movie(number, watched_at=f"2026-09-0{day}T12:00:00Z")]}
    root = config_base / "tracker"
    root.mkdir()
    path = root / "history.json"
    path.write_text(json.dumps({"items": rows}), encoding="utf-8")
    monkeypatch.setattr(api, "_STATE_BASE", config_base)
    monkeypatch.setattr(removal, "load_sync_ops", lambda name: OPS)
    cfg = {"crosswatch": {"root_dir": str(root), "connected": True}}
    target = dict(provider="CROSSWATCH", instance="default", records={"tmdb:1": movie()})
    result = removal._remove_target(cfg, "history", target, dry_run=False)
    assert result["confirmed"] == 1
    saved = TrackerStore(root).read_current("history")["items"]
    assert set(saved) == {key for key, item in rows.items() if item["ids"]["tmdb"] == "2"}
    assert len(saved) == 2


def test_removal_logs_to_the_app_sync_buffer(monkeypatch):
    logs = []
    monkeypatch.setitem(sys.modules, "crosswatch", SimpleNamespace(_append_log=lambda *args: logs.append(args)))
    removal._emit("apply:remove", dst="TRAKT", instance="family", feature="history", count=2)
    assert logs == [("SYNC", "[EDITOR] apply:remove TRAKT[family] history count=2")]


@pytest.mark.parametrize("disable", ["pair", "feature"])
def test_disabled_automatic_sync_retains_manual_removal_of_synced_records(setup, disable):
    s = setup
    pair = s.cfg["pairs"][0]
    if disable == "pair":
        pair["enabled"] = False
    else:
        pair["features"]["history"]["enable"] = False
    s.seed("p1", "TRAKT", "default", "history", {"tmdb:1": movie()})
    result = s.execute(dict(kind="history", items=[movie()]))
    assert result["confirmed"] == 1


def test_collection_removal_preserves_other_collection_items(setup):
    s = setup
    s.seed("p1", "TRAKT", "default", "collection", {"tmdb:1": movie(), "tmdb:2": movie(2)})
    result = s.execute(dict(kind="collection", items=[movie()]))
    assert result["confirmed"] == 1
    assert set(s.ops["TRAKT"].live[("default", "collection")]) == {"tmdb:2"}


def test_history_adapter_returning_events_can_remove_a_state_baseline(setup):
    s = setup
    item = movie(watched_at="2026-09-01T12:00:00Z", _trakt_history_id="1")
    s.seed("p1", "TRAKT", "default", "history", {"tmdb:1": item})
    # Trakt returns event keys even when ordinary sync later collapses its index.
    s.ops["TRAKT"].live[("default", "history")] = {history_event_key(item): item}
    def remove(cfg, items, *, feature, dry_run):
        s.ops["TRAKT"].calls.append(items)
        assert "_trakt_history_id" not in items[0]
        s.ops["TRAKT"].live[("default", "history")].clear()
        return {"ok": True, "count": 1, "confirmed_keys": ["tmdb:1"]}
    s.ops["TRAKT"].remove = remove
    result = s.execute(dict(kind="history", items=[item]))
    assert result["confirmed"] == 1
    assert s.ops["TRAKT"].calls


@pytest.mark.parametrize("cached_viewings", [False, True])
def test_watched_status_removal_clears_all_plays_and_trusts_the_provider_answer(setup, cached_viewings):
    s = setup
    first = movie(watched_at="2026-09-01T12:00:00Z", _trakt_history_id="1")
    latest = movie(watched_at="2026-09-02T12:00:00Z", _trakt_history_id="2")
    s.seed("p1", "TRAKT", "default", "history", {"tmdb:1": latest})
    live = {history_event_key(it): it for it in (first, latest)}
    if cached_viewings:
        database.save_feature_baseline(s.root, provider="TRAKT", feature="history", items={**live, "tmdb:2": movie(2)})
    s.ops["TRAKT"].live[("default", "history")] = live
    def remove(cfg, items, *, feature, dry_run):
        from providers.sync.trakt._history import _batch_remove
        body, *_ = _batch_remove(SimpleNamespace(), items)
        assert body == {"movies": [{"ids": {"tmdb": 1}}]}
        live.pop(history_event_key(latest))
        return {"ok": True, "count": 1, "confirmed_keys": ["tmdb:1"]}
    s.ops["TRAKT"].remove = remove
    result = s.execute(dict(kind="history", items=[latest]))
    assert result["errors"] == 0
    assert result["confirmed"] == 1
    assert result["ok"] is True
    saved = removal._items(database.load_state_features(s.root, {"history"}), "TRAKT", "default", "history")
    assert set(saved) == ({"tmdb:2"} if cached_viewings else set())


def test_episode_siblings_with_mixed_show_id_namespaces_never_match(setup):
    first = episode(1, watched_at="2026-09-01T12:00:00Z")
    first.update(ids={"tmdb": "1399"}, show_ids={"tvdb": "121361"})
    sibling = {**first, "episode": 2, "_trakt_history_id": "2"}
    setup.seed("p1", "TRAKT", "default", "history", {canonical_key(sibling): sibling})
    preview = api.api_editor_remove_preview(dict(kind="history", items=[{**first, "key": canonical_key(first)}]), request=NO_REQUEST)
    assert not preview["providers"]


def test_saved_state_decides_the_removal_even_when_the_provider_lists_nothing(setup):
    setup.seed("p1", "TRAKT", "default", "watchlist", {"tmdb:1": movie()})
    setup.ops["TRAKT"].live[("default", "watchlist")] = {}
    setup.ops["TRAKT"].build_index = lambda *a, **k: pytest.fail("Saved state is enough")
    result = setup.execute(dict(kind="watchlist", items=[movie()]))
    assert result["confirmed"] == 1
    assert len(setup.ops["TRAKT"].calls) == 1
    assert "tmdb:1" not in removal._items(database.load_state_features(setup.root, {"watchlist"}), "TRAKT", "default", "watchlist")


def _tracker_only(s, rows):
    s.ops["CROSSWATCH"] = Ops("CROSSWATCH")
    s.ops["CROSSWATCH"].live[("default", "history")] = deepcopy(rows)
    return s.ops["CROSSWATCH"]


def test_viewed_tracker_offers_rows_that_no_pair_has_synced_yet(setup):
    ops = _tracker_only(setup, {"tmdb:1": movie(), "tmdb:2": movie(2)})
    payload = dict(kind="history", items=[movie()], source_provider="CROSSWATCH")
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    assert [(p["provider"], p["count"]) for p in preview["providers"]] == [("CROSSWATCH", 1)]
    result = setup.execute(payload)
    assert result["confirmed"] == 1
    assert list(ops.live[("default", "history")]) == ["tmdb:2"]


@pytest.mark.parametrize("provider", ["CROSSWATCH", "TRAKT"])
def test_large_history_removal_keeps_provider_batches_and_unselected_rows(setup, provider):
    rows = {f"tmdb:{i}": movie(i) for i in range(1, 1303)}
    if provider == "CROSSWATCH":
        ops = _tracker_only(setup, rows)
    else:
        setup.seed("p1", provider, "default", "history", rows)
        ops = setup.ops[provider]
    payload = dict(kind="history", items=list(rows.values())[:-1], source_provider=provider)
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    assert preview["selected"] == 1301
    assert preview["providers"][0]["count"] == 1301
    result = setup.execute(payload)
    assert result["ok"]
    assert result["confirmed"] == 1301
    assert [len(call[2]) for call in ops.calls] == [100] * 13 + [1]
    assert list(ops.live[("default", "history")]) == ["tmdb:1302"]


def test_live_check_removes_a_remote_record_added_after_the_last_sync(setup):
    setup.ops["MDBLIST"].live[("default", "history")] = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    payload = dict(kind="history", items=[movie()])
    assert not api.api_editor_remove_preview(payload, request=NO_REQUEST)["providers"]
    payload["live_check"] = [{"provider": "MDBLIST", "instance": "default"}]
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    assert [(p["provider"], p["count"]) for p in preview["providers"]] == [("MDBLIST", 1)]
    result = setup.execute(payload)
    assert result["confirmed"] == 1
    assert list(setup.ops["MDBLIST"].live[("default", "history")]) == ["tmdb:2"]


def test_live_check_reads_once_and_trusts_the_provider_answer(setup):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "ratings")] = {"tmdb:1": movie(rating=8), "tmdb:2": movie(2, rating=7)}
    reads = []
    read = ops.build_index
    ops.build_index = lambda cfg, **kw: reads.append(kw["feature"]) or read(cfg, **kw)
    payload = dict(kind="ratings", items=[movie()], live_check=[{"provider": "MDBLIST", "instance": "default"}])
    result = setup.execute(payload)
    assert result["confirmed"] == 1
    assert reads == ["ratings"]
    assert list(ops.live[("default", "ratings")]) == ["tmdb:2"]


def test_only_plans_the_chosen_account_with_the_same_result(setup, monkeypatch):
    s = setup
    for pair_id, instance in (("p1", "default"), ("p2", "second")):
        s.seed(pair_id, "PLEX", "default", "history", {"tmdb:1": movie()})
        s.seed(pair_id, "TRAKT", instance, "history", {"tmdb:1": movie(), "tmdb:2": movie(2)})
    payload = dict(kind="history", items=[movie()])
    chosen = {"provider": "TRAKT", "instance": "second"}
    full = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    loaded = []
    load = database.load_pair_state
    monkeypatch.setattr(removal.sqlite_state, "load_pair_state", lambda base, scope, features=None: loaded.append(scope) or load(base, scope, features))
    focused = api.api_editor_remove_preview({**payload, "only": [chosen]}, request=NO_REQUEST)
    assert focused["providers"] == [row for row in full["providers"] if (row["provider"], row["instance"]) == ("TRAKT", "second")]
    assert loaded == [s.scopes[("p2", "history")]]
    result = s.execute({**payload, "only": [chosen]}, providers=[chosen])
    assert result["confirmed"] == 1
    assert list(s.ops["TRAKT"].live[("second", "history")]) == ["tmdb:2"]
    assert list(s.ops["TRAKT"].live[("default", "history")]) == ["tmdb:1", "tmdb:2"]
    assert list(s.ops["PLEX"].live[("default", "history")]) == ["tmdb:1"]


def test_a_new_add_clears_the_shared_read(setup, monkeypatch):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "ratings")] = {"tmdb:2": movie(2, rating=7)}
    payload = dict(kind="ratings", items=[movie()], live_check=[{"provider": "MDBLIST", "instance": "default"}])
    assert not api.api_editor_remove_preview(payload, request=NO_REQUEST)["providers"]
    ops.live[("default", "ratings")]["tmdb:1"] = movie(rating=8)
    removal.forget_live_reads("MDBLIST", "default", "ratings")
    assert [p["provider"] for p in api.api_editor_remove_preview(payload, request=NO_REQUEST)["providers"]] == ["MDBLIST"]


def test_direct_removal_writes_by_id_without_reading_and_prunes_local_state(setup):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "ratings")] = {"tmdb:1": movie(rating=8), "tmdb:2": movie(2, rating=7)}
    database.save_feature_baseline(setup.root, provider="MDBLIST", feature="ratings", items={"tmdb:1": movie(rating=8), "tmdb:2": movie(2, rating=7)})
    ops.build_index = lambda *a, **k: pytest.fail("Direct removal must not read the provider")
    result = api.api_editor_send(dict(kind="ratings", operation="remove", direct=True, items=[movie()],
                                      providers=[{"provider": "MDBLIST", "instance": "default"}]), request=NO_REQUEST)
    assert result["results"][0]["ok"] is True and result["removed"] == 1
    assert list(ops.live[("default", "ratings")]) == ["tmdb:2"]
    stored = api._load_state_items("ratings", "MDBLIST", "default", raw_state=api._state_store().load_state_features({"ratings"}))
    assert list(stored) == ["tmdb:2"]


def test_direct_removal_reports_a_title_the_provider_did_not_find(setup):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "ratings")] = {"tmdb:2": movie(2, rating=7)}
    ops.fail = {"tmdb:1"}
    result = api.api_editor_send(dict(kind="ratings", operation="remove", direct=True, items=[movie()],
                                      providers=[{"provider": "MDBLIST", "instance": "default"}]), request=NO_REQUEST)
    row = result["results"][0]
    assert row["ok"] is False and row["result"]["unresolved"] == 1


@pytest.mark.parametrize("provider,item", [("PLEX", movie()), ("TRAKT", movie(_cw_event_key=history_event_key(movie(watched_at="2026-01-01T00:00:00Z"))))])
def test_direct_removal_asks_for_a_live_match_when_ids_are_not_enough(setup, provider, item):
    payload = dict(kind="history", operation="remove", direct=True, items=[dict(item, key=item.pop("_cw_event_key", ""))],
                   providers=[{"provider": provider, "instance": "default"}])
    assert api.api_editor_send(payload, request=NO_REQUEST)["results"][0]["error"] == "needs_live_match"


def test_direct_removal_clears_a_saved_title_the_server_no_longer_has(setup):
    ops = setup.ops["PLEX"]
    saved = lambda: list(api._load_state_items("watchlist", "PLEX", "default", raw_state=api._state_store().load_state_features({"watchlist"})))
    database.save_feature_baseline(setup.root, provider="PLEX", feature="watchlist", items={"tmdb:1": movie(), "tmdb:2": movie(2)})
    payload = dict(kind="watchlist", operation="remove", direct=True, items=[movie()],
                   providers=[{"provider": "PLEX", "instance": "default"}])
    remove = lambda **extra: api.api_editor_send({**payload, **extra}, request=NO_REQUEST)["results"][0]

    assert remove()["error"] == "needs_live_match"
    assert remove(leftovers=True)["error"] == "needs_live_match"
    ops.live[("default", "watchlist")] = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    assert remove(leftovers=True)["error"] == "needs_live_match"
    assert saved() == ["tmdb:1", "tmdb:2"]

    ops.live[("default", "watchlist")] = {"tmdb:2": movie(2)}
    row = remove(leftovers=True)
    assert row["ok"] is True and row["result"]["removed"] == 1
    assert saved() == ["tmdb:2"]
    assert not ops.calls


def test_live_check_reports_a_missing_record_instead_of_asking_for_a_sync(setup):
    payload = dict(kind="history", items=[movie()], live_check=[{"provider": "MDBLIST", "instance": "default"}])
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    assert not preview["providers"]
    assert preview["empty_reason"] == "no_matching_records"


def test_live_check_never_matches_server_local_ids_from_another_account(setup):
    local = dict(type="movie", title="Local", ids={"plex": "123"})
    setup.ops["TRAKT"].live[("second", "history")] = {"plex:123": dict(local)}
    payload = dict(kind="history", items=[local], source_provider="PLEX",
                   live_check=[{"provider": "TRAKT", "instance": "second"}])
    assert not api.api_editor_remove_preview(payload, request=NO_REQUEST)["providers"]


@pytest.mark.parametrize("source", ["", "PLEX"])
def test_tracker_rows_are_offered_from_other_views(setup, source):
    ops = _tracker_only(setup, {"tmdb:1": movie(), "tmdb:2": movie(2)})
    payload = dict(kind="history", items=[movie()], source_provider=source)
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    assert [(p["provider"], p["count"]) for p in preview["providers"]] == [("CROSSWATCH", 1)]
    assert setup.execute(payload)["confirmed"] == 1
    assert list(ops.live[("default", "history")]) == ["tmdb:2"]


def test_tracker_rows_stay_out_of_a_single_pair_removal(setup):
    _tracker_only(setup, {"tmdb:1": movie()})
    preview = api.api_editor_remove_preview(dict(kind="history", items=[movie()], pair_id="p1"), request=NO_REQUEST)
    assert not preview["providers"]


def test_tracker_rows_never_match_server_local_ids_from_another_view(setup):
    local = dict(type="movie", title="Local", ids={"plex": "123"})
    _tracker_only(setup, {"plex:123": dict(local)})
    preview = api.api_editor_remove_preview(dict(kind="history", items=[{**local, "key": "plex:123"}], source_provider="PLEX"), request=NO_REQUEST)
    assert not preview["providers"]


def test_tracker_row_already_in_a_baseline_is_counted_once(setup):
    _tracker_only(setup, {})
    setup.cfg["pairs"][0]["target"] = "CROSSWATCH"
    setup.seed("p1", "CROSSWATCH", "default", "history", {"tmdb:1": movie()})
    preview = api.api_editor_remove_preview(dict(kind="history", items=[movie()], source_provider="CROSSWATCH"), request=NO_REQUEST)
    assert [(p["provider"], p["count"], p["matched"]) for p in preview["providers"]] == [("CROSSWATCH", 1, 1)]


def test_unreadable_tracker_falls_back_to_baselines(setup):
    ops = _tracker_only(setup, {"tmdb:1": movie(), "tmdb:2": movie(2)})
    setup.cfg["pairs"][0]["target"] = "CROSSWATCH"
    setup.seed("p1", "CROSSWATCH", "default", "history", {"tmdb:1": movie()})
    setup.seed("p1", "PLEX", "default", "history", {"tmdb:2": movie(2)})
    ops.build_index = lambda *a, **k: (_ for _ in ()).throw(OSError("unreadable"))
    payload = dict(kind="history", items=[movie(), movie(2)], source_provider="CROSSWATCH")
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    targets = {p["provider"]: (p["count"], p["matched"]) for p in preview["providers"]}
    assert targets == {"CROSSWATCH": (1, 1), "PLEX": (1, 1)}


def test_viewed_tracker_removes_one_unsynced_watch_and_keeps_the_other(setup):
    first = movie(watched_at="2026-09-01T12:00:00Z")
    second = movie(watched_at="2026-09-02T12:00:00Z")
    ops = _tracker_only(setup, {history_event_key(v): v for v in (first, second)})
    payload = dict(kind="history", items=[{**first, "key": history_event_key(first)}], source_provider="CROSSWATCH")
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    assert [(p["provider"], p["count"], p["viewings"]) for p in preview["providers"]] == [("CROSSWATCH", 1, 1)]
    result = setup.execute(payload)
    assert result["confirmed"] == 1
    assert list(ops.live[("default", "history")]) == [history_event_key(second)]


def _gone_from_provider(s, provider):
    s.cfg["pairs"][0]["target"] = provider
    s.ops.setdefault(provider, Ops(provider))
    rows = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    s.seed("p1", provider, "default", "watchlist", rows)
    database.save_feature_baseline(s.root, provider=provider, feature="watchlist", checkpoint=123, items=deepcopy(rows))
    s.ops[provider].live[("default", "watchlist")] = {"tmdb:2": movie(2)}
    return s.ops[provider]


def _cached_watchlist(s, provider):
    state = database.load_state_features(s.root, {"watchlist"})
    return state, list(removal._items(state, provider, "default", "watchlist"))


def _real_crosswatch(s, monkeypatch, tracker):
    from providers.sync._mod_CROSSWATCH import OPS
    root = s.root / "tracker"
    root.mkdir()
    if tracker is not None:
        (root / "watchlist.json").write_text(json.dumps(tracker), encoding="utf-8")
    ops = _gone_from_provider(s, "CROSSWATCH")
    view = {"crosswatch": {"root_dir": str(root), "connected": True}}
    ops.watchlist_absent = lambda cfg, items: OPS.watchlist_absent(view, items)
    return ops


def test_row_gone_from_the_crosswatch_tracker_is_cleared_from_the_cached_inventory(setup, monkeypatch):
    s = setup
    ops = _real_crosswatch(s, monkeypatch, {"ts": 1, "items": {"tmdb:2": movie(2)}})
    result = s.execute(dict(kind="watchlist", items=[movie()]))
    assert result["skipped"] == 1
    assert result["confirmed"] == 0
    assert not ops.calls
    state, cached = _cached_watchlist(s, "CROSSWATCH")
    assert cached == ["tmdb:2"]
    assert state["providers"]["CROSSWATCH"]["watchlist"]["checkpoint"] == 123
    pair_state = database.load_pair_state(s.root, s.scopes[("p1", "watchlist")], {"watchlist"})
    assert len(removal._items(pair_state, "CROSSWATCH", "default", "watchlist")) == 2


@pytest.mark.parametrize("tracker", [
    None,
    {"ts": 1, "items": {"tmdb:1": movie(), "tmdb:2": movie(2)}},
    {"ts": 1, "items": {"tmdb:1": {"type": "movie", "title": "Movie 1"}}},
    [{"type": "movie", "title": "Movie 1"}],
    {"ts": 1, "items": {"title:example": {"type": "movie", "title": "Example"}}},
], ids=["unreadable", "still_listed", "id_only_in_record_key", "legacy_row_without_identity", "row_without_identity"])
def test_absent_row_is_kept_when_the_crosswatch_tracker_cannot_confirm_it(setup, monkeypatch, tracker):
    s = setup
    _real_crosswatch(s, monkeypatch, tracker)
    result = s.execute(dict(kind="watchlist", items=[movie()]))
    assert result["skipped"] == 1
    assert _cached_watchlist(s, "CROSSWATCH")[1] == ["tmdb:1", "tmdb:2"]


def test_a_row_in_saved_state_is_removed_from_a_remote_provider_without_reading_it(setup):
    s = setup
    ops = _gone_from_provider(s, "TRAKT")
    ops.build_index = lambda *a, **k: pytest.fail("Saved state is enough")
    result = s.execute(dict(kind="watchlist", items=[movie()]))
    assert result["confirmed"] == 1 and result["skipped"] == 0
    assert _cached_watchlist(s, "TRAKT")[1] == ["tmdb:2"]


def test_server_local_ids_cannot_match_across_instances(setup):
    s = setup
    item = dict(type="movie", title="Local identity", ids={"plex": "123"})
    s.seed("p1", "PLEX", "default", "history", {"plex:123": item})
    payload = dict(kind="history", items=[{**item, "key": "plex:123"}], source_provider="PLEX")
    assert api.api_editor_remove_preview(payload, request=NO_REQUEST)["providers"]
    assert not api.api_editor_remove_preview({**payload, "source_instance": "second"}, request=NO_REQUEST)["providers"]


@pytest.mark.parametrize("removals_enabled", [True, False])
def test_next_sync_observes_manual_removal_using_existing_pair_rules(config_base, monkeypatch, removals_enabled):
    from cw_platform.orchestrator import Orchestrator
    from cw_platform.orchestrator._interactive import InteractivePlan
    from test_interactive_sync_features import feature_item, feature_setup

    common, selected = feature_item("history", 1), feature_item("history", 2)
    cfg, src, dst = feature_setup(config_base, monkeypatch, "history", [common, selected], [common, selected])
    cfg["sync"]["allow_mass_delete"] = True
    cfg["pairs"][0]["features"]["history"]["remove"] = removals_enabled
    assert not Orchestrator(cfg).run()["errors"]
    monkeypatch.setattr(api, "_STATE_BASE", config_base)
    monkeypatch.setattr(removal, "load_sync_ops", lambda name: src)
    def remove(cfg, items, *, feature, dry_run):
        for item in items:
            src.index.pop(canonical_key(item))
        return {"ok": True, "count": len(items)}
    monkeypatch.setattr(src, "remove", remove)
    key = canonical_key(selected)
    result = removal._remove_target(cfg, "history", dict(provider="SRC", instance="default", records={key: selected}), dry_run=False)
    assert result["confirmed"] == 1
    plan = InteractivePlan()
    assert not Orchestrator(cfg, interactive=plan).run(dry_run=True, write_state_json=False)["errors"]
    operations = {(r["operation"], r["provider"], r["key"]) for r in plan.rows.values()}
    if removals_enabled:
        assert ("remove", "DST", key) in operations
        assert not any(r[0] == "add" for r in operations)
    else:
        assert not any(r[0] == "remove" for r in operations)


def _rewatch_caps(write):
    def capabilities():
        caps: dict[str, dict[str, Any]] = {feature: {"remove": True} for feature in removal.FEATURES}
        caps["history"]["rewatches"] = {"read": True, "write": write, "account_gate": "pro_vip" if write else False}
        caps["history"]["unknown_dates"] = {"read": True, "write": True, "rewatches": {"read": True, "write": False}}
        return caps
    return capabilities


def test_item_targets_follow_sync_pairs_capabilities_and_media_type(setup, monkeypatch):
    s = setup
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    s.cfg["pairs"].append({"id": "p3", "source": "MDBLIST", "target": "PLEX", "features": {"watchlist": {}}})

    def read_only():
        caps: dict[str, dict[str, Any]] = {feature: {"remove": True} for feature in removal.FEATURES}
        caps["history"].update(write=False)
        caps["watchlist"].update(types={"movies": True, "shows": False})
        return caps

    s.ops["MDBLIST"].capabilities = read_only
    ids = lambda rows: sorted((row["provider"], row["instance"]) for row in rows)
    history, hidden = api.item_action_targets(s.cfg, None, "history", media_type="movie")
    assert ids(history) == [("PLEX", "default"), ("TRAKT", "default"), ("TRAKT", "second")]
    assert hidden == []
    watchlist, hidden = api.item_action_targets(s.cfg, None, "watchlist", media_type="show")
    assert ("MDBLIST", "default") not in ids(watchlist)
    assert [(row["provider"], row["reason"]) for row in hidden] == [("MDBLIST", "type_not_supported")]
    s.cfg["pairs"].append({"id": "p4", "source": "MDBLIST", "target": "PLEX", "features": {"history": {}}})
    _, hidden = api.item_action_targets(s.cfg, None, "history", media_type="movie")
    assert [(row["provider"], row["reason"]) for row in hidden] == [("MDBLIST", "read_only")]


def test_item_targets_skip_a_pair_with_the_feature_turned_off(setup, monkeypatch):
    s = setup
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    s.cfg["pairs"].append({"id": "p6", "source": "MDBLIST", "target": "PLEX", "features": {"history": {"enable": False}, "watchlist": {"enable": True}}})
    history, _ = api.item_action_targets(s.cfg, None, "history", media_type="movie")
    watchlist, _ = api.item_action_targets(s.cfg, None, "watchlist", media_type="movie")
    assert "MDBLIST" not in {row["provider"] for row in history}
    assert "MDBLIST" in {row["provider"] for row in watchlist}


def _ratings_pair_only(s, monkeypatch):
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    s.cfg["pairs"][:] = [{"id": "p7", "source": "TRAKT", "target": "PLEX", "features": {"ratings": {"enable": True}}}]


def test_item_others_offer_writable_accounts_outside_the_pairs(setup, monkeypatch):
    s = setup
    _ratings_pair_only(s, monkeypatch)
    import cw_platform.provider_instances as instances
    monkeypatch.setattr(instances, "user_profiles_for_instance", lambda cfg, provider, instance: [])
    targets, _ = api.item_action_targets(s.cfg, None, "ratings", media_type="movie")
    others = api.item_action_others(s.cfg, None, "ratings", media_type="movie")
    assert {row["provider"] for row in targets} == {"TRAKT", "PLEX"}
    assert all(row["in_pair"] for row in targets)
    assert "MDBLIST" in {row["provider"] for row in others}
    assert not any(row["in_pair"] for row in others)


def test_item_others_leave_out_read_only_and_other_peoples_accounts(setup, monkeypatch):
    s = setup
    _ratings_pair_only(s, monkeypatch)
    import cw_platform.provider_instances as instances
    monkeypatch.setattr(instances, "user_profiles_for_instance", lambda cfg, provider, instance: [{"id": "P02"}])
    assert api.item_action_others(s.cfg, None, "ratings", media_type="movie") == []
    monkeypatch.setattr(instances, "user_profiles_for_instance", lambda cfg, provider, instance: [])
    s.ops["MDBLIST"].capabilities = lambda: {"ratings": {"write": False}}
    assert "MDBLIST" not in {row["provider"] for row in api.item_action_others(s.cfg, None, "ratings", media_type="movie")}


def test_item_others_stay_empty_inside_a_profile(setup, monkeypatch):
    s = setup
    _ratings_pair_only(s, monkeypatch)
    assert api.item_action_others(s.cfg, None, "ratings", media_type="movie", user_profile="P01") == []


def test_item_targets_report_when_no_pair_has_the_feature(setup, monkeypatch):
    s = setup
    _ratings_pair_only(s, monkeypatch)
    monkeypatch.setattr(api, "load_config", lambda: s.cfg)
    assert api.api_editor_item_targets(kind="ratings", media_type="movie", anime=False, user_profile="", request=NO_REQUEST)["has_pair"] is True
    assert api.api_editor_item_targets(kind="collection", media_type="movie", anime=False, user_profile="", request=NO_REQUEST)["has_pair"] is False


def test_item_targets_keep_anime_only_providers_for_anime(setup, monkeypatch):
    s = setup
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    s.ops["ANILIST"] = Ops("ANILIST")
    s.ops["ANILIST"].capabilities = lambda: {"anime_only": True, "watchlist": {"remove": True}}
    monkeypatch.setattr(api, "sync_provider_names", lambda **kwargs: list(s.ops))
    s.cfg["pairs"].append({"id": "p5", "source": "ANILIST", "target": "TRAKT", "features": {"watchlist": {}}})
    regular, hidden = api.item_action_targets(s.cfg, None, "watchlist", media_type="movie")
    assert "ANILIST" not in {row["provider"] for row in regular}
    assert [(row["provider"], row["reason"]) for row in hidden] == [("ANILIST", "anime_only")]
    anime, _ = api.item_action_targets(s.cfg, None, "watchlist", media_type="movie", anime=True)
    assert "ANILIST" in {row["provider"] for row in anime}


def test_item_targets_use_the_profiles_own_accounts(setup, monkeypatch):
    s = setup
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    import cw_platform.provider_instances as instances
    monkeypatch.setattr(instances, "instances_for_user_profile", lambda cfg, pid: {"TRAKT": ["second"]} if pid == "P01" else {})
    rows, _ = api.item_action_targets(s.cfg, None, "history", media_type="movie", user_profile="P01")
    assert [(row["provider"], row["instance"]) for row in rows] == [("TRAKT", "second")]


def test_send_targets_report_rewatch_support_for_history_only(setup, monkeypatch):
    s = setup
    s.ops["TRAKT"].capabilities = _rewatch_caps(True)
    s.ops["PLEX"].capabilities = _rewatch_caps(False)
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    rows = {row["provider"]: row for row in api.api_editor_send_providers(kind="history", request=NO_REQUEST)["providers"]}
    assert rows["TRAKT"]["rewatch_write"] is True and rows["TRAKT"]["rewatch_gate"] == "pro_vip"
    assert rows["PLEX"]["rewatch_write"] is False and rows["PLEX"]["rewatch_gate"] == ""
    watchlist = api.api_editor_send_providers(kind="watchlist", request=NO_REQUEST)["providers"]
    assert all("rewatch_write" not in row for row in watchlist)


def test_rewatch_send_skips_single_play_providers_and_flags_the_rest(setup, monkeypatch):
    s = setup
    s.ops["TRAKT"].capabilities = _rewatch_caps(True)
    s.ops["PLEX"].capabilities = _rewatch_caps(False)
    seen = []
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    monkeypatch.setattr(api, "apply_add", lambda **kw: seen.append((kw["dst_name"], dict(kw["cfg"]))) or {"ok": True, "confirmed": 1})
    monkeypatch.setattr(api, "_merge_sent_items_into_state", lambda *a, **k: None)
    payload = dict(kind="history", items=[movie(watched_at="2026-11-01T12:00:00Z")],
                   providers=[{"provider": "PLEX", "instance": "default"}, {"provider": "TRAKT", "instance": "default"}])
    result = api.api_editor_send({**payload, "rewatch": True}, request=NO_REQUEST)
    rows = {row["provider"]: row for row in result["results"]}
    assert rows["PLEX"]["error"] == "rewatch_not_supported" and rows["PLEX"]["ok"] is False
    assert rows["TRAKT"]["ok"] is True
    assert seen == [("TRAKT", {"provider": "TRAKT", "instance": "default", "_cw_history_rewatches": True})]
    seen.clear()
    api.api_editor_send(payload, request=NO_REQUEST)
    assert [name for name, _ in seen] == ["PLEX", "TRAKT"]
    assert not any(cfg.get("_cw_history_rewatches") for _, cfg in seen)


def test_rewatch_sends_event_identities_and_merges_event_receipts(setup, monkeypatch):
    s = setup
    s.ops["MDBLIST"].capabilities = _rewatch_caps(True)
    sent, merged = [], []
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))

    def fake_add(**kw):
        sent.extend(deepcopy(kw["items"]))
        return {"ok": True, "confirmed": 1, "confirmed_keys": [kw["items"][0]["_cw_event_key"]]}

    monkeypatch.setattr(api, "apply_add", fake_add)
    monkeypatch.setattr(api, "_merge_sent_items_into_state", lambda provider, instance, feature, items: merged.extend(items))
    api.api_editor_send(dict(kind="history", rewatch=True, items=[movie(watched_at="2026-11-01T12:00:00Z")],
                             providers=[{"provider": "MDBLIST", "instance": "default"}]), request=NO_REQUEST)
    assert sent[0]["_cw_event_key"] == history_event_key(movie(watched_at="2026-11-01T12:00:00Z"))
    assert sent[0]["_cw_rewatch_sync"] is True
    assert len(merged) == 1 and merged[0]["_cw_event_key"] == sent[0]["_cw_event_key"]


def test_mixed_batch_keeps_collapsed_receipts_and_ordinary_confirmations(setup):
    s = setup
    old = movie(watched_at="2026-05-03T21:10:00Z")
    database.save_feature_baseline(s.root, provider="TRAKT", feature="history", items={history_event_key(old): old})
    watched = api._rewatch_send_item(movie(watched_at="2026-11-01T12:00:00Z"))
    fresh = movie(2, watched_at="2026-11-01T12:00:00Z")
    api.remember_sent_items("TRAKT", "default", "history", [watched, fresh], {"ok": True, "confirmed": 2, "confirmed_keys": ["tmdb:1", "tmdb:2"]}, rewatch=True)
    stored = api._load_state_items("history", "TRAKT", "default", raw_state=api._state_store().load_state_features({"history"}))
    assert history_event_key(old) not in stored
    assert [row["watched_at"] for key, row in stored.items() if key.startswith("tmdb:1")] == ["2026-11-01T12:00:00Z"]
    assert any(key.startswith("tmdb:2") for key in stored)


def test_collapsed_trakt_receipt_replaces_the_titles_stored_watches(setup, monkeypatch):
    s = setup
    s.ops["TRAKT"].capabilities = _rewatch_caps(True)
    old = movie(watched_at="2026-05-03T21:10:00Z")
    database.save_feature_baseline(s.root, provider="TRAKT", feature="history", items={
        history_event_key(old): old,
        "tmdb:2@1777842600": movie(2, watched_at="2026-05-03T21:10:00Z"),
    })
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    monkeypatch.setattr(api, "apply_add", lambda **kw: {"ok": True, "confirmed": 1, "confirmed_keys": ["tmdb:1"]})
    newer, older = movie(watched_at="2026-11-01T12:00:00Z"), movie(watched_at="2026-10-01T12:00:00Z")
    api.api_editor_send(dict(kind="history", rewatch=True, items=[newer, older],
                             providers=[{"provider": "TRAKT", "instance": "default"}]), request=NO_REQUEST)
    stored = api._load_state_items("history", "TRAKT", "default", raw_state=api._state_store().load_state_features({"history"}))
    title_rows = {k: v for k, v in stored.items() if k.startswith("tmdb:1") and not k.startswith("tmdb:1@1777842600")}
    assert len(title_rows) == 1
    assert next(iter(title_rows.values()))["watched_at"] == "2026-11-01T12:00:00Z"
    assert "tmdb:2@1777842600" in stored


def test_undated_rewatch_is_refused_instead_of_using_event_mode(setup, monkeypatch):
    s = setup
    s.ops["TRAKT"].capabilities = _rewatch_caps(True)
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    monkeypatch.setattr(api, "apply_add", lambda **kw: pytest.fail("Undated rewatches must not be written"))
    result = api.api_editor_send(dict(kind="history", rewatch=True, items=[movie(watched=True, _cw_watched_state=True)],
                                      providers=[{"provider": "TRAKT", "instance": "default"}]), request=NO_REQUEST)
    assert result["results"][0]["excluded"][0]["reason"] == "unknown_rewatch_unsupported"


def test_undated_history_only_goes_to_providers_that_store_unknown_dates(setup, monkeypatch):
    s = setup
    s.ops["TRAKT"].capabilities = _rewatch_caps(True)
    seen = []
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    monkeypatch.setattr(api, "apply_add", lambda **kw: seen.append((kw["dst_name"], deepcopy(kw["items"]))) or {"ok": True, "confirmed": 1})
    monkeypatch.setattr(api, "_merge_sent_items_into_state", lambda *a, **k: None)
    item = movie(watched=True, _cw_watched_state=True)
    result = api.api_editor_send(dict(kind="history", items=[item], providers=[
        {"provider": "PLEX", "instance": "default"}, {"provider": "TRAKT", "instance": "default"}]), request=NO_REQUEST)
    rows = {row["provider"]: row for row in result["results"]}
    assert rows["PLEX"]["excluded"][0]["reason"] == "unknown_watch_date_unsupported"
    assert [name for name, _ in seen] == ["TRAKT"]
    assert "watched_at" not in seen[0][1][0] and seen[0][1][0]["_cw_watched_state"] is True
    rows = {row["provider"]: row for row in api.api_editor_send_providers(kind="history", request=NO_REQUEST)["providers"]}
    assert rows["TRAKT"]["undated_write"] is True and rows["PLEX"]["undated_write"] is False
    assert api._normalize_send_item(movie(_cw_watched_state=True), "history") is None


def test_history_notes_report_trakt_single_play_setting(setup, monkeypatch):
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    monkeypatch.setattr(api, "_trakt_keeps_one_play", lambda view: view["instance"] == "default")
    assert api.api_editor_history_notes(provider="trakt", instance="default", request=NO_REQUEST)["keeps_one_play"] is True
    assert api.api_editor_history_notes(provider="PLEX", instance="default", request=NO_REQUEST)["keeps_one_play"] is None
    with pytest.raises(HTTPException):
        api.api_editor_history_notes(provider="NOPE", instance="default", request=NO_REQUEST)


@pytest.mark.parametrize("feature,flagged", [("history", True), ("watchlist", False)])
def test_jellyfin_history_removal_updates_every_copy(setup, feature, flagged):
    s = setup
    s.cfg["pairs"].append({"id": "p3", "source": "PLEX", "target": "JELLYFIN",
                           "features": {f: {} for f in removal.FEATURES}})
    jf = s.ops["JELLYFIN"] = Ops("JELLYFIN")
    seen = {"read": [], "write": []}
    read, write = jf.build_index, jf.remove
    jf.build_index = lambda cfg, **k: seen["read"].append(cfg.get("_cw_history_all_copies")) or read(cfg, **k)
    jf.remove = lambda cfg, items, **k: seen["write"].append(cfg.get("_cw_history_all_copies")) or write(cfg, items, **k)
    s.seed("p3", "JELLYFIN", "default", feature, {"tmdb:1": movie()})
    s.seed("p1", "TRAKT", "default", feature, {"tmdb:1": movie()})
    s.execute(dict(kind=feature, items=[movie()]))
    assert seen["write"] == [True if flagged else None]
    assert seen["read"] and not any(seen["read"])


def test_mixed_history_send_skips_only_unknown_rows(setup, monkeypatch):
    seen = []
    monkeypatch.setattr(api, "build_provider_config_view", lambda cfg, provider, instance: dict(provider=provider, instance=instance))
    monkeypatch.setattr(api, "apply_add", lambda **kw: seen.extend(kw["items"]) or {"ok": True, "attempted": 1, "confirmed": 1})
    monkeypatch.setattr(api, "_merge_sent_items_into_state", lambda *a, **k: None)
    result = api.api_editor_send(dict(kind="history", items=[movie(watched=True, _cw_watched_state=True),
        movie(2, watched_at="2025-06-15T12:00:00Z")], providers=[{"provider": "PLEX", "instance": "default"}]), request=NO_REQUEST)
    assert [row["ids"]["tmdb"] for row in seen] == ["2"]
    assert result["confirmed"] == 1 and result["skipped"] == 1
    assert result["results"][0]["excluded"][0]["reason"] == "unknown_watch_date_unsupported"


def _title_reader(ops, monkeypatch, *, broken=None):
    reads = []
    index = ops.build_index

    def build_index(cfg, *, feature):
        reads.append("full")
        return index(cfg, feature=feature)

    def read_titles(cfg, items, *, feature):
        reads.append("title")
        if broken == "raises":
            raise RuntimeError("offline")
        if broken == "none":
            return None
        wanted = {token for item in items for token in removal._tokens("", item)}
        rows = {} if broken == "empty" else index(cfg, feature=feature)
        return {key: row for key, row in rows.items() if removal._tokens(key, row) & wanted}

    monkeypatch.setattr(ops, "build_index", build_index)
    monkeypatch.setattr(ops, "read_titles", read_titles, raising=False)
    return reads


@pytest.mark.parametrize("broken,expected", [
    (None, {"title"}), ("raises", {"title", "full"}), ("none", {"title", "full"}), ("empty", {"title", "full"}),
])
def test_removing_a_watch_reads_only_that_title_when_the_provider_can(setup, monkeypatch, broken, expected):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "history")] = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    reads = _title_reader(ops, monkeypatch, broken=broken)
    assert _remove_with_live_check(movie())["removed"] == 1
    assert set(reads) == expected
    assert list(ops.live[("default", "history")]) == ["tmdb:2"]


@pytest.mark.parametrize("broken,expected", [(None, {"title"}), ("raises", {"title", "full"}), ("empty", {"title", "full"})])
def test_removing_one_viewing_reads_only_that_title_when_the_provider_can(setup, monkeypatch, broken, expected):
    s = setup
    first, second, _ = _viewing_setup(s, play_ids=False)
    reads = _title_reader(s.ops["TRAKT"], monkeypatch, broken=broken)
    payload = dict(kind="history", items=[{**first, "key": history_event_key(first)}], live_check=[{"provider": "TRAKT", "instance": "default"}])
    assert s.execute(payload)["confirmed"] == 1
    assert set(reads) == expected
    assert list(s.ops["TRAKT"].live[("default", "history")]) == [history_event_key(second)]


def test_a_watch_the_provider_does_not_confirm_is_not_reported_as_removed(setup, monkeypatch):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "history")] = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    reads = _title_reader(ops, monkeypatch)
    monkeypatch.setattr(ops, "remove", lambda cfg, items, *, feature, dry_run: dict(ok=True, count=0, confirmed_keys=[], unresolved=["tmdb:1"]))
    assert _remove_with_live_check(movie())["removed"] == 0
    assert reads == ["title"]


def test_a_large_selection_reads_everything(setup, monkeypatch):
    reads = _title_reader(setup.ops["MDBLIST"], monkeypatch)
    items = [movie(n) for n in range(1, removal.TITLE_READ_MAX + 2)]
    assert removal._title_index(setup.ops["MDBLIST"], {"instance": "default"}, "MDBLIST", "default", "history", items) is None
    assert reads == []


@pytest.mark.parametrize("provider", ["TRAKT", "SCROB", "FLOPPY", "WETRAKR", "PLEX", "JELLYFIN", "EMBY", "MDBLIST", "SILO"])
def test_title_reads_for_other_features_are_left_to_the_full_read(provider):
    ops: Any = load_sync_ops(provider)
    for feature in ("watchlist", "ratings", "collection"):
        assert ops.read_titles({}, [movie()], feature=feature) is None


def test_only_the_editor_removal_reads_single_titles():
    from pathlib import Path

    root = Path(api.__file__).resolve().parents[1]
    readers = {path.relative_to(root).as_posix() for folder in ("api", "services", "cw_platform")
               for path in (root / folder).rglob("*.py") if "read_titles" in path.read_text("utf-8")}
    assert readers == {"services/editor_removal.py"}


def test_the_preview_and_the_removal_share_one_title_read(setup, monkeypatch):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "history")] = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    reads = _title_reader(ops, monkeypatch)
    assert _remove_with_live_check(movie())["removed"] == 1
    assert reads == ["title"]


def test_a_shared_title_read_never_answers_for_another_title_or_after_a_write(setup, monkeypatch):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "history")] = {"tmdb:1": movie(), "tmdb:2": movie(2)}
    reads = _title_reader(ops, monkeypatch)
    read = lambda item, **kw: removal._title_index(ops, {"instance": "default"}, "MDBLIST", "default", "history", [item], **kw) or {}

    @removal._read_scope
    def one_removal():
        assert list(read(movie())) == ["tmdb:1"] and list(read(movie())) == ["tmdb:1"]
        assert reads == ["title"]
        assert list(read(movie(2))) == ["tmdb:2"]
        assert list(read(movie(2), fresh=True)) == ["tmdb:2"]
        removal.forget_live_reads("MDBLIST", "default", "history")
        read(movie(2))

    one_removal()
    assert reads == ["title"] * 4


def test_accounts_of_different_providers_are_removed_at_the_same_time_and_one_provider_in_order(setup, monkeypatch):
    s = setup
    s.seed("p1", "TRAKT", "default", "history", {"tmdb:1": movie()})
    s.seed("p2", "TRAKT", "second", "history", {"tmdb:1": movie()})
    s.ops["MDBLIST"].live[("default", "history")] = {"tmdb:1": movie()}
    trakt_started, mdblist_started = threading.Event(), threading.Event()
    active, order = [], []
    lock = threading.Lock()

    def tracked(ops, wait_for=None, signal=None):
        remove = ops.remove

        def run(cfg, items, *, feature, dry_run):
            with lock:
                active.append(ops.provider)
                order.append((ops.provider, cfg["instance"], len([p for p in active if p == ops.provider])))
            if signal is not None:
                signal.set()
            if wait_for is not None:
                assert wait_for.wait(5)
            try:
                return remove(cfg, items, feature=feature, dry_run=dry_run)
            finally:
                with lock:
                    active.remove(ops.provider)
        monkeypatch.setattr(ops, "remove", run)

    tracked(s.ops["TRAKT"], signal=trakt_started, wait_for=mdblist_started)
    tracked(s.ops["MDBLIST"], signal=mdblist_started, wait_for=trakt_started)
    accounts = [{"provider": "TRAKT", "instance": "default"}, {"provider": "TRAKT", "instance": "second"}, {"provider": "MDBLIST", "instance": "default"}]
    result = s.execute(dict(kind="history", items=[movie()], live_check=accounts[2:]), providers=accounts)
    assert result["removed"] == 3
    assert [(r["provider"], r["instance"]) for r in result["results"]] == [("TRAKT", "default"), ("TRAKT", "second"), ("MDBLIST", "default")]
    assert all(count == 1 for provider, _, count in order if provider == "TRAKT")
    assert [instance for provider, instance, _ in order if provider == "TRAKT"] == ["default", "second"]


def test_the_send_plans_again_when_something_was_written_after_the_preview(setup, monkeypatch):
    s = setup
    ops = s.ops["MDBLIST"]
    ops.live[("default", "ratings")] = {"tmdb:1": movie(rating=8), "tmdb:2": movie(2, rating=7)}
    reads = []
    read = ops.build_index
    ops.build_index = lambda cfg, **kw: reads.append(kw["feature"]) or read(cfg, **kw)
    payload = dict(kind="ratings", items=[movie()], live_check=[{"provider": "MDBLIST", "instance": "default"}])
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    removal.forget_live_reads("MDBLIST", "default", "ratings")
    result = api.api_editor_send({**payload, "operation": "remove", "confirmed": True, "preview_id": preview["preview_id"],
                                  "providers": [{"provider": "MDBLIST", "instance": "default"}]}, request=NO_REQUEST)
    assert result["confirmed"] == 1
    assert reads == ["ratings", "ratings"]


def test_a_kept_plan_is_used_once_and_only_for_the_same_selection(setup):
    s = setup
    s.seed("p1", "TRAKT", "default", "history", {"tmdb:1": movie(), "tmdb:2": movie(2)})
    payload = dict(kind="history", items=[movie()])
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    other = dict(kind="history", items=[movie(2)])
    assert removal._take_plan({**other, "preview_id": preview["preview_id"]}, NO_REQUEST) is None
    assert removal._take_plan({**payload, "preview_id": preview["preview_id"]}, NO_REQUEST) is not None
    assert removal._take_plan({**payload, "preview_id": preview["preview_id"]}, NO_REQUEST) is None


def test_kept_plays_are_found_in_saved_state_without_reading_the_provider(setup, monkeypatch):
    rows = [movie(n, watched_at="2026-09-01T12:00:00Z", _trakt_history_id=f"10{n}") for n in (1, 2)]
    database.save_feature_baseline(setup.root, provider="MDBLIST", feature="history",
                                   items={history_event_key(row): {**row, "_cw_event_key": history_event_key(row)} for row in rows})
    sent = []
    monkeypatch.setattr(removal, "_supports_viewings", lambda *a: True)
    monkeypatch.setattr(removal, "load_sync_ops", load_sync_ops)
    monkeypatch.setattr(removal, "_read_viewings", lambda *a, **k: pytest.fail("Saved plays are enough"))
    monkeypatch.setattr(removal, "_title_index", lambda *a, **k: pytest.fail("Saved plays are enough"))
    monkeypatch.setattr(removal, "apply_remove", lambda **kw: sent.extend(row["_trakt_history_id"] for row in kw["items"]) or {"ok": True})
    removal._clear_kept_plays({}, "MDBLIST", "default", "history", [("tmdb:1", movie())])
    assert sent == ["101"]


def test_a_live_checked_title_with_saved_state_is_removed_without_reading_the_provider(setup):
    ops = setup.ops["MDBLIST"]
    ops.live[("default", "ratings")] = {"tmdb:1": movie(rating=8), "tmdb:2": movie(2, rating=7)}
    database.save_feature_baseline(setup.root, provider="MDBLIST", feature="ratings", items=deepcopy(ops.live[("default", "ratings")]))
    ops.build_index = lambda *a, **k: pytest.fail("Saved state is enough")
    payload = dict(kind="ratings", items=[movie()], live_check=[{"provider": "MDBLIST", "instance": "default"}])
    result = setup.execute(payload)
    assert result["confirmed"] == 1
    assert list(ops.live[("default", "ratings")]) == ["tmdb:2"]
    assert list(api._load_state_items("ratings", "MDBLIST", "default")) == ["tmdb:2"]


def test_the_send_plans_again_when_settings_changed_after_the_preview(setup):
    s = setup
    ops = s.ops["MDBLIST"]
    ops.live[("default", "ratings")] = {"tmdb:1": movie(rating=8), "tmdb:2": movie(2, rating=7)}
    reads = []
    read = ops.build_index
    ops.build_index = lambda cfg, **kw: reads.append(kw["feature"]) or read(cfg, **kw)
    payload = dict(kind="ratings", items=[movie()], live_check=[{"provider": "MDBLIST", "instance": "default"}])
    preview = api.api_editor_remove_preview(payload, request=NO_REQUEST)
    s.cfg["sync"] = {**(s.cfg.get("sync") or {}), "changed_after_preview": True}
    result = api.api_editor_send({**payload, "operation": "remove", "confirmed": True, "preview_id": preview["preview_id"],
                                  "providers": [{"provider": "MDBLIST", "instance": "default"}]}, request=NO_REQUEST)
    assert result["confirmed"] == 1
    assert reads == ["ratings", "ratings"]


def test_a_floppy_watch_without_an_id_is_matched_by_its_date(setup):
    earlier = movie(watched_at="2026-09-01T12:00:00Z")
    latest = movie(watched_at="2026-09-02T12:00:00Z")
    database.save_feature_baseline(setup.root, provider="FLOPPY", feature="history",
                                   items={history_event_key(row): row for row in (earlier, latest)})
    left = removal._floppy_watch_left(None, {}, "FLOPPY", "default", "history", "tmdb:1", movie(), latest)
    assert left["watched_at"] == earlier["watched_at"]
    assert removal._floppy_watch_left(None, {}, "FLOPPY", "default", "history", "tmdb:1", movie(), earlier)["watched_at"] == latest["watched_at"]
