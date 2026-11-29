# tests/test_history_redates.py
# CrossWatch - rewatch-mode watch date correction tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any, Mapping
from unittest.mock import Mock

import pytest

from cw_platform.history_events import history_sync_key, minimal_history_item
from cw_platform.orchestrator._history_redates import (
    REDATE_FIELD,
    apply_confirmed_redates,
    history_redates_supported,
    pair_history_redates,
)
from providers.sync import _mod_SIMKL
from providers.sync.simkl import _history as history


def _movie(watched_at: str, **ids: Any) -> dict[str, Any]:
    return minimal_history_item({"type": "movie", "title": "Plan 9", "ids": ids or {"imdb": "tt0052077"},
                                 "watched_at": watched_at}, event_mode=True)


def _episode(watched_at: str, number: int = 1, **extra: Any) -> dict[str, Any]:
    row = {"type": "episode", "season": 1, "episode": number, "show_ids": {"imdb": "tt0072500"},
           "ids": {}, "watched_at": watched_at, **extra}
    return minimal_history_item(row, event_mode=True)


def _tokens(item: Mapping[str, Any]) -> set[str]:
    ids = item.get("show_ids") or item.get("ids") or {}
    suffix = f"#s{item['season']:02d}e{item['episode']:02d}" if item.get("type") == "episode" else ""
    return {f"{item.get('type')}:{k}:{v}{suffix}" for k, v in ids.items()}


def test_matching_add_and_remove_become_one_date_update() -> None:
    new, old, other = _movie("2025-03-01T12:00:00Z"), _movie("2025-01-01T12:00:00Z"), _movie("2025-01-01T12:00:00Z", imdb="tt1")
    adds, updates, removes = pair_history_redates([new, other], [old], _tokens)
    assert adds == [other]
    assert removes == []
    assert len(updates) == 1
    assert updates[0]["watched_at"] == new["watched_at"]
    assert updates[0][REDATE_FIELD] == old


def test_pairs_follow_watch_order_and_leave_extra_viewings_alone() -> None:
    adds = [_episode("2025-06-01T12:00:00Z"), _episode("2025-02-01T12:00:00Z"), _episode("2025-09-01T12:00:00Z")]
    removes = [_episode("2025-05-01T12:00:00Z"), _episode("2025-01-01T12:00:00Z")]
    left, updates, removed = pair_history_redates(adds, removes, _tokens)
    assert [(u["watched_at"], u[REDATE_FIELD]["watched_at"]) for u in updates] == [
        ("2025-02-01T12:00:00Z", "2025-01-01T12:00:00Z"),
        ("2025-06-01T12:00:00Z", "2025-05-01T12:00:00Z"),
    ]
    assert [a["watched_at"] for a in left] == ["2025-09-01T12:00:00Z"]
    assert removed == []


def test_other_episodes_are_not_paired() -> None:
    adds, removes = [_episode("2025-03-01T12:00:00Z", 2)], [_episode("2025-01-01T12:00:00Z", 1)]
    assert pair_history_redates(adds, removes, _tokens) == (adds, [], removes)


def test_confirmed_redate_moves_the_event_key() -> None:
    old, new = _movie("2025-01-01T12:00:00Z"), _movie("2025-03-01T12:00:00Z")
    idx = {old["_cw_event_key"]: old}
    update = {**new, REDATE_FIELD: old}
    assert apply_confirmed_redates(idx, [update], [], lambda it: history_sync_key(it, event_mode=True)) == 0
    assert apply_confirmed_redates(idx, [update], [new["_cw_event_key"]], lambda it: history_sync_key(it, event_mode=True)) == 1
    assert list(idx) == [new["_cw_event_key"]]
    assert REDATE_FIELD not in idx[new["_cw_event_key"]]


def test_simkl_declares_date_edits() -> None:
    assert history_redates_supported(_mod_SIMKL.OPS)
    assert not history_redates_supported(SimpleNamespace(capabilities=lambda: {"history": {"rewatches": True}}))


def test_pairs_need_a_direct_match_not_a_chain() -> None:
    tokens = {"a": {"t1"}, "r1": {"t2"}, "r2": {"t1", "t2"}}
    add = {**_movie("2025-03-01T12:00:00Z"), "_t": "a"}
    first, second = {**_movie("2025-01-01T12:00:00Z"), "_t": "r1"}, {**_movie("2025-02-01T12:00:00Z"), "_t": "r2"}
    adds, updates, removes = pair_history_redates([add], [first, second], lambda it: tokens[it["_t"]])
    assert adds == []
    assert [u[REDATE_FIELD]["_t"] for u in updates] == ["r2"]
    assert removes == [first]


def _history_index(*items: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    return {history_sync_key(it, event_mode=True): dict(it) for it in items}


PLAN9 = {"type": "movie", "title": "Plan 9", "ids": {"imdb": "tt0052077"}, "watched_at": "2025-01-01T12:00:00Z"}


def _world(config_base, monkeypatch, mode: str, *, edit_dates: bool = True, edits_succeed: bool = True):
    from cw_platform.orchestrator import Orchestrator
    from test_interactive_sync_features import feature_setup

    cfg, source, target = feature_setup(config_base, monkeypatch, "history", [], [], mode)
    cfg["pairs"][0]["features"]["history"]["rewatches"] = True
    caps = {"features": {"history": True}, "index_semantics": "present",
            "history": {"rewatches": {"read": True, "write": True}}}
    source.capabilities = lambda: caps
    target.capabilities = lambda: {**caps, "history": {**caps["history"], "edit_dates": edit_dates}}
    removed: list[list[dict[str, Any]]] = []

    def remove(_cfg, items, *, feature, dry_run=False):
        batch = [dict(x) for x in items]
        removed.append(batch)
        if not dry_run:
            for row in batch:
                target.index.pop(str(row.get("_cw_event_key") or history_sync_key(row, event_mode=True)), None)
        return {"ok": True, "count": len(batch)}

    def add(_cfg, items, *, feature, dry_run=False):
        batch = [dict(x) for x in items]
        target.add_calls.append(batch)
        if dry_run:
            return {"ok": True, "count": len(batch), "dry_run": True}
        confirmed, unresolved = [], []
        for row in batch:
            row = dict(row)
            old = row.pop(REDATE_FIELD, None)
            key = str(row.get("_cw_event_key") or history_sync_key(row, event_mode=True))
            if old is not None and not edits_succeed:
                unresolved.append({"item": row, "hint": "simkl_edit_dates_too_soon"})
                continue
            if old is not None:
                target.index.pop(str(old.get("_cw_event_key") or history_sync_key(old, event_mode=True)), None)
            target.index[history_sync_key(row, event_mode=True)] = row
            confirmed.append(key)
        return {"ok": True, "count": len(confirmed), "confirmed_keys": confirmed, "unresolved": unresolved}

    target.remove, target.add = remove, add
    source.index, target.index = _history_index(PLAN9), _history_index(PLAN9)
    assert not Orchestrator(cfg).run()["errors"]
    assert not target.add_calls and not removed
    source.index = _history_index({**PLAN9, "watched_at": "2025-03-01T12:00:00Z"})
    return cfg, source, target, removed


def _sync(cfg) -> None:
    from cw_platform.orchestrator import Orchestrator

    assert not Orchestrator(cfg).run()["errors"]


def _rows(calls: list[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    return [row for batch in calls for row in batch]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("edit_dates", [True, False])
def test_changed_watch_date_is_sent_as_update_instead_of_remove(config_base, monkeypatch, mode, edit_dates):
    cfg, source, target, removed = _world(config_base, monkeypatch, mode, edit_dates=edit_dates)
    _sync(cfg)
    sent = _rows(target.add_calls)
    assert [row["watched_at"] for row in sent] == ["2025-03-01T12:00:00Z"]
    if edit_dates:
        assert sent[0][REDATE_FIELD]["watched_at"] == "2025-01-01T12:00:00Z"
        assert removed == []
    else:
        assert REDATE_FIELD not in sent[0]
        assert [row["watched_at"] for row in _rows(removed)] == ["2025-01-01T12:00:00Z"]
    assert not source.add_calls


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_next_sync_after_redate_is_quiet(config_base, monkeypatch, mode):
    cfg, source, target, removed = _world(config_base, monkeypatch, mode)
    _sync(cfg)
    assert [row["watched_at"] for row in target.index.values()] == ["2025-03-01T12:00:00Z"]
    before = len(target.add_calls)
    _sync(cfg)
    _sync(cfg)
    assert len(target.add_calls) == before
    assert removed == [] and not source.add_calls
    assert [row["watched_at"] for row in source.index.values()] == ["2025-03-01T12:00:00Z"]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_failed_redate_never_turns_into_a_remove(config_base, monkeypatch, mode):
    cfg, source, target, removed = _world(config_base, monkeypatch, mode, edits_succeed=False)
    for _ in range(4):
        _sync(cfg)
    sent = _rows(target.add_calls)
    assert sent and all(REDATE_FIELD in row for row in sent)
    assert removed == []
    assert [row["watched_at"] for row in target.index.values()] == ["2025-01-01T12:00:00Z"]
    assert not source.add_calls


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_blocked_add_does_not_leave_a_lone_remove(config_base, monkeypatch, mode):
    from cw_platform.orchestrator import _pairs_oneway, _pairs_twoway

    cfg, source, target, removed = _world(config_base, monkeypatch, mode)
    for module in (_pairs_oneway, _pairs_twoway):
        monkeypatch.setattr(module, "apply_blocklist", lambda _store, items, **_k: [])
    _sync(cfg)
    assert removed == []
    assert [row[REDATE_FIELD]["watched_at"] for row in _rows(target.add_calls)] == ["2025-01-01T12:00:00Z"]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("select", [True, False])
def test_interactive_sync_shows_one_update(config_base, monkeypatch, mode, select):
    from cw_platform.orchestrator._interactive import InteractivePlan
    from test_interactive_sync import run

    cfg, source, target, removed = _world(config_base, monkeypatch, mode)
    preview = InteractivePlan()
    run(cfg, preview)
    assert [(row["operation"], row["provider"]) for row in preview.rows.values()] == [("update", "DST")]
    assert not _rows(target.add_calls) or all(REDATE_FIELD in row for row in _rows(target.add_calls))
    target.add_calls.clear()
    run(cfg, InteractivePlan(preview=False, selected=set(preview.rows) if select else set()))
    assert removed == []
    if select:
        assert [row[REDATE_FIELD]["watched_at"] for row in _rows(target.add_calls)] == ["2025-01-01T12:00:00Z"]
    else:
        assert not _rows(target.add_calls)
        _sync(cfg)
        assert [row[REDATE_FIELD]["watched_at"] for row in _rows(target.add_calls)] == ["2025-01-01T12:00:00Z"]
    assert removed == []
    assert not source.add_calls
    _sync(cfg)
    assert len(_rows(target.add_calls)) == 1
    assert [row["watched_at"] for row in target.index.values()] == ["2025-03-01T12:00:00Z"]


def _response(payload: Any, status: int = 201) -> SimpleNamespace:
    return SimpleNamespace(status_code=status, text=json.dumps(payload), json=lambda: payload)


def _ok(**extra: Any) -> dict[str, Any]:
    return {"updated": {"movies": 0, "episodes": 0, "statuses": []},
            "not_found": {"movies": [], "shows": [], "episodes": []}, "errors": [], **extra}


@pytest.fixture
def simkl(monkeypatch):
    session = SimpleNamespace(post=Mock(return_value=_response(_ok())), get=Mock())
    adapter = SimpleNamespace(client=SimpleNamespace(session=session),
                              cfg=SimpleNamespace(timeout=5, access_token="simkl_at_test"),
                              config={"_cw_history_rewatches": True}, raw_cfg={})
    monkeypatch.setattr(history, "_headers", lambda *a, **k: {})
    monkeypatch.setattr(history, "_rewatch_account_ok", lambda adapter: True)
    verified = Mock(side_effect=lambda adapter, items, rewatches: {history._thaw_key(it) for it in items})
    monkeypatch.setattr(history, "_verify_history_adds", verified)
    return adapter, session, verified


def _redate(new: Mapping[str, Any], old: Mapping[str, Any]) -> dict[str, Any]:
    return {**new, REDATE_FIELD: dict(old)}


def _sent(session: Mock) -> list[tuple[str, Any]]:
    return [(call.args[0], call.kwargs["json"]) for call in session.post.call_args_list]


def test_simkl_movie_redate_uses_edit_dates_and_never_removes(simkl):
    adapter, session, _ = simkl
    old = _movie("2025-01-01T12:00:00Z", simkl=64158, imdb="tt0052077")
    old["simkl_bucket"] = "movies"
    item = _redate(_movie("2025-03-01T12:00:00Z", imdb="tt0052077", tmdb="10513"), old)
    count, unresolved = history.add(adapter, [item])
    assert (count, unresolved) == (1, [])
    assert adapter._simkl_history_add_confirmed_keys == [item["_cw_event_key"]]
    assert _sent(session) == [(history.URL_EDIT_DATES, {"movies": [
        {"ids": {"imdb": "tt0052077", "simkl": "64158"}, "watched_at": "2025-03-01T12:00:00Z"}]})]


def test_simkl_rewatch_episode_keeps_session_and_reports_too_soon(simkl):
    adapter, session, verified = simkl
    old = _episode("2025-02-10T12:00:00Z", rewatch_id=881993, simkl_bucket="shows")
    item = _redate(_episode("2025-01-06T12:00:00Z"), old)
    session.post.return_value = _response(_ok(errors=[{
        "request": {"ids": {"imdb": "tt0072500"}, "rewatch_id": 881993,
                    "seasons": [{"number": 1, "episodes": [{"number": 1, "watched_at": "2025-01-06T12:00:00Z"}]}]},
        "error": {"code": "too_soon", "ref_date": "2025-01-05T12:00:00Z", "min_gap_days": 2}}]))
    count, unresolved = history.add(adapter, [item])
    assert count == 0
    assert [row["hint"] for row in unresolved] == ["simkl_edit_dates_too_soon"]
    assert _sent(session) == [(history.URL_EDIT_DATES, {"shows": [{
        "ids": {"imdb": "tt0072500"}, "rewatch_id": 881993,
        "seasons": [{"number": 1, "episodes": [{"number": 1, "watched_at": "2025-01-06T12:00:00Z"}]}]}]})]
    verified.assert_not_called()


def test_simkl_unwatched_episode_is_unresolved(simkl):
    adapter, session, _ = simkl
    item = _redate(_episode("2025-01-06T12:00:00Z", 3), _episode("2025-01-02T12:00:00Z", 3, simkl_bucket="shows"))
    session.post.return_value = _response(_ok(not_found={"movies": [], "shows": [], "episodes": [
        {"ids": {"imdb": "tt0072500"}, "seasons": [{"number": 1, "episodes": [{"number": 3}]}]}]}))
    count, unresolved = history.add(adapter, [item])
    assert count == 0
    assert [row["hint"] for row in unresolved] == ["simkl_edit_dates_not_watched"]


def test_simkl_anime_redate_uses_simkl_episode_number(simkl):
    adapter, session, _ = simkl
    old = _episode("2025-01-02T12:00:00Z", 14, simkl_bucket="anime", _simkl_episode_number=2)
    old["show_ids"] = {"simkl": "39687", "tvdb": "267440"}
    item = _redate(_episode("2025-01-09T12:00:00Z", 14), old)
    count, _ = history.add(adapter, [item])
    assert count == 1
    assert _sent(session) == [(history.URL_EDIT_DATES, {"anime": [
        {"ids": {"simkl": 39687}, "episodes": [{"number": 2, "watched_at": "2025-01-09T12:00:00Z"}]}]})]


def test_simkl_v1_token_skips_redate_without_writing(simkl):
    adapter, session, _ = simkl
    adapter.cfg.access_token = "legacy-token"
    item = _redate(_movie("2025-03-01T12:00:00Z"), _movie("2025-01-01T12:00:00Z"))
    count, unresolved = history.add(adapter, [item])
    assert count == 0
    assert [row["hint"] for row in unresolved] == ["simkl_edit_dates_requires_auth_v2"]
    session.post.assert_not_called()


def test_simkl_failed_readback_does_not_confirm(simkl):
    adapter, session, verified = simkl
    verified.side_effect = lambda adapter, items, rewatches: set()
    item = _redate(_movie("2025-03-01T12:00:00Z"), _movie("2025-01-01T12:00:00Z"))
    count, unresolved = history.add(adapter, [item])
    assert count == 0
    assert [row["hint"] for row in unresolved] == ["simkl_write_response_unconfirmed:edit_dates"]


def test_nearest_add_is_paired_with_a_moved_watch() -> None:
    adds = [_movie("2025-01-01T12:00:00Z"), _movie("2025-05-01T12:00:00Z")]
    left, updates, removes = pair_history_redates(adds, [_movie("2025-04-01T12:00:00Z")], _tokens)
    assert [(u["watched_at"], u[REDATE_FIELD]["watched_at"]) for u in updates] == [("2025-05-01T12:00:00Z", "2025-04-01T12:00:00Z")]
    assert [a["watched_at"] for a in left] == ["2025-01-01T12:00:00Z"]
    assert removes == []


def _simkl_movie(watched_at: str, rewatch_id: int | None = None) -> tuple[str, dict[str, Any]]:
    row = {"type": "movie", "ids": {"simkl": "64158", "tmdb": "10513"}, "watched_at": watched_at,
           "simkl_bucket": "movies", "is_rewatch": rewatch_id is not None}
    if rewatch_id is not None:
        row["rewatch_id"] = rewatch_id
    return f"tmdb:10513@{history._as_epoch(watched_at)}", row


def test_simkl_delta_with_only_a_rewatch_row_keeps_the_original_watch() -> None:
    original, session = _simkl_movie("2025-01-01T12:00:00Z"), _simkl_movie("2025-04-01T12:00:00Z", 7)
    moved = _simkl_movie("2025-05-01T12:00:00Z", 7)
    final = history._delta_replace_cache(dict([original, session]), dict([moved]))
    assert sorted(final) == sorted([original[0], moved[0]])
    final = history._delta_replace_cache(dict([original, session]), dict([_simkl_movie("2025-02-01T12:00:00Z")]))
    assert sorted(final) == sorted([session[0], _simkl_movie("2025-02-01T12:00:00Z")[0]])


def test_simkl_show_rewatch_episodes_carry_the_session_id() -> None:
    show = {"title": "Fawlty Towers", "year": 1975, "ids": {"simkl": 5498, "imdb": "tt0072500"}}
    rows = [
        {"show": show, "is_rewatch": False, "last_watched_at": "2025-01-02T12:00:00Z",
         "seasons": [{"number": 1, "episodes": [{"number": 1, "watched_at": "2025-01-01T12:00:00Z"}]}]},
        {"show": show, "is_rewatch": True, "rewatch_id": 881993, "rewatch_status": "active",
         "seasons": [{"number": 1, "episodes": [{"number": 1, "watched_at": "2025-02-10T12:00:00Z"}]}]},
    ]
    out, *_ = history._parse_rows([], rows, [], limit=None)
    by_date = {v["watched_at"]: v for v in out.values()}
    assert by_date["2025-02-10T12:00:00Z"]["rewatch_id"] == 881993
    assert by_date["2025-02-10T12:00:00Z"]["is_rewatch"] is True
    assert "rewatch_id" not in by_date["2025-01-01T12:00:00Z"]
    assert by_date["2025-01-01T12:00:00Z"]["is_rewatch"] is False


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("upsert", [False, True])
def test_editor_date_fix_in_normal_sync(config_base, monkeypatch, mode, upsert):
    cfg, source, target, removed = _world(config_base, monkeypatch, mode)
    cfg["pairs"][0]["features"]["history"]["rewatches"] = False
    caps = target.capabilities()
    target.capabilities = lambda: {**caps, "history": {**caps["history"], "upsert": upsert, "edit_dates": not upsert}}
    source.index = _history_index(PLAN9)
    key = next(iter(source.index))
    fixed = {**PLAN9, "watched_at": "2025-03-01T12:00:00Z"}

    def manual_policy(_state, provider, _feature, _instance="default"):
        return ({key: dict(fixed)}, set()) if provider == "SRC" else ({}, set())

    for module in ("cw_platform.orchestrator._pairs_oneway", "cw_platform.orchestrator._pairs_twoway"):
        monkeypatch.setattr(f"{module}._manual_policy", manual_policy)
    _sync(cfg)
    sent = _rows(target.add_calls)
    assert [row["watched_at"] for row in sent] == ["2025-03-01T12:00:00Z"]
    if upsert:
        assert REDATE_FIELD not in sent[0]
    else:
        assert sent[0][REDATE_FIELD]["watched_at"] == "2025-01-01T12:00:00Z"
        assert [row["watched_at"] for row in target.index.values()] == ["2025-03-01T12:00:00Z"]
        _sync(cfg)
        _sync(cfg)
        assert len(_rows(target.add_calls)) == 1
    assert removed == [] and not source.add_calls


def test_simkl_normal_sync_date_fix_is_checked_by_date(simkl):
    adapter, session, verified = simkl
    adapter.config = {}
    old = {"type": "movie", "ids": {"simkl": "64158", "imdb": "tt0052077"}, "watched_at": "2025-01-01T12:00:00Z", "simkl_bucket": "movies"}
    item = {"type": "movie", "ids": {"imdb": "tt0052077"}, "watched_at": "2025-03-01T12:00:00Z", REDATE_FIELD: old}
    count, unresolved = history.add(adapter, [item])
    assert (count, unresolved) == (1, [])
    assert _sent(session) == [(history.URL_EDIT_DATES, {"movies": [
        {"ids": {"simkl": "64158", "imdb": "tt0052077"}, "watched_at": "2025-03-01T12:00:00Z"}]})]
    checked = verified.call_args.args[1]
    assert all(row["_cw_rewatch_sync"] is True for row in checked)
    assert adapter._simkl_history_add_confirmed_keys == [history._thaw_key(item)]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_pending_remove_retry_of_the_old_watch_is_not_sent(config_base, monkeypatch, mode):
    cfg, source, target, removed = _world(config_base, monkeypatch, mode)
    old_key, old = next(iter(target.index.items()))
    asked: list[str] = []

    def pending(dst, feature, instance=None):
        asked.append(dst)
        return [{"key": old_key, "reason": "apply:remove:failed", "feature": feature, "item": dict(old)}] if dst == "DST" else []

    for module in ("cw_platform.orchestrator._pairs_oneway", "cw_platform.orchestrator._pairs_twoway"):
        monkeypatch.setattr(f"{module}.load_unresolved_pending", pending)
    _sync(cfg)
    assert "DST" in asked
    assert removed == []
    assert [row[REDATE_FIELD]["watched_at"] for row in _rows(target.add_calls)] == ["2025-01-01T12:00:00Z"]
    assert [row["watched_at"] for row in target.index.values()] == ["2025-03-01T12:00:00Z"]
