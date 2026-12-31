# tests/test_ignored_tools.py
# CrossWatch - Tests for ignored items in the Analyzer, when copying missing items and in assistant answers
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, cast

import pytest

import services.analyzer as an
from api import editorAPI
from cw_platform.id_map import canonical_key
from cw_platform.ignored_items import ITEM, REASON, SHOW, make_rule
from cw_platform.local_db import ignored_items as storage
from cw_platform.local_db import manual_policy
from services import editor_removal, ignored_access
from services.ignored_items import ignored_flags

FEATURES = {"history": {"enable": True, "add": True}, "watchlist": {"enable": True, "add": True}}
CFG: dict[str, Any] = {"sync": {}, "runtime": {}, "pairs": [
    {"id": "p1", "source": "TRAKT", "target": "SIMKL", "mode": "one-way", "enabled": True, "features": FEATURES}]}
MOVIE = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "watched_at": "2026-01-01T10:00:00Z"}
FILM = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865"}, "watched_at": "2026-01-02T10:00:00Z"}


def episode(number: int) -> dict[str, Any]:
    return {"type": "episode", "title": f"Episode {number}", "series_title": "Monk", "season": 1, "episode": number, "ids": {},
            "show_ids": {"tmdb": "1695"}, "watched_at": f"2026-02-0{number}T10:00:00Z"}


def add(base: Any, item: dict[str, Any], kind: str = ITEM, **options: Any) -> int:
    rule = make_rule(item, kind, **{"provider": "TRAKT", "pair_id": "p1", "feature": "", **options})
    assert rule
    storage.add(base, [rule], "b")
    return next(iter(storage.rows(base)))["id"]


@pytest.fixture
def base(config_base, monkeypatch):
    monkeypatch.setattr(an, "CONFIG_DIR", config_base)
    monkeypatch.setattr(an, "_load_manual_state", lambda: {})
    monkeypatch.setattr(editorAPI, "_STATE_BASE", config_base)
    return config_base


def analyze(*items: dict[str, Any], present: tuple[dict[str, Any], ...] = (), feature: str = "history"):
    def block(rows):
        return {feature: {"baseline": {"items": {canonical_key(row): row for row in rows}}}}

    state = {"providers": {"TRAKT": block(items), "SIMKL": block(present)}}
    context = an._analysis_context(state, CFG)
    return state, context, an._problems(state, cfg=CFG, ctx=context, include_system=False, include_hints=False)


def test_ignored_items_are_not_missing_and_can_be_undone_from_the_list(base, monkeypatch) -> None:
    show = add(base, episode(1), SHOW)
    state, context, problems = analyze(MOVIE, episode(1), episode(2), present=(episode(2),))
    assert [(row["type"], row["title"]) for row in problems if row["type"] in ("missing_peer", "blocked_manual")] == [
        ("missing_peer", "Heat"), ("blocked_manual", "Episode 1")]
    held = next(row for row in problems if row["type"] == "blocked_manual")
    assert held["ignored"]["id"] == show and held["ignored"]["kind"] == SHOW and held["targets"] == ["SIMKL"]
    stats = an._pair_stats(state, CFG, context)[0]
    assert (stats["total"], stats["unsynced"]) == (1, 1)
    assert an._pair_exclusions(state, CFG, context)[0]["excluded_ignored"] == 2
    monkeypatch.setattr(an, "_unresolved_records", lambda _scopes: [])
    rows = an._attention_from_analysis(problems, None, context)
    assert rows["counts"]["total"] == 1 and rows["counts"]["blocked"] == 0


def test_ignored_items_do_not_wait_for_a_retry(base, monkeypatch) -> None:
    _, context, problems = analyze(MOVIE, FILM)
    record = {"provider": "SIMKL", "feature": "history", "key": canonical_key(FILM), "item": FILM, "alias_keys": [canonical_key(FILM)]}
    monkeypatch.setattr(an, "_unresolved_records", lambda _scopes: [record])
    assert an._attention_from_analysis(problems, None, context)["counts"]["pending_retry"] == 1
    add(base, FILM)
    _, context, problems = analyze(MOVIE, FILM)
    assert an._attention_from_analysis(problems, None, context)["counts"]["pending_retry"] == 0


def test_a_rule_for_another_pair_or_feature_does_not_hide_the_item(base) -> None:
    add(base, MOVIE, pair_id="p2")
    add(base, MOVIE, feature="watchlist")
    _, context, problems = analyze(MOVIE)
    assert [row["type"] for row in problems if row.get("title") == "Heat"] == ["missing_peer"]
    assert context.skip_reason("TRAKT", "watchlist", "SIMKL", MOVIE) == REASON


def test_ignoring_changes_the_saved_analysis_stamp(base) -> None:
    before = an._db_signature()
    rule = add(base, MOVIE)
    after = an._db_signature()
    storage.remove(base, [rule], ())
    assert before != after and an._db_signature() != after


def test_the_analyzer_ignores_the_saved_item_not_the_shown_row(base, monkeypatch) -> None:
    saved = {**episode(1), "watched_at": "2026-02-01T10:00:00Z"}
    monkeypatch.setattr(ignored_access, "load_config", lambda: CFG)
    monkeypatch.setattr(ignored_access, "request_user", lambda _request: None)
    monkeypatch.setattr(editorAPI, "_load_state_items", lambda kind, provider, instance: {"k": saved} if (provider, instance) == ("TRAKT", "default") else {})
    shown = {"type": "episode", "title": "Episode 1", "series_title": "Monk", "season": 1, "episode": 1, "ids": {}}

    def ignore(**options: Any) -> dict[str, Any]:
        row = {"provider": "SIMKL", "pair_id": "p1", "feature": "history", "item": shown, "key_provider": "TRAKT", **options}
        ignored_access.ignore_titles(ignored_access.IgnoreRequest(what="here", origin="analyzer", items=[row]), cast(Any, None))
        return next(iter(storage.rows(base)))

    rule = ignore(key="k")
    assert rule["show_ids"] == {"tmdb": "1695"} and rule["watched_at"] and rule["origin"] == "analyzer"
    assert ignore(key="tmdb:1695#s01e01@1769940000")["watched_at"] == 1769940000


def test_copying_leaves_ignored_items_out_but_one_title_can_still_be_sent(base, monkeypatch) -> None:
    monkeypatch.setattr(editorAPI, "load_config", lambda: CFG)
    monkeypatch.setattr(editorAPI, "_editor_send_targets", lambda *_: [{"provider": "SIMKL", "instance": "default"}])
    monkeypatch.setattr(editorAPI, "_filter_targets_for_request", lambda _cfg, _request, targets: targets)
    monkeypatch.setattr(editor_removal, "presence_and_records", lambda _cfg, _feature, _provider, _instance, items: ([False] * len(items), {}))
    add(base, episode(1), SHOW, provider="SIMKL", pair_id="")
    manual_policy.save_policy(base, {"version": 1, "providers": {"SIMKL": {"history": {"blocks": [canonical_key(FILM)]}}}})

    def check(*items: dict[str, Any]) -> dict[str, Any]:
        return editorAPI.api_editor_send_missing({"kind": "history", "items": list(items), "providers": [{"provider": "SIMKL"}], "review": True},
                                                 request=cast(Any, None))["results"][0]

    found = check(MOVIE, episode(1), FILM, episode(2))
    assert found["missing"] == [0, 1, 2, 3] and found["ignored"] == [1, 2, 3]
    assert "ignored" not in check(episode(1))


def test_copying_uses_the_rules_of_the_destination_only(base) -> None:
    add(base, MOVIE)
    add(base, FILM, provider="TRAKT", pair_id="")
    flags = {place: ignored_flags(base, CFG, [MOVIE, FILM], feature="history", place=(place, "default")) for place in ("SIMKL", "TRAKT", "MDBLIST")}
    assert flags == {"SIMKL": [True, False], "TRAKT": [True, True], "MDBLIST": [False, False]}


def test_the_assistant_sees_why_an_item_is_ignored(base, monkeypatch) -> None:
    from services import assistant_state

    monkeypatch.setattr(assistant_state, "CONFIG", base)
    add(base, episode(1), SHOW, provider="SIMKL", pair_id="")
    found = assistant_state._ignored_by(CFG["pairs"][0], "history", [episode(2)])
    assert (found["covers"], found["scope"], found["feature"]) == (SHOW, "all pairs with this account", "all features")
    assert assistant_state._ignored_by(CFG["pairs"][0], "history", [MOVIE]) is None


def test_ignored_items_have_no_id_warnings(base) -> None:
    wrong = {**MOVIE, "ids": {"tmdb": "949", "imdb": "heat"}}
    local = {"type": "movie", "title": "Home video", "year": 2020, "ids": {"plex": "77"}, "watched_at": "2026-01-03T10:00:00Z"}
    names = {"invalid_id_format", "key_ids_mismatch", "key_missing_ids"}

    def warnings() -> set[tuple[str, str]]:
        state = {"providers": {"TRAKT": {"history": {"baseline": {"items": {"tmdb:111": wrong, "plex:77": local}}}},
                               "SIMKL": {"history": {"baseline": {"items": {}}}}}}
        problems = an._problems(state, cfg=CFG, ctx=an._analysis_context(state, CFG), include_system=False, include_hints=False)
        return {(row["type"], row["item_title"]) for row in problems if row["type"] in names}

    assert warnings() == {("invalid_id_format", "Heat"), ("key_ids_mismatch", "Heat"), ("key_missing_ids", "Home video")}
    add(base, wrong)
    assert warnings() == {("key_missing_ids", "Home video")}
    add(base, local)
    assert warnings() == set()
