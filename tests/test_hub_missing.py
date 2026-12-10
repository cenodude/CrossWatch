# tests/test_hub_missing.py
# CrossWatch - Hub counts a title as missing only where a sync can add it, when the account asks for that
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from cw_platform import library_presence as lp
from cw_platform.id_map import canonical_key
from cw_platform.local_db import pair_skips as store
from cw_platform.orchestrator import Orchestrator
from cw_platform.pair_scope import pair_feature_scope
from services import dashboard_widgets, hub_missing, profile_history
from test_library_presence import enable_presence, history_setup, movie

HEAT = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": 949, "imdb": "tt0113277"}, "watched_at": "2026-09-10T20:00:00Z"}
ALIEN = {"type": "movie", "title": "Alien", "year": 1979, "ids": {"tmdb": 348}, "watched_at": "2026-09-11T20:00:00Z"}
DUNE = {"type": "movie", "title": "Dune", "year": 2021, "ids": {"tmdb": 438631}, "watched_at": "2026-09-12T20:00:00Z"}
PLEX = ("PLEX", "default")


@pytest.fixture(autouse=True)
def _isolate(config_base, monkeypatch):
    monkeypatch.setattr(dashboard_widgets, "_history_alias_representatives", lambda: {})
    monkeypatch.setattr(dashboard_widgets, "_metadata_manager", lambda: None)
    profile_history.clear_history_cache()
    yield
    profile_history.clear_history_cache()


def test_title_tokens_use_external_ids_per_title():
    assert lp.title_tokens({"type": "movie", "ids": {"tmdb": 949, "imdb": "TT0113277", "plex": "x"}}) == ["movie|tmdb:949", "movie|imdb:tt0113277"]
    assert lp.title_tokens({"type": "show", "ids": {"tvdb": "81189"}}) == ["show|tvdb:81189"]
    episode = {"type": "episode", "season": 2, "episode": 3, "ids": {"tvdb": "1"}, "show_ids": {"tmdb": "1396"}}
    nested = {"type": "episode", "season": "2", "episode": "3", "ids": {"show_ids": {"tmdb": 1396}}}
    assert lp.title_tokens(episode) == lp.title_tokens(nested) == ["episode|tmdb:1396|s2|e3"]
    assert lp.title_tokens({"type": "season", "season": 1, "show_ids": {"tmdb": "1396"}}) == ["season|tmdb:1396|s1"]
    assert lp.title_tokens({"type": "episode", "season": 1, "ids": {}, "show_ids": {"tmdb": "1"}}) == []
    assert lp.title_tokens({"type": "movie", "ids": {"simkl": "5"}}) == []


def test_media_servers_count_only_what_sync_can_add_by_default():
    assert not hub_missing.counts_all({}, "history", "PLEX", "default")
    assert not hub_missing.counts_all({}, "ratings", "kodi", "living")
    assert hub_missing.counts_all({}, "history", "TRAKT", "default")
    assert hub_missing.counts_all({}, "collection", "PLEX", "default")

    cfg: dict[str, Any] = {}
    hub_missing.save(cfg, "history", [("PLEX", "default"), ("TRAKT", "default")], ["PLEX:default"])
    assert cfg["hub"]["count_missing"] == {"history": {"PLEX:default": True, "TRAKT:default": False}}
    assert hub_missing.counts_all(cfg, "history", "PLEX", "default")
    assert not hub_missing.counts_all(cfg, "history", "TRAKT", "default")
    assert not hub_missing.counts_all(cfg, "ratings", "PLEX", "default")

    hub_missing.save(cfg, "history", [("PLEX", "default")], [])
    assert cfg["hub"]["count_missing"] == {"history": {"TRAKT:default": False}}
    hub_missing.save(cfg, "history", [("TRAKT", "default")], ["TRAKT:default"])
    assert "history" not in cfg["hub"]["count_missing"]


def _state() -> dict[str, Any]:
    return {"providers": {
        "TRAKT": {"history": {"baseline": {"items": {"tmdb:949@1": HEAT, "tmdb:348@1": ALIEN, "tmdb:438631@1": DUNE}}}},
        "PLEX": {"history": {"baseline": {"items": {"tmdb:949@1": HEAT}}}},
    }}


def _payload(limited=None, **kw: Any) -> dict[str, Any]:
    index = profile_history.build_history_index("synced", state=_state(), tracker_items={}, user_filter={}, limited=limited)
    return profile_history.build_history_payload(index, resolve_art=False, **kw)


def _titles(payload: dict[str, Any]) -> list[str]:
    return sorted(item["title"] for item in payload["items"])


def _missing(payload: dict[str, Any], provider: str) -> int:
    return next(ref["missing"] for ref in payload["endpoints"] if ref["provider"] == provider)


def test_hub_counts_follow_the_rules_per_account():
    plain = _payload()
    assert _missing(plain, "PLEX") == 2 and plain["stats"]["partial"] == 2

    chips = {"Heat": [], "Alien": ["PLEX"], "Dune": ["PLEX"]}
    assert {item["title"]: [ref["provider"] for ref in item["missing"]] for item in plain["items"]} == chips

    unreachable = _payload(lambda endpoints: {PLEX: None})
    assert _missing(unreachable, "PLEX") == 0 and unreachable["stats"]["partial"] == 0
    assert _missing(unreachable, "TRAKT") == 0
    assert {item["title"]: [ref["provider"] for ref in item["missing"]] for item in unreachable["items"]} == chips

    absent = frozenset(lp.title_tokens(ALIEN))
    library = _payload(lambda endpoints: {PLEX: absent, ("SIMKL", "default"): None})
    assert _missing(library, "PLEX") == 1 and library["stats"]["partial"] == 1
    assert {item["title"]: [ref["provider"] for ref in item["missing"]] for item in library["items"]} == chips
    rule = lambda endpoints: {PLEX: absent}
    assert _titles(_payload(coverage="partial")) == ["Alien", "Dune"]
    assert _titles(_payload(rule, coverage="partial")) == ["Dune"]
    assert _titles(_payload(rule, missing="PLEX:default")) == ["Dune"]
    assert _titles(_payload(lambda endpoints: {PLEX: None}, coverage="full")) == ["Alien", "Dune", "Heat"]

    broken = _payload(lambda endpoints: (_ for _ in ()).throw(RuntimeError("db")))
    assert _missing(broken, "PLEX") == 2


def _rules(cfg: dict[str, Any], config_base) -> dict[tuple[str, str], Any]:
    return hub_missing.rules(cfg, "history", [("DST", "default"), ("SRC", "default")], config_base)


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_sync_records_titles_not_in_the_library_for_the_hub(config_base, monkeypatch, mode):
    cfg, _src, dst = history_setup(config_base, monkeypatch, [movie(1), movie(2)], [], mode=mode, options={lp.OPTION: True})
    cfg["hub"] = {"count_missing": {"history": {"DST:default": False, "SRC:default": False}}}
    enable_presence(dst, {canonical_key(movie(2))})
    Orchestrator(cfg).run(dry_run=False, pair_scope_ids=["p1"])

    scope = pair_feature_scope(cfg, cfg["pairs"][0], "history", 1)
    stored = store.load(config_base, {scope})[(scope, "history")]
    assert stored["not_in_library"] == {"DST": lp.title_tokens(movie(2))}
    rules = _rules(cfg, config_base)
    assert rules[("DST", "default")] == frozenset(lp.title_tokens(movie(2)))
    assert ("SRC", "default") not in rules if mode == "two-way" else rules[("SRC", "default")] is None


def test_failed_check_keeps_the_last_list_and_a_clean_check_clears_it(config_base, monkeypatch):
    cfg, _src, dst = history_setup(config_base, monkeypatch, [movie(1), movie(2)], [], options={lp.OPTION: True})
    cfg["hub"] = {"count_missing": {"history": {"DST:default": False}}}
    enable_presence(dst, {canonical_key(movie(2))})
    Orchestrator(cfg).run(dry_run=False, pair_scope_ids=["p1"])
    expected = frozenset(lp.title_tokens(movie(2)))
    assert _rules(cfg, config_base)[("DST", "default")] == expected

    enable_presence(dst, set(), error=RuntimeError("library unavailable"))
    Orchestrator(cfg).run(dry_run=False, pair_scope_ids=["p1"])
    assert _rules(cfg, config_base)[("DST", "default")] == expected

    enable_presence(dst, set())
    Orchestrator(cfg).run(dry_run=False, pair_scope_ids=["p1"])
    assert ("DST", "default") not in _rules(cfg, config_base)


def test_option_off_records_nothing(config_base, monkeypatch):
    cfg, _src, dst = history_setup(config_base, monkeypatch, [movie(1), movie(2)], [])
    enable_presence(dst, {canonical_key(movie(2))})
    Orchestrator(cfg).run(dry_run=False, pair_scope_ids=["p1"])
    scope = pair_feature_scope(cfg, cfg["pairs"][0], "history", 1)
    assert "not_in_library" not in (store.load(config_base, {scope}).get((scope, "history")) or {})


def test_signature_changes_when_a_list_is_saved(config_base, monkeypatch):
    cfg, _src, dst = history_setup(config_base, monkeypatch, [movie(1), movie(2)], [], options={lp.OPTION: True})
    before = hub_missing.signature(cfg, "history", config_base)
    enable_presence(dst, {canonical_key(movie(2))})
    Orchestrator(cfg).run(dry_run=False, pair_scope_ids=["p1"])
    assert hub_missing.signature(cfg, "history", config_base) != before
    assert hub_missing.signature(cfg, "collection", config_base) == ()
