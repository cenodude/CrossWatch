# tests/test_review_store.py
# CrossWatch - Reviewed sync issues stay small and follow item-level Mark reviewed.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sqlite3

import pytest

from cw_platform.event_archive import groups
from cw_platform.orchestrator._reviewed import item_signature, reviewed_keys
from cw_platform.review_store import ReviewedIssueStore


@pytest.fixture(autouse=True)
def _isolated(config_base):
    return config_base


def _rows(store: ReviewedIssueStore) -> list[int]:
    with sqlite3.connect(store.path) as conn:
        return [conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] for table in ("issues", "set_members")]


def test_repeated_runs_store_each_issue_once():
    store = ReviewedIssueStore()
    blocked = [{"signature": f"s{n}", "title": f"Title {n}", "reason": "blocked"} for n in range(3)]
    for run in range(20):
        store.record_issues(f"r{run}", "", blocked)
    store.record_issues("r19", "pair", [{"signature": "status", "title": "Status", "reason": "conflict"}])
    assert _rows(store) == [4, 4]
    assert store.run_issues("r0") == {"open": 3, "reviewed": 0}
    assert store.run_issues("r19") == {"open": 4, "reviewed": 0}
    assert store.review_run("r19") == {"open": 0, "reviewed": 4}
    assert store.unreview_run("r3") == {"open": 3, "reviewed": 0}
    assert store.run_issues("r19") == {"open": 3, "reviewed": 1}


def _events_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE events(group_id INTEGER, event_type TEXT, feature TEXT, destination_provider TEXT, "
                 "destination_instance TEXT, item_key TEXT, title TEXT, season INTEGER, episode INTEGER, reason_code TEXT)")
    conn.executemany("INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?,?)", [
        (5, "write_failed", "history", "SIMKL", None, "tmdb:3", "Movie", None, None, "apply:add:failed"),
        (5, "unresolved_recorded", "history", "SIMKL", None, "tmdb:3", "Movie", None, None, "apply:add:failed"),
        (5, "write_succeeded", "history", "SIMKL", None, "tmdb:4", "Other", None, None, None),
        (6, "blackbox_blocked", "ratings", "TRAKT", "home", "tmdb:9", "Show", 1, 2, "flapper"),
        (7, "unresolved_recorded", "history", "SIMKL", None, "tmdb:8", "Elsewhere", None, None, "x"),
    ])
    return conn


def test_group_problem_items_lists_only_failed_items_of_those_groups():
    rows = groups.group_problem_items([5, 6], conn=_events_db())
    assert sorted((row["feature"], row["item_key"]) for row in rows) == [("history", "tmdb:3"), ("ratings", "tmdb:9")]


def test_marking_an_item_reviewed_silences_that_item(monkeypatch):
    from api import eventsAPI
    conn = _events_db()
    real = groups.group_problem_items
    monkeypatch.setattr(groups, "group_problem_items", lambda ids: real(ids, conn=conn))

    eventsAPI._set_items_reviewed([5], True)
    assert reviewed_keys("history", "SIMKL", "default", ["tmdb:3", "tmdb:4", "tmdb:8"]) == {"tmdb:3"}
    result = eventsAPI._with_reviewed_items({"ok": True, "group_ids": [6]}, True)
    assert "group_ids" not in result
    assert reviewed_keys("ratings", "TRAKT", "home", ["tmdb:9"]) == {"tmdb:9"}
    eventsAPI._with_reviewed_items({"ok": True, "group_ids": [5, 6]}, False)
    assert reviewed_keys("history", "SIMKL", "default", ["tmdb:3"]) == set()
    assert reviewed_keys("ratings", "TRAKT", "home", ["tmdb:9"]) == set()
    assert ReviewedIssueStore().reviewed_among([item_signature("history", "SIMKL", None, "tmdb:3")]) == set()


def test_reviews_follow_the_pair_endpoint_instance(monkeypatch):
    monkeypatch.setenv("CW_PAIR_SRC", "SRC")
    monkeypatch.setenv("CW_PAIR_DST", "DEST")
    monkeypatch.setenv("CW_PAIR_DST_INSTANCE", "home")
    ReviewedIssueStore().review_items([{"signature": item_signature("history", "DEST", "home", "tmdb:3")}])
    assert reviewed_keys("history", "DEST", None, ["tmdb:3"]) == {"tmdb:3"}
    monkeypatch.setenv("CW_PAIR_DST_INSTANCE", "other")
    assert reviewed_keys("history", "DEST", None, ["tmdb:3"]) == set()
    assert reviewed_keys("history", "DEST", "home", ["tmdb:3"]) == {"tmdb:3"}


def test_issue_run_id_wins_over_a_leaked_environment(monkeypatch):
    from cw_platform.orchestrator._reviewed import account, issue_run_id
    monkeypatch.setenv("CW_RUN_ID", "stale")
    token = issue_run_id.set("current")
    try:
        account("history", "DEST", "default", {"tmdb:3": {"title": "Movie"}}, "unresolved")
    finally:
        issue_run_id.reset(token)
    store = ReviewedIssueStore()
    assert store.run_issues("current") == {"open": 1, "reviewed": 0}
    assert store.run_issues("stale") == {"open": 0, "reviewed": 0}
    account("history", "DEST", "default", {"tmdb:4": {"title": "Other"}}, "unresolved")
    assert store.run_issues("stale") == {"open": 0, "reviewed": 0}


def test_repeat_failures_are_reviewable_but_not_subtracted_twice():
    from cw_platform.orchestrator._reviewed import account, issue_run_id
    items = {"tmdb:3": {"title": "New"}, "tmdb:4": {"title": "Repeat"}}
    token = issue_run_id.set("r1")
    try:
        assert account("history", "DEST", "default", items, "unresolved", uncounted={"tmdb:4"}) == 0
        assert ReviewedIssueStore().review_run("r1") == {"open": 0, "reviewed": 2}
        assert account("history", "DEST", "default", items, "unresolved", uncounted={"tmdb:4"}) == 1
    finally:
        issue_run_id.reset(token)


def test_undo_still_works_after_run_issues_expire(monkeypatch):
    import cw_platform.review_store as review_store
    store = ReviewedIssueStore()
    store.record_issues("old", "", [{"signature": "s1", "title": "Movie", "reason": "unresolved"}])
    store.review_run("old")
    later = review_store.time.time() + review_store.ISSUE_RETENTION_SECONDS + 60
    monkeypatch.setattr(review_store.time, "time", lambda: later)
    store.record_issues("new", "", [{"signature": "s2", "title": "Other", "reason": "unresolved"}])
    assert store.run_issues("old") == {"open": 0, "reviewed": 0}
    assert store.reviewed_among(["s1"]) == {"s1"}
    store.unreview_run("old")
    assert store.reviewed_among(["s1"]) == set()


def test_undo_of_any_reviewing_run_works_after_run_issues_expire(monkeypatch):
    import cw_platform.review_store as review_store
    store = ReviewedIssueStore()
    issue = [{"signature": "s1", "title": "Movie", "reason": "unresolved"}]
    for run in ("r1", "r2"):
        store.record_issues(run, "", issue)
        store.review_run(run)
    later = review_store.time.time() + review_store.ISSUE_RETENTION_SECONDS + 60
    monkeypatch.setattr(review_store.time, "time", lambda: later)
    store.record_issues("new", "", [{"signature": "s2", "title": "Other", "reason": "unresolved"}])
    store.unreview_run("r2")
    assert store.reviewed_among(["s1"]) == set()
    store.review_items([{"signature": "s1"}], "group:5")
    store.unreview_run("r1")
    assert store.reviewed_among(["s1"]) == {"s1"}
    store.unreview_items(["s1"])
    assert store.reviewed_among(["s1"]) == set()
    with sqlite3.connect(store.path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM review_sources").fetchone()[0] == 0


def test_analyzer_hides_only_the_reviewed_viewing():
    from cw_platform.history_events import history_event_key
    from services.analyzer import _without_reviewed
    first = {"type": "movie", "title": "Movie", "ids": {"tmdb": "3"}, "watched_at": "2026-01-03T20:00:00Z"}
    second = {**first, "watched_at": "2026-02-03T20:00:00Z"}
    ReviewedIssueStore().review_items([{"signature": item_signature("history", "SIMKL", "default", history_event_key(first))}])
    records = [{"feature": "history", "provider": "SIMKL", "instance": None, "key": "tmdb:3", "event_key": "tmdb:3", "item": item}
               for item in (first, second)]
    kept, hidden = _without_reviewed(records)
    assert hidden == 1 and [rec["item"] for rec in kept] == [second]


def test_reviewing_a_blackboxed_viewing_keeps_other_viewings_reported(monkeypatch):
    from cw_platform.history_events import history_event_key, minimal_history_item
    from cw_platform.orchestrator import _pairs_blocklist as blocklist
    first = minimal_history_item({"type": "movie", "title": "Movie", "ids": {"tmdb": "3"}, "watched_at": "2026-01-03T20:00:00Z"}, event_mode=True)
    second = minimal_history_item({**first, "watched_at": "2026-01-04T20:00:00Z"}, event_mode=True)
    keys = [history_event_key(first), history_event_key(second)]
    monkeypatch.setattr(blocklist, "keys_for_feature", lambda *_a, **_k: {})
    monkeypatch.setattr(blocklist, "load_unresolved_keys", lambda *_a, **_k: [])
    monkeypatch.setattr(blocklist, "load_blackbox_keys", lambda *_a, **_k: keys)
    ReviewedIssueStore().review_items([{"signature": item_signature("history", "SIMKL", "default", keys[0])}])
    events = []
    kept = blocklist.apply_blocklist(None, [first, second], dst="SIMKL", feature="history", ignore_pair_tomb=True,
                                     emit=lambda ev, **kw: events.append(kw), instance="default")
    counts = next(kw for kw in events if kw.get("msg") == "blocked.counts")
    assert kept == []
    assert counts["blocked_blackbox"] == 1
    assert [row["key"] for row in counts["blackbox_items"]] == [keys[1]]
