# tests/test_ignored_review.py
# CrossWatch - Tests for ignoring items in an Interactive sync review and undoing it
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from cw_platform.local_db import ignored_items as storage
from cw_platform.local_db import manual_policy
from test_interactive_sync import _cfg, api_client, item, setup_ops
from test_interactive_sync_mapping import synchronous_launch


class Review:
    def __init__(self, api_client: Any, base: Any, monkeypatch: pytest.MonkeyPatch, source: list[Any], target: list[Any] | None = None) -> None:
        from services import interactive_sync as svc

        self.client, self.session, self.api = api_client
        self.session.pair = dict(source="SRC", target="DST", source_instance="default", target_instance="default")
        self.base, self.svc = base, svc
        self.src, self.dst = setup_ops(base, monkeypatch, source, target)
        monkeypatch.setattr(self.api, "launch", synchronous_launch)
        monkeypatch.setattr("api.syncAPI._env", lambda: (lambda: _cfg(False), lambda *_: None))
        self.builds: list[bool] = []
        build = svc.build
        monkeypatch.setattr(svc, "build", lambda *a, **k: (self.builds.append(True), build(*a, **k))[1])
        svc.refresh(self.session, _cfg(False), {})
        self.builds.clear()

    def post(self, path: str, status: int = 200, **body: Any) -> dict[str, Any]:
        response = self.client.post(f"/api/interactive-sync/{self.session.id}/{path}", json=dict(
            revision=self.session.revision, selection_version=self.session.selection_version, **body))
        assert response.status_code == status, response.text
        return response.json()

    def rows(self, **args: Any) -> list[dict[str, Any]]:
        return self.session.store.page(limit=200, **args)["items"]

    def titles(self, **args: Any) -> list[str]:
        return sorted(row["item"]["title"] for row in self.rows(**args))


@pytest.fixture
def review(api_client, config_base, monkeypatch):
    return Review(api_client, config_base, monkeypatch, [item(n) for n in range(1, 5)])


def test_ignoring_one_row_keeps_the_review_and_the_other_selections(review) -> None:
    row = next(row for row in review.rows() if row["item"]["title"] == "Movie 2")
    other = next(row for row in review.rows() if row["item"]["title"] == "Movie 3")
    review.post("selection", selected=False, ids=[other["id"]])
    revision = review.session.revision
    found = review.post("ignore", ids=[row["id"]])
    assert found["ignored"]["ignored"] == found["ignored"]["rows"] == 1 and found["counts"]["ignored"] == 1
    assert found["revision"] == revision and not review.builds
    assert review.titles() == ["Movie 1", "Movie 3", "Movie 4"] and review.titles(result="ignored") == ["Movie 2"]
    assert review.session.store.counts["selected"] == 2
    assert "ignored_was" not in review.rows(result="ignored")[0]
    review.post("apply")
    assert review.session.status == "complete", review.session.message
    assert review.session.report["ignored"] == 1 and review.session.report["totals"]["blocked"] == 0
    assert sorted(entry["title"] for entry in review.dst.index.values()) == ["Movie 1", "Movie 4"]


def test_bulk_ignores_only_ticked_rows_that_match_the_filter(review) -> None:
    skipped = next(row for row in review.rows() if row["item"]["title"] == "Movie 1")
    review.post("selection", selected=False, ids=[skipped["id"]])
    assert review.post("ignore", q="movie", result="add")["ignored"]["ignored"] == 3
    assert review.titles() == ["Movie 1"]
    review.post("ignore", 400, q="nothing like this")


def test_undo_in_the_review_puts_the_rows_back_without_a_new_plan(review) -> None:
    before = review.rows()
    batch = review.post("ignore")["ignored"]["batch"]
    assert review.rows() == []
    found = review.post("ignore/undo", batch=batch)
    assert found["undone"] == 4 and found["counts"]["ignored"] == 0 and found["counts"]["selected"] == 4
    assert review.rows() == before and not review.builds
    assert not list(storage.rows(review.base)) and storage.releases(review.base, "p1", "watchlist") == ([], 0)
    review.post("apply")
    assert review.session.status == "complete" and len(review.dst.index) == 4


def test_undo_after_a_new_plan_reads_nothing_again(review) -> None:
    row = review.rows()[0]
    review.post("ignore", ids=[row["id"]])
    review.svc.refresh(review.session, _cfg(False), {}, reread=False)
    shown = review.rows(result="ignored")
    assert [entry["item"]["title"] for entry in shown] == ["Movie 1"] and shown[0]["ignored_id"]
    review.builds.clear()
    review.post("ignore/undo", ids=[shown[0]["ignored_id"]])
    assert review.builds and review.titles() == ["Movie 1", "Movie 2", "Movie 3", "Movie 4"]


def test_a_second_rule_keeps_the_row_ignored_after_the_first_undo(review) -> None:
    row = review.rows()[0]
    first = review.post("ignore", ids=[row["id"]])["ignored"]["batch"]
    from services.ignored_items import ignore

    ignore(review.base, [(row["item"], {"kind": "item", "provider": "SRC"})])
    review.post("ignore/undo", batch=first)
    assert review.titles(result="ignored") == ["Movie 1"]


def test_an_older_block_is_shown_and_can_be_undone(api_client, config_base, monkeypatch) -> None:
    manual_policy.save_policy(config_base, {"version": 1, "providers": {"SRC": {"watchlist": {"blocks": ["imdb:tt0000002"]}}}})
    review = Review(api_client, config_base, monkeypatch, [item(1), item(2)])
    shown = review.rows(result="ignored")
    assert [row["item"]["title"] for row in shown] == ["Movie 2"] and shown[0]["ignored_block"]
    review.post("ignore/undo", rows=[shown[0]["id"]])
    assert review.titles() == ["Movie 1", "Movie 2"]
    assert not manual_policy.load_policy(config_base)["providers"]["SRC"]["watchlist"].get("blocks")


@pytest.mark.parametrize("where,provider", [("source", "SRC"), ("target", "DST")])
def test_all_pairs_with_an_account(review, where, provider) -> None:
    review.post("ignore", ids=[review.rows()[0]["id"]], what="item", where=where)
    rule = next(storage.rows(review.base))
    assert (rule["pair_id"], rule["provider"], rule["feature"]) == ("", provider, "")
    review.svc.refresh(review.session, _cfg(False), {}, reread=False)
    assert review.titles(result="ignored") == ["Movie 1"]


def test_an_import_has_no_pair_to_ignore_for(review, monkeypatch) -> None:
    review.session.import_pair = dict(source="SRC", source_instance="default", target="DST", target_instance="default")
    monkeypatch.setattr(review.api, "session_pair", lambda session, _cfg, _request: session.import_pair)
    review.post("ignore", 400)


def test_nothing_is_saved_when_another_sync_runs(review, monkeypatch) -> None:
    from api import syncAPI

    monkeypatch.setattr(syncAPI, "_is_sync_running", lambda: True)
    review.post("ignore", 409)
    assert not list(storage.rows(review.base))
