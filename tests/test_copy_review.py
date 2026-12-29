# tests/test_copy_review.py
# CrossWatch - Hub copy review cleans wrong episode IDs and flags possible duplicate watches
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, cast

import pytest

from api import editorAPI
from services import editor_removal
from services.copy_review import cleaned_episode_ids, possible_duplicates

MONSTER = {"imdb": "tt13207736", "tmdb": "113988", "tvdb": "389492"}
ED_GEIN = {"tmdb": "286801"}
BULK = "2025-10-03T08:00:00Z"


def episode(season: int, number: int, ids: dict[str, str] | None = None, *, show: dict[str, str] = MONSTER,
            title: str = "Monster", when: str = BULK, series: bool = False) -> dict[str, Any]:
    out: dict[str, Any] = {"type": "episode", "season": season, "episode": number, "show_ids": dict(show), "watched_at": when}
    out["series_title" if series else "title"] = title
    if ids:
        out["ids"] = dict(ids)
    return out


def test_an_imdb_episode_id_that_is_the_show_id_is_left_out() -> None:
    item = episode(1, 8, {"imdb": "tt13207736", "tmdb": "113988", "tvdb": "389492"})
    assert cleaned_episode_ids([item]) == {0: ["imdb"]}


def test_show_ids_on_several_episodes_are_left_out() -> None:
    items = [episode(1, 8, {"tmdb": "113988"}), episode(1, 9, {"tmdb": "113988"})]
    assert cleaned_episode_ids(items) == {0: ["tmdb"], 1: ["tmdb"]}


@pytest.mark.parametrize("other", [
    episode(2, 7, {"tmdb": "225634"}),
    {"type": "episode", "season": 2, "episode": 7, "ids": {"tmdb": "225634"}},
])
def test_the_same_episode_twice_keeps_its_ids(other: dict[str, Any]) -> None:
    assert cleaned_episode_ids([episode(2, 7, {"tmdb": "225634"}), other]) == {}


def test_episodes_of_two_shows_sharing_one_id_both_lose_it() -> None:
    items = [episode(2, 7, {"tmdb": "225634"}), episode(1, 7, {"tmdb": "225634"}, show=ED_GEIN), {"type": "movie", "ids": {"tmdb": "225634"}}]
    assert cleaned_episode_ids(items) == {0: ["tmdb"], 1: ["tmdb"]}


def test_one_show_under_two_numberings_keeps_its_episode_ids() -> None:
    frieren = {"tmdb": "209867"}
    items = [episode(1, 13, {"tmdb": "4645101"}, show=frieren, title="Frieren"), episode(2, 1, {"tmdb": "4645101"}, show=frieren, title="Frieren")]
    assert cleaned_episode_ids(items) == {}


def test_one_episode_known_by_different_show_id_types_keeps_its_ids() -> None:
    items = [episode(1, 1, {"tvdb": "3254641"}, show={"tmdb": "1399"}), episode(1, 1, {"tvdb": "3254641"}, show={"tvdb": "121361"})]
    assert cleaned_episode_ids(items) == {}


def test_a_split_show_with_a_non_latin_title_is_a_possible_duplicate() -> None:
    held = {"tmdb:2#s03e01": episode(3, 1, show={"tmdb": "2"}, title="進撃の巨人 Season 3", series=True)}
    items = [episode(1, 1, show={"tmdb": "1"}, title="進撃の巨人")]
    assert possible_duplicates(items, [0], held) == {0: {"title": "進撃の巨人 Season 3", "season": 3, "episode": 1, "show_ids": {"tmdb": "2"}}}


def test_the_same_watch_under_a_split_show_is_a_possible_duplicate() -> None:
    held = {
        "tmdb:286801#s01e03": episode(1, 3, show=ED_GEIN, title="Monster: The Ed Gein Story", series=True),
        "tmdb:113988#s03e01": episode(3, 1, series=True),
        "tmdb:113988#s02e08": episode(2, 8, series=True, when="2024-09-19T08:00:00Z"),
    }
    items = [episode(3, 3, {"tvdb": "11309536"}), episode(2, 9, when="2024-09-19T08:00:00Z"), episode(3, 1), episode(3, 3, when="2025-10-04T08:00:00Z")]
    found = possible_duplicates(items, range(len(items)), held)
    assert {index: (row["title"], row["season"], row["episode"]) for index, row in found.items()} == {0: ("Monster: The Ed Gein Story", 1, 3)}
    assert found[0]["show_ids"] == ED_GEIN


def test_the_same_watch_under_a_same_named_split_show_is_a_possible_duplicate() -> None:
    held = {
        "tmdb:1#s01e05": episode(1, 5, show={"tmdb": "1"}, title="Frieren", series=True),
        "tvdb:9#s01e05": episode(1, 5, show={"tvdb": "9"}, title="Frieren", series=True),
    }
    items = [episode(2, 5, show={"tmdb": "2"}, title="Frieren"), episode(2, 5, show={"tmdb": "1"}, title="Frieren")]
    assert {index: (row["title"], row["season"], row["episode"]) for index, row in possible_duplicates(items, range(len(items)), held).items()} == {0: ("Frieren", 1, 5)}


def test_review_reports_cleaned_ids_and_duplicates_only_for_missing_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    held = {
        "tmdb:113988#s02e08": episode(2, 8, {"tmdb": "225634"}, series=True, when="2024-09-19T08:00:00Z"),
        "tmdb:286801#s01e03": episode(1, 3, show=ED_GEIN, title="Monster: The Ed Gein Story", series=True),
    }
    items = [episode(2, 8, {"tmdb": "113988"}, when="2024-09-19T08:00:00Z"), episode(2, 7, {"tmdb": "113988"}), episode(3, 3), {"type": "episode"}]
    monkeypatch.setattr(editorAPI, "load_config", lambda: {})
    monkeypatch.setattr(editorAPI, "_editor_send_targets", lambda *_: [{"provider": "CROSSWATCH", "instance": "default"}])
    monkeypatch.setattr(editorAPI, "_filter_targets_for_request", lambda _cfg, _request, targets: targets)
    monkeypatch.setattr(editor_removal, "presence_and_records", lambda *_: ([True, False, False], held))
    result = editorAPI.api_editor_send_missing({"kind": "history", "items": items, "providers": [{"provider": "CROSSWATCH"}], "review": True}, request=cast(Any, None))
    assert result["results"] == [{
        "provider": "CROSSWATCH", "instance": "default", "ok": True, "missing": [1, 2], "present": 1,
        "cleaned": {"1": ["tmdb"]},
        "duplicates": {"2": {"title": "Monster: The Ed Gein Story", "season": 1, "episode": 3, "show_ids": ED_GEIN}},
        "invalid": [3],
        "ignored": [],
    }]


MOVIES = [{"type": "movie", "title": title, "ids": {"tmdb": tmdb}} for title, tmdb in (("Arrival", "329865"), ("Dune", "438631"), ("Heat", "949"))]


@pytest.mark.parametrize("result,kept", [
    ({"confirmed": 3}, ["Arrival", "Dune", "Heat"]),
    ({"confirmed": 5}, ["Arrival", "Dune", "Heat"]),
    ({"confirmed": 2, "unresolved_keys": ["tmdb:438631"]}, ["Arrival", "Heat"]),
    ({"confirmed": 2}, []),
    ({"confirmed": 1, "unresolved_keys": ["tmdb:438631"]}, []),
])
def test_a_count_only_receipt_never_guesses_which_items_landed(result: dict[str, Any], kept: list[str]) -> None:
    assert [item["title"] for item in editorAPI._items_confirmed_by_send("watchlist", MOVIES, result)] == kept


class _SimklRatingsOps:
    def capabilities(self) -> dict[str, Any]:
        return {"ratings": {"types": {"movies": True, "shows": True, "seasons": False, "episodes": False}}}


RATED = [
    {"type": "episode", "title": "The Institute", "season": 2, "episode": 2, "show_ids": {"tmdb": "1"}, "rating": 8},
    {"type": "season", "title": "The Handmaid's Tale", "season": 1, "show_ids": {"tmdb": "2"}, "rating": 7},
    {"type": "show", "title": "The Witcher", "ids": {"tmdb": "3"}, "rating": 9},
]


def _simkl_target(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(editorAPI, "load_config", lambda: {})
    monkeypatch.setattr(editorAPI, "_editor_send_targets", lambda *_: [{"provider": "SIMKL", "instance": "default"}])
    monkeypatch.setattr(editorAPI, "_filter_targets_for_request", lambda _cfg, _request, targets: targets)
    monkeypatch.setattr(editorAPI, "load_sync_ops", lambda _: _SimklRatingsOps())


def test_review_marks_ratings_the_account_cannot_take(monkeypatch: pytest.MonkeyPatch) -> None:
    _simkl_target(monkeypatch)
    monkeypatch.setattr(editor_removal, "presence_and_records", lambda *_: ([False, False, False], {}))
    result = editorAPI.api_editor_send_missing({"kind": "ratings", "items": RATED, "providers": [{"provider": "SIMKL"}], "review": True}, request=cast(Any, None))
    assert result["results"][0]["unsupported"] == [0, 1]


def test_copy_leaves_out_ratings_the_account_cannot_take_and_says_why(monkeypatch: pytest.MonkeyPatch) -> None:
    writes: list[dict[str, Any]] = []
    _simkl_target(monkeypatch)
    monkeypatch.setattr(editorAPI, "build_provider_config_view", lambda *_: {})
    monkeypatch.setattr(editorAPI, "remember_sent_items", lambda *_, **__: None)
    monkeypatch.setattr("services.editor_removal.forget_live_reads", lambda *_: None)

    def apply(**kwargs: Any) -> dict[str, Any]:
        writes.extend(kwargs["items"])
        return {"ok": True, "confirmed": len(kwargs["items"])}

    monkeypatch.setattr(editorAPI, "apply_add", apply)
    result = editorAPI.api_editor_send({"kind": "ratings", "items": RATED, "providers": [{"provider": "SIMKL"}]}, request=cast(Any, None))
    assert [item["title"] for item in writes] == ["The Witcher"]
    assert [(issue["title"], issue["status"], issue["reason"]) for issue in result["results"][0]["issues"]] == [
        ("The Institute", "excluded", "unsupported_type"), ("The Handmaid's Tale", "excluded", "unsupported_type")]


def test_a_refused_score_still_names_the_ratings_left_out_for_their_type(monkeypatch: pytest.MonkeyPatch) -> None:
    _simkl_target(monkeypatch)
    monkeypatch.setattr(editorAPI, "build_provider_config_view", lambda *_: {})
    items = [RATED[0], {"type": "movie", "title": "Arrival", "ids": {"tmdb": "4"}, "rating": 7.5}]
    result = editorAPI.api_editor_send({"kind": "ratings", "items": items, "providers": [{"provider": "SIMKL"}]}, request=cast(Any, None))
    row = result["results"][0]
    assert row["error"] == "unsupported_rating"
    assert [(issue["title"], issue["reason"]) for issue in row["issues"]] == [("The Institute", "unsupported_type")]


class _WatchlistOps:
    def capabilities(self) -> dict[str, Any]:
        return {"watchlist": {"excludes_watched": True}}


def _watchlist_send(monkeypatch: pytest.MonkeyPatch, history: dict[str, Any], apply: Any) -> dict[str, Any]:
    _simkl_target(monkeypatch)
    monkeypatch.setattr(editorAPI, "load_sync_ops", lambda _: _WatchlistOps())
    monkeypatch.setattr(editorAPI, "build_provider_config_view", lambda *_: {})
    monkeypatch.setattr(editorAPI, "remember_sent_items", lambda *_, **__: None)
    monkeypatch.setattr(editorAPI, "_load_state_items", lambda kind, *_: history if kind == "history" else {})
    monkeypatch.setattr("services.editor_removal.forget_live_reads", lambda *_: None)
    monkeypatch.setattr(editorAPI, "apply_add", apply)
    return editorAPI.api_editor_send({"kind": "watchlist", "items": MOVIES, "providers": [{"provider": "SIMKL"}]}, request=cast(Any, None))


def test_a_title_watched_on_the_account_is_never_sent_to_its_watchlist(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[dict[str, Any]] = []
    history = {"a": {"type": "movie", "ids": {"tmdb": "329865"}}, "b": {"type": "episode", "ids": {"tmdb": "949"}, "show_ids": {"tmdb": "438631"}}}

    def apply(**kwargs: Any) -> dict[str, Any]:
        sent.extend(kwargs["items"])
        return {"ok": True, "confirmed": len(kwargs["items"])}

    result = _watchlist_send(monkeypatch, history, apply)
    assert [item["title"] for item in sent] == ["Dune", "Heat"]
    assert [(issue["title"], issue["status"], issue["reason"]) for issue in result["results"][0]["issues"]] == [("Arrival", "excluded", "already_watched")]
    assert result["skipped"] == 1 and result["confirmed"] == 2


def test_a_title_the_account_reports_as_watched_is_named_once(monkeypatch: pytest.MonkeyPatch) -> None:
    def apply(**_: Any) -> dict[str, Any]:
        return {"ok": True, "confirmed": 2, "skipped": 1, "confirmed_keys": ["tmdb:438631", "tmdb:949"], "skipped_keys": ["tmdb:329865"],
                "skipped_reasons": {"tmdb:329865": "already_watched"}}

    row = _watchlist_send(monkeypatch, {}, apply)["results"][0]
    assert [(issue["title"], issue["status"], issue["reason"]) for issue in row["issues"]] == [("Arrival", "excluded", "already_watched")]
    assert row["result"]["skipped"] == 1 and row["result"]["skipped_keys"] == []
    assert [entry["reason"] for entry in row["excluded"]] == ["already_watched"]
