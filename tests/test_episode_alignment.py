# tests/test_episode_alignment.py
# CrossWatch - Episode numbering alignment proposals and combined save
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from typing import Any

import pytest
from fastapi import HTTPException

from cw_platform.id_map import canonical_key
from cw_platform.mapping_policy import effective_policy
from services.episode_alignment import align
from test_episode_groups_api import client

SHOW = {"tmdb": "1668"}
NAMES = {13: "Rachel's Sister", 14: "Chandler Can't Cry", 15: "Could Have Been", 16: "Unagi", 17: "Ross Dates a Student",
         18: "Joey's Fridge", 19: "Mac and C.H.E.E.S.E.", 20: "Elizabeth's Dad", 21: "Paul's the Man", 22: "The Ring", 23: "The Proposal"}


def row(number, tvdb, title, **ids):
    return dict(type="episode", title=title, series_title="Friends", show_ids=dict(SHOW), season=6, episode=number,
                ids={"tvdb": str(tvdb), **ids}, watched_at=f"2026-10-{number:02d}T12:00:00Z")


def index(rows) -> dict[str, dict[str, Any]]:
    return {canonical_key(item): item for item in rows}


def library(parts=True):
    rows = [row(13, 303954, NAMES[13]), row(14, 303955, NAMES[14]),
            row(15, 303956, NAMES[15] + (" (1)" if parts else "")), row(16, 303957, NAMES[15] + (" (2)" if parts else " Again"))]
    rows += [row(number + 1, 303941 + number + 1, NAMES[number]) for number in range(16, 23)]
    return index(rows + [row(24, 303965, NAMES[23] + " (1)"), row(25, 303966, NAMES[23] + " (2)")])


def tracker(follows=True):
    tvdb = {13: 303954, 14: 303955, 15: 303956, 23: 303965, **{number: 303942 + number for number in range(16, 23)}}
    return index([row(number, tvdb[number], NAMES[number], tmdb=str(9000 + number if follows else 5)) for number in range(13, 24)])


def catalog(key, show, season):
    assert (key, show, season) == ("key", "1668", 6)
    return {number: dict(id=9000 + number, name=NAMES.get(number, f"Episode {number}"), runtime=45 if number in (15, 23) else 22)
            for number in range(1, 24)}


def key_of(number):
    return canonical_key(row(number, 0, ""))


def test_shifted_season_proposes_corrections_and_both_groups_with_metadata():
    result = align(library(), tracker(), SHOW, tmdb_key="key", fetch=catalog)
    assert result["metadata"] == "used"
    shifted = {(item["key"], item["episode"]) for item in result["corrections"]}
    assert shifted == {(key_of(number), number - 1) for number in range(17, 25)}
    double, finale = result["groups"]
    assert double["orphans"] == [key_of(16)] and double["suggested"] == "previous" and "double length" in double["reason"]
    assert double["options"]["previous"] == dict(source=[key_of(15), key_of(16)], target=[key_of(15)])
    assert double["options"]["next"] == dict(source=[key_of(16), key_of(17)], target=[key_of(16)])
    assert finale["orphans"] == [key_of(25)] and finale["suggested"] == "previous"
    assert finale["options"] == {"previous": dict(source=[key_of(24), key_of(25)], target=[key_of(23)])}
    assert double["name"] == "Friends S06E15" and double["split"] == "source"
    statuses = {item["source"]["episode"]: item["status"] for item in result["rows"] if item["source"]}
    assert statuses[13] == "same" and statuses[16] == "unmatched" and statuses[17] == "shifted"


def test_reversed_pair_finds_the_split_on_the_target():
    result = align(tracker(), library(), SHOW, tmdb_key="key", fetch=catalog)
    assert {(item["key"], item["episode"]) for item in result["corrections"]} == {(key_of(number), number + 1) for number in range(16, 24)}
    double, finale = result["groups"]
    assert double["split"] == "target" and double["suggested"] == "previous"
    assert double["options"]["previous"] == dict(source=[key_of(15)], target=[key_of(15), key_of(16)])
    assert finale["options"]["previous"] == dict(source=[key_of(23)], target=[key_of(24), key_of(25)])


@pytest.mark.parametrize("case", ["no_key", "failed", "other_numbering"])
def test_without_usable_metadata_corrections_remain_and_groups_become_a_question(case):
    fetch = (lambda *a: None) if case == "failed" else catalog
    result = align(library(parts=False), tracker(follows=case != "other_numbering"), SHOW,
                   tmdb_key="" if case == "no_key" else "key", fetch=fetch)
    assert result["metadata"] == {"no_key": "missing_key", "failed": "unavailable", "other_numbering": "used"}[case]
    assert len(result["corrections"]) == 8
    assert [(group["orphans"], group["suggested"]) for group in result["groups"]] == [([key_of(16)], None)]


def test_titles_suggest_the_group_without_metadata():
    result = align(library(), tracker(), SHOW)
    assert result["groups"][0]["suggested"] == "previous" and result["groups"][0]["reason"] == "The episode titles match."


def test_unwatched_destination_episodes_are_not_treated_as_split_parts():
    source = index([row(number, 303940 + number, NAMES[number]) for number in range(13, 20)])
    target = index([row(number, 303940 + number, NAMES[number], tmdb=str(9000 + number)) for number in range(13, 17)])
    result = align(source, target, SHOW, tmdb_key="key", fetch=catalog)
    assert not result["groups"] and not result["corrections"]


def test_missing_finale_watch_on_same_numbering_is_not_a_split():
    target = library()
    target.pop(key_of(25))
    result = align(library(), target, SHOW, tmdb_key="key", fetch=catalog)
    assert not result["groups"] and not result["corrections"]
    unmatched = [item["source"]["episode"] for item in result["rows"] if item["status"] == "unmatched"]
    assert unmatched == [25]


def test_catalog_is_only_trusted_when_every_comparable_episode_agrees():
    from services.episode_alignment import _follows_catalog

    entries = catalog("key", "1668", 6)
    rows = list(tracker().values())
    assert _follows_catalog(rows, entries, "1668")
    assert not _follows_catalog(rows + [row(24, 1, "Extra")], entries, "1668")
    assert not _follows_catalog([row(16, 1, "Could Have Been")], entries, "1668")
    assert not _follows_catalog([row(16, 1, "")], entries, "1668")


def specials(translate=False):
    name = lambda number: f"Aflevering naam {number}" if translate else NAMES[number]
    regular = [row(number, 303940 + number, NAMES[number]) for number in range(13, 20)]
    other = [row(number, 303940 + number, name(number)) for number in range(13, 20)]
    extras = [("Full Animatic", 1), ("Character Models 1", 2), ("Character Models 2", 3), ("Agent 12", 4)]
    mine = [{**row(5 + at, 800 + at, title), "season": 0} for at, (title, _) in enumerate(extras)]
    theirs = [{**row(5 + at, 800 + wrong if at else 800, title), "season": 0} for at, (title, wrong) in enumerate(extras)]
    return index(regular + mine), index(other + theirs)


def test_id_matches_between_different_titles_are_proposed_but_flagged():
    source, target = specials()
    result = align(source, target, SHOW)
    doubts = {(item["season"], item["episode"]): item["doubt"] for item in result["corrections"]}
    assert doubts and all(doubts.values()) and all(season == 0 for season, _ in doubts)
    assert not result["groups"]
    assert not any(item["doubt"] for item in result["rows"] if item["status"] == "same")
    assert sum(item["doubt"] for item in result["rows"]) == len(doubts)


def test_titles_in_another_language_do_not_flag_every_match():
    source, target = specials(translate=True)
    assert not any(item["doubt"] for item in align(source, target, SHOW)["corrections"])


def test_split_part_titles_are_not_flagged():
    result = align(library(), tracker(), SHOW, tmdb_key="key", fetch=catalog)
    assert not any(item["doubt"] for item in result["corrections"]) and len(result["groups"]) == 2


def test_doubtful_shifted_episode_never_enters_a_group():
    source = library()
    source[key_of(17)] = {**source[key_of(17)], "title": "Ross Dates a Student"}
    result = align(source, tracker(), SHOW, tmdb_key="key", fetch=catalog)
    assert [item["key"] for item in result["corrections"] if item["doubt"]] == [key_of(17)]
    members = {key for group in result["groups"] for option in group["options"].values() for key in option["source"]}
    assert key_of(17) not in members
    assert [group["orphans"] for group in result["groups"]] == [[key_of(25)]]


def test_same_number_match_with_a_different_title_stays_a_group_anchor():
    source = library()
    source[key_of(15)] = {**source[key_of(15)], "title": "Alternate localized title"}
    result = align(source, tracker(), SHOW, tmdb_key="key", fetch=catalog)
    assert not any(item["doubt"] for item in result["rows"])
    double = result["groups"][0]
    assert double["suggested"] == "previous" and double["options"]["previous"]["source"] == [key_of(15), key_of(16)]
    assert len(result["groups"]) == 2


def anthology():
    part = lambda show, season, number, tvdb: dict(type="episode", title=f"Chapter {number}", series_title="Monster",
        show_ids={"tmdb": show, "imdb": "tt13207736"}, season=season, episode=number, ids={"tvdb": str(tvdb)},
        watched_at="2026-10-01T12:00:00Z")
    source = index([part("299939", 1, number, 5000 + number) for number in range(1, 9)])
    earlier = [part("111", season, number, season * 100 + number) for season in (1, 2, 3) for number in range(1, 7)]
    latest = [part("111", 4, number, 5001 if number == 1 else 9000 + number) for number in range(1, 9)]
    return source, index(earlier + latest)


def test_seasons_kept_as_separate_shows_are_reported_as_a_layout_difference():
    source, target = anthology()
    calls = []
    result = align(source, target, {"tmdb": "299939", "imdb": "tt13207736"}, tmdb_key="key",
                   fetch=lambda key, show, season: calls.append(season) or {})
    assert result["diagnosis"] == "layout"
    assert result["layout"] == [dict(source_season=1, target_season=4, episodes=1)]
    assert [(item["episode"], item["doubt"]) for item in result["corrections"]] == [(1, True)] and not result["groups"]
    assert result["metadata"] == "used" and calls
    assert [item["status"] for item in result["rows"] if item["source"] and item["source"]["episode"] == 1] == ["moved"]


STORY = ["Bloodbath", "Strong Kitty", "Whack Job!", "Forty Whacks", "The Maid", "Inquest", "Verdict", "Carnival"]


def story() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    watched = lambda show, season, number, ids, title: dict(type="episode", title=title, series_title="Monster",
        show_ids={"tmdb": "299939", **show}, season=season, episode=number, ids=ids, watched_at="2026-10-01T12:00:00Z")
    source = index([watched({}, 1, number, {"tmdb": str(7000 + number), "tvdb": str(5000 + number)}, "") for number in range(1, 9)])
    target = index([watched({"simkl": "1446614"}, 4, 1, {"tvdb": "5001"}, "S04E01"),
                    watched({"simkl": "1446614"}, 4, 2, {"tvdb": "9999"}, "S04E02"),
                    *[watched({"simkl": "1446614"}, 1, number, {"tvdb": str(100 + number)}, f"S01E{number:02d}") for number in range(1, 4)]])
    listing = lambda titles, ids: [dict(episode=number, title=title, ids=ids(number), runtime=None) for number, title in enumerate(titles, 1)]
    layouts = dict(
        source=dict(title="Monster: The Lizzie Borden Story", counts={1: 8},
                    seasons={1: listing([""] * 8, lambda number: {"tmdb": str(7000 + number)})}),
        target=dict(title="Monster", counts={1: 3, 4: 8},
                    seasons={1: listing(["Episode One", "Please Don't Go", "Doin' a Dahmer"], lambda number: {}),
                             4: listing(STORY, lambda number: {})}),
        extra=[dict(title="Monster: The Lizzie Borden Story", counts={1: 8},
                    seasons={1: listing(STORY, lambda number: {"tmdb": str(7000 + number)})})])
    return source, target, layouts


def test_provider_layouts_line_up_a_season_kept_under_another_season():
    source, target, layouts = story()
    result = align(source, target, {"tmdb": "299939"}, layouts=layouts)
    assert result["diagnosis"] == "layout"
    assert result["layout"] == [dict(source_season=1, target_season=4, episodes=8)]
    assert [(item["season"], item["episode"], item["doubt"]) for item in result["corrections"]] == [(4, number, False) for number in range(1, 9)]
    assert not any("show_ids" in item for item in result["corrections"]) and not result["groups"]
    listed = [item for item in result["rows"] if item["source"] is None]
    assert [(item["target"]["season"], item["target"]["episode"]) for item in listed] == [(1, 1), (1, 2), (1, 3)]
    by_number = {item["source"]["episode"]: item for item in result["rows"] if item["source"]}
    assert by_number[1]["via"] == "id" and by_number[2]["via"] == "title" and by_number[8]["target"]["title"] == "Carnival"


def test_an_episode_with_a_differently_worded_title_is_placed_by_position():
    source, target, layouts = story()
    layouts["target"]["seasons"][4][4]["title"] = "The Maid Speaks"
    result = align(source, target, {"tmdb": "299939"}, layouts=layouts)
    by_number = {item["source"]["episode"]: item for item in result["rows"] if item["source"]}
    assert by_number[5]["via"] == "position" and by_number[5]["target"]["episode"] == 5
    assert len(result["corrections"]) == 8


def test_without_provider_layouts_only_the_id_match_is_found_and_left_unselected():
    source, target, _ = story()
    result = align(source, target, {"tmdb": "299939"})
    assert [(item["episode"], item["doubt"]) for item in result["corrections"]] == [(1, True)]
    assert result["corrections"][0]["reason"] == "Only one episode links these two seasons."


def test_a_correction_carries_the_other_show_when_the_show_ids_differ():
    source, target, layouts = story()
    for item in target.values():
        item["show_ids"] = {"simkl": "1446614", "imdb": "tt13207736"}
    for item in source.values():
        item["show_ids"] = {"tmdb": "299939", "imdb": "tt13207736"}
    target = index(list(target.values()))
    result = align(source, target, {"tmdb": "299939", "imdb": "tt13207736"}, layouts=layouts)
    assert len(result["corrections"]) == 8
    assert all(item["show_ids"] == {"simkl": "1446614", "imdb": "tt13207736"} for item in result["corrections"])


def test_generic_episode_titles_never_create_a_match():
    from services.episode_alignment import _title_key

    for title in ("Episode 5", "Chapter Seven", "S01E02", "Part 2", "", "12"):
        assert _title_key({"title": title}) == ""
    assert _title_key({"title": "Strong Kitty"}) == "strongkitty"


def test_a_missing_season_on_tmdb_is_not_reported_as_unreachable(monkeypatch, tmp_path):
    import requests
    from services import episode_alignment

    monkeypatch.setattr("providers.metadata._meta_TMDB.TmdbProvider._disk_cache_dir", lambda _: tmp_path)

    def reply(status):
        response = requests.Response()
        response.status_code = status
        response._content = b"{}"
        return lambda *a, **k: response

    monkeypatch.setattr(episode_alignment.requests, "get", reply(404))
    assert episode_alignment.tmdb_season("key", "1", 4) == {}
    monkeypatch.setattr(episode_alignment.requests, "get", reply(500))
    assert episode_alignment.tmdb_season("key", "1", 4) is None


KINGSTOWN = {"tmdb": "97951"}
SEASON_FOUR = {7: "My Way", 8: "Belleville", 9: "Teeth and Tissue"}
ROTATED = {7: 9, 8: 7, 9: 8}


def story_title(season, number):
    return SEASON_FOUR[number] if season == 4 and number in SEASON_FOUR else f"Season {season} story {chr(64 + number)}"


def episode_id(season, number):
    return 6449000 + season * 100 + number


def kingstown(placed, seasons=(4,), tmdb=True):
    made = lambda season, number: dict(type="episode", title=story_title(season, number), series_title="Mayor of Kingstown",
                                       show_ids=dict(KINGSTOWN), season=season, episode=placed.get(number, number),
                                       ids={"tvdb": str(episode_id(season, number) + 5000000), **({"tmdb": str(episode_id(season, number))} if tmdb else {})},
                                       watched_at="2026-01-01T12:00:00Z")
    return index([made(season, number) for season in seasons for number in range(1, 10)])


def tmdb_listing(calls, failing=()):
    def fetch(key, show, season):
        assert (key, show) == ("key", "97951")
        calls.append(season)
        if season in failing:
            return None
        return {number: dict(id=episode_id(season, number), name=story_title(season, number)) for number in range(1, 11)}
    return fetch


def verdicts(result):
    return sorted((item["season"], item["episode"], item["doubt"], item.get("wrong"), item.get("unverified", False)) for item in result["corrections"])


def test_fixes_that_would_move_episodes_away_from_tmdb_are_left_unselected_with_one_lookup():
    calls = []
    result = align(kingstown({}), kingstown(ROTATED), KINGSTOWN, tmdb_key="key", fetch=tmdb_listing(calls), orderless_target=True)
    assert verdicts(result) == [(4, 7, True, "target", False), (4, 8, True, "target", False), (4, 9, True, "target", False)]
    assert result["metadata"] == "used" and calls == [4]


def test_a_target_without_its_own_episode_list_is_only_left_unchecked():
    result = align(kingstown({}), kingstown(ROTATED), KINGSTOWN, tmdb_key="key", fetch=tmdb_listing([]))
    assert verdicts(result) == [(4, number, False, None, True) for number in (7, 8, 9)]


def test_fixes_towards_the_tmdb_numbers_stay_selected():
    result = align(kingstown(ROTATED), kingstown({}), KINGSTOWN, tmdb_key="key", fetch=tmdb_listing([]))
    assert verdicts(result) == [(4, 7, False, None, False), (4, 8, False, None, False), (4, 9, False, None, False)]


@pytest.mark.parametrize("key, failing", [("", ()), ("key", (4,))])
def test_without_tmdb_the_fixes_are_proposed_as_before(key, failing):
    result = align(kingstown({}), kingstown(ROTATED), KINGSTOWN, tmdb_key=key, fetch=tmdb_listing([], failing))
    assert verdicts(result) == [(4, 7, False, None, True), (4, 8, False, None, True), (4, 9, False, None, True)]


def test_a_target_without_tmdb_episode_ids_is_never_blamed_even_when_titles_match_tmdb():
    result = align(kingstown({}), kingstown(ROTATED, tmdb=False), KINGSTOWN, tmdb_key="key", fetch=tmdb_listing([]))
    assert verdicts(result) == [(4, 7, False, None, True), (4, 8, False, None, True), (4, 9, False, None, True)]


def catalog_layout(provider, placed=None, with_ids=True):
    placed = placed or {}
    entries = [dict(episode=placed.get(number, number), title=story_title(4, number), runtime=None,
                    ids={"tmdb": str(episode_id(4, number))} if with_ids else {}) for number in range(1, 10)]
    return dict(provider=provider, title="Mayor of Kingstown", counts={4: 10}, seasons={4: entries})


def test_the_tmdb_season_already_loaded_for_the_dialog_is_reused():
    calls = []
    result = align(kingstown({}), kingstown(ROTATED), KINGSTOWN, tmdb_key="key", fetch=tmdb_listing(calls),
                   layouts=dict(source=None, target=None, extra=[catalog_layout("TMDB")]), orderless_target=True)
    assert verdicts(result) == [(4, number, True, "target", False) for number in (7, 8, 9)] and calls == []


def test_only_seasons_missing_from_the_loaded_tmdb_layout_are_fetched():
    calls = []
    result = align(kingstown({}, seasons=(3, 4)), kingstown(ROTATED, seasons=(3, 4)), KINGSTOWN, tmdb_key="key",
                   fetch=tmdb_listing(calls), layouts=dict(source=None, target=None, extra=[catalog_layout("TMDB")]),
                   orderless_target=True)
    assert calls == [3]
    assert verdicts(result) == [(season, number, True, "target", False) for season in (3, 4) for number in (7, 8, 9)]


def test_the_check_asks_tmdb_for_at_most_five_seasons():
    calls = []
    seasons = tuple(range(1, 9))
    result = align(kingstown({}, seasons=seasons), kingstown(ROTATED, seasons=seasons), KINGSTOWN, tmdb_key="key",
                   fetch=tmdb_listing(calls), orderless_target=True)
    assert calls == [1, 2, 3, 4, 5]
    assert sum(1 for item in result["corrections"] if item.get("wrong")) == 15
    assert sum(1 for item in result["corrections"] if item.get("unverified")) == 9


@pytest.mark.parametrize("with_ids, unchecked", [(True, False), (False, True)])
def test_a_target_that_follows_its_own_catalogue_is_not_blamed(with_ids, unchecked):
    result = align(kingstown({}), kingstown(ROTATED), KINGSTOWN, tmdb_key="key", fetch=tmdb_listing([]),
                   layouts=dict(source=None, target=catalog_layout("SIMKL", ROTATED, with_ids), extra=[]))
    assert verdicts(result) == [(4, number, False, None, unchecked) for number in (7, 8, 9)]


def test_titles_filled_from_the_target_catalogue_never_prove_its_order():
    target = kingstown(ROTATED)
    for item in target.values():
        item["title"] = f"Episode {item['episode']}"
    layout = catalog_layout("TRAKT", ROTATED, with_ids=False)
    result = align(kingstown({}), target, KINGSTOWN, tmdb_key="key", fetch=tmdb_listing([]),
                   layouts=dict(source=None, target=layout, extra=[]))
    assert verdicts(result) == [(4, number, False, None, True) for number in (7, 8, 9)]


def test_a_source_tmdb_id_confirms_a_fix_when_the_target_has_none():
    result = align(kingstown(ROTATED), kingstown({}, tmdb=False), KINGSTOWN, tmdb_key="key", fetch=tmdb_listing([]))
    assert verdicts(result) == [(4, number, False, None, False) for number in (7, 8, 9)]


def test_a_failed_season_lookup_only_leaves_that_season_unchecked():
    calls = []
    result = align(kingstown({}, seasons=(3, 4)), kingstown(ROTATED, seasons=(3, 4)), KINGSTOWN, tmdb_key="key",
                   fetch=tmdb_listing(calls, failing=(4,)), orderless_target=True)
    assert result["metadata"] == "used" and calls == [3, 4]
    assert verdicts(result) == [(3, number, True, "target", False) for number in (7, 8, 9)] + [
        (4, number, False, None, True) for number in (7, 8, 9)]


def test_a_failed_lookup_keeps_the_seasons_that_were_already_loaded():
    calls = []
    source = kingstown({}, seasons=(3, 4))
    extra = {**next(iter(source.values())), "season": 4, "episode": 10, "title": "Belly of the Beast", "ids": {"tmdb": str(episode_id(4, 10))}}
    source[canonical_key(extra)] = extra
    result = align(source, kingstown(ROTATED, seasons=(3, 4)), KINGSTOWN, tmdb_key="key",
                   fetch=tmdb_listing(calls, failing=(3,)), orderless_target=True)
    assert calls == [4, 3]
    assert verdicts(result) == [(3, number, False, None, True) for number in (7, 8, 9)] + [
        (4, number, True, "target", False) for number in (7, 8, 9)]


def test_the_check_stops_asking_tmdb_after_the_first_failure():
    calls = []
    result = align(kingstown({}, seasons=(3, 4)), kingstown(ROTATED, seasons=(3, 4)), KINGSTOWN, tmdb_key="key",
                   fetch=tmdb_listing(calls, failing=(3,)))
    assert calls == [3] and result["metadata"] == "used"
    assert all(item["unverified"] and not item.get("wrong") for item in result["corrections"])


def test_a_long_run_of_unmatched_episodes_is_never_offered_as_one_combined_episode():
    source = index([row(number, 400 + number, NAMES.get(number, f"Extra {number}")) for number in range(13, 24)])
    shifted = {13: 413, 14: 419, 15: 420, 16: 421, 17: 422, 18: 423}
    target = index([row(number, tvdb, f"Other {number}") for number, tvdb in shifted.items()])
    result = align(source, target, SHOW)
    assert all(len(group["orphans"]) <= 3 for group in result["groups"])
    assert not any(len(option["source"]) > 4 for group in result["groups"] for option in group["options"].values())


def test_numbering_cases_report_their_diagnosis():
    assert align(library(), tracker(), SHOW)["diagnosis"] == "numbering"
    assert align(tracker(), tracker(), SHOW)["diagnosis"] == "aligned"


def test_combined_save_stores_groups_and_corrections_then_nothing_is_left(client, monkeypatch):
    client, api, cfg = client
    from cw_platform.local_db import state

    cfg["tmdb"] = {"api_key": ""}
    monkeypatch.setattr(state, "load_pair_state", lambda *a, **k: {"providers": {
        "SRC": {"history": {"baseline": {"items": library()}}}, "DST": {"history": {"baseline": {"items": tracker()}}}}})
    proposal = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    assert proposal["metadata"] == "missing_key" and proposal["source"] == {"provider": "SRC", "instance": "default"}
    groups = [dict(name="Double", **proposal["groups"][0]["options"]["previous"]),
              dict(name="Finale", source=[key_of(24), key_of(25)], target=[key_of(23)])]
    grouped = {key for group in groups for key in group["source"]}
    chosen = [{name: item[name] for name in ("key", "season", "episode")} for item in proposal["corrections"]]
    body = dict(pair_id="p1", show_ids=SHOW, groups=groups, corrections=chosen)
    assert client.post("/api/editor/episode-alignment/apply", json=body).status_code == 409
    body["corrections"] = [item for item in chosen if item["key"] not in grouped]
    assert client.post("/api/editor/episode-alignment/apply", json=body).json() == dict(ok=True, groups=2, corrections=7)
    policy = api._load_policy()
    saved = policy["pairs"]["p1"]["episode_groups"]
    assert [[member["episode"] for member in group["source"]["episodes"]] for group in saved] == [[15, 16], [24, 25]]
    assert [group["target"]["episodes"][0]["episode"] for group in saved] == [15, 23]
    node = effective_policy(policy, "p1")["providers"]["SRC"]["history"]
    assert set(node["adds"]["items"]) == {key_of(number) for number in range(16, 23)}
    assert node["blocks"] == [key_of(23)]
    after = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    assert not after["groups"] and not after["corrections"]
    assert all(item["status"] == "same" for item in after["rows"])


def test_layout_fixes_are_saved_as_corrections_and_then_nothing_is_left(client, monkeypatch):
    client, api, cfg = client
    from cw_platform.local_db import state
    from services import episode_alignment

    source, target, layouts = story()
    monkeypatch.setattr(state, "load_pair_state", lambda *a, **k: {"providers": {
        "SRC": {"history": {"baseline": {"items": source}}}, "DST": {"history": {"baseline": {"items": target}}}}})
    monkeypatch.setattr(episode_alignment, "_lookups", lambda *a: (layouts, [dict(label="SIMKL", ok=True, title="Monster", seasons=[[1, 3], [4, 8]])]))
    request = dict(pair_id="p1", show_ids={"tmdb": "299939"})
    proposal = client.post("/api/editor/episode-alignment", json=request).json()
    assert proposal["diagnosis"] == "layout" and proposal["sources"][0]["label"] == "SIMKL"
    chosen = [{name: item[name] for name in ("key", "season", "episode")} for item in proposal["corrections"]]
    assert client.post("/api/editor/episode-alignment/apply", json={**request, "corrections": chosen}).json() == dict(ok=True, groups=0, corrections=8)
    node = effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["history"]
    assert sorted(item["season"] for item in node["adds"]["items"].values()) == [4] * 8
    after = client.post("/api/editor/episode-alignment", json=request).json()
    assert not after["corrections"] and after["diagnosis"] == "aligned"
    bad = dict(key=chosen[0]["key"], season=4, episode=1, show_ids={"nonsense": "1"})
    assert client.post("/api/editor/episode-alignment/apply", json={**request, "corrections": [bad]}).status_code in (400, 409)


def test_alignment_needs_an_accessible_history_pair(client):
    client, _, _ = client
    assert client.post("/api/editor/episode-alignment", json=dict(pair_id="missing", show_ids=SHOW)).status_code == 404


def test_a_catalogue_only_episode_is_never_a_group_anchor():
    target = tracker()
    unwatched = target.pop(key_of(15))
    layouts = dict(source=None, extra=[], target=dict(title="Friends", counts={6: 1}, seasons={6: [
        dict(episode=15, title=unwatched["title"], ids={"tvdb": unwatched["ids"]["tvdb"]}, runtime=None)]}))
    result = align(library(), target, SHOW, tmdb_key="key", fetch=catalog, layouts=layouts)
    members = {key for group in result["groups"] for option in group["options"].values() for key in (*option["source"], *option["target"])}
    assert key_of(15) not in members
    assert all(key in target or key in library() for key in members)


def test_a_title_used_more_than_once_is_never_matched_by_title():
    made = lambda number, tvdb: row(number, tvdb, "Finale")
    source = index([made(1, 1), made(5, 55), row(2, 2, "Opening")])
    target = index([made(1, 1), made(7, 77), row(2, 2, "Opening")])
    result = align(source, target, SHOW)
    assert not result["corrections"]
    assert {item["source"]["episode"]: item["status"] for item in result["rows"] if item["source"]}[5] == "unmatched"


def test_doubtful_matches_do_not_place_other_episodes_by_position():
    part = lambda season, number, tvdb, title: {**row(number, tvdb, title), "season": season}
    agreeing = [(number, f"Agreed {chr(64 + number)}") for number in range(1, 5)]
    source = index([part(2, number, 200 + number, title) for number, title in agreeing]
                   + [part(1, 1, 901, "Alpha"), part(1, 2, 902, "Beta"), part(1, 3, 903, "")])
    target = index([part(2, number, 200 + number, title) for number, title in agreeing]
                   + [part(4, 1, 901, "Gamma"), part(4, 2, 902, "Delta"), part(4, 3, 999, "")])
    result = align(source, target, SHOW)
    assert [(item["episode"], item["doubt"]) for item in result["corrections"]] == [(1, True), (2, True)]
    assert not any(item["via"] == "position" for item in result["rows"])


def test_a_watched_split_stays_suggested_when_the_catalogue_lists_a_later_unwatched_episode():
    made = lambda number, tvdb, title: {**row(number, tvdb, title), "season": 1}
    source = index([made(1, 11, "Opening"), made(2, 12, "Double (1)"), made(3, 13, "Double (2)")])
    target = index([made(1, 11, "Opening"), made(2, 13, "Double")])
    layouts = dict(source=None, extra=[], target=dict(title="Show", counts={1: 3}, seasons={1: [
        dict(episode=3, title="Next Adventure", ids={}, runtime=None)]}))
    result = align(source, target, SHOW, layouts=layouts)
    keys = sorted(source)
    assert len(result["groups"]) == 1 and result["groups"][0]["suggested"] == "next"
    assert result["groups"][0]["options"]["next"] == dict(source=[keys[1], keys[2]], target=[keys[1]])
    assert not any(item["source"] is None for item in result["rows"])


def watched_again(rows, episode, first=None):
    from cw_platform.history_events import history_event_key

    rows = {key: {**item, "watched_at": first} if first and item["episode"] == episode else item for key, item in rows.items()}
    again = [item for item in rows.values() if item["episode"] == episode]
    return {history_event_key(item): item for item in [*rows.values(), *({**item, "watched_at": "2026-11-20T12:00:00Z"} for item in again)]}


def same_times(rows):
    return {key: {**item, "watched_at": f"2026-10-{item['episode'] + 1:02d}T12:00:00Z"} if 16 <= item["episode"] <= 22 else item
            for key, item in rows.items()}


def rewatched_pair(client, monkeypatch, rewatches, episode=18, first=None, mode="one-way"):
    from cw_platform.local_db import state
    from services import episode_alignment

    client, api, cfg = client
    cfg["tmdb"] = {"api_key": ""}
    cfg["pairs"][0]["mode"] = mode
    source, target = watched_again(library(), episode, first), watched_again(same_times(tracker()), episode - 1, first)
    monkeypatch.setattr(state, "load_pair_state", lambda *a, **k: {"providers": {
        "SRC": {"history": {"baseline": {"items": source}}}, "DST": {"history": {"baseline": {"items": target}}}}})
    monkeypatch.setattr(episode_alignment, "_rewatches", lambda *a: rewatches)
    proposal = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    chosen = [{name: item[name] for name in ("key", "season", "episode")} for item in proposal["corrections"]]
    assert client.post("/api/editor/episode-alignment/apply", json=dict(pair_id="p1", show_ids=SHOW, corrections=chosen)).status_code == 200
    viewings = sorted(key for key, item in source.items() if item["episode"] == episode)
    return client, api, source, target, viewings


def test_rewatched_episode_is_aligned_as_one_row():
    from services.episode_alignment import _viewings

    source, target = watched_again(library(), 18), watched_again(tracker(), 17)
    raw = align(source, target, SHOW)
    grouped = align(_viewings(source, {}, set(), True)[0], _viewings(target, {}, set(), True)[0], SHOW)

    assert 17 not in {item["episode"] for item in raw["corrections"]}
    assert [item["key"] for item in grouped["corrections"] if item["episode"] == 17] == [max(k for k in source if source[k]["episode"] == 18)]


def test_rewatch_pair_corrects_every_viewing_and_leaves_nothing_to_sync(client, monkeypatch):
    from cw_platform.orchestrator._history_rewatches import compare_history_events, filter_history_events
    from cw_platform.orchestrator._pairs_utils import filter_manual_block, filter_viewing_blocks, manual_policy, merge_manual_adds, viewing_blocks
    from cw_platform.id_map import keys_for_item

    client, api, source, target, viewings = rewatched_pair(client, monkeypatch, True, mode="two-way")
    node = effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["history"]
    corrected = {key: node["mappings"][key]["original_key"] for key, item in node["adds"]["items"].items() if item["episode"] == 17}

    assert sorted(corrected.values()) == viewings
    assert sorted(key.split("@")[1] for key in corrected) == sorted(key.split("@")[1] for key in viewings)
    assert set(viewings) <= set(node["blocks"])
    adds, blocks = manual_policy(effective_policy(api._load_policy(), "p1"), "SRC", "history")
    planned, _, _ = compare_history_events(filter_history_events(merge_manual_adds(filter_history_events(source, event_mode=True), adds), event_mode=True),
                                           filter_history_events(target, event_mode=True), keys_for_item)
    assert not [item for item in filter_viewing_blocks(filter_manual_block(planned, blocks), viewing_blocks(blocks, adds)) if item["episode"] in range(17, 23)]
    after = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    assert not after["corrections"]


def test_pair_without_rewatches_keeps_one_correction_per_episode(client, monkeypatch):
    client, api, _, _, viewings = rewatched_pair(client, monkeypatch, False)
    node = effective_policy(api._load_policy(), "p1")["providers"]["SRC"]["history"]

    assert node["mappings"][key_of(17)]["original_key"] == viewings[-1]
    assert viewings[-1] in node["blocks"] and viewings[0] not in node["blocks"]
    after = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    assert not after["corrections"]


@pytest.mark.parametrize("rewatches", [False, True])
def test_rewatched_last_shifted_episode_is_not_offered_again(client, monkeypatch, rewatches):
    client, _, _, _, viewings = rewatched_pair(client, monkeypatch, rewatches, episode=23, first="2026-11-10T12:00:00Z")
    after = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()

    assert not after["corrections"]
    assert not [row for row in after["rows"] if row["source"] and row["source"]["key"] in viewings]


def saved_rules(api):
    return {(group["source"]["episodes"][0]["episode"], group["target"]["episodes"][0]["episode"])
            for group in api._load_policy()["pairs"]["p1"].get("episode_groups") or []
            if len(group["source"]["episodes"]) == len(group["target"]["episodes"]) == 1}


def test_one_way_rewatch_pair_saves_shifts_as_rules(client, monkeypatch):
    client, api, _, _, _ = rewatched_pair(client, monkeypatch, True)

    assert {(18, 17), (22, 21)} <= saved_rules(api)
    assert not ((api._load_policy()["pairs"]["p1"].get("providers") or {}).get("SRC") or {}).get("history", {}).get("adds")
    after = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    assert not [item for item in after["corrections"] if item["episode"] in range(17, 23)]
    assert after["rules"] is True


def test_rule_replaces_earlier_viewing_corrections_of_the_same_episode(client, monkeypatch):
    from cw_platform.history_events import history_event_key, split_history_event_key

    api = client[1]
    older = sorted(key for key, item in watched_again(library(), 18).items() if item["episode"] == 18)[0]
    original = watched_again(library(), 18)[older]
    fixed = {**original, "episode": 17}
    event = split_history_event_key(older)
    assert event is not None
    target = history_event_key(fixed, f"{canonical_key(fixed)}@{event[1]}")
    api._save_policy_manual_batch([("history", "SRC", {target: fixed}, [older], "default")], pair_id="p1",
                                  mappings={("history", "SRC", "default"): {target: dict(original_key=older, origin="alignment")}})

    client, api, _, _, _ = rewatched_pair(client, monkeypatch, True)

    node = api._load_policy()["pairs"]["p1"]["providers"]["SRC"]["history"]
    assert (18, 17) in saved_rules(api)
    assert target not in (node.get("mappings") or {}) and target not in ((node.get("adds") or {}).get("items") or {})
    assert older not in [key.lower() for key in node.get("blocks") or []]


def test_rule_does_not_drop_another_episodes_correction_to_the_same_target(client, monkeypatch):
    from cw_platform.local_db import state
    from services import episode_alignment

    client, api, cfg = client
    cfg["tmdb"] = {"api_key": ""}
    source = watched_again(library(), 18)
    other = next(key for key, item in source.items() if item["episode"] == 13)
    fixed = {**source[other], "episode": 17}
    target = canonical_key(fixed)
    api._save_policy_manual_batch([("history", "SRC", {target: fixed}, [other], "default")], pair_id="p1",
                                  mappings={("history", "SRC", "default"): {target: dict(original_key=other, origin="alignment")}})
    monkeypatch.setattr(state, "load_pair_state", lambda *a, **k: {"providers": {
        "SRC": {"history": {"baseline": {"items": source}}},
        "DST": {"history": {"baseline": {"items": watched_again(same_times(tracker()), 17)}}}}})
    monkeypatch.setattr(episode_alignment, "_rewatches", lambda *a: True)
    proposal = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    chosen = [{name: item[name] for name in ("key", "season", "episode")} for item in proposal["corrections"] if item["episode"] == 17]

    response = client.post("/api/editor/episode-alignment/apply", json=dict(pair_id="p1", show_ids=SHOW, corrections=chosen))

    assert chosen and response.status_code == 400
    node = api._load_policy()["pairs"]["p1"]["providers"]["SRC"]["history"]
    assert node["mappings"][target]["original_key"] == other
    assert (18, 17) not in saved_rules(api)


@pytest.mark.parametrize(("mode", "blocked"), [("one-way", "combine"), ("two-way", "two_way")])
def test_rewatch_pair_does_not_preselect_unsupported_groups(client, monkeypatch, mode, blocked):
    from cw_platform.local_db import state
    from services import episode_alignment

    client, _, cfg = client
    cfg["tmdb"] = {"api_key": ""}
    cfg["pairs"][0]["mode"] = mode
    monkeypatch.setattr(state, "load_pair_state", lambda *a, **k: {"providers": {
        "SRC": {"history": {"baseline": {"items": watched_again(library(), 18)}}},
        "DST": {"history": {"baseline": {"items": watched_again(same_times(tracker()), 17)}}}}})
    monkeypatch.setattr(episode_alignment, "_rewatches", lambda *a: True)
    proposal = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    group = next(group for group in proposal["groups"] if group["split"] == "source")

    assert group["blocked"] == blocked and group["suggested"] is None
    option = next(iter(group["options"].values()))
    response = client.post("/api/editor/episode-alignment/apply", json=dict(pair_id="p1", show_ids=SHOW, groups=[
        dict(name="Friends", source=option["source"], target=option["target"])]))
    assert response.status_code == 400


@pytest.mark.parametrize("show", [{"tmdb": "1668"}, {"anilist": "21"}])
def test_rule_names_fit_and_anime_catalog_ids_can_carry_a_rule(show):
    from services.episode_alignment import _member

    item = {"type": "episode", "series_title": "x" * 400, "show_ids": show, "season": 6, "episode": 18}

    assert _member(item)["show_ids"] == show
    with pytest.raises(HTTPException):
        _member({**item, "show_ids": {"plex": "5"}})


def test_rules_for_shows_with_long_titles_still_save(client, monkeypatch):
    from cw_platform.local_db import state
    from services import episode_alignment

    client, api, cfg = client
    cfg["tmdb"] = {"api_key": ""}
    source = {key: {**item, "series_title": "x" * 400} for key, item in watched_again(library(), 18).items()}
    monkeypatch.setattr(state, "load_pair_state", lambda *a, **k: {"providers": {
        "SRC": {"history": {"baseline": {"items": source}}},
        "DST": {"history": {"baseline": {"items": watched_again(same_times(tracker()), 17)}}}}})
    monkeypatch.setattr(episode_alignment, "_rewatches", lambda *a: True)
    proposal = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW)).json()
    chosen = [{name: item[name] for name in ("key", "season", "episode")} for item in proposal["corrections"]]

    assert chosen and client.post("/api/editor/episode-alignment/apply", json=dict(pair_id="p1", show_ids=SHOW, corrections=chosen)).status_code == 200
    names = [group["name"] for group in api._load_policy()["pairs"]["p1"]["episode_groups"]]
    assert names and all(len(name) <= 200 and "\u2192" in name for name in names)


@pytest.mark.parametrize("rewatches", [False, True])
def test_a_watch_before_1970_does_not_break_fix_matching(client, monkeypatch, rewatches):
    from cw_platform.local_db import state
    from services import episode_alignment

    client, _api, cfg = client
    cfg["tmdb"] = {"api_key": ""}
    movie = dict(type="movie", title="The Jungle Book", year=1967, ids={"tmdb": "9325"}, watched_at="1967-10-18T12:00:00Z")
    monkeypatch.setattr(state, "load_pair_state", lambda *a, **k: {"providers": {
        "SRC": {"history": {"baseline": {"items": {**library(), "tmdb:9325@-69595200": movie}}}},
        "DST": {"history": {"baseline": {"items": tracker()}}}}})
    monkeypatch.setattr(episode_alignment, "_rewatches", lambda *a: rewatches)
    response = client.post("/api/editor/episode-alignment", json=dict(pair_id="p1", show_ids=SHOW))

    assert response.status_code == 200 and response.json()["corrections"]


@pytest.mark.parametrize("dates,expected", [
    (["1967-10-18T12:00:00Z"], 0),
    (["1968-02-09T12:00:00Z", "1967-10-18T12:00:00Z"], 0),
    (["1967-10-18T12:00:00Z", "2023-11-14T12:00:00Z"], 1),
    (["2023-11-14T12:00:00Z", "1970-01-01T00:00:01Z"], 0),
])
def test_newest_watch_is_found_for_any_date(dates, expected):
    from services.episode_alignment import _newest

    assert _newest({f"watch-{number}": {"watched_at": date} for number, date in enumerate(dates)}) == f"watch-{expected}"
