# tests/test_completed_progress_sync.py
# CrossWatch progress sync leaves out resume points older than the last completed watch
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from cw_platform.event_archive import query, recorder, scrobble_recorder
from cw_platform.event_archive.db import connect
from cw_platform.id_map import canonical_key
from cw_platform.local_db import state as local_state
from cw_platform.orchestrator import _completed_watches as completed
from cw_platform.orchestrator import _pairs_oneway, _pairs_twoway
from cw_platform.orchestrator._pair_skips import _rule, _rule_reason, skip_state
from providers.sync._progress_policy import as_epoch

SHOW = {"imdb": "tt7908628", "tmdb": "83631"}
NOW = int(time.time())
HOUR = 3600


def iso(at: float) -> str:
    return datetime.fromtimestamp(at, timezone.utc).isoformat().replace("+00:00", "Z")


def episode(number: int, at: float | None, percent: int = 43, show: dict | None = None) -> dict:
    return {"type": "episode", "season": 2, "episode": number, "ids": {}, "show_ids": dict(show or SHOW),
            "progress_ms": 30000 * percent, "duration_ms": 3000000, **({"progress_at": iso(at)} if at else {})}


def index(*items: dict) -> dict:
    return {canonical_key(item): item for item in items}


@pytest.fixture
def archive(config_base, monkeypatch, tmp_path):
    conn = connect(tmp_path / "events.db")
    for module in (query, recorder, scrobble_recorder):
        monkeypatch.setattr(module, "get_conn", lambda: conn)
    monkeypatch.setattr(scrobble_recorder, "_SEEN", scrobble_recorder.OrderedDict())
    yield tmp_path
    conn.close()


def scrobbled(at: int, number: int = 3, destination: str = "trakt", progress: int = 97, **extra) -> None:
    scrobble_recorder.record(event_type="scrobble_completed", source_provider="jellyfin", destination_provider=destination,
                             ids={"imdb_show": SHOW["imdb"], "tmdb_show": SHOW["tmdb"]}, media_type="episode", season=2,
                             episode=number, progress=progress, created_at=at, **extra)


def watched(base: Path, provider: str, at: float, number: int = 3, instance: str = "default", show: dict | None = None) -> None:
    item = {"type": "episode", "season": 2, "episode": number, "ids": {}, "show_ids": dict(show or SHOW), "watched_at": iso(at)}
    local_state.save_feature_baseline(base, provider=provider, instance=instance, feature="history", items=index(item))


class Planned(BaseException):
    pass


class Store:
    def __init__(self, base, state, tomb):
        self.base_path, self.state, self.tomb = base, state, {"keys": dict(tomb or {})}

    def load_state(self):
        return self.state

    def load_tomb(self):
        return self.tomb

    def save_tomb(self, data):
        self.tomb = data


class Ops:
    def capabilities(self):
        return {"index_semantics": "present", "observed_deletes": True, "features": {"progress": True},
                "progress": {"index_semantics": "present", "observed_deletes": True}}

    def activities(self, config):
        return {"updated_at": "2026-01-01T00:00:00Z"}


def plan(monkeypatch, base, a, b, previous, current, *, removals=True, tomb=None, one_way=False):
    module, event = (_pairs_oneway, "one:plan") if one_way else (_pairs_twoway, "two:plan")
    state = {"providers": {name: {"progress": {"baseline": {"items": items}, "checkpoint": "x"}} for name, items in previous.items()}}
    store, out = Store(base, state, tomb), {}

    def emit(name, **data):
        if name == event:
            out.update(data)
            raise Planned

    ctx = SimpleNamespace(
        config={"sync": {"enable_add": True, "enable_remove": removals, "include_observed_deletes": True, "allow_mass_delete": True,
                         "tombstone_ttl_days": 1}, "runtime": {"suspect_min_prev": 1, "suspect_shrink_ratio": 0.1}},
        providers={a: Ops(), b: Ops()}, emit=emit, emit_info=lambda *_: None, dbg=lambda *x, **k: None, dry_run=True,
        snap_cache={}, snap_ttl_sec=0, state_store=store, stats_manual_blocked=0, apply_chunk_pause_ms=0)
    monkeypatch.setattr(module, "build_snapshots_for_feature", lambda **kwargs: deepcopy(current))
    fcfg = {"enable": True, "add": True, "remove": removals, "mode": "all", "types": ["all"]}
    with pytest.raises(Planned):
        if one_way:
            module.run_one_way_feature(ctx, a, b, feature="progress", fcfg=fcfg, health_map={})
        else:
            module._two_way_sync(ctx, a, b, feature="progress", fcfg=fcfg, health_map={})
    return out, store


@pytest.mark.parametrize("one_way", [True, False])
@pytest.mark.parametrize("evidence", ["scrobble", "history"])
def test_stale_resume_is_not_sent_after_the_episode_was_finished(archive, monkeypatch, one_way, evidence):
    if evidence == "scrobble":
        scrobbled(NOW - HOUR)
    else:
        watched(archive, "TRAKT", NOW - HOUR)
    rows = index(episode(3, NOW - 48 * HOUR), episode(4, NOW - 48 * HOUR, 5))
    data, _ = plan(monkeypatch, archive, "NUVIO", "TRAKT", {}, {"NUVIO": rows, "TRAKT": {}}, one_way=one_way)
    assert data["adds" if one_way else "add_to_B"] == 1


@pytest.mark.parametrize("one_way", [True, False])
def test_rewatch_after_completion_is_still_sent(archive, monkeypatch, one_way):
    scrobbled(NOW - 2 * HOUR)
    watched(archive, "TRAKT", NOW - 2 * HOUR)
    data, _ = plan(monkeypatch, archive, "NUVIO", "TRAKT", {}, {"NUVIO": index(episode(3, NOW - HOUR)), "TRAKT": {}}, one_way=one_way)
    assert data["adds" if one_way else "add_to_B"] == 1


def check(base, item, endpoints=(("NUVIO", "default"), ("TRAKT", "default"))):
    found = completed.load_completed(base, endpoints, [item], emit=lambda *a, **k: None)
    return [reason for _, reason in completed.split_completed([item], found)[1]]


def test_other_accounts_titles_and_low_progress_stops_do_not_count(archive):
    row = episode(3, NOW - 48 * HOUR)
    scrobbled(NOW - HOUR, destination="simkl")
    scrobbled(NOW - HOUR, destination_instance="TRAKT-P02")
    scrobbled(NOW - HOUR, number=5)
    scrobbled(NOW - HOUR, progress=40, session_key="low")
    watched(archive, "TRAKT", NOW - HOUR, instance="TRAKT-P02")
    watched(archive, "SIMKL", NOW - HOUR)
    watched(archive, "NUVIO", NOW - HOUR, show={"imdb": "tt0903747", "tmdb": "1396"})
    assert check(archive, row) == []
    assert check(archive, row, (("NUVIO", "default"), ("TRAKT", "TRAKT-P02"))) == ["already_completed"]


def test_missing_or_equal_times_and_future_dates_change_nothing(archive):
    played = NOW - 5 * HOUR
    watched(archive, "TRAKT", played)
    assert check(archive, episode(3, played)) == []
    assert check(archive, episode(3, None)) == []
    watched(archive, "TRAKT", NOW + 48 * HOUR)
    assert check(archive, episode(3, played)) == []


def test_history_with_other_ids_for_the_show_still_matches(archive):
    watched(archive, "TRAKT", NOW - HOUR)
    assert check(archive, episode(3, NOW - 48 * HOUR, show={"imdb": SHOW["imdb"]})) == ["already_completed"]


def finished_under_episode_id(at: int, destination: str = "crosswatch", **extra) -> None:
    values = {"ids": {"imdb": "tt11582948", "tmdb_show": SHOW["tmdb"]}, "media_type": "episode", "season": 2, "episode": 3, "progress": 98}
    scrobble_recorder.record(event_type="scrobble_completed", source_provider="jellyfin", destination_provider=destination,
                             created_at=at, **(values | extra))


@pytest.mark.parametrize("one_way", [True, False])
@pytest.mark.parametrize(("played", "sent"), [(2 * HOUR, 0), (HOUR // 2, 1)])
def test_finish_stored_under_the_episode_id_stops_only_the_older_resume(archive, monkeypatch, one_way, played, sent):
    finished_under_episode_id(NOW - HOUR)
    rows = index(episode(3, NOW - played, show={"tmdb": SHOW["tmdb"]}), episode(4, NOW - 2 * HOUR, 5, show={"tmdb": SHOW["tmdb"]}))
    data, _ = plan(monkeypatch, archive, "NUVIO", "CROSSWATCH", {}, {"NUVIO": rows, "CROSSWATCH": {}}, one_way=one_way)
    assert data["adds" if one_way else "add_to_B"] == 1 + sent


def test_finish_stored_under_the_episode_id_stays_within_its_show_and_account(archive):
    sides = (("NUVIO", "default"), ("CROSSWATCH", "default"))
    row = episode(3, NOW - 2 * HOUR, show={"tmdb": SHOW["tmdb"]})
    finished_under_episode_id(NOW - HOUR, ids={"imdb": "tt0959621", "tmdb_show": "1396"})
    finished_under_episode_id(NOW - HOUR, ids={"imdb": "tt0959622", "tmdb": SHOW["tmdb"], "tmdb_show": "1396"})
    finished_under_episode_id(NOW - HOUR, episode=5)
    finished_under_episode_id(NOW - HOUR, destination="simkl")
    finished_under_episode_id(NOW - HOUR, destination_instance="CW-P02")
    finished_under_episode_id(NOW - HOUR, progress=40, session_key="low")
    assert check(archive, row, sides) == []
    finished_under_episode_id(NOW - HOUR, session_key="done")
    assert check(archive, row, sides) == ["already_completed"]


def test_an_episode_id_equal_to_another_show_id_is_not_a_finish(archive):
    row = {**episode(3, NOW - 2 * HOUR, show={"tmdb": "1399"}), "ids": {"tmdb": "63056"}}
    sides = (("NUVIO", "default"), ("CROSSWATCH", "default"))
    finished_under_episode_id(NOW - HOUR, ids={"imdb": "tt9", "tmdb_show": "63056"})
    assert check(archive, row, sides) == []
    finished_under_episode_id(NOW - HOUR, ids={"tmdb": "63056", "tmdb_show": "1399"})
    assert check(archive, row, sides) == ["already_completed"]


def test_grouped_finish_with_the_numbers_of_the_source_is_not_matched_on_the_show(archive):
    row = episode(3, NOW - 2 * HOUR, show={"tmdb": SHOW["tmdb"]})
    sides = (("NUVIO", "default"), ("CROSSWATCH", "default"))
    finished_under_episode_id(NOW - HOUR, session_key="episode-group:abc:0")
    assert check(archive, row, sides) == []


def test_finished_movie_matches_on_any_shared_id(archive):
    movie = {"type": "movie", "ids": {"tmdb": "550"}, "progress_ms": 900000, "duration_ms": 6000000, "progress_at": iso(NOW - 2 * HOUR)}
    sides = (("NUVIO", "default"), ("CROSSWATCH", "default"))
    finished_under_episode_id(NOW - HOUR, ids={"imdb": "tt7", "tmdb_show": "550"})
    assert check(archive, movie, sides) == []
    finished_under_episode_id(NOW - HOUR, ids={"imdb": "tt0137523", "tmdb": "550"}, media_type="movie", season=None, episode=None)
    assert check(archive, movie, sides) == ["already_completed"]


def test_movies_match_but_a_show_with_the_same_number_does_not(archive):
    movie = {"type": "movie", "ids": {"tmdb": "83631"}, "progress_ms": 900000, "duration_ms": 6000000, "progress_at": iso(NOW - 48 * HOUR)}
    watched(archive, "TRAKT", NOW - HOUR)
    scrobbled(NOW - HOUR)
    assert check(archive, movie) == []
    local_state.save_feature_baseline(archive, provider="TRAKT", feature="history",
                                      items={"tmdb:83631": {"type": "movie", "ids": {"tmdb": "83631"}, "watched_at": iso(NOW - HOUR)}})
    assert check(archive, movie) == ["already_completed"]


def test_unreadable_evidence_keeps_the_resume(archive, monkeypatch):
    def broken(*_args, **_kwargs):
        raise RuntimeError("database is unavailable")

    monkeypatch.setattr(completed, "history_watch_rows", broken)
    monkeypatch.setattr(query, "latest_completed_watches", broken)
    assert check(archive, episode(3, NOW - 48 * HOUR)) == []


@pytest.mark.parametrize("value", ["1711122312345", 1711122312345, "1711122312", "2024-03-22T15:45:12Z", "2024-03-22T15:45:12"])
def test_every_time_format_is_read_as_utc(value):
    assert completed.when(value) == 1711122312


def seen_removed(at: int) -> dict:
    return {f"progress:JELLYFIN-NUVIO|{canonical_key(episode(3, NOW))}": at}


def test_rewatch_after_an_earlier_removal_is_kept_and_sent(archive, monkeypatch):
    watched(archive, "JELLYFIN", NOW - 3 * HOUR)
    current = {"JELLYFIN": {}, "NUVIO": index(episode(3, NOW - 360, 20))}
    data, _ = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {}, current, tomb=seen_removed(NOW - 2 * HOUR))
    assert (data["rem_from_B"], data["add_to_A"]) == (0, 1)


def test_old_resume_is_still_cleared_by_an_earlier_removal(archive, monkeypatch):
    current = {"JELLYFIN": {}, "NUVIO": index(episode(3, NOW - 48 * HOUR))}
    data, _ = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {}, current, tomb=seen_removed(NOW - 2 * HOUR))
    assert data["rem_from_B"] == 1


def test_rewatch_started_before_the_first_sync_after_finishing_survives(archive, monkeypatch):
    watched(archive, "JELLYFIN", NOW - 2 * HOUR)
    old = index(episode(3, NOW - 48 * HOUR))
    current = {"JELLYFIN": {}, "NUVIO": index(episode(3, NOW - 360, 20))}
    data, _ = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": old, "NUVIO": old}, current)
    assert (data["rem_from_B"], data["add_to_A"]) == (0, 1)


def test_resume_removed_by_hand_is_cleared_even_when_watched_long_ago(archive, monkeypatch):
    watched(archive, "JELLYFIN", NOW - 900 * HOUR)
    rows = index(episode(3, NOW - 48 * HOUR))
    data, store = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": rows, "NUVIO": rows}, {"JELLYFIN": {}, "NUVIO": rows},
                       tomb=seen_removed(NOW - 60 * HOUR))
    assert data["rem_from_B"] == 1


def test_analyzer_names_the_reason():
    row = episode(3, NOW)
    state = skip_state((("NUVIO", "default"), ("TRAKT", "default")), skipped={("TRAKT", "default"): {canonical_key(row): ("", completed.REASON)}})
    assert _rule_reason(_rule(state), row, "TRAKT") == completed.REASON


@pytest.mark.parametrize("old, new, kept", [
    ((NOW - 48 * HOUR, 60), (NOW - HOUR, 20), 20),
    ((NOW - HOUR, 20), (NOW - 48 * HOUR, 60), 60),
    ((NOW - HOUR, 60), (NOW - 48 * HOUR, 20), 60),
    ((NOW - HOUR, 20), (NOW - HOUR, 60), 60),
    ((None, 60), (NOW - HOUR, 20), 60),
    ((None, 20), (None, 60), 60),
])
def test_tracker_accepts_a_newer_resume_and_everything_it_took_before(config_base, monkeypatch, old, new, kept):
    from providers.sync.crosswatch import _progress

    saved = index(episode(3, *old))
    monkeypatch.setattr(_progress, "_pair_scope", lambda: "pair")
    monkeypatch.setattr(_progress, "_maybe_restore", lambda *a: None)
    monkeypatch.setattr(_progress, "_snapshot_state", lambda *a, **k: None)
    monkeypatch.setattr(_progress, "_load_state", lambda _adapter: {"ts": 0, "items": deepcopy(saved)})
    monkeypatch.setattr(_progress, "_save_state", lambda _adapter, items: saved.update(items))
    _progress.add(SimpleNamespace(), [episode(3, *new)])
    [item] = saved.values()
    assert item["progress_ms"] == 30000 * kept
    if new[0] and kept == new[1]:
        assert as_epoch(item["progress_at"]) == new[0]


@pytest.mark.parametrize("one_way", [True, False])
def test_a_full_run_writes_only_the_current_resume_and_records_the_skip(archive, monkeypatch, one_way):
    scrobbled(NOW - HOUR)
    stale, fresh = episode(3, NOW - 48 * HOUR), episode(4, NOW - HOUR, 5)
    sent: list[str] = []
    recorded: dict = {}

    class Target(Ops):
        def add(self, cfg, items, *, feature, dry_run=False):
            keys = [canonical_key(item) for item in items]
            sent.extend(keys)
            return {"ok": True, "count": len(keys), "confirmed_keys": keys, "unresolved": []}

    module = _pairs_oneway if one_way else _pairs_twoway
    monkeypatch.setattr(module, "build_snapshots_for_feature", lambda **kwargs: {"NUVIO": index(deepcopy(stale), deepcopy(fresh)), "TRAKT": {}})
    monkeypatch.setattr(module, "record_pair_skips", lambda *args, **kwargs: recorded.update(kwargs["skipped"]))
    ctx = SimpleNamespace(
        config={"sync": {"enable_add": True, "enable_remove": False, "include_observed_deletes": True}, "runtime": {}},
        providers={"NUVIO": Ops(), "TRAKT": Target()}, emit=lambda *a, **k: None, emit_info=lambda *_: None, dbg=lambda *a, **k: None,
        dry_run=False, snap_cache={}, snap_ttl_sec=0, state_store=Store(archive, {"providers": {}}, None), stats_manual_blocked=0,
        apply_chunk_pause_ms=0, apply_chunk_size=0, conflict=SimpleNamespace(prefer="source"))
    fcfg = {"enable": True, "add": True, "remove": False, "mode": "all", "types": ["all"]}
    if one_way:
        module.run_one_way_feature(ctx, "NUVIO", "TRAKT", feature="progress", fcfg=fcfg, health_map={})
    else:
        module._two_way_sync(ctx, "NUVIO", "TRAKT", feature="progress", fcfg=fcfg, health_map={})
    assert sent == [canonical_key(fresh)]
    marks = recorded[("TRAKT", "default")]
    assert [(key, why) for key, (_, why) in marks.items()] == [(canonical_key(stale), completed.REASON)]


@pytest.mark.parametrize("adds_reach_the_other_side", [True, False])
@pytest.mark.parametrize("finished_ago", [2, 40])
def test_rewatch_also_survives_the_syncs_after_the_first_one(archive, monkeypatch, adds_reach_the_other_side, finished_ago):
    watched(archive, "JELLYFIN", NOW - finished_ago * HOUR)
    old = index(episode(3, NOW - 48 * HOUR))
    fresh = index(episode(3, NOW - 360, 20))
    current = {"JELLYFIN": {}, "NUVIO": fresh}
    data, store = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": old, "NUVIO": old}, current)
    assert (data["rem_from_B"], data["add_to_A"]) == (0, 1)
    assert store.tomb["keys"] == {}
    reached = fresh if adds_reach_the_other_side else {}
    data, store = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": reached, "NUVIO": fresh},
                       {"JELLYFIN": reached, "NUVIO": fresh}, tomb=store.tomb["keys"])
    assert (data["rem_from_B"], data["add_to_A"]) == (0, 0 if adds_reach_the_other_side else 1)


def test_dismissing_an_old_resume_that_was_stamped_later_still_clears_it(archive, monkeypatch):
    watched(archive, "TRAKT", NOW - 30 * HOUR)
    nuvio, trakt = index(episode(3, NOW - 48 * HOUR, 40)), index(episode(3, NOW - 24 * HOUR, 40))
    data, store = plan(monkeypatch, archive, "NUVIO", "TRAKT", {"NUVIO": nuvio, "TRAKT": trakt}, {"NUVIO": {}, "TRAKT": trakt})
    assert (data["rem_from_B"], data["add_to_A"]) == (1, 0)
    data, _ = plan(monkeypatch, archive, "NUVIO", "TRAKT", {"NUVIO": {}, "TRAKT": trakt}, {"NUVIO": {}, "TRAKT": trakt}, tomb=store.tomb["keys"])
    assert (data["rem_from_B"], data["add_to_A"]) == (1, 0)


def test_the_same_position_with_a_new_date_is_not_a_new_play(archive, monkeypatch):
    watched(archive, "TRAKT", NOW - 2 * HOUR)
    old = index(episode(3, NOW - 48 * HOUR, 40))
    data, _ = plan(monkeypatch, archive, "NUVIO", "TRAKT", {"NUVIO": old, "TRAKT": old}, {"NUVIO": {}, "TRAKT": index(episode(3, NOW - 360, 40))})
    assert (data["rem_from_B"], data["add_to_A"]) == (1, 0)


def test_dismissing_a_rewatch_on_one_side_clears_the_other(archive, monkeypatch):
    watched(archive, "JELLYFIN", NOW - 5 * HOUR)
    rewatch = index(episode(3, NOW - HOUR, 20))
    data, _ = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": rewatch, "NUVIO": rewatch}, {"JELLYFIN": {}, "NUVIO": rewatch},
                   tomb=seen_removed(NOW - 4 * HOUR))
    assert (data["rem_from_B"], data["add_to_A"]) == (1, 0)


def test_a_newer_play_without_a_known_finish_is_handled_as_before(archive, monkeypatch):
    old = index(episode(3, NOW - 48 * HOUR))
    data, store = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": old, "NUVIO": old},
                       {"JELLYFIN": {}, "NUVIO": index(episode(3, NOW - 360, 20))})
    assert (data["rem_from_B"], data["add_to_A"]) == (1, 0)
    assert store.tomb["keys"]


def test_position_from_the_session_that_counted_as_finished_is_kept(archive):
    watched(archive, "TRAKT", NOW - HOUR)
    scrobbled(NOW - HOUR, progress=82)
    assert check(archive, episode(3, NOW - 3 * HOUR, 82)) == []
    assert check(archive, episode(3, NOW - 3 * HOUR, 43)) == ["already_completed"]


def test_one_part_does_not_finish_the_whole_movie(archive):
    movie = {"type": "movie", "ids": {"tmdb": "12477"}, "progress_ms": 900000, "duration_ms": 6000000, "progress_at": iso(NOW - 48 * HOUR)}
    part = {"type": "movie", "ids": {"tmdb": "12477"}, "part": 1, "watched_at": iso(NOW - HOUR)}
    assert "#part:" in canonical_key(part)
    local_state.save_feature_baseline(archive, provider="TRAKT", feature="history", items=index(part))
    assert check(archive, movie) == []


def test_kodi_date_of_first_sight_is_not_a_play_time(archive, monkeypatch):
    row = {**episode(3, NOW - 60), "progress_at_source": "kodi_first_observed"}
    data, _ = plan(monkeypatch, archive, "JELLYFIN", "KODI", {}, {"JELLYFIN": {}, "KODI": index(row)},
                   tomb={key.replace("NUVIO", "KODI"): at for key, at in seen_removed(NOW - 2 * HOUR).items()})
    assert (data["add_to_A"], data["rem_from_B"]) == (0, 0)
    assert completed.progress_time(row) is None
    assert completed.progress_time(episode(3, NOW - 60)) == NOW - 60


@pytest.mark.parametrize("lag", [0, 3, 90])
def test_leftover_of_the_same_session_is_still_cleared(archive, monkeypatch, lag):
    watched(archive, "TRAKT", NOW - HOUR)
    old = index(episode(3, NOW - 48 * HOUR))
    current = {"JELLYFIN": index(episode(3, NOW - HOUR + lag, 85)), "TRAKT": {}}
    data, _ = plan(monkeypatch, archive, "JELLYFIN", "TRAKT", {"JELLYFIN": old, "TRAKT": old}, current)
    assert (data["rem_from_A"], data["add_to_B"]) == (1, 0)


def test_removed_resume_stays_away_when_the_title_was_finished_before_the_marker_lifetime(archive, monkeypatch):
    watched(archive, "JELLYFIN", NOW - 50 * HOUR)
    old = index(episode(3, NOW - 60 * HOUR, 85))
    current = {"JELLYFIN": {}, "NUVIO": old}
    data, store = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": old, "NUVIO": old}, current, removals=False)
    assert data["add_to_A"] == 0
    data, _ = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": {}, "NUVIO": old}, current, removals=False, tomb=store.tomb["keys"])
    assert data["add_to_A"] == 0


def test_dismissed_rewatch_is_cleared_again_when_the_first_clear_failed(archive, monkeypatch):
    watched(archive, "JELLYFIN", NOW - 900 * HOUR)
    rows = index(episode(3, NOW - HOUR, 20))
    current = {"JELLYFIN": {}, "NUVIO": rows}
    data, store = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": rows, "NUVIO": rows}, current)
    assert data["rem_from_B"] == 1
    data, _ = plan(monkeypatch, archive, "JELLYFIN", "NUVIO", {"JELLYFIN": {}, "NUVIO": rows}, current, tomb=store.tomb["keys"])
    assert data["rem_from_B"] == 1


@pytest.mark.parametrize("target, sent", [("CROSSWATCH", 0), ("TRAKT", 1)])
def test_an_older_resume_is_not_planned_for_the_tracker_on_every_run(archive, monkeypatch, target, sent):
    current = {"NUVIO": index(episode(3, NOW - 48 * HOUR, 60)), target: index(episode(3, NOW - HOUR, 20))}
    data, _ = plan(monkeypatch, archive, "NUVIO", target, {}, current, one_way=True)
    assert data["adds"] == sent


def test_a_newer_resume_is_planned_for_the_tracker(archive, monkeypatch):
    current = {"NUVIO": index(episode(3, NOW - HOUR, 20)), "CROSSWATCH": index(episode(3, NOW - 48 * HOUR, 60))}
    data, _ = plan(monkeypatch, archive, "NUVIO", "CROSSWATCH", {}, current, one_way=True)
    assert data["adds"] == 1


@pytest.mark.parametrize("value", [0, "0", "1970-01-01T00:00:00Z", "0001-01-01T00:00:00Z", -5, ""])
def test_empty_dates_are_unknown(archive, value):
    watched(archive, "TRAKT", NOW - HOUR)
    row = {**episode(3, NOW), "progress_at": value}
    assert completed.when(value) is None
    assert check(archive, row) == []


def test_a_resume_without_a_known_percentage_is_kept(archive):
    watched(archive, "TRAKT", NOW - HOUR)
    row = episode(3, NOW - 48 * HOUR)
    row.pop("duration_ms")
    row.pop("progress_percent", None)
    assert check(archive, row) == []


def test_an_explicit_choice_is_never_skipped(archive):
    watched(archive, "TRAKT", NOW - HOUR)
    row = episode(3, NOW - 48 * HOUR)
    found = completed.load_completed(archive, (("NUVIO", "default"), ("TRAKT", "default")), [row], emit=lambda *a, **k: None)
    assert completed.split_completed([row], found, {canonical_key(row)}) == ([row], [])
