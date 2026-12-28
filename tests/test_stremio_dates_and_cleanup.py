# tests/test_stremio_dates_and_cleanup.py
# CrossWatch - Estimated Stremio dates in the Hub and saved items after a provider cleanup
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from cw_platform.local_db import state as sqlite_state
from cw_platform.orchestrator._state_store import StateStore
from services import dashboard_widgets as dw
from services import profile_history

OLD = "2019-05-01T20:00:00Z"
AGAIN = "2022-03-01T20:00:00Z"
TODAY = "2026-12-28T06:00:00Z"


def epoch(value: str) -> int:
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp())


def episode(number: int, watched_at: str | None, **show_ids: str) -> dict:
    row = {"type": "episode", "season": 1, "episode": number, "series_title": "Breaking Bad", "watched": True,
           "show_ids": show_ids or {"imdb": "tt0903747", "tmdb": "1396"}, "ids": {}}
    return {**row, "watched_at": watched_at} if watched_at else row


def state(**providers: dict) -> dict:
    return {"providers": {name: {"history": {"baseline": {"items": items}}} for name, items in providers.items()}}


def hub_rows(data: dict) -> dict[int, dict]:
    rows = dw._merge_history_rows(dw._latest_history_state_rows(data, raw_keys=True), alias_map={}, per_account=True)
    return {row["episode"]: row for row in rows}


@pytest.mark.parametrize("other", ["TRAKT", "PLEX", "SIMKL"])
def test_real_date_wins_over_stremio_show_date(other) -> None:
    rows = hub_rows(state(**{other: {"tmdb:1396#s01e01": episode(1, OLD)},
                             "STREMIO": {"imdb:tt0903747#s01e01": episode(1, TODAY), "imdb:tt0903747#s01e02": episode(2, TODAY)}}))
    assert rows[1]["sort_epoch"] == epoch(OLD)
    assert rows[1]["watch_count"] == 1 and "watch_epochs" not in rows[1] and "_watches" not in rows[1]
    assert {source["provider"] for source in rows[1]["sources"]} == {other, "STREMIO"}
    assert rows[2]["sort_epoch"] == epoch(TODAY)


def test_older_stremio_date_does_not_add_a_watch() -> None:
    rows = hub_rows(state(TRAKT={"tmdb:1396#s01e01": episode(1, TODAY)}, STREMIO={"imdb:tt0903747#s01e01": episode(1, OLD)}))
    assert rows[1]["sort_epoch"] == epoch(TODAY) and rows[1]["watch_count"] == 1


def test_rewatches_from_another_provider_are_kept() -> None:
    rows = hub_rows(state(TRAKT={f"tmdb:1396#s01e01@{epoch(when)}": episode(1, when) for when in (OLD, AGAIN)},
                          STREMIO={"imdb:tt0903747#s01e01": episode(1, TODAY)}))
    assert rows[1]["watch_epochs"] == [epoch(AGAIN), epoch(OLD)]
    assert rows[1]["_watches"] == {("TRAKT", "default"): [epoch(AGAIN), epoch(OLD)], ("STREMIO", "default"): [epoch(AGAIN)]}


def test_stremio_date_is_used_when_the_other_provider_has_none() -> None:
    rows = hub_rows(state(TRAKT={"tmdb:1396#s01e01": episode(1, None)}, STREMIO={"imdb:tt0903747#s01e01": episode(1, TODAY)}))
    assert rows[1]["sort_epoch"] == epoch(TODAY)


def test_stremio_movie_dates_stay_real() -> None:
    movie = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}}
    data = state(TRAKT={"tmdb:949": {**movie, "watched_at": OLD}}, STREMIO={"tmdb:949": {**movie, "watched_at": TODAY}})
    row = dw._merge_history_rows(dw._latest_history_state_rows(data), alias_map={}, per_account=True)[0]
    assert row["sort_epoch"] == epoch(TODAY) and row["watch_count"] == 2


def test_episode_plays_place_stremio_under_the_real_watch() -> None:
    data = state(TRAKT={"tmdb:1396#s01e01": episode(1, OLD)}, STREMIO={"imdb:tt0903747#s01e01": episode(1, TODAY)})
    plays = profile_history.title_play_summary(data, {}, {}, 1396, "", (1, 1))["plays"]
    assert [play["epoch"] for play in plays] == [epoch(OLD)]
    assert {ref["provider"]: ref["epoch"] for ref in plays[0]["present"]} == {"TRAKT": epoch(OLD), "STREMIO": epoch(TODAY)}


def test_removing_one_rewatch_does_not_pull_in_stremio() -> None:
    data = state(TRAKT={f"tmdb:1396#s01e01@{epoch(when)}": episode(1, when) for when in (OLD, AGAIN)},
                 STREMIO={"imdb:tt0903747#s01e01": episode(1, TODAY)})
    plays = profile_history.title_play_summary(data, {}, {}, 1396, "", (1, 1))["plays"]
    assert [(play["epoch"], [ref["provider"] for ref in play["present"]]) for play in plays] == [
        (epoch(TODAY), ["STREMIO"]), (epoch(AGAIN), ["TRAKT"]), (epoch(OLD), ["TRAKT"])]


def test_home_history_checks_older_tracker_watches(config_base, monkeypatch) -> None:
    monkeypatch.setattr(dw, "_resolve_missing_art_rows", lambda rows, **_: rows)
    monkeypatch.setattr(dw, "_ROW_WINDOW", 5)
    tracker = {"tmdb:1396#s01e01": episode(1, OLD)}
    tracker.update({f"tmdb:77#s02e{n:02d}": {**episode(n, AGAIN, tmdb="77"), "season": 2, "series_title": "Other"} for n in range(1, 81)})
    loaded = state(STREMIO={"imdb:tt0903747#s01e01": episode(1, TODAY), "imdb:tt0903747#s01e02": episode(2, TODAY)})
    items = dw.recent_history_widget(loaded, tracker_items=tracker)["items"]
    assert [row["episode"] for row in items if row["series_title"] == "Breaking Bad"] == [2]


def test_home_history_checks_watches_older_than_the_loaded_rows(config_base, monkeypatch) -> None:
    monkeypatch.setattr(dw, "_resolve_missing_art_rows", lambda rows, **_: rows)
    sqlite_state.save_feature_baseline(config_base, provider="TRAKT", feature="history", items={"tmdb:1396#s01e01": episode(1, OLD)})
    loaded = state(TRAKT={}, STREMIO={"imdb:tt0903747#s01e01": episode(1, TODAY), "imdb:tt0903747#s01e02": episode(2, TODAY),
                                      "imdb:tt5555555#s01e01": {**episode(1, TODAY, imdb="tt5555555"), "series_title": "Other"}})
    items = dw.recent_history_widget(loaded)["items"]
    assert {(row["series_title"], row["episode"]) for row in items} == {("Breaking Bad", 2), ("Other", 1)}


class CleanupOps:
    def __init__(self, keys: list[str], stuck: set[str] = frozenset(), error: bool = False) -> None:
        self.items = {key: episode(int(key[-1]), TODAY) for key in keys}
        self.stuck, self.error = stuck, error

    def capabilities(self):
        return {}

    def features(self):
        return {"history": True}

    def is_configured(self, _cfg):
        return True

    def build_index(self, _cfg, *, feature):
        return dict(self.items)

    def remove(self, _cfg, items, *, feature, dry_run=False):
        if self.error:
            raise RuntimeError("write_failed")
        self.items = {key: item for key, item in self.items.items() if key in self.stuck}
        return {"ok": not self.stuck, "count": len(items) - len(self.items)}


KEYS = ["imdb:tt0903747#s01e01", "imdb:tt0903747#s01e02"]


@pytest.fixture
def cleanup(tmp_path, monkeypatch):
    from services import snapshots

    pair = StateStore(tmp_path).for_pair("cw2_pair")
    saved = {KEYS[0]: episode(1, TODAY), f"{KEYS[1]}@{epoch(TODAY)}": episode(2, TODAY)}
    pair.save_feature_blocks({("STREMIO", "default", "history"): {"baseline": {"items": saved}}})
    for provider, instance, feature in (("STREMIO", "P01", "history"), ("TRAKT", "default", "history"), ("STREMIO", "default", "ratings")):
        sqlite_state.save_feature_baseline(tmp_path, provider=provider, instance=instance, feature=feature, items=saved)
    monkeypatch.setattr(snapshots, "CONFIG", tmp_path)
    monkeypatch.setattr(snapshots, "build_provider_config_view", lambda cfg, pid, inst: {})

    def run(ops):
        monkeypatch.setattr(snapshots, "load_sync_ops", lambda _provider: ops)
        return snapshots.clear_provider_features("STREMIO", ["history"], cfg={"version": "test"})

    def left(store=None, provider="STREMIO", instance="default", feature="history"):
        node = (store or StateStore(tmp_path)).load_state()["providers"][provider]
        node = node if instance == "default" else node["instances"][instance]
        return set(node[feature]["baseline"]["items"])

    return run, left, pair, set(saved)


@pytest.mark.parametrize("keys", [KEYS, []])
def test_cleanup_empties_the_saved_list_but_not_the_pair_state(cleanup, keys) -> None:
    run, left, pair, saved = cleanup
    assert run(CleanupOps(keys))["ok"] is True
    assert left() == set()
    assert left(pair) == saved
    assert left(instance="P01") == left(provider="TRAKT") == left(feature="ratings") == saved


def test_partial_cleanup_keeps_what_is_still_there(cleanup) -> None:
    run, left, _pair, _saved = cleanup
    assert run(CleanupOps(KEYS, stuck={KEYS[0]}))["ok"] is False
    assert left() == {KEYS[0]}


def test_failed_cleanup_keeps_the_saved_list(cleanup) -> None:
    run, left, _pair, saved = cleanup
    assert run(CleanupOps(KEYS, error=True))["ok"] is False
    assert left() == saved


def test_cleanup_succeeds_when_the_saved_list_cannot_be_updated(cleanup, monkeypatch) -> None:
    run, _left, _pair, _saved = cleanup
    monkeypatch.setattr(sqlite_state, "clear_baseline_items", lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("database")))
    assert run(CleanupOps(KEYS))["ok"] is True


def test_cleanup_refreshes_the_hub_index(tmp_path, cleanup) -> None:
    run, _left, _pair, _saved = cleanup
    before = sqlite_state.fingerprint(tmp_path, {"history"})
    run(CleanupOps(KEYS))
    assert sqlite_state.fingerprint(tmp_path, {"history"}) != before


@pytest.fixture
def stremio(cleanup, monkeypatch):
    from providers.sync._mod_STREMIO import OPS, STREMIOModule
    from providers.sync.stremio import _history

    def record(rid, kind, **fields):
        return {"_id": rid, "type": kind, "name": rid, "removed": True, "temp": True, "_mtime": OLD, "state": {"lastWatched": OLD, "timeOffset": 0, **fields}}

    library = {row["_id"]: row for row in (
        record("tt0113277", "movie", timesWatched=1, flaggedWatched=1),
        record("tt0903747", "series", watched="tt0903747:1:1:1:eJxjBAAAAgAC", timesWatched=1, flaggedWatched=1),
        record("tmdb:299939", "series", watched="tmdb:299939:1:8:8:eJz7DwABAAEA", timesWatched=1, flaggedWatched=1),
        record("tt0110912", "movie", timesWatched=0, flaggedWatched=0, timeOffset=5000),
    )}
    before = {key: {**row, "state": dict(row["state"])} for key, row in library.items()}
    fail = {"put": False, "ids": set()}

    def put(_adapter, changes):
        if fail["put"] or fail["ids"] & {row["_id"] for row in changes}:
            raise RuntimeError("write_failed")
        library.update({row["_id"]: row for row in changes})

    monkeypatch.setattr(_history, "library_records", lambda _adapter: list(library.values()))
    monkeypatch.setattr(_history, "datastore_get", lambda _adapter, ids=None, all_records=False: [row for key, row in library.items() if all_records or key in ids])
    monkeypatch.setattr(_history, "datastore_put", put)
    monkeypatch.setattr(_history, "cinemeta_videos", lambda *_a, **_k: [{"id": "tt0903747:1:1", "season": 1, "episode": 1, "title": "Pilot"}])
    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: None)
    monkeypatch.setattr(type(OPS), "_adapter", lambda _self, _cfg: STREMIOModule({"stremio": {"auth_key": "test"}}))
    monkeypatch.setattr(type(OPS), "is_configured", lambda _self, _cfg: True)
    return OPS, library, before, fail


def test_stremio_cleanup_clears_shows_without_an_episode_list(cleanup, stremio) -> None:
    run, left, _pair, _saved = cleanup
    ops, library, before, _fail = stremio
    result = run(ops)
    assert result["ok"] is True
    history = result["results"]["history"]
    assert (history["count"], history["removed"], history["remaining"], history["cleared_all"]) == (3, 3, 0, True)
    for key in ("tt0113277", "tt0903747", "tmdb:299939"):
        state = library[key]["state"]
        assert not state.get("watched") and state["timesWatched"] == state["flaggedWatched"] == 0 and state["lastWatched"] == ""
        assert library[key]["removed"] is True and library[key]["_mtime"] != OLD
    assert library["tt0110912"] == before["tt0110912"]
    assert left() == set()


def test_stremio_cleanup_works_when_every_show_is_unreadable(cleanup, stremio) -> None:
    run, _left, _pair, _saved = cleanup
    ops, library, _before, _fail = stremio
    del library["tt0113277"], library["tt0903747"]
    history = run(ops)["results"]["history"]
    assert (history["ok"], history["count"], history["removed"], history["remaining"]) == (True, 1, 1, 0)
    assert library["tmdb:299939"]["state"]["watched"] == ""


def test_stremio_cleanup_reports_shows_it_could_not_clear(cleanup, stremio) -> None:
    run, left, _pair, saved = cleanup
    ops, library, before, fail = stremio
    fail["put"] = True
    history = run(ops)["results"]["history"]
    assert (history["ok"], history["count"], history["removed"], history["remaining"]) == (False, 3, 0, 3)
    assert history["clear_all_error"] == "write_failed"
    assert library == before and left() == saved


def test_stremio_cleanup_continues_after_a_rejected_show(cleanup, stremio, monkeypatch) -> None:
    from providers.sync.stremio import _history

    run, _left, _pair, _saved = cleanup
    ops, library, _before, fail = stremio
    del library["tt0113277"], library["tt0903747"]
    for number in range(1, 6):
        library[f"tmdb:{number}"] = {**library["tmdb:299939"], "_id": f"tmdb:{number}", "state": dict(library["tmdb:299939"]["state"])}
    monkeypatch.setattr(_history, "WRITE_CHUNK", 2)
    fail["ids"] = {"tmdb:2"}
    history = run(ops)["results"]["history"]
    assert (history["ok"], history["count"], history["removed"], history["remaining"]) == (False, 6, 5, 1)
    assert [key for key, row in library.items() if row["state"].get("watched")] == ["tmdb:2"]


def test_stremio_clear_all_stops_early_when_stremio_is_down(monkeypatch) -> None:
    from providers.sync.stremio import _history

    calls = []

    def put(_adapter, changes):
        calls.append(len(changes))
        raise RuntimeError("offline")

    rows = [{"_id": f"tt{n:07d}", "type": "movie", "state": {"timesWatched": 1}} for n in range(1, 451)]
    monkeypatch.setattr(_history, "datastore_get", lambda *_a, **_k: rows)
    monkeypatch.setattr(_history, "datastore_put", put)
    with pytest.raises(RuntimeError, match="offline"):
        _history.clear_all(object())
    assert calls == [200, 1, 1, 1, 1, 1]


def test_home_history_survives_a_failed_lookup(config_base, monkeypatch) -> None:
    monkeypatch.setattr(dw, "_resolve_missing_art_rows", lambda rows, **_: rows)
    monkeypatch.setattr(sqlite_state, "history_watch_rows", lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("database")))
    loaded = state(TRAKT={}, STREMIO={"imdb:tt0903747#s01e01": episode(1, TODAY)})
    assert len(dw.recent_history_widget(loaded)["items"]) == 1


def test_stremio_cleanup_leaves_shows_without_a_watched_episode(cleanup, stremio) -> None:
    run, _left, _pair, _saved = cleanup
    ops, library, _before, _fail = stremio
    empty = {"_id": "tt0944947", "type": "series", "_mtime": OLD,
             "state": {"lastWatched": OLD, "timeOffset": 900000, "watched": "tt0944947:1:1:1:eJxjAAAAAQAB"}}
    library["tt0944947"] = empty
    before = {**empty, "state": dict(empty["state"])}
    history = run(ops)["results"]["history"]
    assert (history["ok"], history["count"], history["removed"], history["remaining"]) == (True, 3, 3, 0)
    assert library["tt0944947"] == before


def test_stremio_ratings_cleanup_keeps_the_saved_ratings(cleanup, stremio, monkeypatch) -> None:
    from services import snapshots

    _run, left, _pair, saved = cleanup
    ops, _library, _before, _fail = stremio
    monkeypatch.setattr(snapshots, "load_sync_ops", lambda _provider: ops)
    result = snapshots.clear_provider_features("STREMIO", ["ratings"], cfg={"version": "test"})
    assert result["results"]["ratings"] == {"ok": True, "skipped": True, "reason": "cleanup_not_supported"}
    assert left(feature="ratings") == saved
