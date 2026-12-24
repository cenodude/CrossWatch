# CrossWatch test scripts
from __future__ import annotations

import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync import _mod_NUVIO as mod
from providers.sync._mod_common import make_snapshot_progress
from providers.sync.nuvio import _history as nuvio, _progress as nuvio_progress, _watchlist as nuvio_watchlist
from providers.sync.scrob import _history as scrob
from providers.sync.stremio import _common as stremio_common

SHAWSHANK = "tt0111161"
WESTWORLD = "tt0475784"
BLEACH = "tt0434665"
WATCHED_AT = 1_767_323_045_000

TMDB_IDS = {
    SHAWSHANK: {"tmdb": "278"},
    WESTWORLD: {"tmdb": "63247", "tvdb": "296762"},
    BLEACH: {"tmdb": "30984", "tvdb": "74796"},
}
SEASONS = {
    ("63247", 1): [{"episode_number": 1, "name": "The Original", "air_date": "2016-10-02"},
                   {"episode_number": 2, "name": "Chestnut", "air_date": "2016-10-09"}],
    ("30984", 2): [{"episode_number": 1, "name": "The Blood Warfare", "air_date": "2022-10-11"}],
}
VIDEOS = {
    WESTWORLD: [{"id": f"{WESTWORLD}:1:1", "season": 1, "episode": 1, "name": "The Original", "released": "2016-10-02T00:00:00.000Z"},
                {"id": f"{WESTWORLD}:1:2", "season": 1, "episode": 2, "name": "Chestnut", "released": "2016-10-09T00:00:00.000Z"}],
    BLEACH: [{"id": f"{BLEACH}:2:1", "season": 2, "episode": 1, "name": "Enter! The World of the Shinigami", "released": "2005-03-02T00:00:00.000Z"}],
}


class FakeTmdb:
    def __init__(self) -> None:
        self.finds: list[str] = []

    def find_imdb(self, imdb: str, entity: str) -> dict[str, str]:
        self.finds.append(imdb)
        return dict(TMDB_IDS.get(imdb) or {})

    def fetch(self, *, entity: str, ids: dict[str, str], need: Any = None) -> dict[str, Any]:
        return {"ids": next(({**native, "imdb": imdb} for imdb, native in TMDB_IDS.items() if native["tmdb"] == ids["tmdb"]), dict(ids))}

    def _get(self, url: str, params: Any = None, **_: Any) -> dict[str, Any]:
        parts = url.rsplit("/", 3)
        return {"episodes": SEASONS.get((parts[1], int(parts[3])), [])}


def movie_row(content_id: str = SHAWSHANK, watched_at: int = WATCHED_AT) -> dict[str, Any]:
    return {"content_id": content_id, "content_type": "movie", "title": "A Movie", "watched_at": watched_at, "profile_id": 1}


def episode_row(content_id: str, season: int, episode: int, watched_at: int = WATCHED_AT) -> dict[str, Any]:
    return {"content_id": content_id, "content_type": "series", "title": "A Show", "season": season, "episode": episode,
            "watched_at": watched_at, "profile_id": 1}


@pytest.fixture()
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    state = SimpleNamespace(rows=[], calls=[], tmdb=FakeTmdb(), cinemeta_calls=[], cinemeta_down=False)

    def cinemeta(adapter: Any, imdb: str, *, fresh: bool = False) -> list[dict[str, Any]]:
        state.cinemeta_calls.append((imdb, fresh))
        if fresh and not state.cinemeta_down:
            adapter._stremio_cinemeta_refreshed = {imdb}
        return VIDEOS[imdb]

    def rpc(_adapter: Any, name: str, payload: Any = None) -> dict[str, Any]:
        state.calls.append((name, payload))
        if name == "sync_delete_watched_items":
            for key in payload["p_keys"]:
                state.rows = [row for row in state.rows if row["content_id"] != key["content_id"]]
        return {}

    monkeypatch.setattr(stremio_common, "cinemeta_cache_dir", lambda: tmp_path / "cinemeta")
    monkeypatch.setattr(nuvio, "pull_watched_rows", lambda _adapter: state.rows)
    monkeypatch.setattr(nuvio, "cinemeta_videos", cinemeta)
    monkeypatch.setattr(nuvio, "rpc", rpc)
    monkeypatch.setattr(nuvio, "selected_profile_id", lambda _adapter: 1)
    monkeypatch.setattr(nuvio, "metadata_title_for_content_id", lambda *_a: "A Show")
    state.adapter = SimpleNamespace(config={}, instance_id="default", _stremio_tmdb_provider=state.tmdb)
    return state


def test_imdb_rows_gain_ids_and_keep_their_nuvio_identity(world: SimpleNamespace) -> None:
    world.rows = [movie_row(), episode_row(WESTWORLD, 1, 1)]
    index = nuvio.sync_index(world.adapter)

    movie, episode = index["tmdb:278"], index["tmdb:63247#s01e01"]
    assert movie["ids"] == {"imdb": SHAWSHANK, "tmdb": "278"}
    assert episode["show_ids"] == {"imdb": WESTWORLD, "tmdb": "63247", "tvdb": "296762"}
    assert episode["ids"] == {"imdb": WESTWORLD}
    assert (movie["_nuvio_content_id"], episode["_nuvio_content_id"]) == (SHAWSHANK, WESTWORLD)


def test_imdb_rows_become_writable_to_tmdb_only_destinations(world: SimpleNamespace) -> None:
    world.rows = [movie_row(), episode_row(WESTWORLD, 1, 1)]
    index = nuvio.sync_index(world.adapter)

    assert scrob._payload_for(index["tmdb:278"])["tmdb_id"] == 278
    assert scrob._payload_for(index["tmdb:63247#s01e01"])["series_tmdb_id"] == 63247


def test_each_title_is_looked_up_once(world: SimpleNamespace) -> None:
    world.rows = [episode_row(WESTWORLD, 1, 1), episode_row(WESTWORLD, 1, 2)]
    nuvio.sync_index(world.adapter)
    assert world.tmdb.finds == [WESTWORLD]


def test_episode_that_disagrees_with_tmdb_is_held_back(world: SimpleNamespace) -> None:
    world.rows = [episode_row(BLEACH, 2, 1)]
    index = nuvio.sync_index(world.adapter)

    assert list(index) == [f"imdb:{BLEACH}#s02e01"]
    assert scrob._payload_for(index[f"imdb:{BLEACH}#s02e01"]) is None


def test_tmdb_rows_are_left_alone(world: SimpleNamespace) -> None:
    world.rows = [movie_row("tmdb:278")]
    assert list(nuvio.sync_index(world.adapter)) == ["tmdb:278"]
    assert world.tmdb.finds == []


def test_without_a_tmdb_key_items_stay_imdb_only(world: SimpleNamespace) -> None:
    world.rows = [movie_row()]
    world.adapter = SimpleNamespace(config={}, instance_id="default")
    assert list(nuvio.sync_index(world.adapter)) == [f"imdb:{SHAWSHANK}"]


def test_failed_lookup_keeps_the_read(world: SimpleNamespace) -> None:
    def down(*_a: Any) -> dict[str, str]:
        raise RuntimeError("tmdb down")

    world.tmdb.find_imdb = down
    world.rows = [movie_row(), episode_row(WESTWORLD, 1, 1)]
    assert sorted(nuvio.sync_index(world.adapter)) == [f"imdb:{SHAWSHANK}", f"imdb:{WESTWORLD}#s01e01"]


def test_cinemeta_failure_keeps_the_episode_imdb_only(world: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> None:
    def down(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        raise OSError("cinemeta down")

    monkeypatch.setattr(nuvio, "cinemeta_videos", down)
    world.rows = [movie_row(), episode_row(WESTWORLD, 1, 1)]
    assert sorted(nuvio.sync_index(world.adapter)) == [f"imdb:{WESTWORLD}#s01e01", "tmdb:278"]


def test_raw_index_keeps_content_keys_for_write_verification(world: SimpleNamespace) -> None:
    world.rows = [movie_row()]
    assert list(nuvio.build_index(world.adapter)) == [f"imdb:{SHAWSHANK}"]


def test_episode_missing_from_the_cached_list_refreshes_it_once(world: SimpleNamespace) -> None:
    world.rows = [episode_row(WESTWORLD, 1, 3)]
    for _ in range(3):
        nuvio.sync_index(world.adapter)
    assert world.cinemeta_calls.count((WESTWORLD, True)) == 1


def test_failed_refresh_is_tried_again_on_the_next_sync(world: SimpleNamespace) -> None:
    world.rows = [episode_row(WESTWORLD, 1, 3)]
    world.cinemeta_down = True
    nuvio.sync_index(world.adapter)
    assert "checked_missing" not in stremio_common.read_cinemeta_entry(WESTWORLD)

    world.cinemeta_down = False
    world.adapter = SimpleNamespace(config={}, instance_id="default", _stremio_tmdb_provider=world.tmdb)
    nuvio.sync_index(world.adapter)
    assert world.cinemeta_calls.count((WESTWORLD, True)) == 2
    assert stremio_common.read_cinemeta_entry(WESTWORLD)["checked_missing"] == f"{WESTWORLD}:1:3"


def test_remove_finds_the_imdb_row_from_a_tmdb_keyed_item(world: SimpleNamespace) -> None:
    world.rows = [movie_row()]
    item = nuvio.sync_index(world.adapter)["tmdb:278"]
    result = nuvio.remove(world.adapter, [{"type": "movie", "ids": {"tmdb": "278", "imdb": SHAWSHANK}}])

    assert result["ok"] and result["confirmed_keys"] == ["tmdb:278"]
    assert world.calls[0][1]["p_keys"] == [{"content_id": item["_nuvio_content_id"]}]
    assert world.rows == []


def test_remove_episode_finds_the_imdb_row(world: SimpleNamespace) -> None:
    world.rows = [episode_row(WESTWORLD, 1, 1)]
    item = {"type": "episode", "season": 1, "episode": 1, "ids": {}, "show_ids": {"tmdb": "63247", "imdb": WESTWORLD}}
    nuvio.remove(world.adapter, [item])

    assert world.calls[0][1]["p_keys"] == [{"content_id": WESTWORLD, "season": 1, "episode": 1}]


def test_add_does_not_duplicate_an_existing_imdb_row(world: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(nuvio, "resolve_content_id_for_item", lambda _adapter, _item: "tmdb:278")
    world.rows = [movie_row()]
    item = {"type": "movie", "ids": {"tmdb": "278", "imdb": SHAWSHANK}, "watched_at": "2020-01-01T00:00:00Z"}

    result = nuvio.add(world.adapter, [item])

    assert result["skipped_keys"] == ["tmdb:278"]
    assert result["confirmed_destinations"]["tmdb:278"]["key"] == "tmdb:278"
    assert not any(name == "sync_push_watched_items" for name, _ in world.calls)


def show_episode(tmdb: str, season: int, episode: int, watched_at: str = "2026-01-02T00:00:00Z") -> dict[str, Any]:
    return {"type": "episode", "ids": {}, "show_ids": {"tmdb": tmdb}, "season": season, "episode": episode, "watched_at": watched_at}


@pytest.fixture()
def writable(world: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    def rpc(_adapter: Any, name: str, payload: Any = None) -> dict[str, Any]:
        world.calls.append((name, payload))
        place = lambda row: (row["content_id"], row.get("season"), row.get("episode"))
        changed = payload.get("p_items") or payload.get("p_keys")
        world.rows = [row for row in world.rows if place(row) not in {place(row) for row in changed}]
        world.rows += [{**row, "profile_id": 1} for row in payload.get("p_items") or []]
        return {}

    monkeypatch.setattr(nuvio, "rpc", rpc)
    monkeypatch.setattr("providers.sync.nuvio._common._tmdb_metadata_provider", lambda _adapter: world.tmdb)
    return world


def test_new_episodes_follow_the_id_of_the_show(writable: SimpleNamespace) -> None:
    writable.rows = [episode_row(WESTWORLD, 1, 1)]
    result = nuvio.add(writable.adapter, [show_episode("63247", 1, 2)])
    assert result["ok"] and result["confirmed_keys"] == ["tmdb:63247#s01e02"]
    assert writable.rows[-1]["content_id"] == WESTWORLD
    destination = result["confirmed_destinations"]["tmdb:63247#s01e02"]
    assert destination["key"] == "tmdb:63247#s01e02"
    assert nuvio.sync_index(writable.adapter)[destination["key"]]["show_ids"] == destination["item"]["show_ids"]


@pytest.mark.parametrize(("imdb_at", "expected"), [(WATCHED_AT + 1, WESTWORLD), (WATCHED_AT - 1, "tmdb:63247")])
def test_a_show_under_both_ids_follows_the_latest_watch(writable: SimpleNamespace, imdb_at: int, expected: str) -> None:
    writable.rows = [episode_row(WESTWORLD, 1, 1, imdb_at), episode_row("tmdb:63247", 1, 1)]
    assert nuvio.add(writable.adapter, [show_episode("63247", 1, 2)])["ok"]
    assert writable.rows[-1]["content_id"] == expected


def test_new_titles_and_unverified_numbering_use_tmdb(writable: SimpleNamespace) -> None:
    writable.rows = [episode_row(BLEACH, 1, 1)]
    assert nuvio.add(writable.adapter, [show_episode("30984", 2, 1), show_episode("63247", 1, 1)])["ok"]
    assert [row["content_id"] for row in writable.rows[1:]] == ["tmdb:30984", "tmdb:63247"]


def test_writes_only_look_up_their_own_titles(writable: SimpleNamespace) -> None:
    writable.rows = [movie_row(f"tt{number}") for number in range(9_000_000, 9_000_050)] + [episode_row(WESTWORLD, 1, 1)]
    items = [show_episode("63247", 1, 2), show_episode("30984", 2, 1), {"type": "movie", "ids": {"tmdb": "278"}, "watched_at": "2026-01-02T00:00:00Z"}]
    assert nuvio.add(writable.adapter, items)["ok"]
    assert nuvio.remove(writable.adapter, items)["count"] == 3
    assert set(writable.tmdb.finds) == {WESTWORLD}
    assert len(writable.rows) == 51


def test_a_rewatch_updates_the_imdb_row_instead_of_adding_a_second(writable: SimpleNamespace) -> None:
    writable.rows = [movie_row(), episode_row(WESTWORLD, 1, 1)]
    movie = {"type": "movie", "ids": {"tmdb": "278"}, "title": "A Movie", "watched_at": "2026-06-01T00:00:00Z"}
    assert nuvio.add(writable.adapter, [movie, show_episode("63247", 1, 1, "2026-06-01T00:00:00Z")])["ok"]
    assert [row["content_id"] for row in writable.rows] == [SHAWSHANK, WESTWORLD]
    assert all(row["watched_at"] > WATCHED_AT for row in writable.rows)


def test_a_removal_clears_the_watch_under_both_ids(writable: SimpleNamespace) -> None:
    kept = [episode_row(WESTWORLD, 1, 2), episode_row(BLEACH, 2, 1)]
    writable.rows = [movie_row(), movie_row("tmdb:278"), episode_row(WESTWORLD, 1, 1), episode_row("tmdb:63247", 1, 1), episode_row("tmdb:30984", 2, 1), *kept]
    items = [{"type": "movie", "ids": {"tmdb": "278"}}, show_episode("63247", 1, 1), show_episode("30984", 2, 1)]
    result = nuvio.remove(writable.adapter, items)
    assert result["ok"] and result["count"] == result["attempted"] == 3
    assert writable.rows == kept


def test_interactive_sync_applies_the_same_ids_without_reading_again(writable: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.interactive_reads import ReviewReads, use_review_reads
    from providers.sync.nuvio import _common

    pages: list[int] = []

    def request_json(_method: str, _path: str, *, payload: Any = None, **_: Any) -> list[dict[str, Any]]:
        pages.append(payload["p_page"])
        return [dict(row) for row in writable.rows]

    monkeypatch.setattr(nuvio, "pull_watched_rows", _common.pull_watched_rows)
    writable.adapter.config = {"nuvio": {"profile_id": 1}}
    writable.adapter.client = SimpleNamespace(request_json=request_json)
    writable.rows = [movie_row(), episode_row("tmdb:63247", 1, 1), episode_row(WESTWORLD, 1, 1, WATCHED_AT + 1), episode_row(BLEACH, 1, 1)]
    movie = {"type": "movie", "ids": {"tmdb": "278"}, "title": "A Movie", "watched_at": "2026-06-01T00:00:00Z"}
    added = [movie, show_episode("63247", 1, 2), show_episode("30984", 2, 1)]
    reads = ReviewReads()
    try:
        with use_review_reads(reads, collecting=True):
            nuvio.sync_index(writable.adapter)
        with use_review_reads(reads):
            result = nuvio.add(writable.adapter, added)
            assert result["ok"] and result["accepted_keys"] == ["tmdb:278", "tmdb:63247#s01e02", "tmdb:30984#s02e01"]
            assert {"tmdb:278", "tmdb:63247#s01e01", "tmdb:63247#s01e02", "tmdb:30984#s02e01"} <= set(nuvio.sync_index(writable.adapter))
            assert sorted((row["content_id"], row.get("episode")) for row in writable.rows if row["content_id"] != BLEACH) == [
                ("tmdb:30984", 1), ("tmdb:63247", 1), (SHAWSHANK, None), (WESTWORLD, 1), (WESTWORLD, 2)]
            assert nuvio.remove(writable.adapter, [movie, show_episode("63247", 1, 1), show_episode("63247", 1, 2)])["count"] == 3
            assert sorted(nuvio.sync_index(writable.adapter)) == [f"imdb:{BLEACH}#s01e01", "tmdb:30984#s02e01"]
    finally:
        reads.close()
    assert pages == [1]
    assert [row["content_id"] for row in writable.rows] == [BLEACH, "tmdb:30984"]


def test_module_reads_history_through_the_sync_index(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mod.feat_history, "sync_index", lambda _adapter: {"synced": {}})
    assert mod.NUVIOModule.build_index(SimpleNamespace(), "history") == {"synced": {}}


@pytest.mark.parametrize(("feature", "module"), [("watchlist", nuvio_watchlist), ("progress", nuvio_progress)])
def test_module_reads_with_progress_reporting(monkeypatch: pytest.MonkeyPatch, feature: str, module: Any) -> None:
    calls: list[bool] = []
    monkeypatch.setattr(module, "build_index", lambda _adapter, *, reporting=False: calls.append(reporting) or {})
    assert mod.NUVIOModule.build_index(SimpleNamespace(), feature) == {}
    assert calls == [True]


@pytest.mark.parametrize(("lookup_seconds", "expected"), [(6.0, [(4, 5), (5, 5)]), (0.1, [(5, 5)])], ids=["slow", "cached"])
def test_title_lookups_report_progress_while_they_run(world: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, lookup_seconds: float, expected: list[tuple[int, int]]) -> None:
    now = [100.0]
    monkeypatch.setattr(stremio_common, "time", SimpleNamespace(monotonic=lambda: now[0], time=time.time))
    find_imdb = world.tmdb.find_imdb

    def timed(imdb: str, entity: str) -> dict[str, str]:
        now[0] += lookup_seconds
        return find_imdb(imdb, entity)

    world.tmdb.find_imdb = timed
    events: list[dict[str, Any]] = []
    world.adapter.progress_factory = lambda feature: make_snapshot_progress(lambda event, **data: events.append({"event": event, **data}), dst="NUVIO", feature=feature)
    world.rows = [movie_row(), episode_row(WESTWORLD, 1, 1), episode_row(WESTWORLD, 1, 2)]
    nuvio.sync_index(world.adapter)
    assert [(event["done"], event["total"]) for event in events] == expected
    assert {(event["dst"], event["feature"]) for event in events} == {("NUVIO", "history")}


@pytest.mark.parametrize(("module", "feature", "pull"), [(nuvio_watchlist, "watchlist", "pull_library_rows"), (nuvio_progress, "progress", "pull_watch_progress_rows")], ids=["watchlist", "progress"])
def test_reads_report_but_write_verification_stays_silent(monkeypatch: pytest.MonkeyPatch, module: Any, feature: str, pull: str) -> None:
    now = [100.0]
    monkeypatch.setattr(stremio_common, "time", SimpleNamespace(monotonic=lambda: now[0], time=time.time))
    monkeypatch.setattr(module, pull, lambda _adapter: [{}, {}, {}])

    def slow_row(_adapter: Any, _row: Any) -> tuple[None, None, None]:
        now[0] += 6
        return None, None, None

    monkeypatch.setattr(module, "_item_from_row", slow_row)
    events: list[dict[str, Any]] = []
    adapter = SimpleNamespace(progress_factory=lambda name: make_snapshot_progress(lambda event, **data: events.append({"event": event, **data}), dst="NUVIO", feature=name))
    module.build_index(adapter)
    assert events == []
    module.build_index(adapter, reporting=True)
    assert [event["done"] for event in events] == [1, 2, 3]
    assert {(event["feature"], event["total"]) for event in events} == {(feature, 3)}


def test_history_counts_rows_and_lookups_as_one_climbing_total(world: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> None:
    now = [100.0]
    monkeypatch.setattr(stremio_common, "time", SimpleNamespace(monotonic=lambda: now[0], time=time.time))
    original = nuvio._item_from_row

    def slow_row(adapter: Any, row: Any) -> Any:
        now[0] += 6
        return original(adapter, row)

    monkeypatch.setattr(nuvio, "_item_from_row", slow_row)
    find_imdb = world.tmdb.find_imdb

    def slow_find(imdb: str, entity: str) -> dict[str, str]:
        now[0] += 6
        return find_imdb(imdb, entity)

    world.tmdb.find_imdb = slow_find
    events: list[dict[str, Any]] = []
    world.adapter.progress_factory = lambda feature: make_snapshot_progress(lambda event, **data: events.append(data), dst="NUVIO", feature=feature)
    world.rows = [movie_row(), episode_row(WESTWORLD, 1, 1), episode_row(WESTWORLD, 1, 2)]
    nuvio.sync_index(world.adapter)
    assert [(event["done"], event["total"]) for event in events] == [(1, 5), (2, 5), (3, 5), (4, 5), (5, 5)]


def test_write_verification_reads_history_silently(world: SimpleNamespace) -> None:
    events: list[dict[str, Any]] = []
    world.adapter.progress_factory = lambda feature: make_snapshot_progress(lambda event, **data: events.append(data), dst="NUVIO", feature=feature)
    world.rows = [movie_row()]
    assert list(nuvio.build_index(world.adapter)) == [f"imdb:{SHAWSHANK}"]
    assert events == []


def test_rows_without_imdb_titles_report_nothing(world: SimpleNamespace) -> None:
    events: list[dict[str, Any]] = []
    world.adapter.progress_factory = lambda feature: make_snapshot_progress(lambda event, **data: events.append(data), dst="NUVIO", feature=feature)
    world.rows = []
    assert nuvio.sync_index(world.adapter) == {}
    assert events == []


def library_row(content_id: str, content_type: str) -> dict[str, Any]:
    return {"content_id": content_id, "content_type": content_type, "name": "A Title", "profile_id": 1}


def progress_row(content_id: str, content_type: str, season: int | None = None, episode: int | None = None) -> dict[str, Any]:
    video = f"{content_id}:{season}:{episode}" if season is not None else content_id
    return {"content_id": content_id, "content_type": content_type, "title": "A Title", "season": season, "episode": episode,
            "position": 600_000, "duration": 3_000_000, "last_watched": WATCHED_AT, "video_id": video, "profile_id": 1}


@pytest.fixture()
def library(world: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    world.library = [library_row(SHAWSHANK, "movie"), library_row(WESTWORLD, "series")]
    world.progress = [progress_row(SHAWSHANK, "movie"), progress_row(WESTWORLD, "series", 1, 1), progress_row(BLEACH, "series", 2, 1)]
    monkeypatch.setattr(nuvio_watchlist, "pull_library_rows", lambda _adapter: world.library)
    monkeypatch.setattr(nuvio_progress, "pull_watch_progress_rows", lambda _adapter: world.progress)
    return world


def test_watchlist_gains_tmdb_ids_while_the_raw_index_keeps_nuvio_keys(library: SimpleNamespace) -> None:
    index = nuvio_watchlist.sync_index(library.adapter)
    assert sorted(index) == ["tmdb:278", "tmdb:63247#show"]
    assert index["tmdb:63247#show"]["ids"] == {"imdb": WESTWORLD, "tmdb": "63247", "tvdb": "296762"}
    assert index["tmdb:278"]["_nuvio_content_id"] == SHAWSHANK
    assert sorted(nuvio_watchlist.build_index(library.adapter)) == [f"imdb:{SHAWSHANK}", f"imdb:{WESTWORLD}"]


def test_progress_gains_verified_tmdb_ids_and_holds_back_mismatched_episodes(library: SimpleNamespace) -> None:
    index = nuvio_progress.sync_index(library.adapter)
    assert sorted(index) == [f"imdb:{BLEACH}#s02e01", "tmdb:278", "tmdb:63247#s01e01"]
    assert index["tmdb:63247#s01e01"]["show_ids"]["tmdb"] == "63247"
    assert index["tmdb:63247#s01e01"]["progress_ms"] == 600_000
    assert all(key.startswith("imdb:") for key in nuvio_progress.build_index(library.adapter))


def test_sync_reads_use_the_tmdb_indexes(library: SimpleNamespace) -> None:
    assert "tmdb:278" in mod.NUVIOModule.build_index(library.adapter, "watchlist")
    assert "tmdb:278" in mod.NUVIOModule.build_index(library.adapter, "progress")


def test_without_a_tmdb_key_watchlist_and_progress_stay_imdb_only(library: SimpleNamespace) -> None:
    library.adapter._stremio_tmdb_provider = None
    assert all(key.startswith("imdb:") for key in nuvio_watchlist.sync_index(library.adapter))
    assert all(key.startswith("imdb:") for key in nuvio_progress.sync_index(library.adapter))
    assert library.tmdb.finds == []


class _Ops:
    def __init__(self, name: str, feature: str, read: Any = None) -> None:
        self._name, self.feature, self.read = name, feature, read
        self.adapter = SimpleNamespace(instance_id="default", config={})
        self.rows: dict[str, dict[str, Any]] = {}
        self.adds: list[str] = []
        self.removes: list[str] = []

    def name(self) -> str:
        return self._name

    def label(self) -> str:
        return self._name.title()

    def features(self) -> dict[str, bool]:
        return {self.feature: True}

    def capabilities(self) -> Any:
        return mod.OPS.capabilities()

    def is_configured(self, _cfg: Any) -> bool:
        return True

    def health(self, _cfg: Any, **_: Any) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": {self.feature: True}, "api": {}}

    def build_index(self, _cfg: Any, *, feature: str, **_: Any) -> dict[str, dict[str, Any]]:
        return self.read() if self.read else dict(self.rows)

    def add(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False, **_: Any) -> dict[str, Any]:
        keys = [stremio_common.canonical_item_key(item) for item in items]
        for key, item in zip(keys, items):
            self.rows[key] = dict(item)
        self.adds.extend(keys)
        return {"ok": True, "count": len(keys), "confirmed_keys": keys}

    def remove(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False, **_: Any) -> dict[str, Any]:
        keys = [stremio_common.canonical_item_key(item) for item in items]
        for key in keys:
            self.rows.pop(key, None)
        self.removes.extend(keys)
        return {"ok": True, "count": len(keys), "confirmed_keys": keys}


@pytest.mark.parametrize("feature", ["watchlist", "progress"])
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_upgrade_to_tmdb_keys_removes_and_adds_nothing(library: SimpleNamespace, config_base: Path, monkeypatch: pytest.MonkeyPatch, mode: str, feature: str) -> None:
    import sys

    from cw_platform.orchestrator.facade import Orchestrator

    for name, module in list(sys.modules.items()):
        if name.startswith("cw_platform.orchestrator") and hasattr(module, "STATE_DIR"):
            monkeypatch.setattr(module, "STATE_DIR", config_base / ".cw_state", raising=False)
    monkeypatch.setattr("cw_platform.orchestrator._phantoms._DIR", str(config_base / ".cw_state"))
    reader = nuvio_watchlist.sync_index if feature == "watchlist" else nuvio_progress.sync_index
    source = _Ops("NUVIO", feature, lambda: reader(library.adapter))
    target = _Ops("MDBLIST", feature)
    monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda _cfg, _name: True)
    monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {"NUVIO": source, "MDBLIST": target})
    cfg = {
        "runtime": {"debug": False, "snapshot_ttl_sec": 0, "apply_chunk_size": 0, "apply_chunk_pause_ms": 0},
        "blackbox": {"enabled": True, "block_adds": True, "block_removes": True, "promote_after": 3, "pair_scoped": True},
        "sync": {"dry_run": False, "enable_add": True, "enable_remove": True, "include_observed_deletes": True, "allow_mass_delete": True},
        "pairs": [{"id": "p1", "enabled": True, "source": "NUVIO", "target": "MDBLIST", "mode": mode, "feature": feature,
                   "features": {feature: {"enable": True, "add": True, "remove": True}}}],
    }
    provider = library.adapter._stremio_tmdb_provider
    library.adapter._stremio_tmdb_provider = None
    Orchestrator(cfg).run()
    written = list(target.adds)
    assert written and all(key.startswith("imdb:") for key in written)

    library.adapter._stremio_tmdb_provider = provider
    for _ in range(2):
        Orchestrator(cfg).run()
    assert (target.adds, target.removes, source.adds, source.removes) == (written, [], [], [])

    if feature == "watchlist":
        library.library = [row for row in library.library if row["content_id"] != SHAWSHANK]
    else:
        library.progress = [row for row in library.progress if row["content_id"] != SHAWSHANK]
    Orchestrator(cfg).run()
    assert target.removes == [f"imdb:{SHAWSHANK}"] and source.removes == []


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_episodes_written_under_imdb_stay_settled_between_syncs(writable: SimpleNamespace, config_base: Path, monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    import sys

    from cw_platform.orchestrator.facade import Orchestrator

    for name, module in list(sys.modules.items()):
        if name.startswith("cw_platform.orchestrator") and hasattr(module, "STATE_DIR"):
            monkeypatch.setattr(module, "STATE_DIR", config_base / ".cw_state", raising=False)
    monkeypatch.setattr("cw_platform.orchestrator._phantoms._DIR", str(config_base / ".cw_state"))

    class Nuvio(_Ops):
        def add(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False, **_: Any) -> dict[str, Any]:
            self.adds.extend(stremio_common.canonical_item_key(item) for item in items)
            return nuvio.add(writable.adapter, items, dry_run=dry_run)

        def remove(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False, **_: Any) -> dict[str, Any]:
            self.removes.extend(stremio_common.canonical_item_key(item) for item in items)
            return nuvio.remove(writable.adapter, items, dry_run=dry_run)

    writable.rows = [episode_row(WESTWORLD, 1, 1)]
    target = Nuvio("NUVIO", "history", lambda: nuvio.sync_index(writable.adapter))
    source = _Ops("MDBLIST", "history")
    source.rows = {f"tmdb:63247#s01e0{number}": show_episode("63247", 1, number) for number in (1, 2)}
    source.rows["tmdb:63247#s01e01"]["watched_at"] = nuvio.sync_index(writable.adapter)["tmdb:63247#s01e01"]["watched_at"]
    monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda _cfg, _name: True)
    monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {"NUVIO": target, "MDBLIST": source})
    cfg = {
        "runtime": {"debug": False, "snapshot_ttl_sec": 0, "apply_chunk_size": 0, "apply_chunk_pause_ms": 0},
        "sync": {"dry_run": False, "enable_add": True, "enable_remove": True, "include_observed_deletes": True, "allow_mass_delete": True},
        "pairs": [{"id": "p1", "enabled": True, "source": "MDBLIST", "target": "NUVIO", "mode": mode, "feature": "history",
                   "features": {"history": {"enable": True, "add": True, "remove": True}}}],
    }
    for _ in range(3):
        Orchestrator(cfg).run()
    assert (target.adds, target.removes, source.adds, source.removes) == (["tmdb:63247#s01e02"], [], [], [])
    assert [row["content_id"] for row in writable.rows] == [WESTWORLD, WESTWORLD]

    source.rows.pop("tmdb:63247#s01e02")
    Orchestrator(cfg).run()
    assert target.removes == ["tmdb:63247#s01e02"]
    assert [row["episode"] for row in writable.rows] == [1]
