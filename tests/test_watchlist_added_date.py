# tests/test_watchlist_added_date.py
# CrossWatch - Watchlist date added, from the provider read to the sorted Hub list
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import json
import sqlite3
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from api import editorAPI as editor
from cw_platform.anime_mapping import service as anime_service
from cw_platform.id_map import canonical_key, minimal
from cw_platform.local_db import state as local_state
from cw_platform.local_db.schema import apply_schema
from cw_platform.orchestrator.facade import Orchestrator
from cw_platform.run_control import SyncCancelled
from providers.sync.anilist import _watchlist as anilist
from providers.sync.crosswatch import _watchlist as tracker
from providers.sync.kitsu import _watchlist as kitsu
from providers.sync.mdblist import _watchlist as mdblist
from providers.sync.nuvio import _watchlist as nuvio
from providers.sync.plex import _common as plex_common, _playlists as plex_playlists, _watchlist as plex
from providers.sync.punchplay import _watchlist as punchplay
from providers.sync.silo import _watchlist as silo
from providers.sync.simkl import _watchlist as simkl
from providers.sync.stremio import _watchlist as stremio
from providers.sync.trakt import _watchlist as trakt
from providers.sync.wetrakr import _common as wetrakr_common, _watchlist as wetrakr
from services import profile_history, snapshots, tracker_inventory, watchlist
from services.pair_state import clear_pair_state
import ui_frontend

STAMP = "2026-12-01T00:00:00Z"
YEARS = {1: 2029, 2: 1980, 3: 2027, 4: 2001}
DATES = {1: "2026-01-01T00:00:00Z", 2: "2026-12-01T00:00:00Z", 3: "2026-06-01T00:00:00Z", 4: "2025-01-01T00:00:00Z"}


def movie(number: int, added: Any = None) -> dict[str, Any]:
    row: dict[str, Any] = {"type": "movie", "title": f"T{number}", "year": YEARS[number], "ids": {"imdb": f"tt{number:07}"}}
    return {**row, "added_at": added} if added else row


def keyed(*rows: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {canonical_key(row): row for row in rows}


def provider_state(**providers: dict[str, Any]) -> dict[str, Any]:
    return {"providers": {name: {"watchlist": {"baseline": {"items": items}}} for name, items in providers.items()}}


@pytest.fixture
def listed(monkeypatch):
    monkeypatch.setattr(watchlist, "_load_hide_set", set)
    monkeypatch.setattr(watchlist, "_registry_sync_providers", lambda *_a, **_k: ["SRC", "DST"])
    return lambda state: watchlist.build_watchlist(state, True)


class Remote:
    def __init__(self, name: str, *rows: dict[str, Any]) -> None:
        self.key, self.index, self.calls = name, keyed(*rows), []

    def name(self) -> str:
        return self.key

    label = name

    def features(self) -> dict[str, bool]:
        return {"watchlist": True}

    def capabilities(self) -> dict[str, Any]:
        return {"features": {"watchlist": True}, "observed_deletes": True, "index_semantics": "present"}

    def is_configured(self, _cfg) -> bool:
        return True

    def health(self, _cfg, **_kwargs) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": {"watchlist": True}, "api": {}}

    def build_index(self, _cfg, *, feature):
        return copy.deepcopy(self.index)

    def add(self, _cfg, items, *, feature, dry_run=False):
        batch = [dict(item) for item in items]
        self.calls.append(("add", batch))
        self.index.update(keyed(*copy.deepcopy(batch)))
        return {"ok": True, "added": len(batch), "count": len(batch)}

    def remove(self, _cfg, items, *, feature, dry_run=False):
        batch = [dict(item) for item in items]
        self.calls.append(("remove", batch))
        for item in batch:
            self.index.pop(canonical_key(item), None)
        return {"ok": True, "removed": len(batch), "count": len(batch)}


def pair(monkeypatch, mode: str, src: Remote, dst: Remote):
    monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {"SRC": src, "DST": dst})
    monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda *_a: True)
    cfg = {
        "runtime": {"snapshot_ttl_sec": 0, "apply_chunk_size": 0, "apply_chunk_pause_ms": 0},
        "sync": {"dry_run": False, "enable_add": True, "enable_remove": True, "include_observed_deletes": True, "allow_mass_delete": True},
        "pairs": [{"id": "p1", "enabled": True, "source": "SRC", "target": "DST", "mode": mode, "feature": "watchlist",
                   "features": {"watchlist": {"enable": True, "add": True, "remove": True}}}],
    }

    def run() -> list[tuple[str, str, list[str]]]:
        src.calls.clear()
        dst.calls.clear()
        Orchestrator(copy.deepcopy(cfg)).run()
        return [(remote.key, action, sorted(item["title"] for item in batch)) for remote in (src, dst) for action, batch in remote.calls]

    return run


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_sync_keeps_the_added_date_without_sending_it(config_base, monkeypatch, listed, mode):
    src = Remote("SRC", *(movie(n, DATES[n]) for n in (1, 2, 3)))
    dst = Remote("DST", movie(1, "2026-12-30T00:00:00Z"))
    run = pair(monkeypatch, mode, src, dst)

    assert run() == [("DST", "add", ["T2", "T3"])]
    assert not any("added_at" in item for _action, batch in dst.calls for item in batch)
    assert [(row["title"], row["added_when"]) for row in listed(local_state.load_state(config_base))] == [
        ("T2", DATES[2]), ("T3", DATES[3]), ("T1", DATES[1])]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_a_different_added_date_never_causes_a_write(config_base, monkeypatch, listed, mode):
    src = Remote("SRC", *(movie(n, DATES[n]) for n in (1, 2)))
    dst = Remote("DST", *(movie(n) for n in (1, 2)))
    run = pair(monkeypatch, mode, src, dst)
    assert run() == []
    for row in dst.index.values():
        row["added_at"] = "2024-05-05T00:00:00Z"
    assert run() == []
    assert {row["added_when"] for row in listed(local_state.load_state(config_base))} == {"2024-05-05T00:00:00Z"}
    src.index.pop(canonical_key(movie(2)))
    assert run() == [("DST", "remove", ["T2"])]


def test_shared_cleanup_step_still_drops_the_added_date():
    assert "added_at" not in minimal(movie(1, DATES[1]))


def test_existing_database_gets_the_date_field(tmp_path):
    conn = sqlite3.connect(tmp_path / "old.db")
    apply_schema(conn)
    tables = ("baseline_items", "pair_baseline_items")
    for table in tables:
        if any(column[1] == "added_at" for column in conn.execute(f"PRAGMA table_info({table})")):
            conn.execute(f"ALTER TABLE {table} DROP COLUMN added_at")
    apply_schema(conn)
    assert all(any(column[1] == "added_at" for column in conn.execute(f"PRAGMA table_info({table})")) for table in tables)
    conn.close()


def test_anime_mapping_keeps_the_added_date(monkeypatch):
    monkeypatch.setattr(anime_service, "mapping_enabled_for_pair", lambda *_a: True)
    monkeypatch.setattr(anime_service, "load_overrides", lambda: None)
    monkeypatch.setattr(anime_service, "pinned_reader", lambda _tag: nullcontext())
    monkeypatch.setattr(anime_service, "AnimeMappingService",
                        lambda *_a, **_k: SimpleNamespace(ready=lambda: True, release_tag="x", enrich_item=dict))
    dated, plain = movie(1, DATES[1]), movie(2)
    out = anime_service.enrich_index_for_pair(keyed(dated, plain), {}, "TRAKT", "SIMKL")
    assert [row.get("added_at") for row in out.values()] == [DATES[1], None]


@pytest.mark.parametrize("value", ["2026-12-01T00:00:00Z", "2026-12-01T00:00:00", "2026-12-01T01:00:00+01:00", 1796083200, 1796083200000, "1796083200000"])
def test_added_date_formats_give_the_same_moment(listed, value):
    assert [row["added_epoch"] for row in listed(provider_state(SRC=keyed(movie(1, value))))] == [1796083200]


@pytest.mark.parametrize("value", ["", None, "soon", "2026", 0])
def test_unusable_added_date_counts_as_no_date(listed, value):
    assert [row["added_epoch"] for row in listed(provider_state(SRC=keyed({**movie(1), "added_at": value})))] == [0]


def test_earliest_provider_date_wins(listed):
    state = provider_state(SRC=keyed(movie(1, DATES[1])), DST=keyed(movie(1, "2026-12-30T00:00:00Z")))
    assert [(row["added_when"], row["added_src"]) for row in listed(state)] == [(DATES[1], "src")]


def test_date_sort_puts_undated_titles_last_both_ways(config_base, listed):
    rows = listed(provider_state(SRC=keyed(movie(1), movie(2, DATES[2]), movie(3), movie(4, DATES[4]))))
    index = profile_history.build_history_index("watchlist", state=rows)

    def titles(sort: str) -> list[str]:
        return [item["title"] for item in profile_history.build_history_payload(index, sort=sort, resolve_art=False)["items"]]

    assert titles("recent") == ["T2", "T4", "T1", "T3"]
    assert titles("oldest") == ["T4", "T2", "T1", "T3"]
    assert titles("title") == ["T1", "T2", "T3", "T4"]


def _compare(monkeypatch, before: dict[str, Any], after: dict[str, Any]):
    docs = {name: {"kind": "snapshot", "provider": "TRAKT", "instance": "default", "feature": "watchlist", "items": keyed(row)}
            for name, row in (("a", before), ("b", after))}
    monkeypatch.setattr(snapshots, "read_snapshot", lambda path: copy.deepcopy(docs[path]))
    return snapshots.diff_snapshots("a", "b"), snapshots.diff_snapshots_extended("a", "b")


def test_compare_ignores_a_date_only_one_capture_has(monkeypatch):
    for before, after in ((movie(1), movie(1, DATES[1])), (movie(1, DATES[1]), movie(1))):
        for result in _compare(monkeypatch, before, after):
            assert (result["summary"]["updated"], result["summary"]["unchanged"]) == (0, 1)


def test_compare_still_shows_real_changes(monkeypatch):
    plain, extended = _compare(monkeypatch, movie(1, DATES[1]), movie(1, DATES[2]))
    assert plain["summary"]["updated"] == extended["summary"]["updated"] == 1
    plain, _ = _compare(monkeypatch, movie(1), {**movie(1, DATES[1]), "title": "New"})
    assert [change["path"] for change in plain["updated"][0]["changes"]] == ["title"]


def test_trakt_reads_the_date_and_refreshes_an_old_cache_once(tmp_path, monkeypatch):
    row = {"type": "movie", "listed_at": DATES[1], "movie": {"title": "T1", "year": 2029, "ids": {"imdb": "tt0000001"}}}
    reads: list[dict[str, Any]] = []

    def request(_sess, _method, _url, **kwargs):
        reads.append(dict(kwargs["headers"]))
        return SimpleNamespace(status_code=200, headers={"ETag": "new", "X-Pagination-Page": "1", "X-Pagination-Page-Count": "1", "X-Pagination-Item-Count": "1", "X-Pagination-Limit": "250"}, json=lambda: [row], text=json.dumps([row]))

    path = tmp_path / "trakt.json"
    path.write_text(json.dumps({"schema": 1, "ts": 1, "etag": "old", "items": keyed(movie(1)), "stamps": [STAMP, None, None, None, None]}), "utf-8")
    monkeypatch.setattr(trakt, "_shadow_path", lambda: path)
    monkeypatch.setattr(trakt, "_pair_scope", lambda: "pair")
    monkeypatch.setattr(trakt, "_is_capture_mode", lambda: False)
    monkeypatch.setattr(trakt, "headers_for_adapter", lambda _adapter: {})
    monkeypatch.setattr(trakt, "fetch_last_activities", lambda *_a, **_k: {"watchlist": {"updated_at": STAMP}})
    monkeypatch.setattr(trakt, "update_watermarks_from_last_activities", lambda _acts: None)
    monkeypatch.setattr(trakt, "request_with_retries", request)
    adapter = SimpleNamespace(client=SimpleNamespace(session=None), cfg=SimpleNamespace(timeout=1, max_retries=0))

    for _ in range(2):
        assert [item["added_at"] for item in trakt.build_index(adapter).values()] == [DATES[1]]
    assert len(reads) == 1 and "If-None-Match" not in reads[0]


@pytest.fixture
def mdblist_remote(tmp_path, monkeypatch):
    path = tmp_path / "mdblist.json"
    path.write_text(json.dumps({"ts": 1, "items": {"imdb:tt0000001": movie(1)}}), "utf-8")
    body = {"movies": [{"title": "T1", "release_year": 2029, "mediatype": "movie", "imdb_id": "tt0000001", "added_at": None, "watchlist_at": DATES[1]}],
            "shows": [], "pagination": {"has_more": False}}
    reads: list[str] = []

    def request(_adapter, _method, url, **_kwargs):
        reads.append(url)
        return SimpleNamespace(status_code=200, headers={}, text=json.dumps(body), json=lambda: body)

    monkeypatch.setattr(mdblist, "_shadow_path", lambda: path)
    monkeypatch.setattr(mdblist, "_pair_scope", lambda: "pair")
    monkeypatch.setattr(mdblist, "_is_capture_mode", lambda: False)
    monkeypatch.setattr(mdblist, "_cfg", lambda _adapter: {"api_key": "x"})
    monkeypatch.setattr(mdblist, "_fetch_last_activities", lambda *_a, **_k: {"watchlisted_at": STAMP})
    monkeypatch.setattr(mdblist, "save_watermark", lambda *_a: None)
    monkeypatch.setattr(mdblist, "_unfreeze_keys_if_present", lambda _keys: None)
    monkeypatch.setattr(mdblist, "mdblist_request", request)
    return SimpleNamespace(client=SimpleNamespace(session=None), cfg=SimpleNamespace(timeout=1, max_retries=0)), reads


@pytest.mark.parametrize("watermark", [STAMP, None])
def test_mdblist_reads_the_date_and_refreshes_an_old_cache_once(mdblist_remote, monkeypatch, watermark):
    adapter, reads = mdblist_remote
    monkeypatch.setattr(mdblist, "get_watermark", lambda _name: watermark)
    for _ in range(2):
        assert [item["added_at"] for item in mdblist.build_index(adapter).values()] == [DATES[1]]
    assert len(reads) == 1


def test_mdblist_without_a_login_still_returns_the_old_cache(mdblist_remote, monkeypatch):
    adapter, reads = mdblist_remote
    monkeypatch.setattr(mdblist, "has_auth", lambda _cfg: False)
    assert [item["title"] for item in mdblist.build_index(adapter).values()] == ["T1"]
    assert reads == []


def test_simkl_reads_the_date_for_the_watchlist_only(monkeypatch):
    row = {"status": "plantowatch", "added_to_watchlist_at": DATES[1], "movie": {"title": "T1", "year": 2029, "ids": {"simkl": 1, "imdb": "tt0000001"}}}
    response = SimpleNamespace(status_code=200, text="x", json=lambda: {"movies": [row]})
    monkeypatch.setattr(simkl, "_headers", lambda *_a, **_k: {})
    monkeypatch.setattr(simkl, "simkl_api_params_from_headers", lambda _headers=None, **kwargs: kwargs)
    monkeypatch.setattr(simkl, "get_all_items", lambda *_a, **_k: response)
    monkeypatch.setattr(simkl, "_history_cover_load", dict)
    monkeypatch.setattr(simkl, "_history_cover_save", lambda _items: True)
    adapter = SimpleNamespace(client=SimpleNamespace(session=SimpleNamespace(get=lambda *_a, **_k: response)), cfg=SimpleNamespace(timeout=1))

    assert [item["added_at"] for item in simkl._pull_all_watchlist(adapter, limit=None).values()] == [DATES[1]]
    assert [item["added_at"] for item in simkl._pull_bucket(adapter, "movies", date_from=None, ids_only=False, limit=None).values()] == [DATES[1]]
    assert "added_at" not in simkl._normalize_row("movies", row)


def test_simkl_small_updates_keep_the_date():
    known = {"a": {**movie(1, DATES[1]), "simkl_bucket": "movies"}}
    simkl._merge_upsert(known, {"a": {**movie(1), "simkl_bucket": "movies"}, "b": {**movie(2, DATES[2]), "simkl_bucket": "movies"}})
    assert [row["added_at"] for row in known.values()] == [DATES[1], DATES[2]]
    simkl._merge_upsert(known, {"a": {**movie(1, DATES[3]), "simkl_bucket": "movies"}, "c": {**movie(3), "simkl_bucket": "movies"}})
    assert [row.get("added_at") for row in known.values()] == [DATES[3], DATES[2], None]


@pytest.mark.parametrize("stored,expected", [(1796083200000, "2026-12-01T00:00:00Z"), (None, None), (0, None)])
def test_nuvio_gives_a_readable_date(monkeypatch, stored, expected):
    monkeypatch.setattr(nuvio, "enrich_external_ids", lambda _adapter, item, **_k: item)
    _key, item, _reason = nuvio._item_from_row(None, {"content_type": "movie", "content_id": "tt0000001", "name": "T1", "added_at": stored})
    assert item is not None and item.get("added_at") == expected


def test_watchlist_sort_options_say_date_added():
    page = ui_frontend.get_hub_html(language="en")
    select = page.split('id="profile-watchlist-sort"', 1)[1].split("</select>", 1)[0]
    assert "Date added (newest)" in select and "Date added (oldest)" in select
    history = page.split('id="profile-history-sort"', 1)[1].split("</select>", 1)[0]
    assert "Newest first" in history and "Date added" not in history


@pytest.fixture
def tracker_adapter(tmp_path, monkeypatch):
    monkeypatch.setenv("CW_PAIR_SCOPE", "added-date")
    monkeypatch.setattr(tracker, "_ensure_tmdb_for_item", lambda *_a: False)
    return SimpleNamespace(cfg=SimpleNamespace(base_path=str(tmp_path)))


def tracker_row(adapter: Any, number: int) -> dict[str, Any]:
    return tracker.build_index(adapter)[canonical_key(movie(number))]


def test_tracker_saves_the_moment_a_title_is_added(tracker_adapter):
    before = datetime.now(timezone.utc) - timedelta(seconds=2)
    assert tracker.add(tracker_adapter, [movie(1)]) == (1, [])
    added = datetime.fromisoformat(tracker_row(tracker_adapter, 1)["added_at"].replace("Z", "+00:00"))
    assert before <= added <= datetime.now(timezone.utc)


@pytest.mark.parametrize("field", ["added_at", "listed_at"])
def test_tracker_keeps_a_date_that_comes_with_the_title(tracker_adapter, field):
    tracker.add(tracker_adapter, [{**movie(1), field: STAMP}])
    assert tracker_row(tracker_adapter, 1)["added_at"] == STAMP


def test_tracker_date_survives_a_second_add_and_new_ids(tracker_adapter):
    tracker.add(tracker_adapter, [movie(1, STAMP)])
    assert tracker.add(tracker_adapter, [movie(1)]) == (0, [])
    assert tracker.add(tracker_adapter, [movie(1, DATES[4])]) == (0, [])
    richer = movie(1)
    richer["ids"]["tvdb"] = "77"
    assert tracker.add(tracker_adapter, [richer]) == (1, [])
    row = tracker_row(tracker_adapter, 1)
    assert (row["added_at"], row["ids"]["tvdb"]) == (STAMP, "77")


def test_tracker_title_saved_before_this_change_is_not_dated_today(tracker_adapter):
    tracker.write_state(tracker_adapter, "watchlist", keyed(movie(1)))
    assert tracker.add(tracker_adapter, [movie(1)]) == (0, [])
    assert "added_at" not in tracker_row(tracker_adapter, 1)
    assert tracker.add(tracker_adapter, [movie(1, STAMP)]) == (1, [])
    assert tracker_row(tracker_adapter, 1)["added_at"] == STAMP


def test_tracker_refresh_keeps_the_date_in_the_saved_watchlist(config_base, monkeypatch):
    monkeypatch.setattr(editor, "_STATE_BASE", config_base)
    monkeypatch.setattr(editor, "read_tracker_index", lambda *_a, **_k: keyed(movie(1, STAMP), movie(2)))
    assert tracker_inventory.refresh("default", "watchlist", {"items": {}})
    saved = editor._load_state_items("watchlist", "CROSSWATCH", "default")
    assert {row["title"]: row.get("added_at") for row in saved.values()} == {"T1": STAMP, "T2": None}


def test_sending_a_listed_title_again_keeps_the_saved_date(config_base, monkeypatch):
    monkeypatch.setattr(editor, "_STATE_BASE", config_base)
    editor._save_state_items("watchlist", "TRAKT", keyed(movie(1, STAMP), movie(2, DATES[2])))
    editor._merge_sent_items_into_state("TRAKT", "default", "watchlist", [movie(1), movie(3, DATES[3])])
    saved = editor._load_state_items("watchlist", "TRAKT", "default")
    assert {row["title"]: row.get("added_at") for row in saved.values()} == {"T1": STAMP, "T2": DATES[2], "T3": DATES[3]}


def test_a_title_added_from_the_hub_is_dated_at_once(config_base, monkeypatch):
    monkeypatch.setattr(editor, "_STATE_BASE", config_base)
    editor._save_state_items("watchlist", "TRAKT", keyed(movie(1)))
    before = datetime.now(timezone.utc).replace(microsecond=0)
    editor._merge_sent_items_into_state("TRAKT", "default", "watchlist", [movie(1), movie(2)])
    saved = {row["title"]: row.get("added_at") for row in editor._load_state_items("watchlist", "TRAKT", "default").values()}
    assert saved["T1"] is None
    assert before <= datetime.fromisoformat(saved["T2"].replace("Z", "+00:00")) <= datetime.now(timezone.utc)


@pytest.mark.parametrize("mode", ["replace", "merge"])
def test_loading_a_provider_in_the_editor_keeps_the_dates(config_base, monkeypatch, mode):
    ops = SimpleNamespace(build_index=lambda _cfg, *, feature: keyed(movie(1, STAMP), movie(2)))
    monkeypatch.setattr(editor, "_STATE_BASE", config_base)
    monkeypatch.setattr(editor, "load_config", dict)
    monkeypatch.setattr(editor, "load_sync_ops", lambda _provider: ops)
    monkeypatch.setattr(editor, "state_read_features", lambda _ops: {"watchlist": True, "ratings": True})
    editor._save_state_items("watchlist", "TRAKT", keyed(movie(1, STAMP), movie(2)))
    result = editor.api_editor_state_import({"provider": "TRAKT", "features": ["watchlist", "ratings"], "mode": mode})
    assert result["features"]["watchlist"]["count"] == 2
    dates = {feature: {row["title"]: row.get("added_at") for row in editor._load_state_items(feature, "TRAKT", "default").values()} for feature in ("watchlist", "ratings")}
    assert dates == {"watchlist": {"T1": STAMP, "T2": None}, "ratings": {"T1": None, "T2": None}}


@pytest.mark.parametrize("stored,expected", [(1796083200, STAMP), (0, None), (None, None)])
@pytest.mark.parametrize("fallback", [False, True])
def test_anilist_reads_when_the_entry_was_created(monkeypatch, stored, expected, fallback):
    monkeypatch.setattr(anilist, "_shadow_load", dict)
    monkeypatch.setattr(anilist, "_anime_enrich", lambda _adapter, item: dict(item))
    entry = {"id": 9, "status": "PLANNING", "createdAt": stored, "media": {"id": 5, "title": {"english": "T1"}, "seasonYear": 2029}}

    def gql(query, variables, **_kwargs):
        if fallback and "status" in variables:
            raise RuntimeError("planning filter unavailable")
        assert "createdAt" in query
        return {"MediaListCollection": {"lists": [{"entries": [entry]}]}}

    adapter = SimpleNamespace(client=SimpleNamespace(viewer=lambda: {"id": 1}, gql=gql), key_of=canonical_key)
    assert [row.get("added_at") for row in anilist.build_index(adapter).values()] == [expected]


@pytest.mark.parametrize("stored", ["2026-12-01T00:00:00.000Z", None])
def test_kitsu_reads_when_the_entry_was_created(stored):
    entry = {"id": "7", "attributes": {"status": "planned", "createdAt": stored, "updatedAt": "2026-12-20T00:00:00.000Z"}}
    media = {"id": "1", "attributes": {"canonicalTitle": "T1", "subtype": "TV", "startDate": "2029-01-01"}}
    adapter = SimpleNamespace(client=SimpleNamespace(entries=lambda: [(entry, media)]), raw_cfg={})
    assert [row.get("added_at") for row in kitsu.build_index(adapter).values()] == [stored]


def test_punchplay_reads_the_date_and_the_feed_keeps_it(monkeypatch):
    rows = [{"id": 1, "tmdbId": 11, "type": "movie", "title": "T1", "addedAt": "2026-12-01T00:00:00.000Z", "releaseDate": "2029-01-01"},
            {"id": 2, "tmdbId": 12, "type": "movie", "title": "T2", "releaseDate": "1980-01-01"}]
    monkeypatch.setattr(punchplay, "resource_pages", lambda *_a, **_k: [[{"data": {"listId": 3, "tmdbId": 11, "type": "movie", "title": "T1"}}]])
    collected: dict[str, dict[str, Any]] = {}
    punchplay._collect_rows(rows, collected)
    punchplay._index_snapshot_items(None, [{"id": 3}], collected)
    assert {row["title"]: row.get("added_at") for row in collected.values()} == {"T1": "2026-12-01T00:00:00.000Z", "T2": None}


def test_silo_reads_the_date_only_where_silo_gives_the_watchlist_date(monkeypatch):
    library_rows = [{"content_id": "a", "added_at": DATES[1]}, {"content_id": "b", "added_at": DATES[1]}]
    titles = [{"tmdb_id": 12, "media_type": "movie", "title": "T2", "added_at": "2026-12-01T00:00:00.000Z"},
              {"tmdb_id": 13, "media_type": "movie", "title": "T3", "added_at": "2026-06-01T00:00:00.000Z"}]
    known = {"a": {"type": "movie", "title": "T1", "ids": {"tmdb": "11"}}, "b": {"type": "movie", "title": "T2", "ids": {"tmdb": "12"}}}
    monkeypatch.setattr(silo, "pages", lambda _adapter, path, **_k: titles if path.endswith("/titles") else library_rows)
    monkeypatch.setattr(silo, "library", lambda *_a, **_k: SimpleNamespace(series={}, movies={}))
    monkeypatch.setattr(silo, "minimal_for", lambda _lib, cid: known[cid])
    monkeypatch.setattr(silo, "account_scope", lambda _adapter: "scope")
    monkeypatch.setattr(silo, "read_state", lambda *_a: {})
    monkeypatch.setattr(silo, "write_state", lambda *_a: None)
    assert {row["title"]: row.get("added_at") for row in silo.build_index(None).values()} == {"T1": None, "T2": STAMP, "T3": DATES[3]}


@pytest.mark.parametrize("stored,expected", [("2026-12-01T00:00:00.000Z", STAMP), ("", None), (None, None), (0, None)])
def test_stremio_reads_when_the_title_was_saved(monkeypatch, stored, expected):
    record = {"_id": "tt0000001", "name": "T1", "type": "movie", "removed": False, "temp": False, "_ctime": stored, "_mtime": "2026-12-20T00:00:00.000Z"}
    monkeypatch.setattr(stremio, "library_records", lambda _adapter: [record])
    monkeypatch.setattr(stremio, "_metadata_enriched", lambda _adapter, item, *_a, **_k: dict(item))
    assert [row.get("added_at") for row in stremio.build_index(SimpleNamespace()).values()] == [expected]


@pytest.fixture
def wetrakr_remote(monkeypatch):
    remote = SimpleNamespace(reads=[], saved={}, activity={"all": STAMP, "movies": {"all": STAMP}, "shows": {"all": STAMP}}, tracking={"status": "planning", "tracked_at": DATES[3]})

    def pages(_adapter, path, *, extended=None, **_kwargs):
        remote.reads.append((path, extended))
        row = {"id": 1, "type": "movie", "title": "T1", "ids": {"tmdb": 11}}
        if extended == "interactions":
            row["interactions"] = {"votes": 900, "user": {"tracking": {"last": remote.tracking}}}
        return [row] if path.endswith("movies") else []

    monkeypatch.setattr(wetrakr_common, "write_lock", lambda _adapter: nullcontext())
    monkeypatch.setattr(wetrakr_common, "cache_path", lambda *_a: "cache")
    monkeypatch.setattr(wetrakr_common, "_read", lambda _path: {"sections": copy.deepcopy(remote.saved)})
    monkeypatch.setattr(wetrakr_common, "_save", lambda _path, sections: remote.saved.update(copy.deepcopy(sections)))
    monkeypatch.setattr(wetrakr_common, "_activities", lambda *_a, **_k: copy.deepcopy(remote.activity))
    monkeypatch.setattr(wetrakr_common, "pages", pages)

    def index():
        remote.reads.clear()
        adapter = SimpleNamespace(config={})
        rows = wetrakr.build_index(adapter)
        wetrakr_common.commit_snapshot(adapter)
        return [row.get("added_at") for row in rows.values()]

    remote.index = index
    return remote


def test_wetrakr_reads_the_date_and_refreshes_an_old_cache_once(wetrakr_remote):
    old = {"activity": {"all": STAMP}, "checked_at": 1, "journal_at": None}
    wetrakr_remote.saved.update(movies={**old, "rows": [{"id": 1, "type": "movie", "title": "T1", "ids": {"tmdb": 11}}]}, shows={**old, "rows": []})
    assert wetrakr_remote.index() == [DATES[3]]
    assert [extended for _path, extended in wetrakr_remote.reads] == ["interactions", "interactions"]
    assert "interactions" not in json.dumps(wetrakr_remote.saved)
    assert wetrakr_remote.index() == [DATES[3]]
    assert wetrakr_remote.reads == []


def test_wetrakr_ignores_a_date_of_another_state(wetrakr_remote):
    wetrakr_remote.tracking = {"status": "none", "tracked_at": STAMP}
    assert wetrakr_remote.index() == [None]


class PlexRemote:
    def __init__(self, folder):
        self.folder = folder
        self.dates: dict[str, Any] = {}
        self.order: list[str] = []
        self.asked: list[list[str]] = []
        self.broken: Any = None
        self.account = 1
        self.token = "token-1"

    def list(self, *numbers, base=1_700_000_000):
        self.order = [f"k{number}" for number in numbers]
        self.dates = {f"k{number}": base + number for number in numbers}

    def request(self, _method, url, **kwargs):
        if url.endswith("/userState"):
            keys = url.split("/metadata/")[1].split("/")[0].split(",")
            self.asked.append(keys)
            if isinstance(self.broken, BaseException):
                raise self.broken
            if self.broken is not None and self.broken(keys):
                return self.answer(500, {})
            return self.answer(200, {"UserState": [{"ratingKey": key, "type": "movie", **({"watchlistedAt": self.dates[key]} if self.dates[key] else {})} for key in reversed(keys)]})
        params = kwargs["params"]
        start, size = params["X-Plex-Container-Start"], params["X-Plex-Container-Size"]
        rows = [{"ratingKey": key, "type": "movie", "title": key, "year": 2000, "addedAt": 946684800, "Guid": [{"id": f"tmdb://{key[1:]}"}]} for key in self.order[start:start + size]]
        return self.answer(200, {"totalSize": len(self.order), "Metadata": rows})

    @staticmethod
    def answer(status, body):
        text = json.dumps({"MediaContainer": body})
        return SimpleNamespace(status_code=status, ok=status < 400, headers={"content-type": "application/json"}, text=text, json=lambda: json.loads(text), request=None)

    def index(self, **options):
        self.asked.clear()
        client = SimpleNamespace(session=self, cloud_token=self.token, user_account_id=self.account, user_username=f"user{self.account}")
        rows = plex.build_index(SimpleNamespace(client=client, cfg=SimpleNamespace(max_retries=1), config={}), **options)
        return {row["ids"]["tmdb"]: row.get("added_at") for row in rows.values()}

    def expected(self):
        return {key[1:]: datetime.fromtimestamp(self.dates[key], timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") for key in self.order}

    def files(self):
        return sorted(path.name for path in self.folder.iterdir())


@pytest.fixture
def plex_remote(tmp_path, monkeypatch):
    for name in ("CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CW_PAIR_KEY", "cw2_plex_dates")
    monkeypatch.setattr(plex_common, "STATE_DIR", tmp_path)
    for module in (plex_common, plex):
        monkeypatch.setattr(module, "_is_capture_mode", lambda: False)
    monkeypatch.setattr(plex, "DATE_BATCH", 2)
    return PlexRemote(tmp_path)


def test_plex_reads_the_dates_in_batches_and_only_once(plex_remote):
    plex_remote.list(5, 4, 3, 2, 1)
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k5", "k4"], ["k3", "k2"], ["k1"]]
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == []
    assert plex_remote.files() == ["plex_watchlist_dates.cw2_plex_dates.json"]


def test_plex_asks_only_for_a_new_title(plex_remote):
    plex_remote.list(3, 2, 1)
    plex_remote.index()
    plex_remote.list(4, 3, 2, 1)
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k4"]]


def test_plex_removed_titles_need_no_request_and_are_forgotten(plex_remote):
    plex_remote.list(3, 2, 1)
    plex_remote.index()
    plex_remote.list(3, 1)
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == []
    plex_remote.list(3, 2, 1)
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k2"]]


def test_plex_refreshes_a_title_that_was_removed_and_added_again(plex_remote):
    plex_remote.list(4, 3, 2, 1)
    plex_remote.index()
    plex_remote.order = ["k2", "k4", "k3", "k1"]
    plex_remote.dates["k2"] += 1000
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k2"]]
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == []


def test_plex_does_not_keep_asking_when_the_order_never_fits_the_dates(plex_remote):
    plex_remote.list(1, 2, 3)
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == []


def test_plex_title_without_a_date_stays_undated(plex_remote):
    plex_remote.list(2, 1)
    plex_remote.dates["k1"] = 0
    assert plex_remote.index()["1"] is None
    assert plex_remote.index()["1"] is None
    assert plex_remote.asked == []


@pytest.mark.parametrize("change", [{"account": 2}, {"token": "token-2"}])
def test_plex_dates_of_another_login_are_not_used(plex_remote, change):
    plex_remote.list(2, 1)
    plex_remote.index()
    vars(plex_remote).update(change)
    plex_remote.list(2, 1, base=1_750_000_000)
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k2", "k1"]]


def test_plex_failed_date_read_keeps_the_watchlist_and_continues_next_time(plex_remote):
    plex_remote.list(6, 5, 4, 3, 2, 1)
    plex_remote.broken = lambda keys: "k4" in keys
    known = plex_remote.index()
    assert known == {**dict.fromkeys("654321"), **{key: plex_remote.expected()[key] for key in "65"}}
    assert plex_remote.asked == [["k6", "k5"], ["k4", "k3"]]
    plex_remote.broken = None
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k4", "k3"], ["k2", "k1"]]


def test_plex_failed_refresh_keeps_the_old_date_and_tries_again(plex_remote):
    plex_remote.list(3, 2, 1)
    before = plex_remote.index()
    plex_remote.order = ["k1", "k3", "k2"]
    plex_remote.dates["k1"] += 1000
    plex_remote.broken = lambda _keys: True
    assert plex_remote.index() == before
    plex_remote.broken = None
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k1"]]


def test_plex_connection_error_on_the_dates_keeps_the_watchlist(plex_remote):
    plex_remote.list(2, 1)
    plex_remote.broken = OSError("offline")
    assert plex_remote.index() == {"2": None, "1": None}


def test_plex_cancel_during_the_dates_stops_the_sync(plex_remote):
    plex_remote.list(2, 1)
    plex_remote.broken = SyncCancelled()
    with pytest.raises(SyncCancelled):
        plex_remote.index()
    assert plex_remote.files() == []


@pytest.mark.parametrize("content", ["{broken", "[]", '{"account": 1, "dates": [], "order": 5}', '{"dates": {"k2": "x"}}'])
def test_plex_unreadable_date_file_counts_as_empty(plex_remote, content):
    plex_remote.list(2, 1)
    plex_remote.index()
    (plex_remote.folder / plex_remote.files()[0]).write_text(content, encoding="utf-8")
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k2", "k1"]]


def test_plex_damaged_date_in_the_file_is_read_again(plex_remote):
    plex_remote.list(2, 1)
    plex_remote.index()
    path = plex_remote.folder / plex_remote.files()[0]
    saved = json.loads(path.read_text(encoding="utf-8"))
    saved["dates"]["k2"] = "x"
    path.write_text(json.dumps(saved), encoding="utf-8")
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == [["k2"]]


def test_plex_failed_save_is_logged_and_keeps_the_watchlist(plex_remote, monkeypatch):
    warnings = []
    monkeypatch.setattr(plex, "_warn", lambda event, **_fields: warnings.append(event))
    monkeypatch.setattr(plex_common, "STATE_DIR", plex_remote.folder / "file" / "blocked")
    (plex_remote.folder / "file").write_text("", encoding="utf-8")
    plex_remote.list(2, 1)
    assert plex_remote.index() == plex_remote.expected()
    assert warnings == ["dates_save_failed"]


@pytest.mark.parametrize("mode", ["capture", "no pair"])
def test_plex_outside_a_pair_sync_gives_dates_and_writes_nothing(plex_remote, monkeypatch, mode):
    if mode == "capture":
        for module in (plex_common, plex):
            monkeypatch.setattr(module, "_is_capture_mode", lambda: True)
    else:
        monkeypatch.delenv("CW_PAIR_KEY")
    plex_remote.list(2, 1)
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.files() == []


@pytest.mark.parametrize("value", ["x", -5, 1_700_000_000_000, 10**400, [1]])
def test_plex_strange_date_counts_as_no_date(plex_remote, value):
    plex_remote.list(2, 1)
    plex_remote.dates["k1"] = value
    assert plex_remote.index()["1"] is None


def test_plex_home_user_with_a_new_token_every_sync_reuses_the_dates(plex_remote, monkeypatch):
    monkeypatch.setattr(plex, "home_scope_enter", lambda _adapter: (True, True, 1, "user1"))
    monkeypatch.setattr(plex, "home_scope_exit", lambda *_args: None)
    plex_remote.list(2, 1)
    plex_remote.index()
    plex_remote.token = "token-2"
    assert plex_remote.index() == plex_remote.expected()
    assert plex_remote.asked == []
    plex_remote.account = 2
    plex_remote.index()
    assert plex_remote.asked == [["k2", "k1"]]


def test_plex_dates_are_removed_with_the_pair(plex_remote, tmp_path_factory):
    plex_remote.list(2, 1)
    plex_remote.index()
    assert clear_pair_state(tmp_path_factory.mktemp("config"), plex_remote.folder, ["cw2_plex_dates"])["files"] == ["plex_watchlist_dates.cw2_plex_dates.json"]
    assert plex_remote.files() == []


def test_plex_empty_watchlist_asks_for_no_dates(plex_remote):
    assert plex_remote.index() == {}
    assert plex_remote.asked == []


def test_plex_watchlist_as_a_playlist_asks_for_no_dates(plex_remote, monkeypatch):
    plex_remote.list(2, 1)
    monkeypatch.setattr(plex_playlists, "_watchlist_resource", lambda _adapter: None)
    client = SimpleNamespace(session=plex_remote, cloud_token="token-1", user_account_id=1)
    adapter = SimpleNamespace(client=client, cfg=SimpleNamespace(max_retries=1), config={})
    assert len(plex_playlists.get_snapshot(adapter, plex_playlists.WATCHLIST_ID).items) == 2
    assert plex_remote.asked == []
