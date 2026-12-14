# tests/test_publicmetadb_status_mapping.py
# CrossWatch - PublicMetaDB Dropped list status mapping, preservation and pair execution.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
from types import SimpleNamespace

import pytest

from cw_platform.orchestrator._status_mapping import run_status_mappings
from cw_platform.status_mapping import ReadState, Status
from cw_platform.status_mapping_store import StatusStore
from cw_platform.tracker_store import TrackerStore
from providers.sync._status_mapping import provider_caps
from providers.sync.publicmetadb import _status


def history(ident, episode=1):
    return {"id": f"{ident}-{episode}", "tmdb_id": ident, "media_type": "tv", "season": 1, "episode": episode, "watched_at": "old"}


@pytest.fixture
def server(monkeypatch):
    state = SimpleNamespace(rows={
        "watched": [history(1), history(2), history(2, 2), history(3), history(3, 2)],
        "resume": [], "dropped": [], "lists": [{"id": "watch", "name": "Watchlist", "type": "watchlist", "is_public": False}],
        "lists/watch/items": []}, calls=[], writes=[], hook=None, ignore_write=False)
    def read_json(path, **kwargs):
        name = path.removeprefix(_status.BASE + "/")
        state.calls.append((name, deepcopy(kwargs)))
        page = kwargs["params"]["page"]
        rows = state.rows[name]
        data = {"items": deepcopy(rows[page - 1:page]), "page": page, "total": len(rows), "totalPages": len(rows)}
        if state.hook:
            alternate = state.hook(name, page, data)
            if alternate is not None:
                return alternate
        return data
    def request(method, path, **kwargs):
        state.writes.append((method, path, deepcopy(kwargs)))
        ident = kwargs["json"]["tmdb_id"] if method == "POST" else int(path.split("/")[-2])
        if not state.ignore_write:
            state.rows["dropped"] = [r for r in state.rows["dropped"] if r["tmdb_id"] != ident]
            if method == "POST":
                state.rows["dropped"].append({"id": f"drop-{ident}", "tmdb_id": ident, "media_type": "tv", "created": "new"})
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"success": True})
    state.module = SimpleNamespace(config={"publicmetadb": {}, "tmdb": {"api_key": "test"}},
                                   client=SimpleNamespace(read_json=read_json, request=request))
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: state.module)
    state.adapter = _status.StatusAdapter({})
    return state


def test_shows_read_only_the_dropped_list_without_metadata(server):
    rows = server.adapter.read()
    assert {key: row.observation.status for key, row in rows.items()} == {f"show:{i}": Status.WATCHING for i in (1, 2, 3)}
    assert {name for name, _ in server.calls} == {"watched", "resume", "dropped", "lists", "lists/watch/items"}
    server.rows["dropped"] = [{"tmdb_id": 4, "media_type": "tv"}]
    row = server.adapter.read()["show:4"]
    assert row.observation.status == Status.DROPPED
    server.adapter.write(row, Status.WATCHING)
    assert server.writes == [("DELETE", "/api/external/dropped/4/tv", {"max_retries": 1})]


def test_shows_without_plays_or_status_stay_untracked(server):
    server.rows["resume"] = [{"id": "resume", "tmdb_id": 9, "media_type": "tv", "position_ms": 2000}]
    row = server.adapter.read()["show:9"]
    assert row.observation.state == ReadState.UNKNOWN
    assert row.observation.native_status == "untracked"


def test_drop_restore_preserve_snapshot_and_exact_write_payload(server):
    original = server.adapter.read()["show:1"]
    server.adapter.write(original, Status.DROPPED)
    dropped = server.adapter.read()["show:1"]
    assert dropped.observation.status == Status.DROPPED
    assert dropped.observation.protected_token == original.observation.protected_token
    server.adapter.write(dropped, Status.WATCHING)
    assert server.adapter.read()["show:1"].observation == original.observation
    assert server.writes == [("POST", "/api/external/dropped", {"max_retries": 1, "json": {"tmdb_id": 1, "media_type": "tv"}}),
                             ("DELETE", "/api/external/dropped/1/tv", {"max_retries": 1})]


def test_repeated_plays_do_not_block_a_status_write(server):
    server.rows["watched"].append({**history(1), "id": "repeat", "watched_at": "later"})
    server.rows["dropped"] = [{"tmdb_id": 1, "media_type": "tv"}]
    row = server.adapter.read()["show:1"]
    assert row.observation.rewatching is False
    server.adapter.write(row, Status.WATCHING)
    assert server.writes


@pytest.mark.parametrize("case,desired", [("planned", Status.WATCHING), ("planned", Status.DROPPED), ("playback", Status.WATCHING),
                                          ("playback", Status.DROPPED), ("not_dropped", Status.WATCHING), ("no_plays", Status.DROPPED)])
def test_unsafe_transitions_are_preserved(server, case, desired):
    ident = 7 if case == "no_plays" else 1
    if case == "planned":
        server.rows["lists/watch/items"] = [{"tmdb_id": 1, "media_type": "tv"}]
    elif case == "playback":
        server.rows["resume"] = [{"id": "resume", "tmdb_id": 1, "media_type": "tv", "position_ms": 2000}]
    elif case == "no_plays":
        server.rows["resume"] = [{"id": "resume", "tmdb_id": 7, "media_type": "tv", "position_ms": 2000}]
    if case in {"planned", "playback"} and desired == Status.WATCHING:
        server.rows["dropped"] = [{"tmdb_id": 1, "media_type": "tv"}]
    row = server.adapter.read()[f"show:{ident}"]
    if case == "no_plays":
        row.raw["has_playback"] = False
        assert server.adapter.blockers(row, desired) == ("Dropped needs existing plays on PublicMetaDB.",)
    with pytest.raises(RuntimeError, match="transition_blocked"):
        server.adapter.write(row, desired)
    assert not server.writes


@pytest.mark.parametrize("case", ["missing_paging", "bad_row", "empty_middle", "changed_total", "repeated_page", "wrong_page", "history_duplicate"])
def test_failed_reads_do_not_publish_partial_snapshots(server, case):
    if case == "history_duplicate":
        server.rows["watched"].append(deepcopy(server.rows["watched"][0]))
    else:
        def hook(name, page, data):
            if name == "watched":
                if case == "missing_paging": data.pop("totalPages")
                if page == 2:
                    if case == "bad_row": data["items"] = [None]
                    if case == "empty_middle": data["items"] = []
                    if case == "changed_total": data["total"] += 1
                    if case == "repeated_page": data["items"] = [deepcopy(server.rows["watched"][0])]
                    if case == "wrong_page": data["page"] = 1
            return data
        server.hook = hook
    with pytest.raises(RuntimeError):
        server.adapter.read()
    assert not server.writes


def test_status_token_moves_only_with_the_titles_own_rows(server):
    before = {key: row.observation.protected_token for key, row in server.adapter.read().items()}
    calls = len(server.calls)
    server.rows["watched"].append(history(1) | {"id": "1-1b", "watched_at": "new"})
    after = {key: row.observation.protected_token for key, row in server.adapter.read().items()}
    assert before["show:1"] and before["show:2"]
    assert after["show:1"] != before["show:1"]
    assert after["show:2"] == before["show:2"] and after["show:3"] == before["show:3"]
    reads = [name for name, _ in server.calls[calls:] if name == "watched"]
    assert len(reads) == len(server.rows["watched"])


def test_later_pages_can_omit_unchanged_page_counts(server):
    def hook(name, page, data):
        if page > 1:
            data.pop("totalPages")
        return data
    server.hook = hook
    assert len(server.adapter.read()) == 3


def test_no_watchlist_creation_and_custom_list_membership_is_preserved(server):
    server.rows["lists"] = [{"id": "custom", "name": "Favourites", "type": "custom", "is_public": False}]
    server.rows["lists/custom/items"] = [{"tmdb_id": 1, "media_type": "tv", "notes": "Private", "position": 2}]
    row = server.adapter.read()["show:1"]
    assert row.observation.status == Status.WATCHING
    server.rows["lists/custom/items"][0]["notes"] = "Edited"
    assert row.observation.protected_token != server.adapter.read()["show:1"].observation.protected_token
    server.module.config["publicmetadb"]["watchlist_list_id"] = "custom"
    assert server.adapter.read()["show:1"].observation.status == Status.PLANNED
    assert not server.writes


@pytest.mark.parametrize("case", ["missing", "ambiguous"])
def test_unresolved_watchlist_selection_fails_closed(server, case):
    if case == "missing":
        server.module.config["publicmetadb"]["watchlist_list_id"] = "missing"
    else:
        server.rows["lists"].append({"id": "second", "name": "Watchlist", "type": "custom"})
        server.rows["lists/second/items"] = []
    with pytest.raises(RuntimeError, match="watchlist"):
        server.adapter.read()


def test_movie_flags_do_not_enable_movie_writes(server):
    server.rows["watched"].append({"id": "movie", "tmdb_id": 5, "media_type": "movie", "watched_at": "old"})
    row = server.adapter.read()["movie:5"]
    assert row.observation.status == Status.COMPLETED
    with pytest.raises(RuntimeError, match="transition_blocked"):
        server.adapter.write(row, Status.DROPPED)
    caps = provider_caps("PUBLICMETADB")["media"]
    assert caps["shows"]["writable"] == ["watching", "dropped"]
    assert caps["movies"]["writable"] == []


@pytest.mark.parametrize("body", [{"success": False}, {"success": True, "error": "failed"}, {}, []])
def test_write_rejections_do_not_count_as_success(server, body):
    row = server.adapter.read()["show:1"]
    server.module.client.request = lambda *a, **k: SimpleNamespace(raise_for_status=lambda: None, json=lambda: body)
    with pytest.raises(RuntimeError, match="write_rejected"):
        server.adapter.write(row, Status.DROPPED)


def test_mutation_transport_uses_one_attempt(monkeypatch):
    from providers.sync import _mod_PUBLICMETADB as module
    calls = []
    monkeypatch.setattr(module, "request_with_retries", lambda *a, **k: calls.append((a, k)))
    client = object.__new__(module.PUBLICMETADBClient)
    client.cfg = SimpleNamespace(base_url="https://example.test", timeout=10, max_retries=3)
    client.session = object()
    client.request("DELETE", "/api/external/dropped/1/tv", max_retries=1)
    assert calls[0][1]["max_retries"] == 1
    client.get("/api/external/dropped")
    assert calls[1][1]["max_retries"] == 3


def test_overlapping_list_pages_cannot_hide_planned_membership(server):
    server.rows["lists/watch/items"] = [{"id": "first", "tmdb_id": 1, "media_type": "tv"},
                                         {"id": "different", "tmdb_id": 1, "media_type": "tv"}]
    with pytest.raises(RuntimeError, match="duplicate"):
        server.adapter.read()


def test_narrowed_instance_and_metadata_configuration_are_retained(monkeypatch):
    from providers.sync import _mod_PUBLICMETADB as module
    calls = []
    cfg = {"publicmetadb": {"api_key": "second"}, "_cw_provider_instance": "second", "tmdb": {"api_key": "metadata"}}
    monkeypatch.setattr(module, "PUBLICMETADBModule", lambda config: calls.append(config))
    _status.StatusAdapter(cfg).adapter()
    assert calls == [cfg]


@pytest.mark.parametrize("mode,ignored", [("one-way", False), ("two-way", False), ("one-way", True)])
def test_shared_runtime_verifies_reads_and_does_not_retry_uncertain_writes(server, config_base, tmp_path, mode, ignored):
    tracker = TrackerStore(tmp_path / "tracker")
    tracker.save_note("show:tmdb:1", {"type": "show", "tmdb": "1", "status": "dropped"})
    cfg = {"crosswatch": {"root_dir": str(tmp_path / "tracker")}, "publicmetadb": {}}
    pair = {"id": "publicmetadb-status", "source": "CROSSWATCH", "target": "PUBLICMETADB", "mode": mode,
            "features": {"history": {"enable": True, "use_source_status": True}},
            "status_mapping": {"version": 1, "a": {"provider": "crosswatch", "instance": "default"},
                               "b": {"provider": "publicmetadb", "instance": "default"}, "conflict": "prefer_a",
                               "directions": {"a_to_b": {"shows": {"dropped": {"include": True, "target": "dropped"}}}}}}
    if mode == "two-way":
        pair["status_mapping"]["directions"]["b_to_a"] = {"shows": {"watching": {"include": True, "target": "watching"}}}
    ctx = SimpleNamespace(interactive=None, dry_run=False, emit=lambda *args, **kwargs: None)
    store = StatusStore(tmp_path / "status.sqlite3")
    server.ignore_write = ignored
    assert run_status_mappings(ctx, [pair], cfg, {}, store=store)["updated"] == (0 if ignored else 1)
    assert run_status_mappings(ctx, [pair], cfg, {}, store=store)["updated"] == 0
    assert len(server.writes) == 1
    if mode == "two-way":
        server.rows["dropped"] = []
        assert run_status_mappings(ctx, [pair], cfg, {}, store=store)["updated"] == 1
        assert tracker.note("show:tmdb:1")["status"] == "watching"
        assert len(server.writes) == 1


def test_status_events_use_the_source_title_when_publicmetadb_has_none(server, config_base, tmp_path):
    tracker = TrackerStore(tmp_path / "tracker")
    tracker.save_note("show:tmdb:1", {"type": "show", "tmdb": "1", "title": "Winter vol Liefde", "status": "dropped"})
    cfg = {"crosswatch": {"root_dir": str(tmp_path / "tracker")}, "publicmetadb": {}}
    pair = {"id": "publicmetadb-status", "source": "CROSSWATCH", "target": "PUBLICMETADB", "mode": "one-way",
            "features": {"history": {"enable": True, "use_source_status": True}},
            "status_mapping": {"version": 1, "a": {"provider": "crosswatch", "instance": "default"},
                               "b": {"provider": "publicmetadb", "instance": "default"}, "conflict": "prefer_a",
                               "directions": {"a_to_b": {"shows": {"dropped": {"include": True, "target": "dropped"}}}}}}
    events = []
    ctx = SimpleNamespace(interactive=None, dry_run=False, emit=lambda event, **fields: events.append((event, fields)))
    assert server.adapter.read()["show:1"].item["title"] == ""
    assert run_status_mappings(ctx, [pair], cfg, {}, store=StatusStore(tmp_path / "status.sqlite3"))["updated"] == 1
    assert [fields["title"] for event, fields in events if event == "status_mapping:updated"] == ["Winter vol Liefde"]
    assert server.writes == [("POST", "/api/external/dropped", {"max_retries": 1, "json": {"tmdb_id": 1, "media_type": "tv"}})]
