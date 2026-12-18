# /tests/test_plex_show_id_batch.py
# Plex batched show id lookups.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import json
from email.utils import formatdate
from types import SimpleNamespace
from typing import Any

import pytest
import requests

from providers.sync.plex import _common as common


PMS = "https://plex.test:32400"
SHOWS = {str(1000 + i): [{"id": f"tmdb://{5000 + i}"}, {"id": f"tvdb://{7000 + i}"}] for i in range(120)}


class Server:
    def __init__(self, batch_status=200, drop=()):
        self.batch_status = batch_status
        self.drop = set(drop)
        self.calls = []

    def get(self, url, **kwargs):
        keys = url.rsplit("/", 1)[1].split(",")
        self.calls.append(keys)
        response = requests.Response()
        response.headers["content-type"] = "application/json"
        batch = len(keys) > 1
        rows = [{"ratingKey": key, "Guid": SHOWS[key]} for key in keys
                if key in SHOWS and not (batch and key in self.drop)]
        response.status_code = self.batch_status if batch else (200 if rows else 404)
        response._content = json.dumps({"MediaContainer": {"Metadata": rows}}).encode()
        return response


def _use(session: Any) -> None:
    common.configure_plex_context(baseurl=PMS, token="pms-token", session=session)


def episodes():
    rows = []
    for i, show in enumerate(SHOWS):
        for n in (1, 2):
            rows.append({"type": "episode", "ratingKey": str(20000 + i * 2 + n), "title": f"E{n}",
                         "grandparentRatingKey": show, "grandparentGuid": f"plex://show/{show}",
                         "parentIndex": 1, "index": n, "Guid": [{"id": f"tmdb://{90000 + i * 2 + n}"}]})
    rows.append({"type": "episode", "ratingKey": "30001", "grandparentRatingKey": "1000",
                 "grandparentGuid": "com.plexapp.agents.thetvdb://7000?lang=en", "Guid": [{"id": "tmdb://1"}]})
    return rows


@pytest.fixture
def plex(monkeypatch):
    monkeypatch.setattr(common, "_GUID_CACHE", {})
    monkeypatch.setattr(common, "_HYDRATE_404", set())
    monkeypatch.setattr(common, "cloud_ids_get", lambda rk: pytest.fail("Cloud lookup"))

    def run(server, prime):
        common._GUID_CACHE.clear()
        with common.isolated_plex_context():
            _use(server)
            rows = episodes()
            if prime:
                common.prime_external_ids("pms-token", rows)
            return [common.normalize_discover_row(row, token="pms-token") for row in rows]

    return run


def test_batched_show_ids_match_single_lookups(plex):
    single = Server()
    expected = plex(single, prime=False)
    assert len(single.calls) == 120
    batched = Server()
    assert plex(batched, prime=True) == expected
    assert [len(keys) for keys in batched.calls] == [100, 20]
    assert {k: expected[0]["show_ids"][k] for k in ("tmdb", "tvdb", "plex")} == {"tmdb": "5000", "tvdb": "7000", "plex": "1000"}


def test_shows_already_known_are_not_requested_again(plex):
    server = Server()
    plex(server, prime=True)
    with common.isolated_plex_context():
        _use(server)
        common.prime_external_ids("pms-token", episodes())
    assert [len(keys) for keys in server.calls] == [100, 20]


@pytest.mark.parametrize("status", [500, 404])
def test_failed_batch_falls_back_to_single_lookups(plex, status):
    expected = plex(Server(), prime=False)
    server = Server(batch_status=status)
    assert plex(server, prime=True) == expected
    assert [len(keys) for keys in server.calls] == [100, 20] + [1] * 120


def test_unauthorized_batch_stops_batching(plex):
    server = Server(batch_status=401)
    plex(server, prime=True)
    assert [len(keys) for keys in server.calls][:2] == [100, 1]


def test_show_left_out_of_a_batch_uses_single_lookup(plex):
    expected = plex(Server(), prime=False)
    server = Server(drop={"1005"})
    assert plex(server, prime=True) == expected
    assert [len(keys) for keys in server.calls] == [100, 20, 1]
    assert server.calls[-1] == ["1005"]


def id_caches_empty():
    return not (common._GUID_CACHE or common._SHOW_PMS_GUID_CACHE or common._EP_SHOW_IDS_CACHE
                or common._HYDRATE_404 or common._ID_SWEEP_STAMPS)


def test_ids_leave_ram_after_the_sync_and_come_back_from_the_file(plex):
    first = Server()
    expected = plex(first, prime=True)
    common._release_id_files()
    assert id_caches_empty()
    assert len(common.global_state_read("plex_ids.json")["items"]) == 120
    again = Server()
    with common.isolated_plex_context():
        _use(again)
        rows = episodes()
        common.prime_external_ids("pms-token", rows)
        assert [common.normalize_discover_row(row, token="pms-token") for row in rows] == expected
    assert again.calls == []


def test_failed_lookups_stay_out_of_the_file(plex, monkeypatch):
    def down(*args, **kwargs):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(common, "_metadata_request", down)
    monkeypatch.setattr(common, "cloud_ids_get", lambda rk: None)
    with common.isolated_plex_context():
        _use(Server())
        assert common.hydrate_external_ids("pms-token", "1000") == {}
        common._GUID_CACHE["kept:1001"] = {"tmdb": "5001"}
        common._ids_changed()
    common._release_id_files()
    assert common.global_state_read("plex_ids.json")["items"] == {"kept:1001": {"tmdb": "5001"}}


def test_actions_outside_a_sync_release_the_ids_but_never_during_one(plex, monkeypatch):
    from api import syncAPI

    plex(Server(), prime=True)
    monkeypatch.setattr(syncAPI, "_is_sync_running", lambda: True)
    common.release_id_files_when_idle()
    assert len(common._GUID_CACHE) == 120
    monkeypatch.setattr(syncAPI, "_is_sync_running", lambda: False)
    common.release_id_files_when_idle()
    assert id_caches_empty()
    assert len(common.global_state_read("plex_ids.json")["items"]) == 120


def test_a_pair_reset_drops_only_that_pairs_ids(plex, monkeypatch, tmp_path):
    from services.pair_state import clear_pair_state

    for scope in ("cw2_pair_a_history", "cw2_pair_b_history"):
        monkeypatch.setenv("CW_PAIR_KEY", scope)
        plex(Server(), prime=True)
        common._release_id_files()
    assert len(common.global_state_read("plex_ids.json")["items"]) == 240

    result = clear_pair_state(tmp_path / "config", tmp_path / "state", ["cw2_pair_a_history"])
    stored = common.global_state_read("plex_ids.json")
    assert result["plex_ids"] == 120 and len(stored["items"]) == 120
    assert set(stored["groups"].values()) == {"cw2_pair_b_history"}

    monkeypatch.setenv("CW_PAIR_KEY", "cw2_pair_b_history")
    server = Server()
    plex(server, prime=True)
    assert server.calls == []
    assert common.forget_pair_ids(["cw2_pair_b_history"]) == 120
    assert not common._GUID_CACHE and not common.global_state_read("plex_ids.json")["items"]


def _metadata(status, rows=None):
    response = requests.Response()
    response.status_code = status
    response.headers["content-type"] = "application/json"
    response._content = json.dumps({"MediaContainer": {"Metadata": rows or []}}).encode()
    return response


@pytest.mark.parametrize("pms_status, kept", [(503, False), (200, False), (404, True)])
def test_a_title_is_only_kept_as_missing_when_the_server_itself_lost_it(plex, monkeypatch, pms_status, kept):
    stored = {}
    monkeypatch.setattr(common, "cloud_ids_get", lambda rk: stored.get(rk))
    monkeypatch.setattr(common, "cloud_ids_put", lambda rk, ids: stored.__setitem__(rk, ids))
    monkeypatch.setattr(common, "_metadata_request",
                        lambda target, rk, token: _metadata(pms_status if target == PMS else 404))
    with common.isolated_plex_context():
        _use(Server())
        assert common.hydrate_external_ids("pms-token", "1000") == {}
        assert common.hydrate_external_ids("pms-token", "1000") == {}
    common._release_id_files()
    saved = common.global_state_read("plex_ids.json")
    assert bool(saved.get("missing")) is kept
    assert not saved.get("items")


def test_a_failed_file_read_never_drops_ids_that_are_not_loaded(plex, monkeypatch):
    common._GUID_CACHE.update({"b:1003": {"tmdb": "3"}})
    common._ids_load()
    common._ids_changed()
    common._release_id_files()
    common._ids_load("a:1")
    common._GUID_CACHE["a:1"] = {"tmdb": "1"}
    common._ids_changed()
    read = common._ids_read
    monkeypatch.setattr(common, "_ids_read", lambda: None)
    common._ids_flush()
    assert common._IDS_DIRTY
    assert common.global_state_read("plex_ids.json")["items"] == {"b:1003": {"tmdb": "3"}}
    monkeypatch.setattr(common, "_ids_read", read)
    common._ids_flush()
    assert common.global_state_read("plex_ids.json")["items"] == {"b:1003": {"tmdb": "3"}, "a:1": {"tmdb": "1"}}


def test_a_failed_save_keeps_the_ids_for_the_next_release(plex, monkeypatch):
    plex(Server(), prime=True)
    read = common._ids_read
    monkeypatch.setattr(common, "_ids_read", lambda: None)
    common._release_id_files()
    assert len(common._GUID_CACHE) == 120 and common._IDS_DIRTY
    monkeypatch.setattr(common, "_ids_read", read)
    common._release_id_files()
    assert id_caches_empty()
    assert len(common.global_state_read("plex_ids.json")["items"]) == 120


def test_ids_found_in_capture_mode_never_reach_the_file(plex, monkeypatch):
    monkeypatch.setattr(common, "_is_capture_mode", lambda: True)
    plex(Server(), prime=True)
    assert not common._IDS_DIRTY
    monkeypatch.setattr(common, "_is_capture_mode", lambda: False)
    common._ids_put("items", "x:1", {"tmdb": "9"}, ok=True)
    common._release_id_files()
    assert common.global_state_read("plex_ids.json")["items"] == {"x:1": {"tmdb": "9"}}


def test_an_answer_without_metadata_is_not_kept_for_shows_or_episodes(plex, monkeypatch):
    monkeypatch.setattr(common, "_metadata_request", lambda *args, **kwargs: _metadata(200))
    with common.isolated_plex_context():
        _use(Server())
        assert common._hydrate_show_ids_from_episode_rk("pms-token", "20001") == {}
        assert common._hydrate_show_ids_from_pms(SimpleNamespace(grandparentRatingKey="1000")) == {}
    common._release_id_files()
    saved = common.global_state_read("plex_ids.json")
    assert not saved.get("shows") and not saved.get("episodes")


@pytest.mark.parametrize("parent_status, kept", [(503, False), (200, True)])
def test_show_ids_of_an_episode_are_kept_only_when_the_show_lookup_answered(plex, monkeypatch, parent_status, kept):
    monkeypatch.setattr(common, "cloud_ids_get", lambda rk: None)
    monkeypatch.setattr(common, "cloud_ids_put", lambda rk, ids: None)
    episode = {"ratingKey": "20001", "type": "episode", "grandparentRatingKey": "1000", "grandparentGuid": "plex://show/abc"}

    def answer(target, rk, token):
        if target != PMS:
            return _metadata(404)
        if rk == "20001":
            return _metadata(200, [episode])
        return _metadata(parent_status, [{"ratingKey": "1000", "Guid": SHOWS["1000"]}])

    monkeypatch.setattr(common, "_metadata_request", answer)
    with common.isolated_plex_context():
        _use(Server())
        found = common._hydrate_show_ids_from_episode_rk("pms-token", "20001")
    assert found["plex"] == "1000" and ("tmdb" in found) is kept
    common._release_id_files()
    assert bool(common.global_state_read("plex_ids.json").get("episodes")) is kept


def test_a_pair_reset_reports_a_file_it_cannot_read(plex, monkeypatch, tmp_path):
    from services.pair_state import clear_pair_state

    monkeypatch.setenv("CW_PAIR_KEY", "cw2_pair_a_history")
    plex(Server(), prime=True)
    common._release_id_files()
    monkeypatch.setattr(common, "_ids_read", lambda: None)
    result = clear_pair_state(tmp_path / "config", tmp_path / "state", ["cw2_pair_a_history"])
    assert any(error.startswith("plex ids") for error in result["errors"])


def test_odd_rows_never_break_the_read(plex):
    server = Server()
    with common.isolated_plex_context():
        _use(server)
        common.prime_external_ids("pms-token", [{"type": "episode", "grandparentRatingKey": "1,2"}, {"Guid": 5}])
    assert server.calls == []



def _found(target, rk, token):
    return _metadata(200, [{"ratingKey": rk, "Guid": [{"id": f"tmdb://{rk}"}]}])


def test_a_lookup_in_capture_mode_never_hides_saved_ids(plex, monkeypatch):
    monkeypatch.setattr(common, "cloud_ids_get", lambda rk: None)
    monkeypatch.setattr(common, "cloud_ids_put", lambda rk, ids: None)
    monkeypatch.setattr(common, "_metadata_request", _found)

    def lookup(rk):
        with common.isolated_plex_context():
            _use(Server())
            return common.hydrate_external_ids("pms-token", rk)

    assert lookup("77")["tmdb"] == "77"
    common._release_id_files()
    monkeypatch.setattr(common, "_is_capture_mode", lambda: True)
    lookup("77")
    monkeypatch.setattr(common, "_is_capture_mode", lambda: False)
    lookup("78")
    common._release_id_files()
    saved = common.global_state_read("plex_ids.json")["items"]
    assert sorted(key.rsplit(":", 1)[1] for key in saved) == ["77", "78"]


def test_clearing_the_cache_never_writes_the_ids_back(plex, monkeypatch, tmp_path):
    from api import maintenanceAPI

    state_dir = common._state_dir()
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (tmp_path / "cache", tmp_path, state_dir, None, None, None))
    plex(Server(), prime=True)
    common._release_id_files()
    plex(Server(), prime=True)
    common._ids_put("items", "z:1", {"tmdb": "1"}, ok=True)
    assert common._IDS_DIRTY and (state_dir / "plex_ids.json").exists()
    maintenanceAPI.clear_cache()
    assert not (state_dir / "plex_ids.json").exists()
    assert id_caches_empty() and not common._IDS_DIRTY



class Library:
    def __init__(self):
        self.clock = 1000
        self.rows = {("3", 2): [{"ratingKey": "1000", "updatedAt": 900}, {"ratingKey": "1001", "updatedAt": 800},
                                {"ratingKey": "1002", "updatedAt": 5000}],
                     ("3", 4): [{"ratingKey": "20001", "updatedAt": 700}]}
        self.calls = []
        self.fail = False
        self.body = None
        self.cut = 0

    def get(self, url, **kwargs):
        params = kwargs["params"]
        section = url.split("/sections/")[1].split("/")[0]
        self.calls.append((section, params["type"]))
        response = requests.Response()
        response.headers["content-type"] = "application/json"
        response.headers["Date"] = formatdate(self.clock, usegmt=True)
        response.status_code = 500 if self.fail else 200
        rows = sorted(self.rows.get((section, params["type"]), []), key=lambda row: -(row.get("updatedAt") or row.get("addedAt") or 0))
        start, size = params["X-Plex-Container-Start"], params["X-Plex-Container-Size"]
        page = rows[start:start + size][:size - self.cut if start else size]
        body = self.body if self.body is not None else {"MediaContainer": {"totalSize": len(rows), "Metadata": page}}
        response._content = json.dumps(body).encode()
        return response


@pytest.fixture
def sweep(monkeypatch):
    from cw_platform.log_context import log_run_id

    for name in ("_GUID_CACHE", "_SHOW_PMS_GUID_CACHE", "_EP_SHOW_IDS_CACHE", "_ID_SWEEP_STAMPS", "_ID_SWEEP_RUNS"):
        monkeypatch.setattr(common, name, {})
    monkeypatch.setattr(common, "_HYDRATE_404", set())
    library = Library()
    runs = iter(range(1, 100))

    def run():
        token = log_run_id.set(f"run-{next(runs)}")
        try:
            common.forget_changed_ids(PMS, "pms-token", library, [("3", (2, 4))])
        finally:
            log_run_id.reset(token)
        library.clock += 100

    def fill():
        common._GUID_CACHE.update({"a:1000": {"tmdb": "1"}, "a:1001": {"tmdb": "2"}, "a:1002": {"tmdb": "3"}, "a:20001": {}})
        common._SHOW_PMS_GUID_CACHE.update({"a:1000": {"tmdb": "1"}, "a:1001": {"tmdb": "2"}})
        common._EP_SHOW_IDS_CACHE.update({"a:20002": {"plex": "1000", "tmdb": "1"}, "a:20003": {"plex": "1001", "tmdb": "2"}})

    return SimpleNamespace(run=run, fill=fill, library=library)


def changed(library, section, plex_type, rk):
    row = next(row for row in library.rows[(section, plex_type)] if row["ratingKey"] == rk)
    row["updatedAt"] = library.clock - 50


def test_first_sweep_starts_clean_and_unchanged_library_keeps_ids(sweep):
    sweep.fill()
    sweep.run()
    assert common._GUID_CACHE == {}
    sweep.fill()
    sweep.run()
    sweep.run()
    assert set(common._GUID_CACHE) == {"a:1000", "a:1001", "a:1002", "a:20001"}
    assert len(common._EP_SHOW_IDS_CACHE) == 2


def test_rematched_show_is_forgotten_with_its_episodes(sweep):
    sweep.run()
    sweep.fill()
    changed(sweep.library, "3", 2, "1000")
    sweep.run()
    assert set(common._GUID_CACHE) == {"a:1001", "a:1002", "a:20001"}
    assert set(common._SHOW_PMS_GUID_CACHE) == {"a:1001"}
    assert set(common._EP_SHOW_IDS_CACHE) == {"a:20003"}


def test_title_dated_in_the_future_hides_no_changes_and_is_kept(sweep):
    sweep.run()
    sweep.fill()
    changed(sweep.library, "3", 2, "1001")
    sweep.run()
    assert set(common._GUID_CACHE) == {"a:1000", "a:1002", "a:20001"}
    sweep.run()
    assert "a:1002" in common._GUID_CACHE
    sweep.library.rows[("3", 2)][2]["updatedAt"] = 6000
    sweep.run()
    assert "a:1002" not in common._GUID_CACHE


def test_rematched_episode_without_own_ids_is_forgotten(sweep):
    sweep.run()
    sweep.fill()
    changed(sweep.library, "3", 4, "20001")
    sweep.run()
    assert set(common._GUID_CACHE) == {"a:1000", "a:1001", "a:1002"}


def test_library_is_checked_once_per_run(sweep):
    from cw_platform.log_context import log_run_id

    sweep.run()
    calls = len(sweep.library.calls)
    token = log_run_id.set("same-run")
    try:
        common.forget_changed_ids(PMS, "pms-token", sweep.library, [("3", (2, 4))])
        common.forget_changed_ids(PMS, "pms-token", sweep.library, [("3", (2, 4))])
    finally:
        log_run_id.reset(token)
    assert len(sweep.library.calls) == calls + 2


def test_failed_check_keeps_ids_and_catches_the_change_later(sweep):
    sweep.run()
    sweep.fill()
    changed(sweep.library, "3", 2, "1000")
    sweep.library.fail = True
    sweep.run()
    assert "a:1000" in common._GUID_CACHE
    sweep.library.fail = False
    sweep.run()
    assert "a:1000" not in common._GUID_CACHE


def test_check_times_survive_the_release_so_changes_are_still_caught(sweep):
    sweep.run()
    sweep.fill()
    common._ids_changed()
    common._release_id_files()
    assert id_caches_empty()
    sweep.run()
    assert not common._GUID_CACHE
    common._ids_load("a:")
    assert set(common._GUID_CACHE) == {"a:1000", "a:1001", "a:1002", "a:20001"}
    common._release_id_files()
    changed(sweep.library, "3", 2, "1000")
    sweep.run()
    common._release_id_files()
    common._ids_load("a:")
    assert set(common._GUID_CACHE) == {"a:1001", "a:1002", "a:20001"}
    assert set(common._EP_SHOW_IDS_CACHE) == {"a:20003"}


def test_a_change_found_before_the_identity_loads_is_still_applied(sweep):
    sweep.run()
    sweep.fill()
    common._ids_changed()
    common._release_id_files()
    changed(sweep.library, "3", 2, "1001")
    sweep.run()
    common._ids_load("a:")
    assert "a:1001" not in common._GUID_CACHE and "a:1001" not in common._SHOW_PMS_GUID_CACHE


def test_only_the_identity_in_use_is_loaded_and_others_stay_in_the_file(sweep):
    sweep.run()
    sweep.fill()
    common._GUID_CACHE.update({"b:1000": {"tmdb": "1"}, "b:1003": {"tmdb": "3"}})
    common._ids_changed()
    common._release_id_files()
    changed(sweep.library, "3", 2, "1000")
    sweep.run()
    common._ids_load("a:")
    assert not [key for key in common._GUID_CACHE if key.startswith("b:")]
    common._release_id_files()
    stored = common.global_state_read("plex_ids.json")["items"]
    assert "b:1003" in stored and "b:1000" not in stored and "a:1000" not in stored


def test_a_full_clear_also_drops_identities_that_are_not_loaded(sweep):
    common._GUID_CACHE.update({"b:1003": {"tmdb": "3"}})
    common._ids_load()
    common._ids_changed()
    common._release_id_files()
    sweep.run()
    common._release_id_files()
    assert "b:1003" not in common.global_state_read("plex_ids.json").get("items", {})


def test_many_changes_are_read_across_pages(sweep, monkeypatch):
    monkeypatch.setattr(common, "_ID_SWEEP_PAGE", 2)
    sweep.library.rows[("3", 2)] = [{"ratingKey": str(1000 + i), "updatedAt": 900} for i in range(5)]
    sweep.run()
    common._GUID_CACHE.update({f"a:{1000 + i}": {"tmdb": str(i)} for i in range(5)})
    for row in sweep.library.rows[("3", 2)]:
        row["updatedAt"] = sweep.library.clock - 50
    sweep.run()
    assert common._GUID_CACHE == {}


def test_a_change_is_applied_with_its_check_time_even_when_released_midway(sweep, monkeypatch):
    sweep.run()
    sweep.fill()
    common._ids_changed()
    common._release_id_files()
    common._ids_load("a:")
    changed(sweep.library, "3", 2, "1000")
    original = common._updated_since

    def release_during_check(*args, **kwargs):
        result = original(*args, **kwargs)
        common._release_id_files()
        return result

    monkeypatch.setattr(common, "_updated_since", release_during_check)
    sweep.run()
    common._release_id_files()
    monkeypatch.setattr(common, "_updated_since", original)
    sweep.run()
    common._ids_load("a:")
    assert "a:1000" not in common._GUID_CACHE


@pytest.mark.parametrize("body", [
    {"MediaContainer": {"totalSize": 3, "Metadata": []}},
    {"MediaContainer": {"totalSize": 3, "Metadata": [{"ratingKey": "1000"}]}},
    {"MediaContainer": {"totalSize": 3, "Metadata": [{"updatedAt": 950}]}},
    {"MediaContainer": {"totalSize": 3, "Metadata": ["odd"]}},
    {"MediaContainer": {"Metadata": {"ratingKey": "1000"}}},
    {"MediaContainer": "odd"},
    {},
    [],
    {"MediaContainer": {"size": 1}},
    {"MediaContainer": {"totalSize": 2, "size": 2, "Metadata": [{"ratingKey": "1001", "updatedAt": 800}]}},
    {"MediaContainer": {"totalSize": 2, "Metadata": [{"ratingKey": "1001", "updatedAt": 800}]}},
])
def test_a_broken_check_answer_keeps_ids_and_catches_the_change_later(sweep, body):
    sweep.run()
    sweep.fill()
    changed(sweep.library, "3", 2, "1000")
    sweep.library.body = body
    sweep.run()
    assert "a:1000" in common._GUID_CACHE
    sweep.library.body = None
    sweep.run()
    assert "a:1000" not in common._GUID_CACHE


def test_a_short_page_keeps_ids_and_catches_the_changes_later(sweep, monkeypatch):
    monkeypatch.setattr(common, "_ID_SWEEP_PAGE", 2)
    sweep.library.rows[("3", 2)] = [{"ratingKey": str(1000 + i), "updatedAt": 900} for i in range(5)]
    sweep.run()
    common._GUID_CACHE.update({f"a:{1000 + i}": {"tmdb": str(i)} for i in range(5)})
    for row in sweep.library.rows[("3", 2)]:
        row["updatedAt"] = sweep.library.clock - 50
    sweep.library.cut = 1
    sweep.run()
    assert len(common._GUID_CACHE) == 5
    sweep.library.cut = 0
    sweep.run()
    assert common._GUID_CACHE == {}


def test_a_title_without_a_change_time_falls_back_to_its_added_time(sweep):
    sweep.library.rows[("3", 2)][0] = {"ratingKey": "1000", "addedAt": 900}
    sweep.run()
    sweep.fill()
    sweep.run()
    assert "a:1000" in common._GUID_CACHE
    sweep.library.rows[("3", 2)][0]["addedAt"] = sweep.library.clock - 50
    sweep.run()
    assert "a:1000" not in common._GUID_CACHE and "a:1001" in common._GUID_CACHE


def test_capture_mode_never_touches_the_saved_ids(sweep, monkeypatch):
    sweep.run()
    sweep.fill()
    common._ids_changed()
    common._release_id_files()
    before = common.global_state_read("plex_ids.json")
    monkeypatch.setattr(common, "_is_capture_mode", lambda: True)
    common._ID_SWEEP_STAMPS.clear()
    changed(sweep.library, "3", 2, "1000")
    sweep.run()
    assert not common._IDS_CLEARED and not common._IDS_FORGOTTEN and not common._ID_SWEEP_STAMPS
    monkeypatch.setattr(common, "_is_capture_mode", lambda: False)
    common._release_id_files()
    assert common.global_state_read("plex_ids.json") == before


def test_a_failed_first_read_never_clears_the_saved_ids(sweep, monkeypatch):
    sweep.run()
    common._GUID_CACHE.update({"b:1003": {"tmdb": "3"}})
    common._ids_changed()
    common._release_id_files()
    read = common._ids_read
    calls = []

    def first_fails():
        calls.append(1)
        return None if len(calls) == 1 else read()

    monkeypatch.setattr(common, "_ids_read", first_fails)
    sweep.run()
    common._release_id_files()
    assert "b:1003" in common.global_state_read("plex_ids.json")["items"]
