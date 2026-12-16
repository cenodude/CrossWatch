# /tests/test_plex_show_id_batch.py
# Plex batched show id lookups.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import json
from email.utils import formatdate
from types import SimpleNamespace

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
            common.configure_plex_context(baseurl=PMS, token="pms-token", session=server)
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
        common.configure_plex_context(baseurl=PMS, token="pms-token", session=server)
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


def test_odd_rows_never_break_the_read(plex):
    server = Server()
    with common.isolated_plex_context():
        common.configure_plex_context(baseurl=PMS, token="pms-token", session=server)
        common.prime_external_ids("pms-token", [{"type": "episode", "grandparentRatingKey": "1,2"}, {"Guid": 5}])
    assert server.calls == []



class Library:
    def __init__(self):
        self.clock = 1000
        self.rows = {("3", 2): [{"ratingKey": "1000", "updatedAt": 900}, {"ratingKey": "1001", "updatedAt": 800},
                                {"ratingKey": "1002", "updatedAt": 5000}],
                     ("3", 4): [{"ratingKey": "20001", "updatedAt": 700}]}
        self.calls = []
        self.fail = False

    def get(self, url, **kwargs):
        params = kwargs["params"]
        section = url.split("/sections/")[1].split("/")[0]
        self.calls.append((section, params["type"]))
        response = requests.Response()
        response.headers["content-type"] = "application/json"
        response.headers["Date"] = formatdate(self.clock, usegmt=True)
        response.status_code = 500 if self.fail else 200
        rows = sorted(self.rows.get((section, params["type"]), []), key=lambda row: -row["updatedAt"])
        start, size = params["X-Plex-Container-Start"], params["X-Plex-Container-Size"]
        response._content = json.dumps({"MediaContainer": {"Metadata": rows[start:start + size]}}).encode()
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


def test_many_changes_are_read_across_pages(sweep, monkeypatch):
    monkeypatch.setattr(common, "_ID_SWEEP_PAGE", 2)
    sweep.library.rows[("3", 2)] = [{"ratingKey": str(1000 + i), "updatedAt": 900} for i in range(5)]
    sweep.run()
    common._GUID_CACHE.update({f"a:{1000 + i}": {"tmdb": str(i)} for i in range(5)})
    for row in sweep.library.rows[("3", 2)]:
        row["updatedAt"] = sweep.library.clock - 50
    sweep.run()
    assert common._GUID_CACHE == {}
