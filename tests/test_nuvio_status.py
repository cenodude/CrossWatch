# tests/test_nuvio_status.py
# CrossWatch - Nuvio library status reads and batched On hold or Dropped writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any
from urllib.parse import unquote

import pytest

from cw_platform.interactive_reads import ReviewReads, use_review_reads
from cw_platform.orchestrator._status_mapping import _transient_read_failure
from cw_platform.status_mapping import ReadState, Status
from providers.auth._auth_NUVIO import NuvioClient, NuvioServiceUnavailable
from providers.sync._status_mapping import StatusWriteNotSent, provider_caps
from providers.sync.nuvio import _status

FUTURE = 9_000_000_000_000


def lib(content_id: str, content_type: str = "series", status: str | None = "watching", **extra: Any) -> dict[str, Any]:
    return {"id": f"row-{content_id}", "user_id": "u", "profile_id": 2, "created_at": "c", "updated_at": "u", "content_id": content_id,
            "content_type": content_type, "name": f"Title {content_id}", "poster": "poster", "poster_shape": "POSTER", "background": "bg",
            "description": "text", "release_info": "2020", "imdb_rating": 7.5, "genres": ["Drama"], "addon_base_url": None, "logo": "logo",
            "added_at": 1700, "status": status, "status_updated_at": 1000, **extra}


class Server:
    def __init__(self, *rows: dict[str, Any]) -> None:
        self.rows = {(row["content_type"], row["content_id"]): row for row in rows}
        self.pushes: list[list[dict[str, Any]]] = []
        self.gets: list[int] = []
        self.pulls = 0
        self.fail = ""

    def request_json(self, method: str, path: str, *, payload: Any = None, **_: Any) -> Any:
        if self.fail and self.fail in path:
            raise NuvioServiceUnavailable("service_unavailable", status_code=503)
        if method == "GET":
            wanted = re.search(r"content_id=in\.\((.*?)\)", unquote(path)).group(1).split(",")
            self.gets.append(len(wanted))
            return [dict(row) for row in self.rows.values() if row["content_id"] in wanted]
        if path.endswith("sync_pull_library"):
            self.pulls += 1
            start = payload["p_offset"]
            return [dict(row) for row in list(self.rows.values())[start:start + payload["p_limit"]]]
        assert path.endswith("sync_push_library_items")
        self.pushes.append(payload["p_items"])
        for item in payload["p_items"]:
            row = self.rows[item["content_type"], item["content_id"]]
            keep = {} if item["status_updated_at"] > row["status_updated_at"] else {"status": row["status"], "status_updated_at": row["status_updated_at"]}
            wiped = {field: None for field in ("poster", "background", "description", "release_info", "imdb_rating", "genres")}
            row.update({**wiped, "added_at": 0, **item, **keep})
        return None


@pytest.fixture()
def nuvio(monkeypatch):
    monkeypatch.setattr(_status, "add_tmdb_ids", lambda *args: list(args[1]))

    def build(*rows: dict[str, Any]) -> tuple[Server, _status.StatusAdapter]:
        server = Server(*rows)
        module = SimpleNamespace(client=server, instance_id="default", config={"nuvio": {"profile_id": 2}})
        monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: module)
        return server, _status.StatusAdapter({})
    return build


def test_every_status_is_read_and_a_missing_one_means_planned(nuvio):
    _, adapter = nuvio(lib("tt1", status="watching"), lib("tt2", status="hold"), lib("tt3", "movie", "dropped"), lib("tmdb:4", "movie", "completed"),
                       lib("tt5", status="plantowatch"), lib("tt6", status=None), lib("tt7", status="paused"))
    records = adapter.read()
    assert {key: record.observation.status for key, record in records.items()} == {
        "series:tt1": Status.WATCHING, "series:tt2": Status.ON_HOLD, "movie:tt3": Status.DROPPED, "movie:tmdb:4": Status.COMPLETED,
        "series:tt5": Status.PLANNED, "series:tt6": Status.PLANNED, "series:tt7": None}
    assert records["series:tt7"].observation.state == ReadState.UNKNOWN
    assert records["series:tt6"].observation.watchlisted and not records["series:tt1"].observation.watchlisted
    assert records["movie:tmdb:4"].item["ids"] == {"tmdb": "4"} and records["movie:tmdb:4"].media == "movies"


def test_records_hold_no_library_metadata(nuvio):
    _, adapter = nuvio(lib("tt1"))
    record = adapter.read()["series:tt1"]
    assert record.raw == {"content_type": "series", "content_id": "tt1"}
    assert not {"poster", "description", "genres"} & set(record.item)


def test_only_tracked_titles_get_a_tmdb_lookup(nuvio, monkeypatch):
    looked_up = []
    monkeypatch.setattr(_status, "add_tmdb_ids", lambda _adapter, items, _tick, _start: looked_up.extend(item["_nuvio_content_id"] for item in items))
    nuvio(lib("tt1"), lib("tt2", status="plantowatch"), lib("tt3", status="dropped"))[1].read()
    assert looked_up == ["tt1", "tt3"]


def test_entries_without_a_usable_id_are_reported(nuvio):
    _, adapter = nuvio(lib("kitsu:1"), lib("tt2"))
    assert list(adapter.read()) == ["series:tt2"]
    assert adapter.unidentified == ["nuvio_status_missing_identity"]


def test_a_server_without_statuses_is_refused(nuvio):
    row = lib("tt1")
    del row["status"], row["status_updated_at"]
    with pytest.raises(RuntimeError, match="nuvio_status_not_supported"):
        nuvio(row)[1].read()


def test_a_failed_read_raises_and_counts_as_temporary(nuvio):
    server, adapter = nuvio(lib("tt1"))
    server.fail = "sync_pull_library"
    with pytest.raises(RuntimeError, match="nuvio_status_read_failed") as caught:
        adapter.read()
    assert _transient_read_failure(caught.value)


@pytest.mark.parametrize("code", [401, 403, 500, 503])
def test_client_errors_carry_the_http_code(monkeypatch, code):
    client = NuvioClient({}, session=SimpleNamespace(request=lambda *a, **k: SimpleNamespace(status_code=code)))
    monkeypatch.setattr(client, "access_token", lambda *a, **k: "token")
    with pytest.raises(Exception) as caught:
        client.request_json("POST", "/x", retry=False)
    assert caught.value.status_code == code


def test_a_write_keeps_every_field_and_matches_on_readback(nuvio):
    server, adapter = nuvio(lib("tt1"), lib("tt2", "movie", status_updated_at=FUTURE))
    before = {key: dict(row) for key, row in server.rows.items()}
    records = adapter.read()
    assert adapter.write_many([(records["series:tt1"], Status.ON_HOLD), (records["movie:tt2"], Status.DROPPED)]) == [None, None]
    after = adapter.read()
    assert after["series:tt1"].observation.status == Status.ON_HOLD and after["movie:tt2"].observation.status == Status.DROPPED
    for key, row in server.rows.items():
        assert {k: v for k, v in row.items() if not k.startswith("status")} == {k: v for k, v in before[key].items() if not k.startswith("status")}
        assert row["status_updated_at"] > before[key]["status_updated_at"]
    assert all(after[key].observation.protected_token == records[key].observation.protected_token for key in after)
    assert not {"id", "user_id", "profile_id", "created_at", "updated_at"} & set(server.pushes[0][0])


def test_lost_metadata_changes_the_protected_token(nuvio):
    server, adapter = nuvio(lib("tt1"))
    before = adapter.read()["series:tt1"].observation
    server.rows["series", "tt1"]["poster"] = "another"
    assert adapter.read()["series:tt1"].observation == before
    server.rows["series", "tt1"]["poster"] = None
    assert adapter.read()["series:tt1"].observation != before


def test_writes_are_sent_in_batches_of_500_with_mixed_statuses(nuvio):
    server, adapter = nuvio(*(lib(f"tmdb:{n}") for n in range(1, 1202)))
    entries = [(record, Status.DROPPED if n % 2 else Status.ON_HOLD) for n, record in enumerate(adapter.read().values())]
    assert adapter.write_many(entries) == [None] * 1201
    assert [len(items) for items in server.pushes] == [500, 500, 201]
    assert max(server.gets) == 100 and sum(server.gets) == 1201
    assert {item["status"] for item in server.pushes[0]} == {"hold", "dropped"}
    assert server.pulls == 3


def test_titles_changed_or_removed_since_the_read_are_left_alone(nuvio):
    server, adapter = nuvio(lib("tt1"), lib("tt2"), lib("tt3"))
    records = adapter.read()
    server.rows["series", "tt1"]["status"] = "completed"
    del server.rows["series", "tt2"]
    results = adapter.write_many([(record, Status.DROPPED) for record in records.values()])
    assert [type(error) for error in results] == [StatusWriteNotSent, StatusWriteNotSent, type(None)]
    assert [[item["content_id"] for item in items] for items in server.pushes] == [["tt3"]]


def test_a_movie_and_a_show_with_the_same_number_stay_apart(nuvio):
    server, adapter = nuvio(lib("tmdb:9", "movie"), lib("tmdb:9", "series"))
    adapter.write(adapter.read()["movie:tmdb:9"], Status.DROPPED)
    assert server.rows["series", "tmdb:9"]["status"] == "watching" and server.rows["movie", "tmdb:9"]["status"] == "dropped"


def test_nothing_is_sent_when_the_current_entries_cannot_be_read(nuvio):
    server, adapter = nuvio(lib("tt1"))
    record = adapter.read()["series:tt1"]
    server.fail = "library_items?"
    assert isinstance(adapter.write_many([(record, Status.DROPPED)])[0], StatusWriteNotSent)
    assert not server.pushes


def test_a_failed_push_is_an_error_and_not_retried_silently(nuvio):
    server, adapter = nuvio(lib("tt1"))
    record = adapter.read()["series:tt1"]
    server.fail = "sync_push_library_items"
    assert isinstance(adapter.write_many([(record, Status.DROPPED)])[0], NuvioServiceUnavailable)


def test_statuses_nuvio_sets_itself_are_never_written(nuvio):
    server, adapter = nuvio(lib("tt1"), lib("tt2", "movie"))
    records = adapter.read()
    entries = [(records["series:tt1"], Status.WATCHING), (records["series:tt1"], Status.COMPLETED), (records["movie:tt2"], Status.ON_HOLD)]
    assert all(isinstance(error, RuntimeError) for error in adapter.write_many(entries))
    assert not server.pushes
    media = provider_caps("nuvio")["media"]
    assert media["shows"]["writable"] == ["on_hold", "dropped"] and media["movies"]["writable"] == ["dropped"]


def test_an_interactive_review_does_not_keep_a_second_library_copy(nuvio):
    server, adapter = nuvio(lib("tt1"))
    reads = ReviewReads()
    try:
        with use_review_reads(reads, collecting=True):
            adapter.read()
            server.rows["series", "tt1"]["status"] = "dropped"
            assert adapter.read()["series:tt1"].observation.status == Status.DROPPED
    finally:
        reads.close()
