# CrossWatch test scripts
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pytest


def row_key(row: Mapping[str, Any]) -> tuple[str, str]:
    return str(row["content_id"]), str(row["content_type"])


def library_writes(client: Any) -> list[str]:
    return [name for name, _ in client.calls if name != "sync_pull_library"]


class FakeClient:
    def __init__(self, rows: list[dict[str, Any]] | None = None):
        self.rows = list(rows or [])
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def request_json(self, method: str, path: str, *, payload: Mapping[str, Any] | None = None, **_: Any) -> Any:
        body = dict(payload or {})
        name = path.rsplit("/", 1)[-1]
        self.calls.append((name, body))
        if name == "sync_pull_library":
            offset = int(body.get("p_offset") or 0)
            limit = int(body.get("p_limit") or 500)
            return self.rows[offset : offset + limit]
        if name == "sync_push_library_items":
            for entry in body.get("p_items") or []:
                row = next((row for row in self.rows if row_key(row) == row_key(entry)), None)
                if row is None:
                    self.rows.append({"status": "plantowatch", **entry})
                else:
                    row.update(entry)
            return {}
        if name == "sync_delete_library_items":
            gone = {row_key(entry) for entry in body.get("p_keys") or []}
            self.rows = [row for row in self.rows if row_key(row) not in gone]
            return {}
        raise AssertionError(f"unexpected call {name}")


class FakeAdapter:
    def __init__(self, rows: list[dict[str, Any]] | None = None):
        self.config = {"nuvio": {"base_url": "https://api.nuvio.tv", "refresh_token": "refresh", "profile_id": 1}}
        self.instance_id = "default"
        self.client = FakeClient(rows)


class NonPersistingClient(FakeClient):
    def request_json(self, method: str, path: str, *, payload: Mapping[str, Any] | None = None, **kwargs: Any) -> Any:
        name = path.rsplit("/", 1)[-1]
        if name in {"sync_push_library_items", "sync_delete_library_items"}:
            self.calls.append((name, dict(payload or {})))
            return {}
        return super().request_json(method, path, payload=payload, **kwargs)


def test_watchlist_reads_library_movies_and_series() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter(
        [
            {"content_id": "tt0137523", "content_type": "movie", "name": "Fight Club", "poster": "poster.jpg"},
            {"content_id": "tmdb:1396", "content_type": "series", "name": "Breaking Bad"},
        ]
    )

    index = _watchlist.build_index(adapter)

    assert sorted(index) == ["imdb:tt0137523", "tmdb:1396#show"]
    assert index["tmdb:1396#show"]["type"] == "show"
    assert index["imdb:tt0137523"]["_nuvio_poster"] == "poster.jpg"


def test_watchlist_add_preserves_existing_library_rows_and_verifies() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([{"content_id": "tt0137523", "content_type": "movie", "name": "Fight Club", "poster": "poster.jpg"}])

    result = _watchlist.add(adapter, [{"type": "show", "ids": {"tmdb": "1396"}, "title": "Breaking Bad", "year": 2008}])

    assert result["ok"] is True
    assert set(result["confirmed_keys"]) == {"tmdb:1396#show"}
    push = [body for name, body in adapter.client.calls if name == "sync_push_library_items"][0]
    assert [(row["content_id"], row["content_type"]) for row in push["p_items"]] == [("tmdb:1396", "series")]
    assert [row["content_id"] for row in adapter.client.rows] == ["tt0137523", "tmdb:1396"]
    assert adapter.client.rows[0]["poster"] == "poster.jpg"


def test_watchlist_add_preserves_unrecognized_library_rows() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter(
        [
            {"content_id": "kitsu:1", "content_type": "series", "name": "Cowboy Bebop"},
            {"content_id": "tmdb:550", "content_type": "movie", "name": "Fight Club"},
            {"content_id": "tmdb:550", "content_type": "channel", "name": "Other"},
        ]
    )

    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "603"}, "title": "The Matrix"}])

    assert result["confirmed_keys"] == ["tmdb:603"]
    assert [(row["content_id"], row["content_type"]) for row in adapter.client.rows] == [
        ("kitsu:1", "series"), ("tmdb:550", "movie"), ("tmdb:550", "channel"), ("tmdb:603", "movie"),
    ]


def test_watchlist_add_uses_canonical_id_for_verification() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([])

    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}, "title": "Fight Club"}])

    assert result["ok"] is True
    assert result["confirmed_keys"] == ["tmdb:550"]
    push = [body for name, body in adapter.client.calls if name == "sync_push_library_items"][0]
    assert push["p_items"][0]["content_id"] == "tmdb:550"


def test_watchlist_add_resolves_imdb_to_tmdb_content_id_when_tmdb_configured(monkeypatch: Any) -> None:
    from providers.metadata import _meta_TMDB
    from providers.sync.nuvio import _watchlist

    class FakeTmdb:
        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        def fetch(self, *, entity: str, ids: dict[str, str], locale: str | None = None, need: dict[str, bool] | None = None) -> dict[str, Any]:
            assert entity == "movie"
            assert ids in ({"imdb": "tt0137523"}, {"tmdb": "550"})
            return {"ids": {"tmdb": "550", "imdb": "tt0137523"}}

    adapter = FakeAdapter([])
    adapter.config["tmdb"] = {"api_key": "tmdb-key"}
    monkeypatch.setattr(_meta_TMDB, "TmdbProvider", FakeTmdb)
    monkeypatch.setattr(_watchlist, "_tmdb_enrichment", lambda *_args, **_kwargs: {})

    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club"}])

    assert result["ok"] is True
    assert result["confirmed_keys"] == ["imdb:tt0137523"]
    assert result["confirmed_destinations"]["imdb:tt0137523"]["key"] == "tmdb:550"
    push = [body for name, body in adapter.client.calls if name == "sync_push_library_items"][0]
    assert push["p_items"][0]["content_id"] == "tmdb:550"


def test_watchlist_add_skips_tmdb_enrichment_without_metadata_config() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([])

    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club"}])

    assert result["ok"] is True
    push = [body for name, body in adapter.client.calls if name == "sync_push_library_items"][0]
    assert "poster" not in push["p_items"][0]


def test_watchlist_unresolved_rows_carry_attempted_key() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([])
    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"trakt": "12"}, "title": "Unknown"}])

    assert result["ok"] is False
    assert result["attempted"] == 0
    assert result["unresolved_keys"] == ["trakt:12"]
    assert result["unresolved"][0]["key"] == "trakt:12"
    assert result["unresolved"][0]["canonical_key"] == "trakt:12"


def test_watchlist_add_enriches_nuvio_payload_from_configured_tmdb(monkeypatch: Any) -> None:
    from api import metaAPI
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([])
    adapter.config["tmdb"] = {"api_key": "tmdb-key"}

    def fake_get_meta(*_: Any, **__: Any) -> dict[str, Any]:
        return {
            "title": "Fight Club",
            "year": 1999,
            "overview": "A restless office worker finds a new outlet.",
            "genres": ["Drama"],
            "images": {
                "poster": [{"url": "https://image.tmdb.org/t/p/w780/poster.jpg"}],
                "backdrop": [{"url": "https://image.tmdb.org/t/p/w1280/backdrop.jpg"}],
            },
        }

    monkeypatch.setattr(metaAPI, "get_meta", fake_get_meta)

    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club"}])

    assert result["ok"] is True
    push = [body for name, body in adapter.client.calls if name == "sync_push_library_items"][0]
    row = push["p_items"][0]
    assert row["poster"] == "https://image.tmdb.org/t/p/w780/poster.jpg"
    assert row["background"] == "https://image.tmdb.org/t/p/w1280/backdrop.jpg"
    assert row["description"] == "A restless office worker finds a new outlet."
    assert row["genres"] == ["Drama"]


def test_watchlist_add_resolves_tvdb_to_tmdb_content_id_when_tmdb_configured(monkeypatch: Any) -> None:
    from providers.metadata import _meta_TMDB
    from providers.sync.nuvio import _watchlist

    class FakeTmdb:
        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        def fetch(self, *, entity: str, ids: dict[str, str], locale: str | None = None, need: dict[str, bool] | None = None) -> dict[str, Any]:
            assert entity == "tv"
            assert ids in ({"tvdb": "355567"}, {"tmdb": "69478"})
            return {"ids": {"tmdb": "69478", "tvdb": "355567"}}

    adapter = FakeAdapter([])
    adapter.config["tmdb"] = {"api_key": "tmdb-key"}
    monkeypatch.setattr(_meta_TMDB, "TmdbProvider", FakeTmdb)
    monkeypatch.setattr(_watchlist, "_tmdb_enrichment", lambda *_args, **_kwargs: {})

    result = _watchlist.add(adapter, [{"type": "show", "ids": {"tvdb": "355567"}, "title": "The Boys"}])

    assert result["ok"] is True
    assert result["confirmed_keys"] == ["tvdb:355567"]
    push = [body for name, body in adapter.client.calls if name == "sync_push_library_items"][0]
    assert push["p_items"][0]["content_id"] == "tmdb:69478"
    assert push["p_items"][0]["content_type"] == "series"


def test_watchlist_read_enriches_tmdb_rows_with_external_ids(monkeypatch: Any) -> None:
    from providers.metadata import _meta_TMDB
    from providers.sync.nuvio import _watchlist

    class FakeTmdb:
        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        def fetch(self, *, entity: str, ids: dict[str, str], locale: str | None = None, need: dict[str, bool] | None = None) -> dict[str, Any]:
            assert entity == "movie"
            assert ids == {"tmdb": "550"}
            return {"ids": {"tmdb": "550", "imdb": "tt0137523"}}

    adapter = FakeAdapter([{"content_id": "tmdb:550", "content_type": "movie", "name": "Fight Club"}])
    adapter.config["tmdb"] = {"api_key": "tmdb-key"}
    monkeypatch.setattr(_meta_TMDB, "TmdbProvider", FakeTmdb)

    item = _watchlist.build_index(adapter)["tmdb:550"]

    assert item["ids"] == {"tmdb": "550", "imdb": "tt0137523"}


def test_watchlist_remove_deletes_only_the_removed_item() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter(
        [
            {"content_id": "tt0137523", "content_type": "movie", "name": "Fight Club"},
            {"content_id": "tmdb:1396", "content_type": "series", "name": "Breaking Bad"},
        ]
    )

    result = _watchlist.remove(adapter, [{"type": "movie", "ids": {"imdb": "tt0137523"}}])

    assert result["ok"] is True
    assert result["confirmed_keys"] == ["imdb:tt0137523"]
    delete = [body for name, body in adapter.client.calls if name == "sync_delete_library_items"][0]
    assert delete == {"p_profile_id": 1, "p_keys": [{"content_id": "tt0137523", "content_type": "movie"}]}
    assert [row["content_id"] for row in adapter.client.rows] == ["tmdb:1396"]


def test_watchlist_failed_verification_reports_numeric_errors() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([])
    adapter.client = NonPersistingClient([])

    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}}])

    assert result["ok"] is False
    assert result["errors"] == 1


@pytest.mark.parametrize("content_type,item_type", [("movie", "movie"), ("series", "show"), ("series", "tv")])
@pytest.mark.parametrize("dry_run", [False, True])
def test_watchlist_remove_matches_stored_imdb_row(content_type: str, item_type: str, dry_run: bool) -> None:
    from providers.sync.nuvio import _watchlist

    rows = [
        {"content_id": "tt0120791", "content_type": content_type, "name": "Example"},
        {"content_id": "tmdb:999", "content_type": "movie", "name": "Keep", "poster": "keep.jpg"},
    ]
    adapter = FakeAdapter(rows)
    item = {"type": item_type, "ids": {"tmdb": "6435", "imdb": "tt0120791"}}

    result = _watchlist.remove(adapter, [item], dry_run=dry_run)

    assert result["ok"] is True
    assert result["count"] == result["attempted"] == 1
    assert result["skipped"] == 0
    if dry_run:
        assert adapter.client.rows == rows
        assert not library_writes(adapter.client)
        assert result["confirmed_keys"] == []
    else:
        expected_key = "tmdb:6435" if item_type == "movie" else "tmdb:6435#show"
        assert result["confirmed_keys"] == [expected_key]
        assert len(adapter.client.rows) == 1
        assert adapter.client.rows[0]["content_id"] == "tmdb:999"
        assert adapter.client.rows[0]["poster"] == "keep.jpg"
        again = _watchlist.remove(adapter, [item])
        assert again["attempted"] == 0
        assert again["results"][0]["reason"] == "already_absent"


def test_watchlist_remove_keeps_imdb_identity_with_metadata_configured(monkeypatch: Any) -> None:
    from providers.metadata import _meta_TMDB
    from providers.sync.nuvio import _watchlist

    class FakeTmdb:
        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        def fetch(self, **_: Any) -> dict[str, Any]:
            return {"ids": {"tmdb": "6435", "imdb": "tt0120791"}}

    adapter = FakeAdapter([{"content_id": "tt0120791", "content_type": "movie", "name": "Example"}])
    adapter.config["tmdb"] = {"api_key": "tmdb-key"}
    monkeypatch.setattr(_meta_TMDB, "TmdbProvider", FakeTmdb)

    result = _watchlist.remove(adapter, [{"type": "movie", "ids": {"imdb": "tt0120791"}}])

    assert result["confirmed_keys"] == ["imdb:tt0120791"]
    assert adapter.client.rows == []


@pytest.mark.parametrize("status", ["watching", "plantowatch"])
@pytest.mark.parametrize(("content_type", "item_type"), [("series", "show"), ("movie", "movie")])
def test_watchlist_add_finds_an_imdb_row_from_a_tmdb_only_item(monkeypatch: Any, status: str, content_type: str, item_type: str) -> None:
    from providers.metadata import _meta_TMDB
    from providers.sync.nuvio import _watchlist

    class FakeTmdb:
        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        def fetch(self, **_: Any) -> dict[str, Any]:
            return {"ids": {"tmdb": "6435", "imdb": "tt0120791"}}

    adapter = FakeAdapter([{"content_id": "tt0120791", "content_type": content_type, "name": "Example", "status": status}])
    adapter.config["tmdb"] = {"api_key": "tmdb-key"}
    monkeypatch.setattr(_meta_TMDB, "TmdbProvider", FakeTmdb)
    monkeypatch.setattr(_watchlist, "_tmdb_enrichment", lambda *_args, **_kwargs: {})

    result = _watchlist.add(adapter, [{"type": item_type, "ids": {"tmdb": "6435"}, "title": "Example"}])

    assert [row["content_id"] for row in adapter.client.rows] == ["tt0120791"]
    assert [row["reason"] for row in result["unresolved"]] == (["nuvio_other_library_status"] if status == "watching" else [])


@pytest.mark.parametrize("native", [False, True])
def test_watchlist_remove_does_not_guess_between_alias_rows(native: bool) -> None:
    from providers.sync.nuvio import _watchlist

    rows = [
        {"content_id": "tmdb:6435", "content_type": "movie", "name": "TMDb row"},
        {"content_id": "tt0120791", "content_type": "movie", "name": "IMDb row"},
    ]
    adapter = FakeAdapter(rows)
    item = {"type": "movie", "ids": {"tmdb": "6435", "imdb": "tt0120791"}}
    if native:
        item["_nuvio_content_id"] = "tt0120791"

    result = _watchlist.remove(adapter, [item])

    if native:
        assert result["confirmed_keys"] == ["tmdb:6435"]
        assert [row["content_id"] for row in adapter.client.rows] == ["tmdb:6435"]
    else:
        assert result["ok"] is False
        assert result["attempted"] == result["skipped"] == 0
        assert result["unresolved_keys"] == ["tmdb:6435"]
        assert result["unresolved"][0]["reason"] == "nuvio_id_ambiguous"
        assert adapter.client.rows == rows
        assert not library_writes(adapter.client)


@pytest.mark.parametrize("same_id", [False, True])
def test_watchlist_remove_preserves_other_media_types(same_id: bool) -> None:
    from providers.sync.nuvio import _watchlist

    rows = [{"content_id": "tmdb:6435", "content_type": "series", "name": "Keep show"}]
    if same_id:
        rows.insert(0, {"content_id": "tmdb:6435", "content_type": "movie", "name": "Remove movie"})
    adapter = FakeAdapter(rows)

    result = _watchlist.remove(adapter, [{"type": "movie", "ids": {"tmdb": "6435"}}])

    assert result["count"] == int(same_id)
    assert len(adapter.client.rows) == 1
    assert adapter.client.rows[0]["content_type"] == "series"
    assert adapter.client.rows[0]["name"] == "Keep show"


def test_watchlist_remove_preserves_unrecognized_library_rows() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([
        {"content_id": "tt0120791", "content_type": "movie", "name": "Remove"},
        {"content_id": "addon:custom", "content_type": "series", "name": "Keep", "poster": "custom.jpg"},
    ])

    result = _watchlist.remove(adapter, [{"type": "movie", "ids": {"imdb": "tt0120791"}}])

    assert result["count"] == 1
    assert len(adapter.client.rows) == 1
    assert adapter.client.rows[0]["content_id"] == "addon:custom"
    assert adapter.client.rows[0]["poster"] == "custom.jpg"


def test_watchlist_remove_verifies_the_matched_alias() -> None:
    from providers.sync.nuvio import _watchlist

    rows = [{"content_id": "tt0120791", "content_type": "movie", "name": "Example"}]
    adapter = FakeAdapter(rows)
    adapter.client = NonPersistingClient(rows)

    result = _watchlist.remove(adapter, [{"type": "movie", "ids": {"tmdb": "6435", "imdb": "tt0120791"}}])

    assert result["ok"] is False
    assert result["attempted"] == 1
    assert result["count"] == 0
    assert result["confirmed_keys"] == []
    assert result["errors"] == 1
    assert result["unresolved"][0]["reason"] == "nuvio_library_verification_failed"


def test_watchlist_remove_does_not_match_title_and_year() -> None:
    from providers.sync.nuvio import _watchlist

    rows = [{"content_id": "tt0120791", "content_type": "movie", "name": "Example", "release_info": "1998"}]
    adapter = FakeAdapter(rows)

    result = _watchlist.remove(adapter, [{"type": "movie", "title": "Example", "year": 1998}])

    assert result["ok"] is False
    assert result["unresolved"][0]["reason"] == "nuvio_id_missing"
    assert adapter.client.rows == rows
    assert not library_writes(adapter.client)


@pytest.mark.parametrize("requested_ids", [{"imdb": "tt0120791"}, {"tvdb": "1946"}])
def test_watchlist_remove_resolves_to_existing_tmdb_row(monkeypatch: Any, requested_ids: dict[str, str]) -> None:
    from providers.metadata import _meta_TMDB
    from providers.sync.nuvio import _watchlist

    class FakeTmdb:
        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        def fetch(self, **_: Any) -> dict[str, Any]:
            return {"ids": {"tmdb": "6435"}}

    adapter = FakeAdapter([{"content_id": "tmdb:6435", "content_type": "movie", "name": "Example"}])
    adapter.config["tmdb"] = {"api_key": "tmdb-key"}
    monkeypatch.setattr(_meta_TMDB, "TmdbProvider", FakeTmdb)

    result = _watchlist.remove(adapter, [{"type": "movie", "ids": requested_ids}])

    assert result["count"] == 1
    assert result["confirmed_keys"] == [f"{name}:{value}" for name, value in requested_ids.items()]
    assert adapter.client.rows == []


def test_watchlist_remove_rejects_conflicting_external_ids(monkeypatch: Any) -> None:
    from providers.metadata import _meta_TMDB
    from providers.sync.nuvio import _watchlist

    class FakeTmdb:
        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        def fetch(self, **_: Any) -> dict[str, Any]:
            return {"ids": {"tmdb": "6435", "imdb": "tt0120791"}}

    rows = [{"content_id": "tmdb:6435", "content_type": "movie", "name": "Example"}]
    adapter = FakeAdapter(rows)
    adapter.config["tmdb"] = {"api_key": "tmdb-key"}
    monkeypatch.setattr(_meta_TMDB, "TmdbProvider", FakeTmdb)

    result = _watchlist.remove(adapter, [{"type": "movie", "ids": {"tmdb": "6435", "imdb": "tt9999999"}}])

    assert result["ok"] is False
    assert result["attempted"] == result["skipped"] == 0
    assert result["unresolved"][0]["reason"] == "nuvio_id_conflict"
    assert adapter.client.rows == rows
    assert not library_writes(adapter.client)


def test_watchlist_remove_batch_does_not_count_aliases_twice() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([
        {"content_id": "tt0120791", "content_type": "movie", "name": "First"},
        {"content_id": "tmdb:999", "content_type": "movie", "name": "Second"},
    ])
    items = [
        {"type": "movie", "ids": {"tmdb": "6435", "imdb": "tt0120791"}},
        {"type": "movie", "ids": {"imdb": "tt0120791"}},
        {"type": "movie", "ids": {"tmdb": "999"}},
    ]

    result = _watchlist.remove(adapter, items)

    assert result["ok"] is True
    assert result["count"] == result["attempted"] == 2
    assert result["skipped"] == 1
    assert result["confirmed_keys"] == ["tmdb:6435", "tmdb:999"]
    assert adapter.client.rows == []
    assert library_writes(adapter.client) == ["sync_delete_library_items"]


def test_watchlist_counts_only_plan_to_watch_rows() -> None:
    from providers.sync.nuvio import _watchlist

    statuses = [None, "", "plantowatch", "watching", "completed", "hold", "dropped"]
    adapter = FakeAdapter([{"content_id": f"tmdb:{n}", "content_type": "movie", "name": "Title", "status": status} for n, status in enumerate(statuses, 1)])

    assert sorted(_watchlist.build_index(adapter)) == ["tmdb:1", "tmdb:2", "tmdb:3"]


def test_watchlist_leaves_titles_with_another_status_alone() -> None:
    from providers.sync.nuvio import _watchlist

    rows = [{"content_id": "tt0137523", "content_type": "movie", "name": "Fight Club", "status": "completed"}]
    adapter = FakeAdapter(rows)
    item = {"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}, "title": "Fight Club"}

    added = _watchlist.add(adapter, [item])
    removed = _watchlist.remove(adapter, [item])

    assert [row["reason"] for row in added["unresolved"]] == ["nuvio_other_library_status"]
    assert removed["results"][0]["reason"] == "already_absent"
    assert adapter.client.rows == rows
    assert not library_writes(adapter.client)


def test_watchlist_add_uses_the_existing_imdb_row() -> None:
    from providers.sync.nuvio import _watchlist

    adapter = FakeAdapter([{"content_id": "tt0137523", "content_type": "movie", "name": "Fight Club", "logo": "logo.png", "release_info": "1999"}])

    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}, "title": "Fight Club", "year": 1999}])

    assert result["confirmed_keys"] == ["tmdb:550"]
    assert result["confirmed_destinations"]["tmdb:550"]["key"] == "imdb:tt0137523"
    assert result["confirmed_destinations"]["tmdb:550"]["status"] == "existing"
    assert [row["content_id"] for row in adapter.client.rows] == ["tt0137523"]
    assert not library_writes(adapter.client)


def test_watchlist_writes_keep_rows_added_after_the_read() -> None:
    from providers.sync.nuvio import _watchlist

    class RacingClient(FakeClient):
        def request_json(self, method: str, path: str, **kwargs: Any) -> Any:
            if "sync_pull_library" not in path and not any(row["content_id"] == "tmdb:9" for row in self.rows):
                self.rows.append({"content_id": "tmdb:9", "content_type": "movie", "name": "Added in the app"})
            return super().request_json(method, path, **kwargs)

    adapter = FakeAdapter()
    adapter.client = RacingClient([{"content_id": "tmdb:1", "content_type": "movie", "name": "First"}])
    assert _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "2"}, "title": "Second"}])["ok"]
    adapter.client.rows = [row for row in adapter.client.rows if row["content_id"] != "tmdb:9"]
    assert _watchlist.remove(adapter, [{"type": "movie", "ids": {"tmdb": "1"}}])["ok"]

    assert sorted(row["content_id"] for row in adapter.client.rows) == ["tmdb:2", "tmdb:9"]


def test_watchlist_sends_large_changes_in_batches_and_reports_the_failed_one() -> None:
    from providers.sync.nuvio import _watchlist

    class FailingClient(FakeClient):
        def request_json(self, method: str, path: str, *, payload: Mapping[str, Any] | None = None, **kwargs: Any) -> Any:
            entries = (payload or {}).get("p_items") or (payload or {}).get("p_keys") or []
            if any(entry["content_id"] == "tmdb:501" for entry in entries):
                self.calls.append((path.rsplit("/", 1)[-1], dict(payload or {})))
                raise RuntimeError("failed")
            return super().request_json(method, path, payload=payload, **kwargs)

    adapter = FakeAdapter()
    adapter.client = FailingClient()
    items = [{"type": "movie", "ids": {"tmdb": str(n)}, "title": "Title"} for n in range(1, 521)]

    result = _watchlist.add(adapter, [*items, items[0]])

    assert [len(body["p_items"]) for name, body in adapter.client.calls if name == "sync_push_library_items"] == [500, 20]
    assert len(result["confirmed_keys"]) == len(adapter.client.rows) == 500
    assert {row["reason"] for row in result["unresolved"]} == {"nuvio_library_write_failed"}
    assert len(result["unresolved_keys"]) == 20
