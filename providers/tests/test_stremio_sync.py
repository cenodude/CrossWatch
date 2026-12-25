from __future__ import annotations

import copy
from typing import Any

import pytest

from providers.sync import _mod_STREMIO as mod
from providers.sync.stremio import _common, _history, _progress, _ratings, _watchlist


@pytest.fixture(autouse=True)
def _isolated_cinemeta_cache(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_common, "cinemeta_cache_dir", lambda: tmp_path / "cinemeta")


class FakeClient:
    def __init__(self, records: list[dict[str, Any]]):
        self.records = {str(row["_id"]): copy.deepcopy(row) for row in records}
        self.puts: list[list[dict[str, Any]]] = []

    def request_json(self, path: str, payload: dict[str, Any] | None = None, **_kwargs: Any) -> dict[str, Any]:
        payload = dict(payload or {})
        if path == "datastoreGet":
            if payload.get("all"):
                return {"result": list(copy.deepcopy(list(self.records.values())))}
            ids = [str(x) for x in payload.get("ids") or []]
            return {"result": [copy.deepcopy(self.records[x]) for x in ids if x in self.records]}
        if path == "datastoreMeta":
            return {"result": [{"_id": key, "_mtime": value.get("_mtime")} for key, value in self.records.items()]}
        if path == "datastorePut":
            changes = [copy.deepcopy(row) for row in payload.get("changes") or []]
            self.puts.append(changes)
            for row in changes:
                self.records[str(row["_id"])] = row
            return {"result": {"success": True}}
        raise AssertionError(path)


class FakeAdapter:
    def __init__(self, records: list[dict[str, Any]]):
        self.client = FakeClient(records)


class FakeResponse:
    def __init__(self, status_code: int = 200, text: str = "", payload: dict[str, Any] | None = None):
        self.status_code = status_code
        self.text = text
        self.payload = payload if payload is not None else {}

    def json(self) -> dict[str, Any]:
        return dict(self.payload)


class FakeLikesSession:
    def __init__(self):
        self.remote: dict[tuple[str, str], str | None] = {}
        self.gets: list[dict[str, Any]] = []
        self.posts: list[dict[str, Any]] = []

    def get(self, url: str, **kwargs: Any) -> FakeResponse:
        self.gets.append({"url": url, **kwargs})
        params = kwargs.get("params") or {}
        key = (str(params.get("mediaId") or ""), str(params.get("mediaType") or ""))
        return FakeResponse(payload={"status": self.remote.get(key)})

    def post(self, url: str, **kwargs: Any) -> FakeResponse:
        self.posts.append({"url": url, **kwargs})
        payload = kwargs.get("json") or {}
        key = (str(payload.get("mediaId") or ""), str(payload.get("mediaType") or ""))
        self.remote[key] = payload.get("status")
        return FakeResponse()


class FakeLikesClient:
    def __init__(self):
        self.session = FakeLikesSession()

    def auth_key(self) -> str:
        return "auth"


class FakeLikesAdapter:
    def __init__(self, config: dict[str, Any] | None = None):
        self.client = FakeLikesClient()
        self.config = config or {}
        self.instance_id = "default"


def movie_record(**extra: Any) -> dict[str, Any]:
    row = {
        "_id": "tt0137523",
        "type": "movie",
        "name": "Fight Club",
        "poster": "https://image.example/fight-club.jpg",
        "_mtime": 1_785_441_200_000,
        "state": {
            "lastWatched": 1_785_441_100_000,
            "timesWatched": 1,
            "flaggedWatched": 1,
            "timeOffset": 0,
            "duration": 8_400_000,
        },
    }
    row.update(extra)
    return row


def series_record(watched: str = "") -> dict[str, Any]:
    return {
        "_id": "tt0903747",
        "type": "series",
        "name": "Breaking Bad",
        "poster": "https://image.example/breaking-bad.jpg",
        "_mtime": 1_785_441_200_000,
        "state": {
            "watched": watched,
            "lastWatched": 1_785_441_100_000,
            "timesWatched": 7,
            "flaggedWatched": 1,
            "timeOffset": 0,
            "duration": 0,
            "video_id": None,
            "season": None,
            "episode": None,
        },
    }


def bb_videos() -> list[dict[str, Any]]:
    return [{"id": f"tt0903747:1:{episode}", "season": 1, "episode": episode, "title": f"Episode {episode}"} for episode in range(1, 8)]


def test_parse_watched_movie_record() -> None:
    item = _history.parse_movie_history_record(movie_record())

    assert item is not None
    assert item["watched"] is True
    assert item["ids"] == {"imdb": "tt0137523"}
    assert item["poster"] == "https://image.example/fight-club.jpg"


def test_history_read_indexes_native_tmdb_movie_id() -> None:
    adapter = FakeAdapter([movie_record(_id="tmdb:550")])

    index = _history.build_index(adapter)

    assert set(index) == {"tmdb:550"}
    assert index["tmdb:550"]["ids"] == {"tmdb": "550"}
    assert adapter._stremio_read_drops["history"] == []


def test_history_read_enriches_native_tmdb_movie_id_when_tmdb_provider_available(monkeypatch) -> None:
    class Provider:
        def fetch(self, **_kwargs: Any) -> dict[str, Any]:
            return {"ids": {"tmdb": "550", "imdb": "tt0137523"}, "images": {}}

    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: Provider())
    adapter = FakeAdapter([movie_record(_id="tmdb:550")])

    index = _history.build_index(adapter)

    assert set(index) == {"tmdb:550"}
    assert index["tmdb:550"]["ids"] == {"tmdb": "550", "imdb": "tt0137523"}


def test_parse_unwatched_movie_record() -> None:
    item = _history.parse_movie_history_record(movie_record(state={"lastWatched": None, "timesWatched": 0, "flaggedWatched": 0}))

    assert item is not None
    assert item["watched"] is False


def test_decode_breaking_bad_watched_value_as_s01e01() -> None:
    watched = _history.decode_watched_episodes("tt0903747:1:1:6:eJxTYIACAAEpACE=", [row["id"] for row in bb_videos()])

    assert watched == {"tt0903747:1:1"}


def test_mark_s01e02_watched_preserves_s01e01() -> None:
    video_ids = [row["id"] for row in bb_videos()]
    updated = _history.set_episode_watched_value("tt0903747:1:1:6:eJxTYIACAAEpACE=", video_ids, "tt0903747:1:2", True)

    assert _history.decode_watched_episodes(updated, video_ids) == {"tt0903747:1:1", "tt0903747:1:2"}


def test_mark_s01e01_unwatched_preserves_other_episodes() -> None:
    video_ids = [row["id"] for row in bb_videos()]
    both = _history.set_episode_watched_value("tt0903747:1:1:6:eJxTYIACAAEpACE=", video_ids, "tt0903747:1:2", True)
    updated = _history.set_episode_watched_value(both, video_ids, "tt0903747:1:1", False)

    assert _history.decode_watched_episodes(updated, video_ids) == {"tt0903747:1:2"}


def test_episode_history_read_uses_show_level_watched_date(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeAdapter([series_record("tt0903747:1:1:6:eJxTYIACAAEpACE=")])

    index = _history.build_index(adapter)
    item = index["imdb:tt0903747#s01e01"]

    assert item["watched"] is True
    assert item["watched_at"] == "2026-07-30T19:51:40Z"
    assert item["_stremio_watched_at_source"] == "show_last_watched"
    assert "_stremio_watched_at_fallback" not in item


def test_episode_history_read_preserves_previous_synthetic_date(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeAdapter([series_record("tt0903747:1:1:6:eJxTYIACAAEpACE=")])
    adapter._stremio_history_baseline = {
        "imdb:tt0903747#s01e01": {
            "type": "episode",
            "show_ids": {"imdb": "tt0903747"},
            "ids": {"imdb": "tt0903747"},
            "season": 1,
            "episode": 1,
            "watched": True,
            "watched_at": "2026-01-01T00:00:00Z",
        }
    }

    index = _history.build_index(adapter)
    item = index["imdb:tt0903747#s01e01"]

    assert item["watched"] is True
    assert item["watched_at"] == "2026-01-01T00:00:00Z"
    assert item["_stremio_watched_at_source"] == "stored_episode_estimate"


def test_episode_history_read_matches_previous_event_key_baseline(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeAdapter([series_record("tt0903747:1:1:6:eJxTYIACAAEpACE=")])
    adapter._stremio_history_baseline = {
        "imdb:tt0903747#s01e01@1760000000": {
            "type": "episode",
            "show_ids": {"imdb": "tt0903747"},
            "ids": {"imdb": "tt0903747"},
            "season": 1,
            "episode": 1,
            "watched": True,
            "watched_at": "2026-02-02T03:04:05Z",
        }
    }

    index = _history.build_index(adapter)

    assert index["imdb:tt0903747#s01e01"]["watched_at"] == "2026-02-02T03:04:05Z"
    assert index["imdb:tt0903747#s01e01"]["_stremio_watched_at_source"] == "stored_episode_estimate"


def test_episode_history_read_preserves_previous_date_across_id_enrichment(monkeypatch) -> None:
    videos = [{"id": "tmdb:1396:1:1", "season": 1, "episode": 1, "title": "Pilot"}]
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(videos))
    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: title_provider("Breaking Bad"))
    adapter = FakeAdapter([series_record(watched_value(videos, {"tmdb:1396:1:1"})) | {"_id": "tmdb:1396"}])
    adapter._stremio_history_baseline = {
        "imdb:tt0903747#s01e01": {
            "type": "episode",
            "show_ids": {"imdb": "tt0903747", "tmdb": "1396"},
            "ids": {"imdb": "tt0903747", "tmdb": "1396"},
            "season": 1,
            "episode": 1,
            "watched": True,
            "watched_at": "2026-03-03T04:05:06Z",
        }
    }

    index = _history.build_index(adapter)

    assert index["tmdb:1396#s01e01"]["watched_at"] == "2026-03-03T04:05:06Z"
    assert index["tmdb:1396#s01e01"]["_stremio_watched_at_source"] == "stored_episode_estimate"


def test_episode_history_read_falls_back_to_show_mtime(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeAdapter(
        [
            series_record("tt0903747:1:1:6:eJxTYIACAAEpACE=")
            | {"state": {"watched": "tt0903747:1:1:6:eJxTYIACAAEpACE="}, "_mtime": 1_785_441_200_000}
        ]
    )

    index = _history.build_index(adapter)
    item = index["imdb:tt0903747#s01e01"]

    assert item["watched_at"] == "2026-07-30T19:53:20Z"
    assert item["_stremio_watched_at_source"] == "show_record_mtime"
    assert "_stremio_watched_at_fallback" not in item


def test_episode_history_read_marks_unknown_watched_date_when_show_timestamp_missing(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeAdapter(
        [
            series_record("tt0903747:1:1:6:eJxTYIACAAEpACE=")
            | {"_mtime": None, "state": {"watched": "tt0903747:1:1:6:eJxTYIACAAEpACE="}}
        ]
    )

    index = _history.build_index(adapter)
    item = index["imdb:tt0903747#s01e01"]

    assert item["watched"] is True
    assert item["watched_at"] == "1970-01-01T00:00:01Z"
    assert item["_stremio_watched_at_fallback"] == "unknown_episode_watch_time"


def native_orders(*orders: list[dict[str, Any]]):
    return lambda _adapter, _record, *_args, **_: (list(orders), True)


def watched_value(videos: list[dict[str, Any]], watched_ids: set[str]) -> str:
    video_ids = [str(v["id"]) for v in videos]
    return _history.serialize_watched_bits([vid in watched_ids for vid in video_ids], video_ids)


def title_provider(title: str):
    class Provider:
        def fetch(self, **_kwargs: Any) -> dict[str, Any]:
            return {"title": title, "ids": {"tmdb": "1396"}, "images": {}}

    return Provider()


def test_history_read_indexes_native_tmdb_series_when_episode_order_available(monkeypatch) -> None:
    videos = [{"id": "tmdb:1396:1:1", "season": 1, "episode": 1, "title": "Pilot"}]
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(videos))
    adapter = FakeAdapter([series_record(watched_value(videos, {"tmdb:1396:1:1"})) | {"_id": "tmdb:1396"}])

    index = _history.build_index(adapter)

    assert set(index) == {"tmdb:1396#s01e01"}
    assert index["tmdb:1396#s01e01"]["show_ids"] == {"tmdb": "1396"}
    assert index["tmdb:1396#s01e01"]["watched_at"] == "2026-07-30T19:51:40Z"
    assert index["tmdb:1396#s01e01"]["_stremio_watched_at_source"] == "show_last_watched"
    assert adapter._stremio_read_drops["history"] == []


def test_history_read_decodes_tmdb_record_with_cinemeta_anchor(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    watched = watched_value(bb_videos(), {"tt0903747:1:1"})
    adapter = FakeAdapter([series_record(watched) | {"_id": "tmdb:1396"}])

    index = _history.build_index(adapter)

    assert set(index) == {"tmdb:1396#s01e01"}
    item = index["tmdb:1396#s01e01"]
    assert item["show_ids"] == {"tmdb": "1396"}
    assert item["_stremio_video_id"] == "tt0903747:1:1"
    assert adapter._stremio_read_drops["history"] == []


def test_history_read_keeps_trakt_anchored_tmdb_record_unresolved() -> None:
    videos = [{"id": "trakt:123:1:1"}]
    adapter = FakeAdapter([series_record(watched_value(videos, {"trakt:123:1:1"})) | {"_id": "tmdb:1396"}])

    assert _history.build_index(adapter) == {}

    drops = adapter._stremio_read_drops["history"]
    assert drops[0]["reason"] == "native_episode_namespace_unsupported"


def test_history_read_indexes_bare_numeric_series_once_tmdb_confirms_the_title(monkeypatch) -> None:
    videos = [{"id": "1396:1:1", "season": 1, "episode": 1, "title": "Pilot"}]
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(videos))
    monkeypatch.setattr(_common, "tmdb_metadata_provider", lambda _adapter: title_provider("Breaking Bad"))
    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: title_provider("Breaking Bad"))
    adapter = FakeAdapter([series_record(watched_value(videos, {"1396:1:1"})) | {"_id": "1396"}])

    index = _history.build_index(adapter)

    assert set(index) == {"tmdb:1396#s01e01"}
    assert index["tmdb:1396#s01e01"]["_stremio_record_id"] == "1396"


def test_history_read_drops_bare_numeric_id_when_tmdb_resolves_a_different_title(monkeypatch) -> None:
    monkeypatch.setattr(_common, "tmdb_metadata_provider", lambda _adapter: title_provider("Some Other Show"))
    adapter = FakeAdapter([series_record(watched_value(bb_videos(), {"tt0903747:1:1"}).replace("tt0903747", "1396")) | {"_id": "1396"}])

    assert _history.build_index(adapter) == {}

    drops = adapter._stremio_read_drops["history"]
    assert drops[0]["reason"] == "bare_numeric_id_mismatch"
    assert drops[0]["namespace"] == "tmdb_bare"


def test_history_read_drops_bare_numeric_id_without_a_tmdb_key() -> None:
    adapter = FakeAdapter([series_record(watched_value(bb_videos(), {"tt0903747:1:1"}).replace("tt0903747", "1396")) | {"_id": "1396"}])

    assert _history.build_index(adapter) == {}

    drops = adapter._stremio_read_drops["history"]
    assert drops[0]["reason"] == "bare_numeric_id_unverified"
    assert drops[0]["requires_id"] == "tmdb_api_key"


def test_history_read_reports_reconstructed_order_that_disagrees_with_the_anchor(monkeypatch) -> None:
    shifted = [
        {"id": "tmdb:1396:1:1", "season": 1, "episode": 1, "title": "Pilot"},
        {"id": "tmdb:1396:1:2", "season": 1, "episode": 2, "title": "Cat"},
    ]
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(shifted))
    adapter = FakeAdapter([series_record(watched_value(bb_videos(), {"tt0903747:1:6"}).replace("tt0903747", "tmdb:1396")) | {"_id": "tmdb:1396"}])

    assert _history.build_index(adapter) == {}

    drops = adapter._stremio_read_drops["history"]
    assert drops[0]["reason"] == "native_episode_order_unverified"


def test_history_read_prefers_the_candidate_order_the_anchor_agrees_with(monkeypatch) -> None:
    aired = [{"id": "tmdb:1396:1:1", "season": 1, "episode": 1, "title": "Pilot"}]
    with_specials = [{"id": "tmdb:1396:0:1", "season": 0, "episode": 1, "title": "Special"}] + aired
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(aired, with_specials))
    adapter = FakeAdapter([series_record(watched_value(with_specials, {"tmdb:1396:1:1"})) | {"_id": "tmdb:1396"}])

    index = _history.build_index(adapter)

    assert set(index) == {"tmdb:1396#s01e01"}


def test_history_read_keeps_watched_season_zero_specials(monkeypatch) -> None:
    aired = [{"id": "tmdb:1396:1:1", "season": 1, "episode": 1, "title": "Pilot"}]
    with_specials = [{"id": "tmdb:1396:0:1", "season": 0, "episode": 1, "title": "Special"}] + aired
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(aired, with_specials))
    adapter = FakeAdapter([series_record(watched_value(with_specials, {"tmdb:1396:0:1", "tmdb:1396:1:1"})) | {"_id": "tmdb:1396"}])

    index = _history.build_index(adapter)

    assert set(index) == {"tmdb:1396#s00e01", "tmdb:1396#s01e01"}
    assert index["tmdb:1396#s00e01"]["season"] == 0


def test_history_read_reports_cinemeta_anchor_that_is_not_in_the_video_list(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeAdapter([series_record(watched_value([{"id": "tt0903747:9:9"}], {"tt0903747:9:9"}))])

    assert _history.build_index(adapter) == {}

    drops = adapter._stremio_read_drops["history"]
    assert drops[0]["reason"] == "watched_anchor_unmatched"


def test_tmdb_native_video_orders_builds_aired_and_specials_candidates(monkeypatch) -> None:
    class Provider:
        def fetch(self, **_kwargs: Any) -> dict[str, Any]:
            return {"title": "Breaking Bad", "ids": {"tmdb": "1396"}, "detail": {"number_of_seasons": 2}}

        def _get(self, url: str, _params: dict[str, Any] | None = None) -> dict[str, Any]:
            season = int(url.rsplit("/", 1)[-1])
            if season == 0:
                return {"episodes": [{"episode_number": 1, "name": "Special"}]}
            return {"episodes": [{"episode_number": n, "name": f"S{season}E{n}"} for n in (1, 2)]}

    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: Provider())
    adapter = FakeAdapter([])

    orders = _history.tmdb_native_video_orders(adapter, "1396", video_prefix="tmdb:1396")

    assert [v["id"] for v in orders[0]] == ["tmdb:1396:1:1", "tmdb:1396:1:2", "tmdb:1396:2:1", "tmdb:1396:2:2"]
    assert [v["id"] for v in orders[1]][0] == "tmdb:1396:0:1"
    assert _history.tmdb_native_video_orders(adapter, "1396", video_prefix="tmdb:1396") is orders


def test_history_read_resolves_a_tvdb_keyed_series_through_tmdb(monkeypatch) -> None:
    class Provider:
        def fetch(self, *, ids: dict[str, Any], **_kwargs: Any) -> dict[str, Any]:
            assert ids.get("tvdb") == "81189" or ids.get("tmdb") == "1396"
            return {"title": "Breaking Bad", "ids": {"tmdb": "1396"}, "detail": {"number_of_seasons": 1}}

        def _get(self, url: str, _params: dict[str, Any] | None = None) -> dict[str, Any]:
            if url.endswith("/0"):
                return {}
            return {"episodes": [{"episode_number": 1, "name": "Pilot"}]}

    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: Provider())
    videos = [{"id": "tvdb:81189:1:1"}]
    adapter = FakeAdapter([series_record(watched_value(videos, {"tvdb:81189:1:1"})) | {"_id": "tvdb:81189"}])

    index = _history.build_index(adapter)

    assert set(index) == {"tvdb:81189#s01e01"}


def test_history_read_does_not_guess_an_episode_order_for_anime_namespaces(monkeypatch) -> None:
    class Provider:
        def fetch(self, **_kwargs: Any) -> dict[str, Any]:
            raise AssertionError("kitsu ids must not reach TMDb")

    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: Provider())
    videos = [{"id": "kitsu:1234:1:1"}]
    adapter = FakeAdapter([series_record(watched_value(videos, {"kitsu:1234:1:1"})) | {"_id": "kitsu:1234"}])

    assert _history.build_index(adapter) == {}
    assert adapter._stremio_read_drops["history"][0]["reason"] == "native_episode_namespace_unsupported"


def test_history_read_reports_native_series_when_episode_order_unavailable() -> None:
    adapter = FakeAdapter([series_record("tmdb:1396:1:1:6:eJxTYIACAAEpACE=") | {"_id": "tmdb:1396"}])

    assert _history.build_index(adapter) == {}

    drops = adapter._stremio_read_drops["history"]
    assert drops[0]["record_id"] == "tmdb:1396"
    assert drops[0]["record_type"] == "series"
    assert drops[0]["namespace"] == "tmdb"
    assert drops[0]["reason"] == "native_episode_index_unavailable"
    assert drops[0]["requires_id"] == "tmdb_api_key"


def test_stremio_ops_records_read_drops_as_scoped_unresolved(tmp_path, monkeypatch) -> None:
    from cw_platform.orchestrator import _unresolved

    class FakeStremioModule(FakeAdapter):
        def build_index(self, feature: str, **_kwargs: Any) -> dict[str, dict[str, Any]]:
            assert feature == "history"
            return _history.build_index(self)

    adapter = FakeStremioModule([series_record("tmdb:1396:1:1:6:eJxTYIACAAEpACE=") | {"_id": "tmdb:1396"}])
    monkeypatch.setenv("CW_PAIR_SCOPE", "stremio-simkl")
    monkeypatch.setattr(_unresolved, "STATE_DIR", tmp_path)
    monkeypatch.setattr(mod.OPS, "_adapter", lambda _cfg: adapter)

    assert mod.OPS.build_index({}, feature="history") == {}

    pending = _unresolved.load_unresolved_pending("STREMIO", "history")
    assert [row["key"] for row in pending] == ["tmdb:1396#show"]
    assert pending[0]["reason"] == "stremio_read:native_episode_index_unavailable"
    assert pending[0]["item"]["ids"] == {"tmdb": "1396"}
    assert pending[0]["item"]["_stremio_record_id"] == "tmdb:1396"


def test_stremio_ops_clears_read_drops_once_the_records_resolve(tmp_path, monkeypatch) -> None:
    from cw_platform.orchestrator import _unresolved

    videos = [{"id": "tmdb:1396:1:1", "season": 1, "episode": 1, "title": "Pilot"}]
    record = series_record(watched_value(videos, {"tmdb:1396:1:1"})) | {"_id": "tmdb:1396"}

    class FakeStremioModule(FakeAdapter):
        def build_index(self, feature: str, **_kwargs: Any) -> dict[str, dict[str, Any]]:
            return _history.build_index(self)

    monkeypatch.setenv("CW_PAIR_SCOPE", "stremio-simkl")
    monkeypatch.setattr(_unresolved, "STATE_DIR", tmp_path)

    blind = FakeStremioModule([record])
    monkeypatch.setattr(mod.OPS, "_adapter", lambda _cfg: blind)
    assert mod.OPS.build_index({}, feature="history") == {}
    assert [row["key"] for row in _unresolved.load_unresolved_pending("STREMIO", "history")] == ["tmdb:1396#show"]

    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(videos))
    resolving = FakeStremioModule([record])
    monkeypatch.setattr(mod.OPS, "_adapter", lambda _cfg: resolving)

    assert set(mod.OPS.build_index({}, feature="history")) == {"tmdb:1396#s01e01"}
    assert _unresolved.load_unresolved_pending("STREMIO", "history") == []


def test_stremio_ops_injects_orchestrator_history_baseline(monkeypatch) -> None:
    class Store:
        def load_state_features(self, _features: set[str]) -> dict[str, Any]:
            return {
                "providers": {
                    "STREMIO": {
                        "history": {
                            "baseline": {
                                "items": {
                                    "imdb:tt0903747#s01e01": {
                                        "type": "episode",
                                        "show_ids": {"imdb": "tt0903747"},
                                        "ids": {"imdb": "tt0903747"},
                                        "season": 1,
                                        "episode": 1,
                                        "watched": True,
                                        "watched_at": "2026-01-01T00:00:00Z",
                                    }
                                }
                            }
                        }
                    }
                }
            }

    class Ctx:
        state_store = Store()

    class FakeStremioModule(FakeAdapter):
        def build_index(self, feature: str, **_kwargs: Any) -> dict[str, dict[str, Any]]:
            assert feature == "history"
            return _history.build_index(self)

    monkeypatch.setattr(mod, "ctx", Ctx())
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeStremioModule([series_record("tt0903747:1:1:6:eJxTYIACAAEpACE=")])
    monkeypatch.setattr(mod.OPS, "_adapter", lambda _cfg: adapter)

    index = mod.OPS.build_index({}, feature="history")

    item = index["imdb:tt0903747#s01e01"]
    assert item["watched_at"] == "2026-01-01T00:00:00Z"
    assert item["_stremio_watched_at_source"] == "stored_episode_estimate"


def test_history_write_resolves_imdb_with_tmdb_and_uses_metahub_poster(monkeypatch) -> None:
    class Provider:
        def fetch(self, **_kwargs: Any) -> dict[str, Any]:
            return {
                "ids": {"tmdb": "124800", "imdb": "tt14586350"},
                "images": {"poster": [{"url": "https://image.tmdb.org/t/p/w780/love-death.jpg"}]},
            }

    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: Provider())
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:[{"id": "tt14586350:1:7", "season": 1, "episode": 7}])
    adapter = FakeAdapter([])
    item = {
        "type": "episode",
        "series_title": "Love & Death",
        "show_ids": {"tmdb": "124800"},
        "season": 1,
        "episode": 7,
        "watched_at": "2026-07-30T20:00:00Z",
    }

    result = _history.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["_id"] == "tt14586350"
    assert written["poster"] == "https://images.metahub.space/poster/small/tt14586350/img"
    assert written["state"]["lastWatched"] == "2026-07-30T20:00:00Z"
    assert _history.decode_watched_episodes(written["state"]["watched"], ["tt14586350:1:7"]) == {"tt14586350:1:7"}


def test_history_write_sets_series_last_watched_from_latest_source_episode(monkeypatch) -> None:
    videos = [
        {"id": "tmdb:1396:1:1", "season": 1, "episode": 1, "title": "Pilot"},
        {"id": "tmdb:1396:1:2", "season": 1, "episode": 2, "title": "Cat's in the Bag..."},
    ]
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(videos))
    record = series_record() | {"_id": "tmdb:1396", "type": "series"}
    record["state"]["lastWatched"] = "2026-08-23T10:01:22Z"
    adapter = FakeAdapter([record])
    items = [
        {
            "type": "episode",
            "series_title": "Breaking Bad",
            "show_ids": {"tmdb": "1396"},
            "season": 1,
            "episode": 1,
            "watched_at": "2021-01-01T00:00:00Z",
            "_stremio_record_id": "tmdb:1396",
        },
        {
            "type": "episode",
            "series_title": "Breaking Bad",
            "show_ids": {"tmdb": "1396"},
            "season": 1,
            "episode": 2,
            "watched_at": "2022-01-01T00:00:00Z",
            "_stremio_record_id": "tmdb:1396",
        },
    ]

    result = _history.add(adapter, items)
    written = adapter.client.puts[-1][0]

    assert result["count"] == 2
    assert written["state"]["lastWatched"] == "2022-01-01T00:00:00Z"
    assert _history.decode_watched_episodes(written["state"]["watched"], [row["id"] for row in videos]) == {
        "tmdb:1396:1:1",
        "tmdb:1396:1:2",
    }


def test_history_write_updates_the_native_record_instead_of_creating_an_imdb_twin(monkeypatch) -> None:
    videos = [{"id": "tmdb:1396:1:1", "season": 1, "episode": 1, "title": "Pilot"}]
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(videos))
    record = series_record() | {"_id": "tmdb:1396", "type": "series"}
    adapter = FakeAdapter([record])
    item = {
        "type": "episode",
        "series_title": "Breaking Bad",
        "ids": {"tmdb": "1396"},
        "show_ids": {"tmdb": "1396", "imdb": "tt0903747"},
        "season": 1,
        "episode": 1,
        "_stremio_record_id": "tmdb:1396",
    }

    result = _history.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["_id"] == "tmdb:1396"
    assert _history.decode_watched_episodes(written["state"]["watched"], ["tmdb:1396:1:1"]) == {"tmdb:1396:1:1"}
    assert set(adapter.client.records) == {"tmdb:1396"}


def test_history_write_creates_native_tmdb_series_record_for_tmdb_only_episode(monkeypatch) -> None:
    videos = [{"id": "tmdb:240605:3:28", "season": 3, "episode": 28, "title": "Episode 28"}]
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders(videos))
    adapter = FakeAdapter([])
    item = {
        "type": "episode",
        "title": "Episode 28",
        "series_title": "Winter vol Liefde",
        "show_ids": {"tmdb": "240605", "tvdb": "442889", "trakt": "215670"},
        "ids": {"tmdb": "4960625", "tvdb": "10170622", "trakt": "11137082"},
        "season": 3,
        "episode": 28,
        "watched_at": "2023-12-18T20:33:00.000Z",
    }

    result = _history.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["_id"] == "tmdb:240605"
    assert written["type"] == "series"
    assert written["state"]["lastWatched"] == "2023-12-18T20:33:00Z"
    assert _history.decode_watched_episodes(written["state"]["watched"], ["tmdb:240605:3:28"]) == {"tmdb:240605:3:28"}


def test_history_write_updates_native_record_with_cinemeta_anchored_bitfield(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    record = series_record(watched_value(bb_videos(), {"tt0903747:1:1"})) | {"_id": "tmdb:1396", "type": "series"}
    adapter = FakeAdapter([record])
    item = {
        "type": "episode",
        "series_title": "Breaking Bad",
        "ids": {"tmdb": "1396"},
        "show_ids": {"tmdb": "1396", "imdb": "tt0903747"},
        "season": 1,
        "episode": 2,
        "_stremio_record_id": "tmdb:1396",
    }

    result = _history.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["_id"] == "tmdb:1396"
    assert _history.decode_watched_episodes(written["state"]["watched"], [row["id"] for row in bb_videos()]) == {"tt0903747:1:1", "tt0903747:1:2"}


def test_history_write_refuses_to_touch_a_bitfield_it_cannot_align(monkeypatch) -> None:
    stored = [{"id": "tmdb:1396:1:1", "season": 1, "episode": 1}, {"id": "tmdb:1396:1:2", "season": 1, "episode": 2}]
    monkeypatch.setattr(_history, "video_orders_for_series_record", native_orders([stored[0]]))
    record = series_record(watched_value(stored, {"tmdb:1396:1:2"})) | {"_id": "tmdb:1396"}
    adapter = FakeAdapter([record])
    item = {
        "type": "episode",
        "ids": {"tmdb": "1396"},
        "show_ids": {"tmdb": "1396"},
        "season": 1,
        "episode": 1,
        "_stremio_record_id": "tmdb:1396",
    }

    result = _history.add(adapter, [item])

    assert result["count"] == 0
    assert result["unresolved"][0]["reason"] == "native_episode_order_unverified"
    assert adapter.client.puts == []


def test_history_write_ignores_a_native_record_id_the_item_ids_disagree_with(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeAdapter([])
    item = {
        "type": "episode",
        "series_title": "Breaking Bad",
        "ids": {"imdb": "tt0903747"},
        "show_ids": {"imdb": "tt0903747"},
        "season": 1,
        "episode": 1,
        "_stremio_record_id": "tmdb:9999",
    }

    _history.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert written["_id"] == "tt0903747"


def test_watchlist_write_targets_the_native_record(monkeypatch) -> None:
    record = movie_record(_id="tmdb:550", removed=False, temp=False)
    adapter = FakeAdapter([record])
    item = {"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"}, "_stremio_record_id": "tmdb:550"}

    result = _watchlist.remove(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["_id"] == "tmdb:550"
    assert written["removed"] is True


def test_progress_read_drops_bare_numeric_id_without_a_tmdb_key() -> None:
    record = movie_record(_id="1396", state={"timeOffset": 120_000, "duration": 600_000, "lastWatched": 1_785_441_100_000})
    adapter = FakeAdapter([record])

    assert _progress.build_index(adapter) == {}

    drops = adapter._stremio_read_drops["progress"]
    assert drops[0]["reason"] == "bare_numeric_id_unverified"


def test_watchlist_read_drops_bare_numeric_id_without_a_tmdb_key() -> None:
    adapter = FakeAdapter([movie_record(_id="1396", removed=False, temp=False)])

    assert _watchlist.build_index(adapter) == {}

    drops = adapter._stremio_read_drops["watchlist"]
    assert drops[0]["reason"] == "bare_numeric_id_unverified"


def test_history_write_batches_episodes_per_series(monkeypatch) -> None:
    monkeypatch.setattr(_history, "cinemeta_videos", lambda _adapter, _imdb, **_:bb_videos())
    adapter = FakeAdapter([])
    items = [
        {"type": "episode", "series_title": "Breaking Bad", "show_ids": {"imdb": "tt0903747"}, "season": 1, "episode": 1},
        {"type": "episode", "series_title": "Breaking Bad", "show_ids": {"imdb": "tt0903747"}, "season": 1, "episode": 2},
    ]

    result = _history.add(adapter, items)
    written = adapter.client.puts[-1][0]

    assert result["count"] == 2
    assert len(adapter.client.puts) == 1
    assert len(adapter.client.puts[-1]) == 1
    assert _history.decode_watched_episodes(written["state"]["watched"], [row["id"] for row in bb_videos()]) == {"tt0903747:1:1", "tt0903747:1:2"}


def test_movie_unwatch_write_uses_empty_last_watched() -> None:
    adapter = FakeAdapter([movie_record()])
    item = {"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club"}

    result = _history.remove(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["state"]["lastWatched"] == ""
    assert written["state"]["timesWatched"] == 0
    assert written["state"]["flaggedWatched"] == 0


def test_stremio_reuses_tmdb_metadata_provider(monkeypatch) -> None:
    class Provider:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            pass

    adapter = FakeAdapter([])
    adapter.config = {"tmdb": {"api_key": "key"}}
    monkeypatch.setattr("providers.metadata._meta_TMDB.TmdbProvider", Provider)

    first = _common.tmdb_metadata_provider(adapter)
    second = _common.tmdb_metadata_provider(adapter)

    assert first is second


def test_parse_movie_progress_from_time_offset_and_duration() -> None:
    item = _progress.parse_movie_progress_record(movie_record(state={"timeOffset": 120_000, "duration": 600_000, "lastWatched": 1_785_441_100_000}))

    assert item is not None
    assert item["progress_ms"] == 120_000
    assert item["duration_ms"] == 600_000
    assert item["progress_percent"] == 20.0


def test_progress_read_indexes_native_tmdb_movie_id() -> None:
    record = movie_record(_id="tmdb:550", state={"timeOffset": 120_000, "duration": 600_000, "lastWatched": 1_785_441_100_000})
    adapter = FakeAdapter([record])

    index = _progress.build_index(adapter)

    assert set(index) == {"tmdb:550"}
    assert index["tmdb:550"]["ids"] == {"tmdb": "550"}
    assert index["tmdb:550"]["progress_ms"] == 120_000
    assert adapter._stremio_read_drops["progress"] == []


def test_progress_read_enriches_imdb_movie_id_with_tmdb_when_duration_exists(monkeypatch) -> None:
    class Provider:
        def fetch(self, **kwargs: Any) -> dict[str, Any]:
            assert kwargs["entity"] == "movie"
            assert kwargs["ids"]["imdb"] == "tt0137523"
            return {"ids": {"tmdb": "550", "imdb": "tt0137523"}, "images": {}}

    monkeypatch.setattr(_progress, "tmdb_metadata_provider", lambda _adapter: Provider())
    record = movie_record(state={"timeOffset": 120_000, "duration": 600_000, "lastWatched": 1_785_441_100_000})
    adapter = FakeAdapter([record])

    index = _progress.build_index(adapter)

    assert set(index) == {"tmdb:550"}
    assert index["tmdb:550"]["ids"] == {"tmdb": "550", "imdb": "tt0137523"}
    assert index["tmdb:550"]["progress_ms"] == 120_000
    assert index["tmdb:550"]["duration_ms"] == 600_000
    assert index["tmdb:550"]["progress_percent"] == 20.0


def test_progress_read_replaces_invalid_movie_duration_from_tmdb(monkeypatch) -> None:
    class Provider:
        def fetch(self, **kwargs: Any) -> dict[str, Any]:
            assert kwargs["entity"] == "movie"
            assert kwargs["ids"]["imdb"] == "tt0137523"
            return {"ids": {"tmdb": "550", "imdb": "tt0137523"}, "runtime_minutes": 95, "images": {}}

    monkeypatch.setattr(_progress, "tmdb_metadata_provider", lambda _adapter: Provider())
    record = movie_record(state={"timeOffset": 3_531_671, "duration": 2**63, "lastWatched": 1_785_441_100_000})
    adapter = FakeAdapter([record])

    index = _progress.build_index(adapter)

    assert set(index) == {"tmdb:550"}
    item = index["tmdb:550"]
    assert item["progress_ms"] == 3_531_671
    assert item["duration_ms"] == 5_700_000
    assert item["progress_percent"] == 61.959
    assert "_stremio_duration_invalid" not in item


def test_progress_read_drops_invalid_duration_when_tmdb_cannot_recover() -> None:
    record = movie_record(state={"timeOffset": 3_531_671, "duration": 2**63, "lastWatched": 1_785_441_100_000})
    adapter = FakeAdapter([record])

    index = _progress.build_index(adapter)

    assert index == {}
    assert adapter._stremio_read_drops["progress"][0]["reason"] == "stremio_duration_invalid"
    assert adapter._stremio_read_drops["progress"][0]["duration_ms"] == 2**63


def test_parse_episode_progress_uses_video_id() -> None:
    record = series_record()
    record["state"].update({"video_id": "tt0903747:1:2", "season": 1, "episode": 2, "timeOffset": 60_000, "duration": 600_000})

    item = _progress.parse_episode_progress_record(record)

    assert item is not None
    assert item["show_ids"] == {"imdb": "tt0903747"}
    assert item["season"] == 1
    assert item["episode"] == 2
    assert item["_stremio_video_id"] == "tt0903747:1:2"


def test_progress_read_indexes_native_tmdb_episode_id() -> None:
    record = series_record() | {"_id": "tmdb:1396"}
    record["state"].update({"video_id": "tmdb:1396:1:2", "season": 1, "episode": 2, "timeOffset": 60_000, "duration": 600_000})
    adapter = FakeAdapter([record])

    index = _progress.build_index(adapter)

    assert set(index) == {"tmdb:1396#s01e02"}
    assert index["tmdb:1396#s01e02"]["show_ids"] == {"tmdb": "1396"}
    assert index["tmdb:1396#s01e02"]["progress_at"] == "2026-07-30T19:51:40Z"
    assert adapter._stremio_read_drops["progress"] == []


def test_progress_read_enriches_imdb_episode_show_id_with_tmdb_when_duration_exists(monkeypatch) -> None:
    class Provider:
        def fetch(self, **kwargs: Any) -> dict[str, Any]:
            assert kwargs["entity"] == "tv"
            assert kwargs["ids"]["imdb"] == "tt13111078"
            assert kwargs["ids"]["title"] == "Lioness"
            return {"ids": {"tmdb": "113962", "imdb": "tt13111078"}, "runtime_minutes": 42, "images": {}}

    monkeypatch.setattr(_progress, "tmdb_metadata_provider", lambda _adapter: Provider())
    record = series_record() | {"_id": "tt13111078", "name": "Lioness"}
    record["state"].update(
        {
            "video_id": "tt13111078:1:1",
            "season": 1,
            "episode": 1,
            "timeOffset": 756_000,
            "duration": 2_520_000,
            "lastWatched": 1_788_013_866_000,
        }
    )
    adapter = FakeAdapter([record])

    index = _progress.build_index(adapter)

    assert set(index) == {"tmdb:113962#s01e01"}
    item = index["tmdb:113962#s01e01"]
    assert item["show_ids"] == {"imdb": "tt13111078", "tmdb": "113962"}
    assert item["ids"] == {"imdb": "tt13111078"}
    assert item["progress_ms"] == 756_000
    assert item["duration_ms"] == 2_520_000
    assert item["progress_percent"] == 30.0
    assert item["_stremio_video_id"] == "tt13111078:1:1"


def test_progress_read_replaces_invalid_episode_duration_from_tmdb(monkeypatch) -> None:
    class Provider:
        def fetch(self, **kwargs: Any) -> dict[str, Any]:
            assert kwargs["entity"] == "tv"
            assert kwargs["ids"]["imdb"] == "tt13111078"
            assert kwargs["ids"]["title"] == "Lioness"
            return {"ids": {"tmdb": "113962", "imdb": "tt13111078"}, "runtime_minutes": 42, "images": {}}

    monkeypatch.setattr(_progress, "tmdb_metadata_provider", lambda _adapter: Provider())
    record = series_record() | {"_id": "tt13111078", "name": "Lioness"}
    record["state"].update(
        {
            "video_id": "tt13111078:1:1",
            "season": 1,
            "episode": 1,
            "timeOffset": 756_000,
            "duration": 2**63,
            "lastWatched": 1_788_013_866_000,
        }
    )
    adapter = FakeAdapter([record])

    index = _progress.build_index(adapter)

    assert set(index) == {"tmdb:113962#s01e01"}
    item = index["tmdb:113962#s01e01"]
    assert item["show_ids"] == {"imdb": "tt13111078", "tmdb": "113962"}
    assert item["progress_ms"] == 756_000
    assert item["duration_ms"] == 2_520_000
    assert item["progress_percent"] == 30.0
    assert "_stremio_duration_invalid" not in item


def test_progress_write_preserves_history_bitfield_and_unknown_fields() -> None:
    record = series_record("tt0903747:1:1:6:eJxTYIACAAEpACE=")
    record["unknown"] = {"keep": True}
    adapter = FakeAdapter([record])
    item = {
        "type": "episode",
        "show_ids": {"imdb": "tt0903747"},
        "season": 1,
        "episode": 2,
        "progress_ms": 120_000,
        "duration_ms": 600_000,
    }

    result = _progress.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["unknown"] == {"keep": True}
    assert written["state"]["watched"] == "tt0903747:1:1:6:eJxTYIACAAEpACE="
    assert written["state"]["timesWatched"] == 7
    assert written["state"]["flaggedWatched"] == 0
    assert written["state"]["lastWatched"] == 1_785_441_100_000
    assert written["state"]["video_id"] == "tt0903747:1:2"
    assert isinstance(written["_mtime"], str)
    assert written["_mtime"].endswith("Z")


def _movie_progress(imdb: str = "tt0137523", **extra: Any) -> dict[str, Any]:
    return {"type": "movie", "ids": {"imdb": imdb}, "progress_ms": 120_000, "duration_ms": 6_000_000} | extra


def _episode_progress(episode: int, **extra: Any) -> dict[str, Any]:
    return {
        "type": "episode",
        "show_ids": {"imdb": "tt0903747"},
        "season": 1,
        "episode": episode,
        "progress_ms": 120_000,
        "duration_ms": 600_000,
    } | extra


def _count_calls(adapter: FakeAdapter) -> list[str]:
    calls: list[str] = []
    original = adapter.client.request_json

    def request_json(path: str, payload: dict[str, Any] | None = None, **kwargs: Any) -> dict[str, Any]:
        calls.append(path)
        return original(path, payload, **kwargs)

    adapter.client.request_json = request_json  # type: ignore[method-assign]
    return calls


def test_progress_write_makes_a_removed_title_visible_in_continue_watching() -> None:
    adapter = FakeAdapter([movie_record(removed=True, temp=False)])

    assert _progress.add(adapter, [_movie_progress()])["count"] == 1

    written = adapter.client.records["tt0137523"]
    assert written["removed"] is True
    assert written["temp"] is True
    assert written["state"]["timeOffset"] == 120_000


def test_progress_write_does_not_change_temp_for_a_library_title() -> None:
    adapter = FakeAdapter([movie_record(removed=False, temp=False)])

    _progress.add(adapter, [_movie_progress()])

    assert adapter.client.records["tt0137523"]["temp"] is False


def test_progress_write_stores_the_date_of_the_resume_point() -> None:
    adapter = FakeAdapter([movie_record()])

    _progress.add(adapter, [_movie_progress(progress_at="2026-12-20T10:00:00Z")])

    assert _common.epoch_ms(adapter.client.records["tt0137523"]["state"]["lastWatched"]) == _common.epoch_ms("2026-12-20T10:00:00Z")


def test_progress_write_keeps_a_newer_last_watched_date() -> None:
    adapter = FakeAdapter([movie_record()])

    _progress.add(adapter, [_movie_progress(progress_at="2020-01-01T00:00:00Z")])

    assert adapter.client.records["tt0137523"]["state"]["lastWatched"] == 1_785_441_100_000


def test_progress_write_resets_watch_time_only_when_the_episode_changes() -> None:
    record = series_record()
    record["state"].update({"video_id": "tt0903747:1:1", "timeWatched": 500, "overallTimeWatched": 1_000})
    adapter = FakeAdapter([record])

    _progress.add(adapter, [_episode_progress(1)])
    state = adapter.client.records["tt0903747"]["state"]
    assert (state["timeWatched"], state["overallTimeWatched"], state["flaggedWatched"]) == (500, 1_000, 1)

    _progress.add(adapter, [_episode_progress(2)])
    state = adapter.client.records["tt0903747"]["state"]
    assert (state["timeWatched"], state["overallTimeWatched"], state["flaggedWatched"]) == (0, 1_500, 0)


def test_progress_clear_keeps_dates_and_visibility() -> None:
    record = movie_record(removed=True, temp=False)
    record["state"]["timeOffset"] = 50_000
    adapter = FakeAdapter([record])

    _progress.remove(adapter, [_movie_progress(progress_at="2026-12-20T10:00:00Z")])

    written = adapter.client.records["tt0137523"]
    assert written["temp"] is False
    assert written["state"]["timeOffset"] == 0
    assert written["state"]["lastWatched"] == 1_785_441_100_000


def test_progress_writes_are_sent_in_bulk() -> None:
    adapter = FakeAdapter([])
    calls = _count_calls(adapter)
    items = [_movie_progress(f"tt{1_000_000 + number}") for number in range(250)]

    result = _progress.add(adapter, items)

    assert result["count"] == 250
    assert len(result["confirmed_keys"]) == 250
    assert calls == ["datastoreGet", "datastorePut"] * 2
    assert len(adapter.client.records) == 250


def test_progress_bulk_failure_only_fails_the_rejected_title() -> None:
    adapter = FakeAdapter([])
    original = adapter.client.request_json

    def request_json(path: str, payload: dict[str, Any] | None = None, **kwargs: Any) -> dict[str, Any]:
        if path == "datastorePut" and any(row["_id"] == "tt0000002" for row in (payload or {})["changes"]):
            raise RuntimeError("rejected")
        return original(path, payload, **kwargs)

    adapter.client.request_json = request_json  # type: ignore[method-assign]

    result = _progress.add(adapter, [_movie_progress(f"tt000000{number}") for number in (1, 2, 3)])

    assert result["count"] == 2
    assert result["unresolved_keys"] == ["imdb:tt0000002"]
    assert set(adapter.client.records) == {"tt0000001", "tt0000003"}


def test_progress_bulk_keeps_one_record_when_a_show_has_two_items() -> None:
    adapter = FakeAdapter([series_record()])

    result = _progress.add(adapter, [_episode_progress(1), _episode_progress(2)])

    assert result["count"] == 2
    assert [len(changes) for changes in adapter.client.puts] == [1]
    assert adapter.client.records["tt0903747"]["state"]["video_id"] == "tt0903747:1:2"


def test_progress_write_updates_the_native_record_instead_of_creating_an_imdb_twin() -> None:
    record = series_record() | {"_id": "tmdb:1396", "type": "series"}
    adapter = FakeAdapter([record])
    item = {
        "type": "episode",
        "show_ids": {"tmdb": "1396"},
        "season": 1,
        "episode": 2,
        "progress_ms": 120_000,
        "duration_ms": 600_000,
        "_stremio_record_id": "tmdb:1396",
    }

    result = _progress.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["_id"] == "tmdb:1396"
    assert written["state"]["video_id"] == "tmdb:1396:1:2"
    assert written["state"]["timeOffset"] == 120_000
    assert set(adapter.client.records) == {"tmdb:1396"}


def test_progress_write_enriches_percent_only_episode_from_tmdb(monkeypatch) -> None:
    class Provider:
        def fetch(self, **_kwargs: Any) -> dict[str, Any]:
            return {
                "ids": {"tmdb": "124800", "imdb": "tt14586350"},
                "runtime_minutes": None,
                "images": {"poster": [{"url": "https://image.tmdb.org/t/p/w780/love-death.jpg"}]},
            }

        def _get(self, _url: str) -> dict[str, Any]:
            return {"runtime": 49}

    monkeypatch.setattr(_progress, "tmdb_metadata_provider", lambda _adapter: Provider())
    adapter = FakeAdapter([])
    item = {
        "type": "episode",
        "series_title": "Love & Death",
        "show_ids": {"tmdb": "124800"},
        "season": 1,
        "episode": 7,
        "progress_percent": 10.0,
    }

    result = _progress.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["_id"] == "tt14586350"
    assert written["poster"] == "https://images.metahub.space/poster/small/tt14586350/img"
    assert written["state"]["video_id"] == "tt14586350:1:7"
    assert written["state"]["duration"] == 2_940_000
    assert written["state"]["timeOffset"] == 294_000


def test_progress_percent_without_duration_reports_duration_missing() -> None:
    adapter = FakeAdapter([series_record()])
    item = {"type": "episode", "show_ids": {"imdb": "tt0903747"}, "season": 1, "episode": 2, "progress_percent": 10.0}

    result = _progress.add(adapter, [item])

    assert result["count"] == 0
    assert result["unresolved"][0]["reason"] == "stremio_duration_missing"


def test_history_unresolved_preserves_attempted_key_after_enrichment(monkeypatch) -> None:
    class Provider:
        def fetch(self, **_kwargs: Any) -> dict[str, Any]:
            return {"ids": {"imdb": "tt0903747", "tvdb": "81189"}, "images": {}}

    monkeypatch.setattr(_history, "tmdb_metadata_provider", lambda _adapter: Provider())
    monkeypatch.setattr(_history, "video_orders_for_series_record", lambda *_a, **_k: ([{"id": "tt0903747:1:2", "season": 1, "episode": 2}], False))
    monkeypatch.setattr(_history, "datastore_put", lambda *_a, **_k: (_ for _ in ()).throw(Exception("write failed")))
    adapter = FakeAdapter([])
    item = {"type": "episode", "show_ids": {"tvdb": "81189"}, "series_title": "Breaking Bad", "season": 1, "episode": 2}

    result = _history.add(adapter, [item])

    assert result["count"] == 0
    assert result["unresolved_keys"] == ["tvdb:81189#s01e02"]
    assert result["unresolved"][0]["key"] == "tvdb:81189#s01e02"
    assert result["unresolved"][0]["canonical_key"] == "tvdb:81189#s01e02"


def test_progress_unresolved_preserves_attempted_key_after_enrichment(monkeypatch) -> None:
    class Provider:
        def fetch(self, **_kwargs: Any) -> dict[str, Any]:
            return {"ids": {"imdb": "tt0903747", "tvdb": "81189"}, "images": {}, "runtime_minutes": 45}

    monkeypatch.setattr(_progress, "tmdb_metadata_provider", lambda _adapter: Provider())
    monkeypatch.setattr(_progress, "datastore_put", lambda *_a, **_k: (_ for _ in ()).throw(Exception("write failed")))
    adapter = FakeAdapter([])
    item = {
        "type": "episode",
        "show_ids": {"tvdb": "81189"},
        "series_title": "Breaking Bad",
        "season": 1,
        "episode": 2,
        "progress_percent": 10.0,
    }

    result = _progress.add(adapter, [item])

    assert result["count"] == 0
    assert result["unresolved_keys"] == ["tvdb:81189#s01e02"]
    assert result["unresolved"][0]["key"] == "tvdb:81189#s01e02"
    assert result["unresolved"][0]["canonical_key"] == "tvdb:81189#s01e02"


def test_created_record_uses_stremio_library_shape() -> None:
    record = _common.default_record("tt0137523", "movie", {"title": "Fight Club", "poster": "not-a-url"}, timestamp=1_785_441_200_000)

    assert record["_ctime"] == _common.iso_from_epoch_ms(1_785_441_200_000)
    assert record["_mtime"] == _common.iso_from_epoch_ms(1_785_441_200_000)
    assert record["poster"] == "https://images.metahub.space/poster/small/tt0137523/img"
    assert record["state"]["lastWatched"] == ""
    assert record["state"]["video_id"] == ""
    assert record["state"]["watched"] == ""
    assert record["state"]["noNotif"] is False
    assert record["state"]["season"] == 0
    assert record["state"]["episode"] == 0
    assert record["behaviorHints"] == {"defaultVideoId": None, "featuredVideoId": None, "hasScheduledVideos": False}


def test_history_write_backfills_empty_poster_from_metahub() -> None:
    record = movie_record(poster="")
    adapter = FakeAdapter([record])
    item = {"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club"}

    result = _history.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["poster"] == "https://images.metahub.space/poster/small/tt0137523/img"


def test_history_write_skips_tmdb_for_imdb_only_poster(monkeypatch) -> None:
    def fail_provider(_adapter: Any) -> Any:
        raise AssertionError("tmdb should not be used")

    monkeypatch.setattr(_history, "tmdb_metadata_provider", fail_provider)
    adapter = FakeAdapter([])
    item = {"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club"}

    result = _history.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["poster"] == "https://images.metahub.space/poster/small/tt0137523/img"


def test_watchlist_reads_explicit_library_movies_and_series() -> None:
    movie = movie_record(removed=False, temp=False)
    show = series_record()
    show["removed"] = False
    show["temp"] = False
    adapter = FakeAdapter([movie, show])

    index = _watchlist.build_index(adapter)

    assert set(index) == {"imdb:tt0137523", "imdb:tt0903747"}
    assert index["imdb:tt0903747"]["type"] == "show"


def test_watchlist_read_indexes_native_tmdb_id() -> None:
    movie = movie_record(_id="tmdb:550", removed=False, temp=False)
    adapter = FakeAdapter([movie])

    index = _watchlist.build_index(adapter)

    assert set(index) == {"tmdb:550"}
    assert index["tmdb:550"]["ids"] == {"tmdb": "550"}
    assert adapter._stremio_read_drops["watchlist"] == []


def test_watchlist_read_enriches_imdb_movie_id_with_tmdb(monkeypatch) -> None:
    class Provider:
        def fetch(self, **kwargs: Any) -> dict[str, Any]:
            assert kwargs["entity"] == "movie"
            assert kwargs["ids"]["imdb"] == "tt0137523"
            return {"ids": {"tmdb": "550", "imdb": "tt0137523"}, "images": {}}

    monkeypatch.setattr(_watchlist, "tmdb_metadata_provider", lambda _adapter: Provider())
    movie = movie_record(removed=False, temp=False)
    adapter = FakeAdapter([movie])

    index = _watchlist.build_index(adapter)

    assert set(index) == {"tmdb:550"}
    assert index["tmdb:550"]["ids"] == {"imdb": "tt0137523", "tmdb": "550"}
    assert adapter._stremio_read_drops["watchlist"] == []


def test_watchlist_excludes_temporary_history_progress_records() -> None:
    movie = movie_record(removed=True, temp=True)
    adapter = FakeAdapter([movie])

    assert _watchlist.build_index(adapter) == {}


def test_watchlist_removed_marker_is_observed_as_absent() -> None:
    movie = movie_record(removed=True, temp=False)
    adapter = FakeAdapter([movie])

    assert _watchlist.build_index(adapter) == {}


def test_watchlist_add_existing_history_record_preserves_history() -> None:
    record = movie_record(removed=True, temp=True)
    adapter = FakeAdapter([record])
    item = {"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club"}

    result = _watchlist.add(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["removed"] is False
    assert written["temp"] is False
    assert written["state"]["lastWatched"] == 1_785_441_100_000
    assert written["state"]["timesWatched"] == 1
    assert written["state"]["flaggedWatched"] == 1


def test_watchlist_remove_preserves_history_and_progress() -> None:
    record = series_record("tt0903747:1:1:6:eJxTYIACAAEpACE=")
    record["removed"] = False
    record["temp"] = False
    record["state"].update({"timeOffset": 120_000, "duration": 600_000, "video_id": "tt0903747:1:2", "season": 1, "episode": 2})
    adapter = FakeAdapter([record])
    item = {"type": "show", "ids": {"imdb": "tt0903747"}, "title": "Breaking Bad"}

    result = _watchlist.remove(adapter, [item])
    written = adapter.client.puts[-1][0]

    assert result["count"] == 1
    assert written["removed"] is True
    assert written["temp"] is False
    assert isinstance(written["_mtime"], str)
    assert written["_mtime"].endswith("Z")
    assert written["state"]["watched"] == "tt0903747:1:1:6:eJxTYIACAAEpACE="
    assert written["state"]["lastWatched"] == 1_785_441_100_000
    assert written["state"]["timesWatched"] == 7
    assert written["state"]["flaggedWatched"] == 1
    assert written["state"]["timeOffset"] == 120_000
    assert written["state"]["duration"] == 600_000
    assert written["state"]["video_id"] == "tt0903747:1:2"


def test_ratings_write_maps_numeric_rating_to_stremio_reaction(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "trakt-stremio")
    adapter = FakeLikesAdapter()
    items = [
        {"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "rating": 7.9},
        {"type": "show", "ids": {"imdb": "tt0903747"}, "title": "Breaking Bad", "rating": 8.0},
    ]

    result = _ratings.add(adapter, items)
    payloads = [row["json"] for row in adapter.client.session.posts]

    assert result["count"] == 2
    assert payloads[0]["status"] == "liked"
    assert payloads[0]["mediaType"] == "movie"
    assert payloads[1]["status"] == "loved"
    assert payloads[1]["mediaType"] == "series"
    assert _ratings.build_index(adapter)["imdb:tt0137523"]["rating"] == 7.9


def test_ratings_write_uses_configured_stremio_thresholds(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "trakt-stremio")
    adapter = FakeLikesAdapter({"stremio": {"ratings": {"liked_min": 5.0, "loved_min": 9.0}}})
    items = [
        {"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "rating": 8.5},
        {"type": "movie", "ids": {"imdb": "tt0111161"}, "title": "The Shawshank Redemption", "rating": 9.0},
    ]

    result = _ratings.add(adapter, items)
    payloads = [row["json"] for row in adapter.client.session.posts]

    assert result["count"] == 2
    assert payloads[0]["status"] == "liked"
    assert payloads[1]["status"] == "loved"


def test_ratings_write_skips_values_below_stremio_threshold(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "simkl-stremio")
    adapter = FakeLikesAdapter()

    result = _ratings.add(adapter, [{"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "rating": 5.9}])

    assert result["count"] == 0
    assert result["skipped"] == 1
    assert result["unresolved"] == []
    assert adapter.client.session.posts == []
    cached = _ratings.build_index(adapter)["imdb:tt0137523"]
    assert cached["rating"] == 5.9
    assert cached["_stremio_reaction"] is None


def test_ratings_write_updates_below_threshold_cache_when_rating_becomes_liked(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "simkl-stremio")
    adapter = FakeLikesAdapter()

    _ratings.add(adapter, [{"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "rating": 5}])
    result = _ratings.add(adapter, [{"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "rating": 6}])

    assert result["count"] == 1
    assert adapter.client.session.posts[-1]["json"]["status"] == "liked"
    assert _ratings.build_index(adapter)["imdb:tt0137523"]["_stremio_reaction"] == "liked"


def test_ratings_write_skips_when_remote_reaction_already_matches_after_cache_clear(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "simkl-stremio")
    adapter = FakeLikesAdapter()
    adapter.client.session.remote[("tt0137523", "movie")] = "liked"

    result = _ratings.add(adapter, [{"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "rating": 7}])

    assert result["count"] == 0
    assert result["skipped"] == 1
    assert adapter.client.session.posts == []
    assert _ratings.build_index(adapter)["imdb:tt0137523"]["_stremio_reaction"] == "liked"


def test_ratings_below_threshold_cache_preserves_source_keyspace(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "simkl-stremio")
    adapter = FakeLikesAdapter()

    _ratings.add(adapter, [{"type": "movie", "ids": {"tmdb": "1111873", "imdb": "tt27489557"}, "title": "Abigail", "rating": 2}])

    assert list(_ratings.build_index(adapter)) == ["tmdb:1111873"]


def test_ratings_cache_is_ignored_in_capture_mode(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "simkl-stremio")
    adapter = FakeLikesAdapter()

    _ratings.add(adapter, [{"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "rating": 8}])
    assert _ratings.build_index(adapter)

    monkeypatch.setenv("CW_CAPTURE_MODE", "1")
    assert _ratings.build_index(adapter) == {}


def test_ratings_remove_clears_stremio_reaction(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "trakt-stremio")
    adapter = FakeLikesAdapter()
    item = {"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "rating": 8}

    _ratings.add(adapter, [item])
    result = _ratings.remove(adapter, [item])

    assert result["count"] == 1
    assert adapter.client.session.posts[-1]["json"]["status"] is None
    assert _ratings.build_index(adapter) == {}


def test_ratings_write_requires_stremio_imdb_id(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(_ratings, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "tmdb-stremio")
    adapter = FakeLikesAdapter()

    result = _ratings.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club", "rating": 8.5}])

    assert result["count"] == 0
    assert result["unresolved"][0]["reason"] == "stremio_rating_id_missing"
    assert adapter.client.session.posts == []


def test_capability_set_advertises_history_progress_and_watchlist() -> None:
    caps = mod.OPS.capabilities()

    assert mod.OPS.features() == {"watchlist": True, "ratings": True, "history": True, "progress": True, "playlists": False}
    assert caps["history"]["read"] is True
    assert caps["history"]["write"] is True
    assert caps["progress"]["read"] is True
    assert caps["progress"]["write"] is True
    assert caps["watchlist"]["read"] is True
    assert caps["watchlist"]["write"] is True
    assert caps["watchlist"]["custom_lists"] is False
    assert caps["ratings"]["read"] is False
    assert caps["ratings"]["write"] is True
    assert caps["ratings"]["direction"] == "destination_only"
    assert caps["ratings"]["thresholds"] == {"liked_min": 6.0, "loved_min": 8.0}
    assert caps["ratings"]["accepted_ids"] == ["imdb"]
    assert caps["progress"]["index_semantics"] == "present"
    assert caps["progress"]["requires_duration"] is True
    assert caps["progress"]["completion_policy"]["progress_write"] == {"mode": "none"}
    assert caps.get("multi_profile") is not True
    assert "stremio_profile_id" not in caps
    assert "server_completion_percent" not in caps["progress"]


def test_health_reports_stremio_api_error_detail(monkeypatch) -> None:
    def fail(_adapter):
        raise mod.StremioAuthError("bad", reason="request_failed", detail={"message": "bad authKey"}, status_code=200, endpoint="datastoreMeta")

    monkeypatch.setattr(mod, "datastore_meta", fail)

    health = mod.STREMIOModule({"stremio": {"auth_key": "key"}}).health()

    assert health["status"] == "request_failed"
    assert health["details"] == {"reason": "request_failed"}
    assert health["api"]["datastoreMeta"]["status"] == 200
    assert health["api"]["datastoreMeta"]["endpoint"] == "datastoreMeta"
    assert "authKey" not in health["api"]["datastoreMeta"]["detail"]
