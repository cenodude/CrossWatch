from __future__ import annotations

import json
from typing import Any

from cw_platform.event_archive import context


def _resolved(*args: Any) -> dict[str, Any]:
    found = context.resolve_title(*args)
    assert found is not None
    return found


def test_event_context_title_enrichment_reads_collection_state(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(context, "_config_base", lambda: tmp_path)

    state = {
        "providers": {
            "PLEX": {
                "collection": {
                    "baseline": {
                        "items": {
                            "tmdb:10": {
                                "type": "movie",
                                "title": "Owned Movie",
                                "year": 2026,
                                "ids": {"tmdb": "10"},
                            }
                        }
                    }
                }
            }
        }
    }
    (tmp_path / "state.test.json").write_text(json.dumps(state), encoding="utf-8")

    title = context.resolve_title("tmdb:10")

    assert title == {
        "series_title": None,
        "title": "Owned Movie",
        "year": 2026,
        "media_type": "movie",
        "season": None,
        "episode": None,
    }


EPISODE_KEY = "tmdb:200#s01e02@1700000000"
MAIN_MOVIE = {"type": "movie", "title": "Main Movie", "year": 2019, "ids": {"imdb": "tt0000050"}}


def _pairs_cfg(*pairs: str) -> dict:
    from services import analyzer

    features = {feature: {} for feature in analyzer._ANALYZER_FEATURES}
    return {"pairs": [{"id": pid, "source": "PLEX", "target": "TRAKT", "features": features, "enabled": pid != "off"}
                      for pid in pairs]}


def _seed_state_db(base, monkeypatch, cfg: dict) -> None:
    from cw_platform.local_db import state as database
    from cw_platform.pair_scope import pair_feature_scope
    from services import analyzer

    monkeypatch.setattr(context, "_config_base", lambda: base)
    monkeypatch.setattr(analyzer, "_cfg", lambda: cfg)
    movie = {"type": "movie", "title": "Pair Movie", "year": 2020, "ids": {"tmdb": "10", "imdb": "tt0000010"}}
    other = {"type": "movie", "title": "Other Movie", "year": 2021, "ids": {"tmdb": "11"}}
    episode = {"type": "episode", "title": "S01E02", "series_title": "Pair Show", "season": 1, "episode": 2,
               "ids": {"tvdb": "9001"}, "show_ids": {"tmdb": "200", "tvdb": "300"}, "watched_at": "2023-11-14T22:13:20Z"}
    for index, pair in enumerate(cfg["pairs"], 1):
        title = "Disabled Movie" if pair["id"] == "off" else None
        database.save_pair_blocks(base, pair_feature_scope(cfg, pair, "history", index), {("PLEX", "default", "history"): {"baseline": {"items": {
            "tmdb:10@1700000001": {**movie, "title": title or movie["title"]}, EPISODE_KEY: episode,
        }}}})
        database.save_pair_blocks(base, pair_feature_scope(cfg, pair, "watchlist", index), {("PLEX", "default", "watchlist"): {"baseline": {"items": {
            "tmdb:11": other,
        }}}})
    database.save_pair_blocks(base, "removed-pair-scope", {("PLEX", "default", "ratings"): {"baseline": {"items": {
        "tmdb:12": {"type": "movie", "title": "Stale Movie", "ids": {"tmdb": "12"}},
    }}}})
    database.save_state(base, {"providers": {"TRAKT": {"ratings": {"baseline": {"items": {"imdb:tt0000050": MAIN_MOVIE}}}}}})


def test_title_records_read_only_wanted_rows_of_enabled_pairs(config_base, monkeypatch) -> None:
    _seed_state_db(config_base, monkeypatch, _pairs_cfg("off", "p1"))

    records = context.title_records({"tmdb:10", "tvdb:9001", "tmdb:200#show", "tmdb:12", "imdb:tt0000050"})

    assert set(records) == {"tmdb:10", "tvdb:9001", "tmdb:200#show"}
    assert records["tmdb:10"]["title"] == "Pair Movie"
    assert records["tvdb:9001"]["series_title"] == "Pair Show"
    assert records["tmdb:200#show"]["series_title"] == "Pair Show"
    assert context.title_records({"tmdb:999"}) == {}


def test_title_records_read_main_state_without_pairs(config_base, monkeypatch) -> None:
    _seed_state_db(config_base, monkeypatch, {"pairs": []})

    assert context.title_records({"imdb:tt0000050", "tmdb:12"}) == {"imdb:tt0000050": MAIN_MOVIE}


def test_resolve_title_reads_event_keys_from_state_db(config_base, monkeypatch) -> None:
    _seed_state_db(config_base, monkeypatch, _pairs_cfg("p1"))

    assert _resolved(EPISODE_KEY, "episode")["series_title"] == "Pair Show"
    assert _resolved("tmdb:10@1700000001")["title"] == "Pair Movie"
    assert _resolved("tmdb:11", "movie")["title"] == "Other Movie"
    assert _resolved("tvdb:9001")["series_title"] == "Pair Show"
    assert context.resolve_title("tmdb:200#show", "show") is None
    assert context.resolve_title("tmdb:10", "show") is None


def test_event_titles_read_state_once_per_batch(config_base, monkeypatch) -> None:
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.groups import correlate
    from cw_platform.event_archive.recorder import make_event, record_events

    _seed_state_db(config_base, monkeypatch, _pairs_cfg("p1"))
    calls: list[set[str]] = []
    real = context.title_records

    def counted(keys):
        calls.append(set(keys))
        return real(keys)

    monkeypatch.setattr(context, "title_records", counted)
    conn = connect(":memory:")
    try:
        record_events([
            make_event(event_type="write_skipped", feature="history", item_key=key, media_type=kind, title=None)
            for key, kind in (("tmdb:10@1700000001", "movie"), (EPISODE_KEY, "episode"), ("tmdb:11", "movie"))
        ], conn=conn)
        correlate(conn=conn)
        titles = dict(conn.execute("SELECT item_key, title FROM events").fetchall())
    finally:
        conn.close()

    assert len(calls) == 1
    assert {"tmdb:10@1700000001", EPISODE_KEY, "tmdb:11"} <= calls[0]
    assert titles == {"tmdb:10@1700000001": "Pair Movie", EPISODE_KEY: "Pair Show", "tmdb:11": "Other Movie"}


def test_a_large_event_run_reads_the_state_once(config_base, monkeypatch) -> None:
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.groups import correlate
    from cw_platform.event_archive.recorder import make_event, record_events

    _seed_state_db(config_base, monkeypatch, _pairs_cfg("p1"))
    calls: list[int] = []
    real = context.title_records
    monkeypatch.setattr(context, "title_records", lambda keys: calls.append(1) or real(keys))
    conn = connect(":memory:")
    try:
        record_events([
            make_event(event_type="write_skipped", feature="history", item_key=f"tmdb:{n}", media_type="movie", title=None)
            for n in range(1000, 1900)
        ] + [make_event(event_type="write_skipped", feature="history", item_key="tmdb:11", media_type="movie", title=None)],
            conn=conn)
        correlate(conn=conn)
        title = conn.execute("SELECT title FROM events WHERE item_key='tmdb:11'").fetchone()[0]
    finally:
        conn.close()

    assert len(calls) == 1
    assert title == "Other Movie"
