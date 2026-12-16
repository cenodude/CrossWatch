# /tests/test_plex_watchlist_id_lookup.py
# Plex watchlist id lookup regression tests.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import pytest

from providers.sync.plex import _watchlist as w


def row(rk, *guids, kind="movie"):
    return {"ratingKey": rk, "guid": f"plex://{kind}/{rk}", "type": kind, "Guid": [{"id": g} for g in guids]}


@pytest.fixture
def plex(monkeypatch):
    state = {"matches": {}, "search": [], "calls": []}

    def get(session, url, token, *, params=None, **kw):
        state["calls"].append((url.rsplit("/", 1)[-1], dict(params or {})))
        if url.endswith("/library/metadata/matches"):
            rows = state["matches"].get((params["type"], params["guid"]), [])
            return {"MediaContainer": {"Metadata": rows}} if rows else {"MediaContainer": {"size": 0}}
        hits = [{"Metadata": r} for r in state["search"]]
        return {"MediaContainer": {"SearchResults": [{"SearchResult": hits}]}}

    monkeypatch.setattr(w, "_get_container", get)
    monkeypatch.setattr(w, "hydrate_external_ids", lambda *a, **kw: {})
    return state


def resolve(libtype, ids, title=None, **kw):
    return w._discover_resolve_rating_key(object(), "token", [], libtype=libtype, item_ids=ids, title=title, year=None,
                                          slug=None, timeout=5, retries=0, query_limit=3, allow_title=bool(title),
                                          cfg={}, **kw)


def test_movie_is_found_by_id_in_one_call_without_title_search(plex):
    plex["matches"][(1, "tmdb://434784")] = [row("abc", "tmdb://434784", "imdb://tt5147042")]
    assert resolve("movie", {"tmdb": "434784"}, "Localized title") == "abc"
    assert plex["calls"] == [("matches", {"type": 1, "guid": "tmdb://434784", "includeGuids": 1})]


def test_show_uses_show_type_and_tries_the_next_id(plex):
    plex["matches"][(2, "tvdb://466849")] = [row("def", "tvdb://466849", kind="show")]
    assert resolve("show", {"tmdb": "298234", "tvdb": "466849"}) == "def"
    assert [c[1]["guid"] for c in plex["calls"]] == ["tmdb://298234", "tvdb://466849"]
    assert all(c[1]["type"] == 2 for c in plex["calls"])


def test_answer_with_other_ids_falls_back_to_title_search(plex):
    plex["matches"][(1, "tmdb://1")] = [row("wrong", "tmdb://2")]
    plex["search"] = [row("right", "tmdb://1")]
    assert resolve("movie", {"tmdb": "1"}, "Title") == "right"
    assert [c[0] for c in plex["calls"]] == ["matches", "search"]


def test_two_different_titles_for_one_id_are_not_guessed(plex):
    plex["matches"][(1, "tmdb://1")] = [row("a", "tmdb://1"), row("b", "tmdb://1")]
    assert resolve("movie", {"tmdb": "1"}) is None


def test_unknown_ids_without_title_resolve_to_nothing(plex):
    assert resolve("movie", {"tmdb": "9", "imdb": "tt9"}) is None
    assert [c[1]["guid"] for c in plex["calls"]] == ["tmdb://9", "imdb://tt9"]


def test_anime_mapping_items_skip_the_id_lookup(plex):
    plex["matches"][(2, "tmdb://1")] = [row("x", "tmdb://1", kind="show")]
    plex["search"] = [row("y", "tmdb://1", kind="show")]
    assert resolve("show", {"tmdb": "1"}, "Anime", skip_metadata_match=True) == "y"
    assert [c[0] for c in plex["calls"]] == ["search"]
