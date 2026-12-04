# tests/test_state_corrections.py
# CrossWatch - Saved corrections applied to stored provider data
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from services.state_corrections import apply_corrections

WRONG = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "1"}, "watched_at": "2026-01-02T00:00:00Z"}
RIGHT = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865"}, "watched_at": "2026-01-02T00:00:00Z"}
OTHER = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}}


def _state():
    correction = {"adds": {"items": {"tmdb:329865": RIGHT}}, "blocks": ["tmdb:1@2026"]}
    return {
        "providers": {
            "PLEX": {
                "history": {"baseline": {"items": {"tmdb:1@2026": WRONG, "tmdb:949": OTHER}}},
                "manual": {"history": correction},
                "instances": {
                    "P2": {"history": {"baseline": {"items": {"tmdb:1@2026": WRONG}}}, "manual": {"history": correction}},
                },
            },
            "TRAKT": {"history": {"baseline": {"items": {"tmdb:1@2026": WRONG}}}},
            "SIMKL": {"manual": {"history": correction}},
        }
    }


def test_corrections_only_change_accounts_that_hold_the_list():
    state = _state()
    out = apply_corrections(state, {"history"})
    plex = out["providers"]["PLEX"]
    assert set(plex["history"]["baseline"]["items"]) == {"tmdb:329865", "tmdb:949"}
    assert set(plex["instances"]["P2"]["history"]["baseline"]["items"]) == {"tmdb:329865"}
    assert set(out["providers"]["TRAKT"]["history"]["baseline"]["items"]) == {"tmdb:1@2026"}
    assert "history" not in out["providers"]["SIMKL"]
    assert set(state["providers"]["PLEX"]["history"]["baseline"]["items"]) == {"tmdb:1@2026", "tmdb:949"}


def test_features_without_corrections_are_left_alone():
    state = _state()
    assert apply_corrections(state, {"ratings"})["providers"]["PLEX"]["history"] is state["providers"]["PLEX"]["history"]
    assert apply_corrections({"providers": None}, {"history"}) == {"providers": None}
