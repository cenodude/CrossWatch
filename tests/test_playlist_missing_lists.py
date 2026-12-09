# tests/test_playlist_missing_lists.py
# CrossWatch - Lists that were deleted at the provider
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.playlists import PlaylistAuthError, PlaylistPermissionError, PlaylistUnavailableError
from providers.sync.crosswatch._playlists import CrossWatchPlaylistNotFound
from providers.sync.plex._playlists import PlaylistGone, PlaylistNotFound
from services import playlists as svc
from tests.test_playlists_service import _cfg, _seed_endpoints, fake_providers

GONE = "A list in this sync is private, deleted or no longer shared with you"


def _raise(exc):
    def fail(*a, **k):
        raise exc
    return fail


def test_sync_into_a_deleted_list_says_why(config_base, fake_providers) -> None:
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]
    del fake_providers["PLEX"].pl["T1"]
    assert svc.preview_mapping(cfg, mid) == {"ok": False, "error": GONE}
    assert svc.run_mapping(cfg, mid) == {"ok": False, "error": GONE}


def test_refresh_marks_a_deleted_list_and_clears_it_when_it_is_back(config_base, fake_providers) -> None:
    cfg = _cfg()
    _e1, e2 = _seed_endpoints(cfg)
    plex = fake_providers["PLEX"]
    working = plex.get_playlist_snapshot
    plex.get_playlist_snapshot = _raise(PlaylistUnavailableError("gone"))
    assert svc.sync_endpoint(cfg, e2)["endpoint"]["missing"] is True
    plex.get_playlist_snapshot = working
    back = svc.sync_endpoint(cfg, e2)["endpoint"]
    assert "missing" not in back and back["item_count"] == 0


def test_refresh_does_not_call_a_list_missing_when_the_read_just_failed(config_base, fake_providers) -> None:
    cfg = _cfg()
    _e1, e2 = _seed_endpoints(cfg)
    plex = fake_providers["PLEX"]
    for exc in (RuntimeError("timeout"), PlaylistAuthError("reconnect"), PlaylistPermissionError("admin only")):
        plex.get_playlist_snapshot = _raise(exc)
        assert "missing" not in svc.sync_endpoint(cfg, e2)["endpoint"]


def test_provider_not_found_errors_count_as_unavailable() -> None:
    assert issubclass(CrossWatchPlaylistNotFound, PlaylistUnavailableError)
    assert issubclass(PlaylistGone, PlaylistUnavailableError) and issubclass(PlaylistGone, PlaylistNotFound)
    assert not issubclass(PlaylistNotFound, PlaylistUnavailableError)
