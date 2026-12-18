# tests/test_playlist_memo.py
# CrossWatch - Playlist snapshot file cache tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest

from providers.sync import _playlist_memo as playlist_memo
from cw_platform.playlists import PlaylistItem


@pytest.fixture()
def memo_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    folder = tmp_path / "playlist_memo"
    monkeypatch.setattr(playlist_memo, "_memo_dir", lambda: folder)
    return folder


def _items(count: int = 2) -> list[PlaylistItem]:
    return [
        PlaylistItem(key=f"tmdb:{n}", item={"type": "movie", "ids": {"tmdb": str(n)}, "title": f"Movie {n}"}, playlist_item_id=str(n), position=n)
        for n in range(1, count + 1)
    ]


def test_a_list_is_read_back_from_its_file_while_the_stamp_matches(memo_dir: Path) -> None:
    playlist_memo.memo_put("trakt", "default", "101", ("2026-12-17T10:00:00Z", 2), _items())

    assert playlist_memo.memo_get("trakt", "default", "101", ("2026-12-17T10:00:00Z", 2)) == _items()
    assert playlist_memo.memo_get("trakt", "default", "101", ("2026-12-17T11:00:00Z", 2)) is None
    assert playlist_memo.memo_get("trakt", "default", "101", ("2026-12-17T10:00:00Z", 3)) is None
    assert playlist_memo.memo_get("trakt", "other", "101", ("2026-12-17T10:00:00Z", 2)) is None
    assert playlist_memo.memo_get("simkl", "default", "101", ("2026-12-17T10:00:00Z", 2)) is None
    assert len(list(memo_dir.glob("trakt.*.json"))) == 1


def test_a_list_without_a_stamp_is_not_kept(memo_dir: Path) -> None:
    playlist_memo.memo_put("trakt", "default", "101", None, _items())

    assert playlist_memo.memo_get("trakt", "default", "101", None) is None
    assert not memo_dir.exists() or not list(memo_dir.iterdir())


def test_an_old_file_is_not_used_past_the_age_the_caller_allows(memo_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stamp = ("2026-12-17T10:00:00Z", 2)
    playlist_memo.memo_put("tmdb", "default", "101", stamp, _items())
    later = time.time() + 3601
    monkeypatch.setattr(playlist_memo.time, "time", lambda: later)

    assert playlist_memo.memo_get("tmdb", "default", "101", stamp, max_age=3600) is None
    assert playlist_memo.memo_get("tmdb", "default", "101", stamp) == _items()


def test_an_old_file_is_used_while_its_stamp_matches_and_no_age_is_set(memo_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    playlist_memo.memo_put("trakt", "default", "101", ("2026-12-17T10:00:00Z", 2), _items())
    later = time.time() + 30 * 24 * 3600
    monkeypatch.setattr(playlist_memo.time, "time", lambda: later)

    assert playlist_memo.memo_get("trakt", "default", "101", ("2026-12-17T10:00:00Z", 2)) == _items()
    assert playlist_memo.memo_get("trakt", "default", "101", ("2026-12-17T10:00:00Z", 3)) is None


@pytest.mark.parametrize(("provider", "limited"), [
    ("tmdb", True), ("flicklist", True), ("trakt", False), ("mdblist", False), ("simkl", False), ("floppy", False),
])
def test_only_lists_without_a_reliable_stamp_age_out(memo_dir: Path, monkeypatch: pytest.MonkeyPatch, provider: str, limited: bool) -> None:
    import importlib

    module = importlib.import_module(f"providers.sync.{provider}._playlists")
    monkeypatch.setattr(module, "_instance_id", lambda adapter: "default")
    stamp = ("2026-12-17T10:00:00Z", 2)
    playlist_memo.memo_put(provider, "default", "101", stamp, _items())
    later = time.time() + 6 * 3600 + 1
    monkeypatch.setattr(playlist_memo.time, "time", lambda: later)

    assert module._memo_get(object(), "101", stamp) == (None if limited else _items())


def test_a_write_drops_the_file(memo_dir: Path) -> None:
    playlist_memo.memo_put("trakt", "default", "101", ("2026-12-17T10:00:00Z", 2), _items())
    playlist_memo.memo_drop("trakt", "default", "101")

    assert playlist_memo.memo_get("trakt", "default", "101", ("2026-12-17T10:00:00Z", 2)) is None
    assert not list(memo_dir.glob("*.json"))


def test_lists_are_kept_without_a_count_limit(memo_dir: Path) -> None:
    stamp: tuple[str, Any] = ("2026-12-17T10:00:00Z", 1)
    for n in range(40):
        playlist_memo.memo_put("mdblist", "default", str(n), stamp, _items(1))

    assert all(playlist_memo.memo_get("mdblist", "default", str(n), stamp) == _items(1) for n in range(40))


def test_lists_gone_from_the_account_lose_their_file(memo_dir: Path) -> None:
    stamp: tuple[str, Any] = ("2026-12-17T10:00:00Z", 1)
    for lid in ("1", "2", "public-9"):
        playlist_memo.memo_put("trakt", "default", lid, stamp, _items(1))
    playlist_memo.memo_put("trakt", "other", "2", stamp, _items(1))

    playlist_memo.memo_lists("trakt", "default", ["1", "2"])
    playlist_memo.memo_lists("trakt", "default", ["1"])

    assert playlist_memo.memo_get("trakt", "default", "1", stamp) == _items(1)
    assert playlist_memo.memo_get("trakt", "default", "2", stamp) is None
    assert playlist_memo.memo_get("trakt", "default", "public-9", stamp) == _items(1)
    assert playlist_memo.memo_get("trakt", "other", "2", stamp) == _items(1)


def test_files_from_the_old_name_format_are_removed(memo_dir: Path) -> None:
    memo_dir.mkdir(parents=True)
    old = memo_dir / ("trakt." + "a" * 24 + ".json")
    old.write_text("{}", "utf-8")
    playlist_memo.memo_put("trakt", "default", "1", ("2026-12-17T10:00:00Z", 1), _items(1))

    playlist_memo.memo_lists("trakt", "default", ["1"])

    assert not old.exists()
    assert playlist_memo.memo_get("trakt", "default", "1", ("2026-12-17T10:00:00Z", 1)) == _items(1)


def test_a_list_that_cannot_be_written_leaves_no_file(memo_dir: Path) -> None:
    playlist_memo.memo_put("trakt", "default", "101", ("2026-12-17T10:00:00Z", 1), [PlaylistItem(key="tmdb:1", item={"bad": {1, 2}})])

    assert playlist_memo.memo_get("trakt", "default", "101", ("2026-12-17T10:00:00Z", 1)) is None
    assert not memo_dir.exists() or not list(memo_dir.glob("*.json"))


def test_capture_mode_leaves_the_files_alone(memo_dir: Path) -> None:
    from cw_platform import capture_mode

    playlist_memo.memo_put("trakt", "default", "101", ("a", 2), _items())
    playlist_memo.memo_lists("trakt", "default", ["101"])
    with capture_mode.capture("TRAKT"):
        playlist_memo.memo_put("trakt", "default", "202", ("a", 2), _items())
        playlist_memo.memo_lists("trakt", "default", [])
        playlist_memo.memo_drop("trakt", "default", "101")
    assert playlist_memo.memo_get("trakt", "default", "101", ("a", 2)) == _items()
    assert playlist_memo.memo_get("trakt", "default", "202", ("a", 2)) is None
