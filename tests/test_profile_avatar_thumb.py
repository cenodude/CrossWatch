# tests/test_profile_avatar_thumb.py
# CrossWatch - Profile pictures are served as a small saved copy
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import builtins
from pathlib import Path

import pytest
from PIL import Image

from api import profileAPI


def _picture(path: Path, size: int, mode: str = "RGB") -> Path:
    Image.new(mode, (size, size), (200, 40, 40, 128) if mode == "RGBA" else (200, 40, 40)).save(path)
    return path


def test_a_large_picture_is_served_as_a_small_copy(tmp_path: Path) -> None:
    source = _picture(tmp_path / ("a" * 32 + ".jpg"), 1024)
    response = profileAPI._avatar_file_response(source, "image/jpeg")
    assert response.media_type == "image/webp" and Path(response.path).name == "a" * 32 + ".thumb.webp"
    with Image.open(response.path) as thumb:
        assert thumb.size == (profileAPI.AVATAR_THUMB_SIZE, profileAPI.AVATAR_THUMB_SIZE)
    assert profileAPI._avatar_file_response(source, "image/jpeg").path == response.path


def test_a_see_through_picture_keeps_its_transparency(tmp_path: Path) -> None:
    source = _picture(tmp_path / ("b" * 32 + ".png"), 800, "RGBA")
    with Image.open(profileAPI._avatar_file_response(source, "image/png").path) as thumb:
        assert "A" in thumb.getbands()


def test_a_small_picture_is_served_as_it_is(tmp_path: Path) -> None:
    source = _picture(tmp_path / ("c" * 32 + ".jpg"), 200)
    response = profileAPI._avatar_file_response(source, "image/jpeg")
    assert Path(response.path) == source and response.media_type == "image/jpeg"


def test_without_pillow_the_original_is_served(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = _picture(tmp_path / ("d" * 32 + ".jpg"), 1024)
    real_import = builtins.__import__

    def blocked(name: str, *args, **kwargs):
        if name == "PIL" or name.startswith("PIL."):
            raise ImportError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", blocked)
    assert Path(profileAPI._avatar_file_response(source, "image/jpeg").path) == source


def test_removing_a_picture_removes_its_copy(tmp_path: Path) -> None:
    source = _picture(tmp_path / ("e" * 32 + ".jpg"), 1024)
    thumb = Path(profileAPI._avatar_file_response(source, "image/jpeg").path)
    profileAPI._remove_avatar_file(source)
    assert not source.exists() and not thumb.exists()
