# tests/test_art_sized_copies.py
# CrossWatch - Large saved artwork is served compressed and at the requested width
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import builtins
import os
from pathlib import Path

import pytest
from PIL import Image

from api import metaAPI


@pytest.fixture()
def cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(metaAPI, "_env", lambda: (None, tmp_path / "cache", None))
    return tmp_path


def _picture(path: Path, size: tuple[int, int], mode: str = "RGB") -> Path:
    Image.new(mode, size, (30, 60, 90, 120) if mode == "RGBA" else (30, 60, 90)).save(path)
    return path


def test_a_large_backdrop_is_served_at_the_requested_width(cache: Path) -> None:
    source = _picture(cache / "tv_1_backdrop.jpg", (1920, 1080))
    path, mime = metaAPI._sized_art_file(str(source), "image/jpeg", "w300")
    assert mime == "image/webp" and Path(path).parent == (cache / "cache" / "art").resolve()
    with Image.open(path) as small:
        assert small.size == (300, 169)
    assert metaAPI._sized_art_file(str(source), "image/jpeg", "w300") == (path, mime)


@pytest.mark.parametrize("size", ["original", "w1920", "w2000"])
def test_a_picture_that_already_fits_is_served_as_it_is(cache: Path, size: str) -> None:
    source = _picture(cache / "tv_2_backdrop.jpg", (1920, 1080))
    assert metaAPI._sized_art_file(str(source), "image/jpeg", size) == (str(source), "image/jpeg")


def test_a_see_through_logo_keeps_its_transparency(cache: Path) -> None:
    source = _picture(cache / "tv_3_logo.png", (800, 310), "RGBA")
    path, _ = metaAPI._sized_art_file(str(source), "image/png", "w300")
    with Image.open(path) as small:
        assert "A" in small.getbands() and small.width == 300


def test_a_replaced_picture_gets_a_new_copy(cache: Path) -> None:
    source = _picture(cache / "tv_4_backdrop.jpg", (1920, 1080))
    first, _ = metaAPI._sized_art_file(str(source), "image/jpeg", "w780")
    _picture(source, (1600, 900))
    os.utime(source, ns=(source.stat().st_atime_ns, source.stat().st_mtime_ns + 10_000_000))
    second, _ = metaAPI._sized_art_file(str(source), "image/jpeg", "w780")
    assert second != first
    with Image.open(second) as small:
        assert small.size == (780, 439)


def test_without_pillow_the_original_is_served(cache: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = _picture(cache / "tv_5_backdrop.jpg", (1920, 1080))
    real_import = builtins.__import__

    def blocked(name: str, *args, **kwargs):
        if name == "PIL" or name.startswith("PIL."):
            raise ImportError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", blocked)
    assert metaAPI._sized_art_file(str(source), "image/jpeg", "w300") == (str(source), "image/jpeg")


def _photo(path: Path) -> Path:
    Image.effect_noise((1920, 1080), 60).convert("RGB").save(path, quality=95)
    return path


def test_fanart_images_are_compressed_at_full_size_by_default(cache: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metaAPI, "load_config", lambda: {"fanart": {"enabled": True}})
    source = _photo(cache / "fanart_backdrop.jpg")
    path, mime = metaAPI._packed_art_file(str(source), "image/jpeg")
    assert mime == "image/webp" and Path(path).stat().st_size < source.stat().st_size
    with Image.open(path) as packed:
        assert packed.size == (1920, 1080)
    assert metaAPI._packed_art_file(str(source), "image/jpeg") == (path, mime)


def test_turning_compression_off_serves_the_original(cache: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metaAPI, "load_config", lambda: {"fanart": {"enabled": True, "compress": False}})
    source = _photo(cache / "fanart_backdrop.jpg")
    assert metaAPI._packed_art_file(str(source), "image/jpeg") == (str(source), "image/jpeg")


def test_an_image_that_does_not_get_smaller_is_kept(cache: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metaAPI, "load_config", lambda: {"fanart": {"enabled": True}})
    source = cache / "squeezed.webp"
    Image.effect_noise((400, 300), 60).convert("RGB").save(source, "WEBP", quality=5)
    assert metaAPI._packed_art_file(str(source), "image/webp") == (str(source), "image/webp")
    assert list((cache / "cache" / "art").glob("*.keep"))
    assert metaAPI._packed_art_file(str(source), "image/webp") == (str(source), "image/webp")


def test_a_compressed_backdrop_can_still_be_served_smaller(cache: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metaAPI, "load_config", lambda: {"fanart": {"enabled": True}})
    packed, mime = metaAPI._packed_art_file(str(_photo(cache / "fanart_backdrop.jpg")), "image/jpeg")
    path, _ = metaAPI._sized_art_file(packed, mime, "w300")
    with Image.open(path) as small:
        assert small.size == (300, 169)


def test_the_compression_setting_is_saved(monkeypatch: pytest.MonkeyPatch) -> None:
    saved: dict = {}
    monkeypatch.setattr(metaAPI, "load_config", lambda: {"fanart": {"enabled": True}})
    monkeypatch.setattr(metaAPI, "save_config", saved.update)
    assert metaAPI.api_fanart_settings({"compress": False})["compress"] is False
    assert saved["fanart"]["compress"] is False
    assert metaAPI.api_fanart_settings({"logos": "fanart"})["compress"] is True
