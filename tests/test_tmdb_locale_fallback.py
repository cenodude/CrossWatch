# tests/test_tmdb_locale_fallback.py
# CrossWatch - English fallback for untranslated TMDb plot, title and posters
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from providers.metadata._meta_TMDB import TmdbProvider

TUSCAN_NL = {
    "id": 242257,
    "title": "Toscaanse Bruiloft",
    "original_title": "Toscaanse Bruiloft",
    "original_language": "nl",
    "overview": "",
    "tagline": "",
    "release_date": "2014-02-13",
}
TUSCAN_EN = {**TUSCAN_NL, "title": "Tuscan Wedding", "overview": "English plot.", "tagline": "English tagline."}
NEED = {"poster": True, "backdrop": True, "overview": True, "tagline": True}


class FakeTmdb(TmdbProvider):
    def __init__(self, details: dict[str, dict], images: dict | None = None) -> None:
        super().__init__(lambda: {}, lambda cfg: None)
        self.details = details
        self.images = images or {"posters": [], "backdrops": [], "logos": []}
        self.calls: list[tuple[str, dict]] = []

    def _get(self, url: str, params: dict | None = None, *, quiet_404: bool = False) -> object:
        path = url.replace("https://api.themoviedb.org/3", "")
        self.calls.append((path, dict(params or {})))
        if path.endswith("/images"):
            return self.images
        return self.details[str((params or {}).get("language"))]

    def detail_languages(self) -> list[str]:
        return [p.get("language") for path, p in self.calls if not path.endswith("/images")]


def test_untranslated_locale_falls_back_to_english_plot_title_and_tagline() -> None:
    provider = FakeTmdb({"es-MX": TUSCAN_NL, "en-US": TUSCAN_EN})
    out = provider.fetch(entity="movie", ids={"tmdb": "242257"}, locale="es-MX", need=NEED)
    assert out["title"] == "Tuscan Wedding"
    assert out["overview"] == "English plot."
    assert out["tagline"] == "English tagline."
    assert provider.detail_languages() == ["es-MX", "en-US"]


def test_locale_matching_original_language_keeps_original_title() -> None:
    provider = FakeTmdb({"nl-NL": {**TUSCAN_NL, "overview": "Nederlandse plot."}, "en-US": TUSCAN_EN})
    out = provider.fetch(entity="movie", ids={"tmdb": "242257"}, locale="nl-NL", need=NEED)
    assert out["title"] == "Toscaanse Bruiloft"
    assert out["overview"] == "Nederlandse plot."
    assert provider.detail_languages() == ["nl-NL"]


def test_translated_locale_makes_no_english_call() -> None:
    translated = {**TUSCAN_NL, "title": "Boda en la Toscana", "overview": "Trama en español."}
    provider = FakeTmdb({"es-MX": translated})
    out = provider.fetch(entity="movie", ids={"tmdb": "242257"}, locale="es-MX", need=NEED)
    assert out["title"] == "Boda en la Toscana"
    assert out["overview"] == "Trama en español."
    assert provider.detail_languages() == ["es-MX"]


def test_english_original_title_makes_no_english_call() -> None:
    english_film = {"id": 2, "title": "Inception", "original_title": "Inception", "original_language": "en", "overview": "Trama.", "release_date": "2010-07-15"}
    provider = FakeTmdb({"es-MX": english_film})
    out = provider.fetch(entity="movie", ids={"tmdb": "2"}, locale="es-MX", need=NEED)
    assert out["title"] == "Inception"
    assert provider.detail_languages() == ["es-MX"]


def test_cantonese_film_keeps_chinese_title_for_chinese_locale() -> None:
    hk_film = {"id": 3, "title": "無間道", "original_title": "無間道", "original_language": "cn", "overview": "劇情。", "release_date": "2002-12-12"}
    provider = FakeTmdb({"zh-TW": hk_film})
    out = provider.fetch(entity="movie", ids={"tmdb": "3"}, locale="zh-TW", need=NEED)
    assert out["title"] == "無間道"
    assert provider.detail_languages() == ["zh-TW"]


def test_english_locale_never_makes_a_second_call() -> None:
    provider = FakeTmdb({"en-US": {**TUSCAN_EN, "overview": ""}})
    out = provider.fetch(entity="movie", ids={"tmdb": "242257"}, locale="en-US", need=NEED)
    assert "overview" not in out
    assert provider.detail_languages() == ["en-US"]


def test_show_title_falls_back_to_english_name() -> None:
    show_ko = {"id": 1, "name": "당신", "original_name": "당신", "original_language": "ko", "overview": "", "first_air_date": "2016-12-14"}
    show_en = {**show_ko, "name": "Will You Be There", "overview": "English plot."}
    provider = FakeTmdb({"es-MX": show_ko, "en-US": show_en})
    out = provider.fetch(entity="tv", ids={"tmdb": "1"}, locale="es-MX", need=NEED)
    assert out["title"] == "Will You Be There"
    assert out["overview"] == "English plot."


def test_failed_english_fallback_keeps_locale_result() -> None:
    provider = FakeTmdb({"es-MX": TUSCAN_NL})
    out = provider.fetch(entity="movie", ids={"tmdb": "242257"}, locale="es-MX", need=NEED)
    assert out["title"] == "Toscaanse Bruiloft"
    assert "overview" not in out


def test_posters_include_english_and_original_language_only_for_posters() -> None:
    images = {
        "posters": [{"file_path": "/nl.jpg", "iso_639_1": "nl"}],
        "backdrops": [{"file_path": "/nl-back.jpg", "iso_639_1": "nl"}, {"file_path": "/clean.jpg", "iso_639_1": None}],
        "logos": [],
    }
    provider = FakeTmdb({"es-MX": TUSCAN_NL, "en-US": TUSCAN_EN}, images)
    out = provider.fetch(entity="movie", ids={"tmdb": "242257"}, locale="es-MX", need=NEED)
    include = next(p for path, p in provider.calls if path.endswith("/images"))["include_image_language"]
    assert include.split(",") == ["es", "es-MX", "null", "en", "nl"]
    assert [p["url"].rsplit("/", 1)[-1] for p in out["images"]["poster"]] == ["nl.jpg"]
    assert [p["url"].rsplit("/", 1)[-1] for p in out["images"]["backdrop"]] == ["clean.jpg"]


def test_backdrops_keep_english_when_logos_are_requested_too() -> None:
    images = {
        "posters": [],
        "backdrops": [{"file_path": "/en-back.jpg", "iso_639_1": "en"}, {"file_path": "/nl-back.jpg", "iso_639_1": "nl"}],
        "logos": [{"file_path": "/en-logo.png", "iso_639_1": "en"}],
    }
    provider = FakeTmdb({"es-MX": TUSCAN_NL, "en-US": TUSCAN_EN}, images)
    out = provider.fetch(entity="movie", ids={"tmdb": "242257"}, locale="es-MX", need={"backdrop": True, "logo": True})
    assert [p["url"].rsplit("/", 1)[-1] for p in out["images"]["backdrop"]] == ["en-back.jpg"]
    assert [p["url"].rsplit("/", 1)[-1] for p in out["images"]["logo"]] == ["en-logo.png"]
