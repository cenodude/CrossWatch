# tests/test_asset_versions.py
# CrossWatch - Each asset is versioned by its own content so a deploy only reloads changed files
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import ui_frontend
from cw_platform import i18n

ROOT = Path(ui_frontend.__file__).resolve().parent


def _hash(rel: str) -> str:
    return hashlib.sha256((ROOT / rel.lstrip("/")).read_bytes()).hexdigest()[:12]


def test_every_page_asset_carries_its_own_content_hash() -> None:
    html = ui_frontend.get_index_html()
    refs = dict(re.findall(r'(/assets/[A-Za-z0-9_./-]+)\?v=([0-9a-f]{12})"', html))
    assert refs["/assets/helpers/core.js"] == _hash("/assets/helpers/core.js")
    assert refs["/assets/css/pages.css"] == _hash("/assets/css/pages.css")
    assert "__CW_VERSION__" not in html and "__CW_ASSET_VERSIONS__" not in html


def test_lazy_page_modules_are_listed_for_the_page_loader_only_for_admins() -> None:
    admin = json.loads(re.search(r"__cwAssetVersions=(\{.*?\});", ui_frontend.get_index_html()).group(1))
    assert admin["/assets/js/tracker.js"] == _hash("/assets/js/tracker.js")
    assert admin["/assets/js/scrobbler.js"] == _hash("/assets/js/scrobbler.js")
    managed = re.search(r"__cwAssetVersions=(\{.*?\});", ui_frontend.get_index_html(include_admin=False)).group(1)
    assert managed == "{}"


def test_each_language_bundle_has_its_own_version() -> None:
    head = i18n.head_tags("nl", "__CW_VERSION__")
    assert f"/assets/locales/en.js?v={i18n.bundle_token('en')}" in head
    assert f"/assets/locales/nl.js?v={i18n.bundle_token('nl')}" in head
    assert i18n.bundle_token("en") != i18n.bundle_token("nl")
