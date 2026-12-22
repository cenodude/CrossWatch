# tests/test_header_nav.py
# CrossWatch - Server rendered header navigation keeps existing tab attributes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import ui_frontend as ui


def _settings_tag(html: str) -> str:
    start = html.find('<button id="tab-settings"')
    return html[start:html.find(">", start) + 1]


def test_settings_tab_keeps_attributes_written_on_new_lines() -> None:
    html = (
        '<header>\n  <nav class="tabs" aria-label="[[t:navigation.primary]]">\n'
        '    <div class="cw-tabmenu" id="tab-settings-menu"><button id="tab-settings" data-class="x" class="tab" type="button"\n'
        '      title="Keep"\n      aria-label="Keep">Settings</button></div>\n'
        '    <div class="cw-nav-profile-menu" id="cw-nav-profile-menu"></div>\n  </nav>\n</header>'
    )
    tag = _settings_tag(ui._finish_primary_nav(html))
    assert tag.count("title=") == 1
    assert tag.count("aria-label=") == 1
    assert 'data-class="x"' in tag
    assert 'class="tab cw-mobile-card"' in tag


def test_settings_tab_gets_label_when_missing() -> None:
    html = (
        '<header>\n  <nav class="tabs" aria-label="[[t:navigation.primary]]">\n'
        '    <button id="tab-settings" class="tab" type="button">Settings</button>\n'
        '    <div class="cw-nav-profile-menu" id="cw-nav-profile-menu"></div>\n  </nav>\n</header>'
    )
    out = ui._finish_primary_nav(html)
    tag = _settings_tag(out)
    assert 'title="[[t:navigation.tabs.settings]]"' in tag
    assert 'aria-label="[[t:navigation.tabs.settings]]"' in tag
    assert "<span>Settings</span>" in out
    assert out.count('id="cw-notifications-button"') == 1
    assert 'id="cw-ask-button"' not in out
    assert out.count('id="cw-search-button"') == 1
    assert out.index('id="cw-search-button"') < out.index('id="cw-mobile-nav-toggle"') < out.index('id="cw-primary-navigation"')
    assert ui._finish_primary_nav(out) == out
