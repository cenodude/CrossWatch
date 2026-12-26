# providers/auth/request_servers.py
# CrossWatch - Connection panels for Radarr and Sonarr
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.modules_registry import REQUEST_SERVERS

_SUBS = (("auth", "Authentication"), ("settings", "Settings"))


def panel_html(kind: str) -> str:
    label = REQUEST_SERVERS[kind]
    tiles = "".join(
        f'<button type="button" class="cw-subtile{" active" if sub == "auth" else ""}" data-sub="{sub}">{title}</button>'
        for sub, title in _SUBS
    )
    panels = "".join(
        f'<div class="cw-subpanel{" active" if sub == "auth" else ""}" data-sub="{sub}"><div id="{kind}_{sub}" class="cw-rs-form"></div></div>'
        for sub, _ in _SUBS
    )
    return (
        f'<div class="section" id="sec-{kind}">'
        f'<div class="head" data-toggle-section="sec-{kind}"><span class="chev"></span><strong>{label}</strong></div>'
        f'<div class="body"><div class="cw-panel"><div class="cw-meta-provider-panel active" data-provider="{kind}">'
        f'<div class="cw-panel-head"><div><div class="cw-panel-title">{label}</div></div></div>'
        f'<div class="cw-subtiles">{tiles}</div>'
        f'<div class="cw-subpanels">{panels}</div>'
        "</div></div></div></div>"
    )


def panels_html() -> dict[str, str]:
    return {kind: panel_html(kind) for kind in REQUEST_SERVERS}
