# providers/auth/_auth_FETCHER.py
# CrossWatch - CrossWatch Fetcher connection
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping, MutableMapping
from typing import Any

from ._auth_base import AuthManifest, AuthProvider, AuthStatus
from cw_platform.provider_instances import get_instance_block, normalize_instance_id

__VERSION__ = "0.1"


def is_configured(block: Mapping[str, Any] | None) -> bool:
    from services.fetcher import is_configured as configured

    return configured(block)


class FetcherAuth(AuthProvider):
    name = "FETCHER"

    def manifest(self) -> AuthManifest:
        return AuthManifest(
            name="FETCHER",
            label="Fetcher",
            flow="browser_extension",
            fields=[],
            actions={"start": False, "finish": False, "refresh": False, "disconnect": True},
            notes="Connect from the CrossWatch Fetcher browser extension.",
        )

    def capabilities(self) -> dict[str, Any]:
        return {"watchlist": False, "ratings": False, "history": True, "progress": True}

    def get_status(self, cfg: Mapping[str, Any], *, instance_id: Any = None) -> AuthStatus:
        inst = normalize_instance_id(instance_id)
        return AuthStatus(connected=is_configured(get_instance_block(cfg, "fetcher", inst)),
                          label="Fetcher" if inst == "default" else f"Fetcher ({inst})")

    def start(self, cfg: MutableMapping[str, Any] | None = None, redirect_uri: str | None = None, *, instance_id: Any = None) -> dict[str, Any]:
        return {}

    def finish(self, cfg: MutableMapping[str, Any] | None = None, *, instance_id: Any = None, **payload: Any) -> AuthStatus:
        return self.get_status(cfg or {}, instance_id=instance_id)

    def refresh(self, cfg: MutableMapping[str, Any], *, instance_id: Any = None) -> AuthStatus:
        return self.get_status(cfg, instance_id=instance_id)

    def disconnect(self, cfg: MutableMapping[str, Any] | None = None, *, instance_id: Any = None) -> AuthStatus:
        from cw_platform.config_base import load_config
        from services.fetcher import remove_browser

        remove_browser(normalize_instance_id(instance_id))
        return self.get_status(load_config() or {}, instance_id=instance_id)


def html() -> str:
    return r"""<div class="section" id="sec-fetcher">
  <div class="head" data-toggle-section="sec-fetcher">
    <span class="chev"></span><strong>Fetcher</strong>
  </div>

  <div class="body">
    <div class="cw-panel">
      <div class="cw-meta-provider-panel active" data-provider="fetcher">
        <div class="cw-panel-head">
          <div>
            <div class="cw-panel-title">Fetcher</div>
          </div>
        </div>

        <div class="cw-subtiles" style="margin-top:2px">
          <button type="button" class="cw-subtile active" data-sub="auth">Browsers</button>
          <button type="button" class="cw-subtile" data-sub="services">Services</button>
        </div>

        <div class="cw-subpanels">
          <div class="cw-subpanel active" data-sub="auth">
            <div class="cw-auth-journey" style="--cw-auth-c1:45,226,255;--cw-auth-c2:124,92,255;--cw-auth-logo:url('/assets/img/FETCHER.svg')">
              <div class="cw-auth-journey-text">
                <div class="cw-auth-journey-title">Connect your browser</div>
                <div class="cw-auth-journey-copy">Install CrossWatch Fetcher in your browser and enter the address below. CrossWatch then asks you to approve the browser.</div>
              </div>
            </div>
            <div id="fetcher_connect">
              <div class="fetcher-row fetcher-stores" role="group" aria-labelledby="fetcher_get">
                <span id="fetcher_get">Get the extension</span>
                <a class="btn" href="https://chromewebstore.google.com/detail/crosswatch-fetcher/iahamlepflhfhdfiikmemgoacmihlmap" target="_blank" rel="noopener noreferrer"><img src="/assets/img/browsers/chrome.png" alt="" width="20" height="20">Chrome, Edge, Brave</a>
                <a class="btn" href="https://addons.mozilla.org/firefox/addon/crosswatch-fetcher/" target="_blank" rel="noopener noreferrer"><img src="/assets/img/browsers/firefox.png" alt="" width="20" height="20">Firefox</a>
              </div>
              <label for="fetcher_address">Address for the extension</label>
              <div class="fetcher-row">
                <input id="fetcher_address" class="grow" readonly autocomplete="off" spellcheck="false">
                <button id="fetcher_copy" class="btn" type="button">Copy</button>
              </div>
            </div>
            <div id="fetcher_browsers" class="fetcher-browsers"></div>
            <div id="fetcher_actions_row" class="inline" style="margin-top:12px">
              <button id="fetcher_disconnect" class="btn danger" type="button">Delete</button>
              <div id="fetcher_msg" class="msg ok hidden" aria-live="polite"></div>
            </div>
          </div>
          <div class="cw-subpanel" data-sub="services"><div id="fetcher_services" class="fetcher-window"></div></div>
        </div>
      </div>
    </div>
  </div>
</div>
"""
