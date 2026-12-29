// assets/auth/auth.fetcher.js
// CrossWatch - CrossWatch Fetcher connection UI
// Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
(function () {
  const I18N = () => window.CW?.I18n || window.__cwI18n;
  const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
  const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
  if (window._fetcherAuthPatched) return;
  window._fetcherAuthPatched = true;

  const Shared = window.CW.AuthShared;
  const { el, txt, notify, fetchJSON } = Shared;
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);
  const profile = Shared.createProfileAdapter({
    provider: "fetcher",
    configKey: "fetcher",
    label: "CrossWatch Fetcher",
    sectionId: "sec-fetcher",
    selectId: "fetcher_instance",
    storageKey: "cw.ui.fetcher.auth.instance.v1",
  });
  let sequence = 0;
  let known = null;
  let opened = null;

  const when = (seconds) => I18N()?.relative?.(seconds * 1000) || new Date(seconds * 1000).toLocaleString();

  function renderBrowsers(browsers) {
    const host = el("fetcher_browsers");
    if (!host) return;
    host.innerHTML = browsers.map((browser) => `<div class="fetcher-browser">
      <span class="material-symbols-rounded" aria-hidden="true">public</span>
      <span class="fetcher-browser-text"><strong>${esc(browser.name)}</strong><small>${browser.seen_at ? TH("connections.auth.fetcher.lastSeen", { time: when(browser.seen_at) }) : TH("connections.auth.fetcher.notSeen")}</small></span>
      <button type="button" class="btn" data-fetcher-remove="${esc(browser.id)}">${TH("connections.auth.fetcher.remove")}</button>
    </div>`).join("");
  }

  async function changed() {
    try { window.dispatchEvent(new CustomEvent("auth-changed")); } catch {}
    await window.CW?.ProvidersUI?.refreshAuthPresentation?.(true);
  }

  function openWindow() {
    const services = el("fetcher_services");
    if (!services) return;
    if (opened?.host !== services) {
      const version = encodeURIComponent(window.APP_VERSION || window.__CW_VERSION__ || "1");
      opened = { host: services, view: import(`/assets/js/fetcher-window.js?v=${version}`).then((module) => module.mountFetcherWindow(services)) };
    }
    const { view } = opened;
    view.then((shown) => shown.show(profile.getInstance())).catch(() => { opened = null; });
  }

  async function hydrate() {
    profile.ensureUI(() => { void hydrate(); });
    wire();
    const turn = ++sequence;
    if (el("sec-fetcher")?.getClientRects().length) openWindow();
    if (el("fetcher_address")) el("fetcher_address").value = location.origin;
    if (el("fetcher_get")) el("fetcher_get").href = window.CW?.HelpLinks?.url?.("fetcher") || "#";
    try {
      const reply = await fetchJSON(profile.api("/api/import/fetcher/status"), { cache: "no-store" });
      if (turn !== sequence) return;
      if (!reply.ok) throw new Error(txt(reply.data?.detail) || T("connections.auth.requestFailedShort"));
      const browsers = reply.data?.browsers || [];
      renderBrowsers(browsers);
      const found = `${profile.getInstance()}|${browsers.map((browser) => browser.id).join("|")}`;
      const other = known !== null && known !== found && known.split("|")[0] === profile.getInstance();
      known = found;
      if (other) void changed();
      Shared.setStatus("fetcher_msg", browsers.length > 0, T(browsers.length ? "connections.auth.connected" : "connections.auth.notConnected"));
    } catch (error) {
      if (turn !== sequence) return;
      renderBrowsers([]);
      Shared.setStatus("fetcher_msg", false, error?.message || T("connections.auth.notConnected"));
    }
  }

  async function removeBrowser(id) {
    const reply = await fetchJSON(profile.api(`/api/import/fetcher/browser/${encodeURIComponent(id)}`), { method: "DELETE", cache: "no-store" });
    if (!reply.ok) notify(txt(reply.data?.detail) || T("connections.auth.requestFailedShort"));
    await hydrate();
  }

  async function disconnect() {
    try {
      const reply = await fetchJSON(profile.api("/api/fetcher/disconnect"), { method: "POST", cache: "no-store" });
      if (Shared.reportProviderUsage(reply)) return;
      if (!reply.ok || reply.data?.ok === false) throw new Error(txt(reply.data?.error) || T("connections.auth.requestFailedShort"));
      notify(T("connections.auth.gen.disconnected", { provider: "CrossWatch Fetcher" }));
      await hydrate();
    } catch (error) {
      notify(error?.message || T("connections.auth.requestFailedShort"));
    }
  }

  function wire() {
    const section = el("sec-fetcher");
    if (!section || section.__fetcherWired) return;
    section.__fetcherWired = true;
    const texts = { "#fetcher_connect label": "connections.auth.fetcher.address", "#fetcher_copy": "connections.auth.copy", "#fetcher_get": "connections.auth.fetcher.get" };
    for (const [selector, key] of Object.entries(texts)) section.querySelector(selector).textContent = T(key);
    const copy = el("fetcher_copy");
    copy?.addEventListener("click", () => void Shared.copyField(el("fetcher_address"), copy, { copiedText: T("connections.auth.copied") }));
    el("fetcher_disconnect")?.addEventListener("click", () => void disconnect());
    el("fetcher_browsers")?.addEventListener("click", (event) => {
      const button = event.target.closest("[data-fetcher-remove]");
      if (!button) return;
      button.disabled = true;
      void removeBrowser(button.dataset.fetcherRemove);
    });
  }

  function returned() {
    if (document.visibilityState === "visible" && el("sec-fetcher")?.getClientRects().length) void hydrate();
  }

  document.addEventListener("visibilitychange", returned);
  window.addEventListener("focus", returned, { passive: true });
  window.initFetcherAuthUI = () => { void hydrate(); };
  window.cwAuth = window.cwAuth || {};
  window.cwAuth.fetcher = { init: window.initFetcherAuthUI, hydrate };
})();
