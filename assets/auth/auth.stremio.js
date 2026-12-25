// assets/auth/auth.stremio.js
// CrossWatch - Stremio Auth UI
// Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  if (window._stremioAuthPatched) return;
  window._stremioAuthPatched = true;

  const Shared = window.CW.AuthShared;
  const el = Shared.el;
  const txt = Shared.txt;
  const note = Shared.notify;
  const profile = Shared.createProfileAdapter({
    provider: "stremio",
    configKey: "stremio",
    label: "Stremio",
    sectionId: "sec-stremio",
    selectId: "stremio_instance",
    storageKey: "cw.ui.stremio.auth.instance.v1",
  });

  const DEVICE_ERRORS = {
    network_error: "connections.auth.gen.apiUnreachable",
    slow_down: "connections.auth.gen.slowDown",
    access_denied: "connections.auth.gen.rejectedCreds",
    invalid_response: "connections.validation.returnedUnexpected",
  };

  let connected = false;
  let poller = null;
  let countdownTimer = 0;
  let expiresAt = 0;
  let methodOverride = "";

  function api(path) {
    return profile.api(path);
  }

  function syncConnectLocked() {
    try { Shared.setConnectLocked(["stremio_connect", "stremio_device_start"], connected); } catch {}
  }

  function setConn(ok, msg) {
    connected = !!ok;
    syncConnectLocked();
    return Shared.setStatus("stremio_msg", ok, msg || (ok ? T("connections.auth.connected") : T("connections.auth.notConnected")));
  }

  function friendlyError(data) {
    const reason = txt(data?.reason || data?.error);
    switch (reason) {
      case "missing_credentials": return T("connections.auth.gen.enterEmailPassword", {provider: "Stremio"});
      case "invalid_credentials": return T("connections.auth.gen.rejectedCreds", {provider: "Stremio"});
      case "unreachable": return T("connections.auth.gen.apiUnreachable", {provider: "Stremio"});
      case "service_unavailable": return T("connections.auth.gen.apiUnavailable", {provider: "Stremio"});
      case "invalid_response": return T("connections.validation.returnedUnexpected", {provider: "Stremio"});
      default: return txt(data?.error) || T("connections.auth.gen.connectionFailed", {provider: "Stremio"});
    }
  }

  function deviceError(status) {
    return T(DEVICE_ERRORS[txt(status)] || "connections.auth.gen.deviceStartFailed", {provider: "Stremio"});
  }

  function connectedText(method) {
    return method === "device_code" ? T("connections.auth.withDevice") : T("connections.auth.stremio.withAccount");
  }

  function setMethodUI(method) {
    const active = method === "credentials" ? "credentials" : "device_code";
    document.querySelectorAll("#sec-stremio .str-method").forEach((btn) => {
      const on = btn.dataset.method === active;
      btn.classList.toggle("active", on);
      btn.setAttribute("aria-selected", on ? "true" : "false");
    });
    document.querySelectorAll("#sec-stremio [data-method-actions]").forEach((node) => {
      node.classList.toggle("hidden", node.dataset.methodActions !== active);
    });
    if (el("stremio_device_panel")) el("stremio_device_panel").style.display = active === "device_code" ? "" : "none";
    if (el("stremio_credentials_panel")) el("stremio_credentials_panel").style.display = active === "credentials" ? "" : "none";
  }

  function showCode(show) {
    el("stremio_qc_state")?.classList.toggle("hidden", !show);
    el("stremio_device_start")?.classList.toggle("hidden", show);
    el("stremio_device_cancel")?.classList.toggle("hidden", !show);
  }

  function stopDevice() {
    poller?.stop();
    clearInterval(countdownTimer);
    countdownTimer = 0;
    expiresAt = 0;
    showCode(false);
  }

  function expireDevice() {
    stopDevice();
    setConn(connected, T("connections.auth.gen.codeExpired", {provider: "Stremio"}));
  }

  function updateCountdown() {
    const left = Math.max(0, Math.ceil((expiresAt - Date.now()) / 1000));
    if (!left) { expireDevice(); return; }
    if (el("stremio_qc_timer")) el("stremio_qc_timer").textContent = T("connections.auth.expiresIn", {time: Math.floor(left / 60) + ":" + String(left % 60).padStart(2, "0")});
  }

  async function announceConnected() {
    note(T("connections.auth.gen.connected", {provider: "Stremio"}));
    try { window.dispatchEvent(new CustomEvent("auth-changed")); } catch {}
    await window.CW?.ProvidersUI?.refreshAuthPresentation?.(true);
  }

  function pollDevice(data) {
    poller = poller || Shared.createDevicePoll({
      url: () => api("/api/stremio/device/poll"),
      body: "{}",
      classify: (_status, body) => {
        const status = txt(body?.status);
        if (body?.ok) return { state: "authorized" };
        if (status === "expired_token" || status === "no_device_code") return { state: "expired" };
        if (status === "slow_down") return { state: "slow_down" };
        if (status === "access_denied" || status === "invalid_response") return { state: "terminal", message: deviceError(status) };
        return { state: status === "authorization_pending" ? "pending" : "network" };
      },
      onAuthorized: async () => {
        stopDevice();
        methodOverride = "";
        setConn(true, connectedText("device_code"));
        await announceConnected();
      },
      onExpired: expireDevice,
      onTimeout: expireDevice,
      onTerminal: (verdict) => {
        stopDevice();
        setConn(connected, verdict?.message || deviceError(""));
      },
    });
    const seconds = Number(data?.expires_in) || Math.max(1, Number(data?.expires_at || 0) - Math.floor(Date.now() / 1000));
    expiresAt = Date.now() + seconds * 1000;
    if (el("stremio_qc_code")) el("stremio_qc_code").textContent = txt(data?.user_code);
    if (el("stremio_qc_help")) el("stremio_qc_help").textContent = T("connections.auth.stremio.open");
    if (el("stremio_qc_status")) el("stremio_qc_status").textContent = T("connections.auth.waitingApproval");
    clearInterval(countdownTimer);
    countdownTimer = setInterval(updateCountdown, 1000);
    updateCountdown();
    showCode(true);
    setConn(connected, T("connections.auth.waitingDevice"));
    poller.start({ intervalMs: Math.max(5, Number(data?.interval) || 5) * 1000, deadlineMs: expiresAt });
  }

  async function onDeviceStart() {
    stopDevice();
    methodOverride = "device_code";
    const instance = profile.getInstance();
    const win = Shared.openWaitWindow("Stremio", T("connections.auth.gen.requestingCode", {provider: "Stremio"}), "STREMIO");
    const btn = el("stremio_device_start");
    if (btn) { btn.disabled = true; btn.classList.add("busy"); }
    try {
      const r = await Shared.fetchJSON(api("/api/stremio/device/start"), { method: "POST", cache: "no-store" });
      const data = r.data || {};
      if (!r.ok || !data.ok) throw new Error(deviceError(data.error));
      if (profile.getInstance() !== instance) { Shared.closeWaitWindow(win); return; }
      pollDevice(data);
      const shown = Shared.showWaitCode(win, { key: "STREMIO", label: "Stremio", code: txt(data.user_code), url: txt(data.verification_uri), shouldContinue: () => !!poller?.isRunning() });
      if (!shown) note(T("connections.auth.stremio.popup"));
    } catch (e) {
      Shared.closeWaitWindow(win);
      stopDevice();
      const msg = e?.message || deviceError("");
      setConn(connected, msg);
      note(msg);
    } finally {
      if (btn) { btn.disabled = false; btn.classList.remove("busy"); }
    }
  }

  async function onDeviceCancel() {
    stopDevice();
    try { await Shared.fetchJSON(api("/api/stremio/device/cancel"), { method: "POST", cache: "no-store" }); } catch {}
    await hydrate();
  }

  function onMethodClick(ev) {
    methodOverride = ev.currentTarget.dataset.method;
    setMethodUI(methodOverride);
    if (methodOverride === "credentials" && poller?.isRunning()) void onDeviceCancel();
  }

  function addonAge(seconds) {
    const s = Math.max(0, Number(seconds) || 0);
    if (s < 90) return "just now";
    if (s < 5400) return Math.round(s / 60) + " min ago";
    if (s < 129600) return Math.round(s / 3600) + " h ago";
    return Math.round(s / 86400) + " d ago";
  }

  function renderAddon(data) {
    const on = !!data?.enabled;
    if (el("stremio_addon_off")) el("stremio_addon_off").hidden = on;
    if (el("stremio_addon_on")) el("stremio_addon_on").hidden = !on;
    if (!on) return;
    if (el("stremio_addon_url")) el("stremio_addon_url").value = txt(data.manifest_url);
    const install = el("stremio_addon_install");
    if (install) {
      install.href = txt(data.install_url) || "#";
      install.hidden = !data.installable || !data.install_url;
    }
    const web = el("stremio_addon_web");
    if (web) {
      web.href = txt(data.web_install_url) || "#";
      web.hidden = !data.installable || !data.web_install_url;
    }
    if (el("stremio_addon_warn")) el("stremio_addon_warn").hidden = !!data.installable;
    const info = el("stremio_addon_info");
    if (!info) return;
    const parts = [];
    if (!data.installed) parts.push(T("connections.auth.stremio.notInstalled"));
    else if (data.last_event) parts.push(T("connections.auth.stremio.lastEvent", {age: addonAge(data.age_seconds)}));
    else parts.push(T("connections.auth.stremio.installed"));
    if (!data.watcher_enabled) parts.push(T("connections.auth.stremio.watcherOff"));
    else if (!data.routes) parts.push(T("connections.auth.stremio.addRoute"));
    info.textContent = parts.join(" ");
  }

  async function loadAddon() {
    try {
      const r = await Shared.fetchJSON(api("/api/stremio/addon"), { cache: "no-store" });
      renderAddon(r.ok ? (r.data || {}) : {});
    } catch {
      renderAddon({});
    }
  }

  async function updateAddon(body, done) {
    try {
      const r = await Shared.fetchJSON(api("/api/stremio/addon"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
        cache: "no-store",
      });
      if (!r.ok || r.data?.ok === false) throw new Error(txt(r.data?.message || r.data?.error) || T("connections.auth.requestFailedShort"));
      renderAddon(r.data || {});
      if (done) note(done);
      try { window.dispatchEvent(new CustomEvent("auth-changed")); } catch {}
      await window.CW?.ProvidersUI?.refreshAuthPresentation?.(true);
    } catch (e) {
      note(T("connections.auth.stremio.addonError", {error: e && e.message ? e.message : T("connections.auth.stremio.requestFailedLower")}));
    }
  }

  function wireAddon() {
    const on = (id, fn) => {
      const node = el(id);
      if (node && !node.__wired) { node.addEventListener("click", fn); node.__wired = true; }
    };
    on("stremio_addon_enable", () => { void updateAddon({ enabled: true }, T("connections.auth.stremio.on")); });
    on("stremio_addon_copy", () => {
      void Shared.copyText(el("stremio_addon_url")?.value || "", el("stremio_addon_copy"), { copiedText: T("connections.auth.copied"), emptyMessage: T("connections.auth.stremio.noUrl") });
    });
    on("stremio_addon_regen", () => {
      if (window.confirm(T("connections.auth.stremio.confirmNew"))) void updateAddon({ enabled: true, regenerate: true }, T("connections.auth.stremio.newUrl"));
    });
    on("stremio_addon_disable", () => {
      if (window.confirm(T("connections.auth.stremio.confirmOff"))) void updateAddon({ enabled: false }, T("connections.auth.stremio.off"));
    });
    on("stremio_addon_install", (ev) => {
      if ((el("stremio_addon_install")?.getAttribute("href") || "#") === "#") ev.preventDefault();
    });
  }

  function onInstanceChange() {
    stopDevice();
    methodOverride = "";
    void hydrate();
  }

  async function hydrate() {
    profile.ensureUI(onInstanceChange);
    wireAddon();
    void loadAddon();
    try {
      const r = await Shared.fetchJSON(api("/api/stremio/status?verify=1"), { cache: "no-store" });
      const data = r.data || {};
      const ok = !!(r.ok && data.connected);
      if (el("stremio_email")) el("stremio_email").value = "";
      if (el("stremio_password")) el("stremio_password").value = "";
      setMethodUI(methodOverride || (data.pending ? "device_code" : data.auth_method));
      if (poller?.isRunning()) return;
      setConn(ok, ok ? connectedText(data.auth_method) : T("connections.auth.notConnected"));
      if (data.pending && methodOverride !== "credentials") pollDevice(data.pending);
    } catch {
      setConn(false, T("connections.auth.notConnected"));
    }
  }

  async function onConnect() {
    const email = txt(el("stremio_email")?.value || "");
    const password = String(el("stremio_password")?.value || "");
    if (!email || !password) {
      note(T("connections.auth.gen.enterEmailPassword", {provider: "Stremio"}));
      return;
    }
    try {
      setConn(false, T("connections.auth.connecting"));
      const r = await Shared.fetchJSON(api("/api/stremio/connect"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ email, password }),
        cache: "no-store",
      });
      if (!r.ok || r.data?.ok === false) throw new Error(friendlyError(r.data || {}));
      if (el("stremio_password")) el("stremio_password").value = "";
      methodOverride = "";
      setConn(true, connectedText("credentials"));
      await announceConnected();
    } catch (e) {
      const msg = e && e.message ? e.message : T("connections.auth.gen.connectionFailed", {provider: "Stremio"});
      setConn(false, msg);
      note(msg);
    }
  }

  async function onDisconnect() {
    try {
      const r = await Shared.fetchJSON(api("/api/stremio/disconnect"), { method: "POST", cache: "no-store" });
      if (Shared.reportProviderUsage(r)) return;
      if (!r.ok || r.data?.ok === false) throw new Error(r.data?.error || "disconnect_failed");
      if (el("stremio_email")) el("stremio_email").value = "";
      if (el("stremio_password")) el("stremio_password").value = "";
      stopDevice();
      methodOverride = "";
      setMethodUI("device_code");
      setConn(false, T("connections.auth.notConnected"));
      note(T("connections.auth.gen.disconnected", {provider: "Stremio"}));
      try { window.dispatchEvent(new CustomEvent("auth-changed")); } catch {}
      await window.CW?.ProvidersUI?.refreshAuthPresentation?.(true);
    } catch (e) {
      note(T("connections.auth.gen.disconnectFailed", {provider: "Stremio"}) + (e && e.message ? ": " + e.message : ""));
    }
  }

  function wire() {
    profile.ensureUI(onInstanceChange);
    document.querySelectorAll("#sec-stremio .str-method").forEach((btn) => {
      if (!btn.__wired) { btn.addEventListener("click", onMethodClick); btn.__wired = true; }
    });
    const start = el("stremio_device_start");
    if (start && !start.__wired) { start.addEventListener("click", onDeviceStart); start.__wired = true; }
    const cancel = el("stremio_device_cancel");
    if (cancel && !cancel.__wired) { cancel.addEventListener("click", onDeviceCancel); cancel.__wired = true; }
    const c = el("stremio_connect");
    if (c && !c.__wired) { c.addEventListener("click", onConnect); c.__wired = true; }
    const d = el("stremio_disconnect");
    if (d && !d.__wired) { d.addEventListener("click", onDisconnect); d.__wired = true; }
    wireAddon();
  }

  function boot() {
    wire();
    if (document.readyState === "loading") {
      document.addEventListener("DOMContentLoaded", hydrate, { once: true });
    } else {
      hydrate();
    }
  }

  document.addEventListener("settings-collect", (ev) => {
    const cfg = ev?.detail?.cfg;
    if (!cfg) return;
    profile.cfgBlock(cfg, true);
  });

  window.cwAuth = window.cwAuth || {};
  window.cwAuth.stremio = { init: boot, hydrate };
  boot();
})();
