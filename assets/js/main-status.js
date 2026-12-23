/* assets/js/main-status.js */
/* CrossWatch - Main status and probe badges */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

(() => {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const $ = (id) => document.getElementById(id);
  const txt = (v) => String(v ?? "").trim();
  const meta = window.CW?.ProviderMeta || {};
  const up = (v) => (typeof meta.keyOf === "function" ? meta.keyOf(v) : txt(v).toUpperCase());
  const providerLabel = (v) => (typeof meta.label === "function" ? meta.label(v) : (txt(v) || up(v)));
  const providerLogo = (v) => (typeof meta.logoPath === "function" ? meta.logoPath(v) : `/assets/img/${up(v)}.svg`);
  const providerTone = (v) => (typeof meta.tone === "function" ? meta.tone(v)?.rgb : "255,255,255") || "255,255,255";
  const mask = (v) => v === "*****" || /^[•]+$/.test(v);
  const pretty = (v) => (txt(v).toLowerCase() === "default" ? T("common.labels.default") : txt(v));
  const AUTH_MAP = typeof meta.authProviders === "function"
    ? meta.authProviders().map((info) => [info.sectionId, info.key])
    : [];
  const CROWN =
    '<svg viewBox="0 0 64 64" fill="currentColor" aria-hidden="true"><path d="M8 20l10 8 10-14 10 14 10-8 4 26H4l4-26zM10 52h44v4H10z"/></svg>';

  let providersCache = null;
  let authMo = null;
  let metaMo = null;
  let authRetry = 0;
  let dots = null;
  const providerInfoOnMobile = () => window.matchMedia("(max-width:760px), (pointer:coarse) and (max-height:600px)").matches;

  function openProviderInfo(node) {
    const pill = node.matches('.conn-pill') ? node : node.querySelector('.conn-pill');
    if (!pill) return;
    const key = pill.dataset.providerKey || pill.dataset.prov;
    const instance = pill.dataset.providerInstance || "default";
    if (!providerInfoOnMobile() || !window.CW?.CardActions?.open) return openProviderConnection(key, instance);
    const entries = [];
    if (!isManagedUser() && (typeof meta.sectionId !== "function" || meta.sectionId(key))) {
      entries.push({icon:"settings", label:T("dashboard.status.connectionSettings"), run:() => openProviderConnection(key, instance)});
    }
    entries.push({icon:"close", label:T("common.actions.close")});
    const sheet = window.CW.CardActions.open(pill, entries, {
      title:providerLabel(key),
      subtitle:pill.title.split("\n").filter(line => !line.startsWith("Provider:")).join("\n"),
    });
    sheet?.classList.add('cw-provider-info-sheet');
  }

  function providerStatusInstance(data) {
    const probe = data?._cw_probe && typeof data._cw_probe === "object" ? data._cw_probe : null;
    const summary = data?.instances_summary && typeof data.instances_summary === "object" ? data.instances_summary : null;
    return txt(probe?.instance || data?.instance || data?.instance_id || data?.rep_instance || summary?.rep || "default") || "default";
  }

  async function openProviderConnection(key, instance = "default") {
    const prov = up(key);
    if (!prov) return;
    if (typeof meta.sectionId === "function" && !meta.sectionId(prov)) return;
    try { localStorage.setItem(`cw.ui.${prov.toLowerCase()}.auth.instance.v1`, txt(instance) || "default"); } catch {}
    try {
      window.__cwSettingsPane = "providers";
      await window.showTab?.("settings");
      await new Promise((resolve) => setTimeout(resolve, 0));
      window.cwSettingsSelect?.("providers");
      let opener = window.CW?.ProvidersUI?.openAuthProviderForm || window.openAuthProviderForm;
      for (let i = 0; !opener && i < 20; i += 1) {
        await new Promise((resolve) => setTimeout(resolve, 50));
        opener = window.CW?.ProvidersUI?.openAuthProviderForm || window.openAuthProviderForm;
      }
      await opener?.(prov);
    } catch (e) {
      console.warn("open provider connection failed", e);
    }
  }

  function activeTab() {
    return String(
      document.documentElement?.dataset?.tab || document.body?.dataset?.tab || "main"
    ).toLowerCase();
  }

  function getCachedConfig() {
    return window.CW?.Cache?.getCfg?.() || window._cfgCache || {};
  }

  async function loadConfig(force = false) {
    try {
      if (typeof window.CW?.API?.Config?.load === "function") {
        const cfg = await window.CW.API.Config.load(!!force);
        if (cfg && typeof cfg === "object") return cfg;
      }
    } catch {}
    return getCachedConfig();
  }

  window.invalidateConfigCache = () => {
    try { window.CW?.Cache?.invalidate?.("config"); } catch {}
    try { delete window._cfgCache; } catch {}
  };

  function configuredProviderSet(cfg = getCachedConfig()) {
    try {
      if (typeof window.getConfiguredProviders === "function") {
        const set = window.getConfiguredProviders(cfg);
        if (set && typeof set.has === "function") return set;
      }
    } catch {}
    return new Set();
  }

  function isProviderConfigured(key, cfg = getCachedConfig(), configured = null) {
    return (configured || configuredProviderSet(cfg)).has(up(key));
  }

  function isManagedUser() {
    const auth = window.CW?.AuthState?.read?.();
    if (auth && typeof auth === "object") return !!auth.isManaged;
    return document.documentElement?.dataset?.cwRole === "user";
  }

  function overviewProfileScope() {
    const profile = window.CW?.OverviewProfile;
    return String(profile?.id || "").trim() ? profile : null;
  }

  function matchesOverviewProfile(key, data) {
    const profile = overviewProfileScope();
    if (!profile) return true;
    const instances = data?.instances && typeof data.instances === "object" ? Object.keys(data.instances) : [];
    if (!instances.length) return profile.matchesEndpoint(key, "default");
    return instances.some((instance) => profile.matchesEndpoint(key, instance));
  }

  function isStatusProviderVisible(key, data, cfg = getCachedConfig(), configured = null) {
    if (!data || typeof data !== "object") return false;
    if (!matchesOverviewProfile(key, data)) return false;
    const set = configured || configuredProviderSet(cfg);
    const managed = isManagedUser();
    if (!managed && !isProviderConfigured(key, cfg, set)) return false;
    const instances = data.instances && typeof data.instances === "object" ? data.instances : null;
    const summary = data.instances_summary && typeof data.instances_summary === "object" ? data.instances_summary : null;
    if (!!(instances && Object.keys(instances).length) || Number(summary?.total || 0) > 0) return true;
    return isProviderConfigured(key, cfg, set);
  }

  function createDot(head, needsFlex) {
    if (needsFlex) Object.assign(head.style, { display: "flex", alignItems: "center" });
    return head.appendChild(
      Object.assign(document.createElement("span"), { className: "auth-dot" })
    );
  }

  function readDotTargets() {
    const out = [];
    AUTH_MAP.forEach(([id, key]) => {
      const sec = $(id);
      const head = sec?.querySelector(".head") || sec?.firstElementChild;
      if (!head) return;
      const dot = head.querySelector(".auth-dot");
      out.push({ key, head, dot, needsFlex: dot ? false : getComputedStyle(head).display !== "flex" });
    });
    return out;
  }

  function writeDot(target, want) {
    const dot = target.dot || createDot(target.head, target.needsFlex);
    const state = want ? "1" : "0";
    if (dot.dataset.on === state) return;
    dot.dataset.on = state;
    dot.classList.toggle("on", want);
    dot.title = want ? T("common.status.configured") : T("common.status.notConfigured");
    dot.setAttribute("aria-label", dot.title);
  }

  function applyAuthDots(cfg) {
    if (cfg && typeof cfg === "object" && Object.keys(cfg).length) {
      try { window._cfgCache = cfg; } catch {}
    }
    const targets = readDotTargets();
    if (!targets.length) return false;
    const configured = configuredProviderSet(cfg);
    targets.forEach((target) => writeDot(target, configured.has(up(target.key))));
    return true;
  }

  async function refreshAuthDots(force = false) {
    return applyAuthDots(await loadConfig(force));
  }

  window.refreshAuthDots = refreshAuthDots;

  function syncMetadataProviderDot() {
    const chip = $("hub_tmdb_key");
    const dot = $("meta-tmdb-dot");
    const panel = dot?.closest?.('.cw-meta-provider-panel[data-provider="tmdb"]') || dot?.closest?.(".cw-hub-tile.tmdb");
    if (!dot) return false;

    const cfg = getCachedConfig();
    const cfgKey = txt(cfg?.tmdb?.api_key);
    const cfgHas = cfgKey.length > 0 || mask(cfgKey);
    const keyEl = $("tmdb_api_key");
    let uiHas = false;
    let touched = false;
    if (keyEl) {
      const v = txt(keyEl.value);
      touched = keyEl.dataset?.touched === "1";
      uiHas = v.length > 0 || mask(v) || keyEl.dataset?.masked === "1";
      if (touched) uiHas = v.length > 0 || mask(v);
    }

    const raw = txt(chip?.textContent).toLowerCase();
    const chipHas = /\bset\b/.test(raw) && !/\bmissing\b|\bnot set\b|\bunset\b|\bempty\b|—/.test(raw);
    const on = uiHas || (!touched && (cfgHas || chipHas));
    dot.classList.toggle("on", on);
    dot.title = on ? T("common.status.configured") : T("common.status.notConfigured");
    dot.setAttribute("aria-label", dot.title);
    panel?.classList?.toggle("is-configured", on);
    return true;
  }

  window.syncMetadataProviderDot = syncMetadataProviderDot;

  function observeMeta(fn) {
    const host = $("meta-tmdb-dot");
    if (!host) {
      setTimeout(() => observeMeta(fn), 150);
      return;
    }
    fn();
    if (metaMo) return;
    metaMo = new MutationObserver(fn);
    metaMo.observe(host, { childList: true, characterData: true, subtree: true });
  }

  function connectAuthObserver() {
    if (authMo) return;
    const host = $("auth-providers");
    if (!host) {
      clearTimeout(authRetry);
      authRetry = setTimeout(() => {
        if (activeTab() === "settings") connectAuthObserver();
      }, 150);
      return;
    }
    authMo = new MutationObserver(() => {
      clearTimeout(authMo._t);
      authMo._t = setTimeout(() => {
        dots?.onMutation();
        renderProviders();
      }, 200);
    });
    authMo.observe(host, { childList: true, subtree: true });
    dots?.onMutation();
    renderProviders();
  }

  function disconnectAuthObserver() {
    clearTimeout(authRetry);
    if (!authMo) return;
    clearTimeout(authMo._t);
    authMo.disconnect();
    authMo = null;
  }

  function titleCase(v) {
    v = txt(v);
    return v ? v[0] + v.slice(1).toLowerCase() : v;
  }

  function instancesDetail(data) {
    const inst = data && typeof data === "object" ? data.instances : null;
    const sum = data && typeof data === "object" ? data.instances_summary : null;
    if (!inst || typeof inst !== "object") return "";
    const profileIds = Object.keys(inst).sort((a, b) => (a !== "default") - (b !== "default") || a.localeCompare(b));
    if (!profileIds.length) return "";
    const ok = Number(sum?.ok);
    const probed = Number(sum?.probed);
    const total = Number(sum?.total);
    const lines = [T("dashboard.status.profiles", { list: profileIds.map(pretty).join(", ") })];
    if (Number.isFinite(total) && total > 1) {
      lines.push(Number.isFinite(probed) && probed > 0 && probed < total
        ? T("dashboard.status.checkedInstances", { ok, probed, total })
        : Number.isFinite(ok)
        ? T("dashboard.status.connectedInstances", { ok, total })
        : T("dashboard.status.instanceCount", { total }));
    }
    const used = Array.isArray(sum?.used) ? sum.used : [];
    if (used.length) {
      const labels = used.slice(0, 4).map(pretty);
      lines.push(T("dashboard.status.used", { list: `${labels.join(", ")}${used.length > 4 ? "..." : ""}` }));
    }
    return lines.join("\n");
  }

  function usageDetail(data) {
    const hint = txt(data?.usage_hint).replace(/\s*\+\s*/g, " and ");
    if (hint) return hint;
    const usedBy = Array.isArray(data?.used_by) ? data.used_by : [];
    return usedBy.length
      ? T("dashboard.status.usedBy", { list: ((labels) => (window.CW?.I18n || window.__cwI18n)?.list?.(labels) ?? labels.join(", "))(usedBy.map((x) => (txt(x).toLowerCase() === "pair" ? T("dashboard.status.usageSync") : T("dashboard.status.usageWatcher")))) })
      : "";
  }

  function providerProfileDetail(key, data) {
    if (up(key) === "TOFA" && data && typeof data === "object") {
      const profileName = txt(data.profile_name);
      const user = txt(data.username);
      if (profileName && user) return T("dashboard.status.providerProfileUser", { provider: "Tofa", name: profileName, user });
      return profileName ? T("dashboard.status.providerProfile", { provider: "Tofa", name: profileName }) : "";
    }
    if (up(key) === "SILO" && data && typeof data === "object") {
      const profileName = txt(data.profile_name);
      const user = txt(data.username);
      if (profileName && user) return T("dashboard.status.providerProfileUser", { provider: "Silo", name: profileName, user });
      return profileName ? T("dashboard.status.providerProfile", { provider: "Silo", name: profileName }) : "";
    }
    if (up(key) !== "NUVIO" || !data || typeof data !== "object") return "";
    const name = txt(data.nuvio_profile_name || data.profile_name);
    const id = txt(data.nuvio_profile_id || data.profile_id);
    if (name && id) return T("dashboard.status.providerProfileUser", { provider: "Nuvio", name, user: `#${id}` });
    if (name) return T("dashboard.status.providerProfile", { provider: "Nuvio", name });
    if (id) return T("dashboard.status.providerProfile", { provider: "Nuvio", name: `#${id}` });
    return "";
  }

  function providerMeta(key, data) {
    switch (up(key)) {
      case "PLEX":
        return {
          vip: !!(data?.plexpass || data?.subscription?.plan),
          detail: data?.subscription?.plan ? T("dashboard.status.plan", { plan: titleCase(data.subscription.plan) }) : (data?.plexpass ? T("dashboard.status.plan", { plan: "Plex Pass" }) : ""),
        };
      case "TRAKT": {
        const username = txt(data?.username);
        return { vip: !!data?.vip, detail: [username ? T("dashboard.status.account", { name: username }) : "", data?.vip ? T("dashboard.status.plan", { plan: "VIP" }) : T("dashboard.status.plan", { plan: T("dashboard.status.planFree") })].filter(Boolean).join("\n") };
      }
      case "WETRAKR": {
        const plan = txt(data?.plan).toLowerCase();
        const vip = plan === "vip" || !!data?.vip;
        const username = txt(data?.username);
        return { vip, detail: [username ? T("dashboard.status.account", { name: username }) : "", vip ? T("dashboard.status.plan", { plan: "VIP" }) : plan === "free" ? T("dashboard.status.plan", { plan: T("dashboard.status.planFree") }) : "", ...(meta.dailyQuotaDetails?.(data) || [])].filter(Boolean).join("\n") };
      }
      case "SIMKL": {
        const plan = txt(data?.account_type || data?.plan_type || data?.account?.type).toLowerCase();
        const premium = plan === "pro" || plan === "vip";
        const label = plan ? (plan === "vip" ? "VIP" : titleCase(plan)) : "";
        const lines = label ? [T("dashboard.status.plan", { plan: label })] : [];
        lines.push(...(meta.dailyQuotaDetails?.(data) || []));
        return { vip: premium, detail: lines.join("\n") };
      }
      case "BINGEBASE": {
        const plan = txt(data?.plan).toLowerCase();
        const vip = plan === "pro" || !!data?.vip;
        const username = txt(data?.username);
        return { vip, detail: [username ? T("dashboard.status.account", { name: username }) : "", vip ? T("dashboard.status.plan", { plan: "PRO" }) : plan === "free" ? T("dashboard.status.plan", { plan: T("dashboard.status.planFree") }) : "", ...(meta.dailyQuotaDetails?.(data) || [])].filter(Boolean).join("\n") };
      }
      case "MOVIEPARADISE": {
        const plan = txt(data?.plan).toLowerCase();
        const vip = plan === "premium" || !!data?.vip;
        const username = txt(data?.username);
        return { vip, detail: [username ? T("dashboard.status.account", { name: username }) : "", vip ? T("dashboard.status.plan", { plan: "Premium" }) : plan === "free" ? T("dashboard.status.plan", { plan: T("dashboard.status.planFree") }) : "", ...(meta.movieParadiseQuotaDetails?.(data) || [])].filter(Boolean).join("\n") };
      }
      case "EMBY":
        return { vip: !!data?.premiere, detail: data?.premiere ? T("dashboard.status.plan", { plan: "Premiere" }) : "" };
      case "MDBLIST": {
        return { vip: !!data?.vip, detail: (meta.mdblistAccountDetails?.(data) || []).join("\n") };
      }
      case "CROSSWATCH":
        return { vip: true, detail: [T("dashboard.status.plan", { plan: "VIP" }), txt(data?.vip_text) || T("dashboard.status.earnedIt")].join("\n") };
      default:
        return { vip: false, detail: "" };
    }
  }

  function updateConn(wrap, { name, connected, vip, detail, key, instance }) {
    const pill = wrap?.querySelector?.(".conn-pill");
    if (!pill) return;
    const provKey = up(key || name);
    const inst = txt(instance) || "default";
    const dot = pill.querySelector(".dot");
    const brand = pill.querySelector(".conn-brand");
    const hasSlot = !!pill.querySelector(".conn-slot");
    let visual = pill.querySelector(".conn-provider-visual");
    if (!visual) {
      visual = document.createElement("span");
      visual.className = "conn-provider-visual";
      visual.setAttribute("aria-hidden", "true");
      const legacy = pill.querySelector(".conn-provider-logo,.conn-text");
      if (legacy) legacy.replaceWith(visual);
      else pill.insertBefore(visual, dot || null);
    }
    if (dot && dot.parentElement !== visual) visual.appendChild(dot);

    wrap.dataset.prov = provKey;
    wrap.dataset.providerKey = provKey;
    wrap.dataset.providerInstance = inst;
    pill.dataset.prov = provKey;
    pill.dataset.providerKey = provKey;
    pill.dataset.providerInstance = inst;
    pill.classList.toggle("ok", !!connected);
    pill.classList.toggle("no", !connected);
    pill.classList.toggle("has-vip", !!vip);
    pill.role = "button";
    pill.tabIndex = 0;
    pill.ariaLabel = T(providerInfoOnMobile() ? "dashboard.status.openConnectionInfo" : "dashboard.status.openConnectionSettings", { name });
    if (detail) pill.title = detail;
    else pill.removeAttribute("title");
    const logoSrc = providerLogo(provKey);
    visual.style.setProperty("--conn-provider-logo", `url("${logoSrc}")`);
    visual.style.setProperty("--conn-provider-rgb", providerTone(provKey));
    if (dot) {
      dot.classList.toggle("ok", !!connected);
      dot.classList.toggle("no", !connected);
    }
    if (brand && vip && !hasSlot) {
      brand.insertAdjacentHTML("beforeend", `<span class="conn-slot">${CROWN}</span>`);
    } else if (brand && !vip && hasSlot) {
      brand.querySelector(".conn-slot")?.remove();
    }
  }

  function makeConn({ name, connected, vip, detail, key, instance }) {
    const wrap = document.createElement("div");
    const pill = document.createElement("div");
    const provKey = up(key || name);
    const inst = txt(instance) || "default";
    wrap.className = "conn-item";
    wrap.dataset.prov = provKey;
    wrap.dataset.providerKey = provKey;
    wrap.dataset.providerInstance = inst;
    pill.className = `conn-pill ${connected ? "ok" : "no"}${vip ? " has-vip" : ""}`;
    pill.dataset.prov = provKey;
    pill.dataset.providerKey = provKey;
    pill.dataset.providerInstance = inst;
    pill.role = "button";
    pill.tabIndex = 0;
    pill.ariaLabel = T(providerInfoOnMobile() ? "dashboard.status.openConnectionInfo" : "dashboard.status.openConnectionSettings", { name });
    if (detail) pill.title = detail;
    pill.innerHTML = `<div class="conn-brand">${
      vip ? `<span class="conn-slot">${CROWN}</span>` : ""
    }</div><span class="conn-provider-visual" aria-hidden="true"><span class="dot ${
      connected ? "ok" : "no"
    }" aria-hidden="true"></span></span>`;
    wrap.appendChild(pill);
    updateConn(wrap, { name, connected, vip, detail, key, instance: inst });
    return wrap;
  }

  function placeConnItems(host, items) {
    let anchor = null;
    for (const item of items) {
      const next = anchor ? anchor.nextSibling : host.firstChild;
      if (next !== item) host.insertBefore(item, next);
      anchor = item;
    }
  }

  function renderProviders() {
    const host = $("conn-badges");
    const btn = $("btn-status-refresh");
    const cfg = getCachedConfig();
    const providers = providersCache || {};
    if (!host) return;

    host.classList.add("vip-badges");
    if (btn && host.contains(btn)) host.removeChild(btn);

    const configured = configuredProviderSet(cfg);
    const keys = Object.keys(providers).filter((k) => isStatusProviderVisible(k, providers[k], cfg, configured)).sort();
    const none = !keys.length;
    host.classList.toggle("hidden", none);
    if (none) {
      const hdr = document.querySelector(".cw-main-card-head-actions") || document.querySelector(".ops-header");
      if (btn && hdr) hdr.appendChild(btn);
      return;
    }

    const wanted = new Set(keys.map(up));
    const existingByKey = new Map();
    host.querySelectorAll(".conn-item").forEach((node) => {
      const provKey = up(node.dataset.prov);
      if (!wanted.has(provKey)) node.remove();
      else existingByKey.set(provKey, node);
    });

    const items = keys
      .map((key) => {
        const data = providers[key] || {};
        const name = providerLabel(key) || titleCase(key);
        const meta = providerMeta(key, data);
        const detail = [
          T("dashboard.status.provider", { name }),
          T(data?.connected ? "dashboard.status.statusConnected" : "dashboard.status.statusNotConnected"),
          instancesDetail(data) || T("dashboard.status.instancesNotReported"),
          providerProfileDetail(key, data),
          meta.detail,
          usageDetail(data),
        ].filter(Boolean).join("\n");
        const provKey = up(key);
        const instance = providerStatusInstance(data);
        const existing = existingByKey.get(provKey);
        const item = existing || makeConn({ name, connected: !!data.connected, vip: meta.vip, detail, key, instance });
        updateConn(item, { name, connected: !!data.connected, vip: meta.vip, detail, key, instance });
        return item;
      });
    placeConnItems(host, items);
  }

  function applyStatusProviders(providers) {
    if (providers && typeof providers === "object") providersCache = providers;
    renderProviders();
  }

  function renderCachedProviders() {
    const cached = typeof window.loadStatusCache === "function" ? window.loadStatusCache() : null;
    if (cached?.providers && typeof cached.providers === "object") {
      providersCache = cached.providers;
    }
    renderProviders();
  }

  function bindStatusButton() {
    const btn = $("btn-status-refresh");
    if (!btn || btn.dataset.boundClick === "1") return;
    btn.dataset.boundClick = "1";
    btn.addEventListener("click", (e) => window.manualRefreshStatus?.(e));
  }

  function bindProviderOpeners() {
    const host = $("conn-badges");
    if (!host || host.dataset.boundProviderOpen === "1") return;
    host.dataset.boundProviderOpen = "1";
    const openFrom = (node) => openProviderInfo(node);
    host.addEventListener("click", (ev) => {
      const node = ev.target?.closest?.(".conn-pill[data-provider-key],.conn-item[data-provider-key]");
      if (node && host.contains(node)) openFrom(node);
    });
    host.addEventListener("keydown", (ev) => {
      if (ev.key !== "Enter" && ev.key !== " ") return;
      const node = ev.target?.closest?.(".conn-pill[data-provider-key],.conn-item[data-provider-key]");
      if (!node || !host.contains(node)) return;
      ev.preventDefault();
      openFrom(node);
    });
  }

  function makeDotsController() {
    const create = window.CW?.createAuthDotsController;
    if (typeof create !== "function") return null;
    return create({
      loadConfig,
      getCachedConfig,
      applyDots: applyAuthDots,
      activeTab,
      connectObserver: connectAuthObserver,
      disconnectObserver: disconnectAuthObserver,
    });
  }

  function init() {
    bindStatusButton();
    bindProviderOpeners();
    dots = makeDotsController();
    dots?.syncObserver();
    observeMeta(syncMetadataProviderDot);
    renderCachedProviders();
    let tries = 0;
    (function retry() {
      const done = dots ? dots.refresh(false) : refreshAuthDots(false);
      done
        .then((ok) => {
          renderProviders();
          return ok || ++tries >= 50 || setTimeout(retry, 200);
        })
        .catch(() => ++tries < 50 && setTimeout(retry, 200));
    })();
  }

  document.addEventListener(
    "settings-collect",
    () => {
      dots?.applyCached();
      renderProviders();
      syncMetadataProviderDot();
    },
    true
  );

  document.addEventListener(
    "config-saved",
    () => {
      const done = dots ? dots.onConfigChanged() : refreshAuthDots(true);
      done.catch(() => {}).finally(renderProviders);
      syncMetadataProviderDot();
    },
    true
  );

  document.addEventListener(
    "tab-changed",
    (event) => {
      const tab = String(event?.detail?.id || event?.detail?.tab || "").toLowerCase();
      const done = dots ? dots.onTabChanged(tab) : refreshAuthDots(tab === "settings");
      done.catch(() => {}).finally(renderProviders);
      syncMetadataProviderDot();
      if (tab === "main") setTimeout(renderCachedProviders, 0);
    },
    true
  );

  document.addEventListener(
    "cw-status-updated",
    (event) => {
      const providers = event?.detail?.providers || null;
      const done = dots ? dots.refresh(false) : refreshAuthDots(false);
      done.catch(() => {}).finally(() => applyStatusProviders(providers));
    },
    true
  );

  window.addEventListener("cw:overview-profile-changed", () => {
    try { renderProviders(); } catch {}
  });

  window.addEventListener("auth-changed", () => {
    const done = dots ? dots.onConfigChanged() : refreshAuthDots(true);
    done.catch(() => {}).finally(renderProviders);
  });

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init, { once: true });
  else init();
})();
