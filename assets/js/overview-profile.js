/* assets/js/overview-profile.js */
/* CrossWatch overview account/profile scope */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const DEFAULT_INSTANCE = "default";
  const DEFAULT_SCOPE = "__default__";
  const $ = (sel, root = document) => root.querySelector(sel);
  const esc = (value) => String(value ?? "").replace(/[&<>"]/g, (m) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[m]));
  const providerKey = (value) => window.CW?.ProviderMeta?.keyOf?.(value) || String(value || "").trim().toUpperCase();
  const instanceKey = (value) => String(value || DEFAULT_INSTANCE).trim() || DEFAULT_INSTANCE;

  const STORE_KEY = "cw.overview.profile";
  let profiles = [];
  let activeId = "";
  let isAdmin = false;
  let authUser = null;
  let readyResolve = null;
  const SHELL_MANAGED = document.documentElement?.dataset?.cwRole === "user";
  const SHELL_PROFILE_ID = SHELL_MANAGED ? String(document.documentElement?.dataset?.cwProfileId || "").trim() : "";

  const ready = new Promise((resolve) => { readyResolve = resolve; });

  function normalizeInstances(raw) {
    const out = {};
    if (!raw || typeof raw !== "object") return out;
    for (const [provider, value] of Object.entries(raw)) {
      const prov = providerKey(provider);
      if (!prov) continue;
      const values = Array.isArray(value) ? value : [value];
      const insts = values.map(instanceKey).filter(Boolean);
      if (insts.length) out[prov] = [...new Set(insts)].slice(0, 1);
    }
    return out;
  }

  function storedId() {
    try {
      const id = String(localStorage.getItem(STORE_KEY) || "").trim().toLowerCase();
      return id === DEFAULT_SCOPE || /^[a-z0-9][a-z0-9-]{0,63}$/.test(id) ? id : "";
    } catch { return ""; }
  }

  function storeId(id) {
    try {
      if (id) localStorage.setItem(STORE_KEY, id);
      else localStorage.removeItem(STORE_KEY);
    } catch {}
  }

  function activeProfile() {
    return profiles.find((row) => row.id === activeId) || null;
  }

  function activeFilter() {
    if (activeId === DEFAULT_SCOPE) return Object.fromEntries((window.CW?.ProviderMeta?.order || []).map((provider) => [providerKey(provider), [DEFAULT_INSTANCE]]));
    return normalizeInstances(activeProfile()?.instances || {});
  }

  function matchesEndpoint(provider, instance) {
    if (activeId === DEFAULT_SCOPE) return !!providerKey(provider) && instanceKey(instance) === DEFAULT_INSTANCE;
    const filter = activeFilter();
    if (!Object.keys(filter).length) return true;
    const prov = providerKey(provider);
    return !!prov && (filter[prov] || []).includes(instanceKey(instance));
  }

  function instanceForProvider(provider) {
    const prov = providerKey(provider);
    if (!prov) return "";
    if (activeId === DEFAULT_SCOPE) return DEFAULT_INSTANCE;
    const values = activeFilter()[prov] || [];
    return values.length ? instanceKey(values[0]) : "";
  }

  function matchesSources(value) {
    const filter = activeFilter();
    if (activeId !== DEFAULT_SCOPE && !Object.keys(filter).length) return true;
    const rows = [];
    const push = (provider, instance = DEFAULT_INSTANCE) => {
      const prov = providerKey(provider);
      if (prov) rows.push({ provider: prov, instance: instanceKey(instance) });
    };
    if (Array.isArray(value)) {
      for (const item of value) {
        if (item && typeof item === "object") push(item.provider || item.source || item.name, item.instance || item.source_instance || item.id);
        else push(item);
      }
    } else if (value && typeof value === "object") {
      const byProvider = value.sources_by_provider || value.sourcesByProvider || value;
      for (const [provider, instances] of Object.entries(byProvider || {})) {
        if (Array.isArray(instances) && instances.length) instances.forEach((instance) => push(provider, instance));
        else push(provider);
      }
    }
    return rows.some((row) => matchesEndpoint(row.provider, row.instance));
  }

  function scopeKey() {
    return JSON.stringify([activeId, activeFilter(), activeProfile()?.label || ""]);
  }

  let emittedScope = scopeKey();

  function emit() {
    document.documentElement.dataset.overviewProfile = activeId ? "scoped" : "all";
    const next = scopeKey();
    if (next === emittedScope) return;
    emittedScope = next;
    window.dispatchEvent(new CustomEvent("cw:overview-profile-changed", {
      detail: { id: activeId, profile: activeProfile(), filter: activeFilter() },
    }));
  }

  function currentAvatarUrl(value) {
    return window.CW?.AccountMenu?.normalizeAvatarUrl?.(value) || String(value || "").trim();
  }

  function initialsFor(name) {
    const words = String(name || "").trim().split(" ").filter(Boolean);
    if (!words.length) return "";
    return (words.length === 1 ? words[0].slice(0, 2) : words[0][0] + words[1][0]).toUpperCase();
  }

  function setNavAvatar(avatar, url) {
    if (window.CW?.AccountMenu?.setAvatarNode) window.CW.AccountMenu.setAvatarNode(avatar, url);
    else {
      avatar.innerHTML = url ? `<img src="${esc(url)}" alt="">` : "person";
      avatar.classList.toggle("material-symbols-rounded", !url);
    }
  }

  function renderViewAsMenu(viewed) {
    const menu = $("#cw-profile-menu");
    if (!menu) return;
    let block = menu.querySelector(":scope > [data-cw-nav-view-as]");
    if (!viewed) {
      block?.remove();
      return;
    }
    if (!block) {
      block = document.createElement("div");
      block.className = "cw-menu-view-as";
      block.dataset.cwNavViewAs = "1";
      menu.prepend(block);
    }
    block.innerHTML = `
      <div class="cw-menu-view-as-head"><span class="material-symbols-rounded" aria-hidden="true">visibility</span><span><small>${TH("profile.menu.viewingAs")}</small><strong>${esc(viewed.label)}</strong></span></div>
      <button class="cw-menu-item" type="button" role="menuitem" data-cw-nav-view-as-stop><span class="material-symbols-rounded cw-menu-icon" aria-hidden="true">visibility_off</span><span>${TH("profile.menu.stop")}</span></button>
      <div class="cw-menu-sep" role="separator" aria-hidden="true"></div>`;
  }

  function renderProfileLink() {
    const link = $("#cw-nav-profile-link");
    const avatar = $("#cw-nav-profile-avatar");
    if (!link || !avatar) return;
    link.classList.remove("hidden");
    const viewed = isAdmin && activeId ? activeProfile() : null;
    link.classList.toggle("is-viewing-as", !!viewed);
    let badge = link.querySelector(":scope > .cw-nav-view-as-badge");
    if (viewed && !badge) {
      badge = document.createElement("span");
      badge.className = "cw-nav-view-as-badge material-symbols-rounded";
      badge.setAttribute("aria-hidden", "true");
      badge.textContent = "visibility";
      avatar.after(badge);
    } else if (!viewed) badge?.remove();
    renderViewAsMenu(viewed);
    if (viewed) {
      link.title = T("profile.menu.viewingAsName", {name: viewed.label});
      link.setAttribute("aria-label", `${link.title}. Open menu`);
      if (viewed.avatar_url) setNavAvatar(avatar, viewed.avatar_url);
      else {
        avatar.classList.remove("material-symbols-rounded");
        avatar.dataset.cwAvatarUrl = "";
        avatar.innerHTML = `<span class="cw-nav-view-as-initials">${esc(initialsFor(viewed.label)) || "?"}</span>`;
      }
      return;
    }
    const fallback = authUser?.is_admin ? T("profile.appUsers.admin") : T("profile.menu.profile");
    const label = String(authUser?.display_name || authUser?.label || authUser?.username || fallback).trim();
    link.title = label ? T("profile.menu.openNamed", {name: label}) : T("profile.menu.open");
    link.setAttribute("aria-label", link.title);
    setNavAvatar(avatar, currentAvatarUrl(authUser?.avatar_url));
  }

  document.addEventListener("click", (event) => {
    if (!event.target?.closest?.("[data-cw-nav-view-as-stop]")) return;
    $("#cw-profile-menu")?.classList.add("hidden");
    $("#cw-nav-profile-link")?.setAttribute("aria-expanded", "false");
    setActive("");
  });

  function setActive(id) {
    if (!isAdmin) return false;
    const next = String(id || "").trim();
    const valid = next === DEFAULT_SCOPE || (next && profiles.some((row) => row.id === next)) ? next : "";
    if (valid === activeId) return false;
    activeId = valid;
    storeId(valid);
    render();
    emit();
    return true;
  }

  function viewAsRows() {
    return [
      { id: "", label: T("profile.menu.allProfiles"), icon: "groups" },
      { id: DEFAULT_SCOPE, label: T("profile.menu.adminScope"), icon: "admin_panel_settings" },
      ...profiles.map((row) => ({ id: row.id, label: row.label, avatar: currentAvatarUrl(row.avatar_url) })),
    ];
  }

  function viewAsMark(row) {
    if (row.icon) return `<span class="material-symbols-rounded cw-menu-icon" aria-hidden="true">${esc(row.icon)}</span>`;
    if (row.avatar) return `<span class="cw-menu-view-as-avatar" aria-hidden="true"><img src="${esc(row.avatar)}" alt=""></span>`;
    return `<span class="cw-menu-view-as-avatar" aria-hidden="true">${esc(initialsFor(row.label)) || "?"}</span>`;
  }

  function renderViewAsPanel() {
    const menu = $("#cw-profile-menu");
    const main = menu?.querySelector(':scope > [data-cw-account-panel="main"]');
    let entry = main?.querySelector(":scope > [data-cw-nav-view-as-entry]");
    let panel = menu?.querySelector(':scope > [data-cw-account-panel="view-as"]');
    if (!menu || !main || !isAdmin) {
      main?.querySelector(":scope > [data-cw-nav-view-as-sep]")?.remove();
      entry?.remove();
      panel?.remove();
      return;
    }
    const rows = viewAsRows();
    const current = rows.find((row) => row.id === activeId) || rows[0];
    if (!entry) {
      entry = document.createElement("button");
      entry.type = "button";
      entry.className = "cw-menu-item cw-menu-view-as-entry";
      entry.setAttribute("role", "menuitem");
      entry.dataset.cwNavViewAsEntry = "1";
      entry.dataset.cwAccountView = "view-as";
      const sep = document.createElement("div");
      sep.className = "cw-menu-sep";
      sep.setAttribute("role", "separator");
      sep.dataset.cwNavViewAsSep = "1";
      main.prepend(entry, sep);
    }
    entry.innerHTML = `<span class="material-symbols-rounded cw-menu-icon" aria-hidden="true">visibility</span><span class="cw-menu-view-as-text"><small>${TH("profile.menu.viewAs")}</small><strong class="cw-menu-view-as-value">${esc(current.label)}</strong></span><span class="material-symbols-rounded cw-menu-view-as-chevron" aria-hidden="true">unfold_more</span>`;
    entry.setAttribute("aria-label", T("profile.menu.viewAsName", {name: current.label}));
    if (!panel) {
      panel = document.createElement("div");
      panel.dataset.cwAccountPanel = "view-as";
      panel.hidden = true;
      main.after(panel);
    }
    panel.innerHTML = `<button class="cw-menu-item" type="button" role="menuitem" data-cw-account-view="main"><span class="material-symbols-rounded cw-menu-icon" aria-hidden="true">arrow_back</span><span>${TH("profile.menu.back")}</span></button>
      <div class="cw-menu-sep" role="separator"></div>
      <div class="cw-menu-view-as-list" role="group" aria-label="${TH("profile.menu.viewAsProfile")}">${rows.map((row) => {
        const on = row.id === activeId;
        return `<button class="cw-menu-item cw-menu-view-as-pick" type="button" role="menuitemradio" aria-checked="${on}" data-cw-nav-view-as-pick="${esc(row.id)}">${viewAsMark(row)}<span>${esc(row.label)}</span>${on ? '<span class="material-symbols-rounded cw-menu-view-as-check" aria-hidden="true">check</span>' : ""}</button>`;
      }).join("")}</div>`;
  }

  document.addEventListener("click", (event) => {
    const pick = event.target?.closest?.("[data-cw-nav-view-as-pick]");
    if (!pick) return;
    const menu = $("#cw-profile-menu");
    menu?.classList.add("hidden");
    menu?.querySelectorAll("[data-cw-account-panel]").forEach((panel) => { panel.hidden = panel.dataset.cwAccountPanel !== "main"; });
    $("#cw-nav-profile-link")?.setAttribute("aria-expanded", "false");
    setActive(pick.dataset.cwNavViewAsPick || "");
  });

  function render() {
    renderProfileLink();
    renderViewAsPanel();
  }

  async function hydrateCurrentUserProfile() {
    try {
      const res = await fetch("/api/profile", { cache: "no-store", credentials: "same-origin" });
      if (!res.ok) return;
      const data = await res.json();
      if (!data || typeof data !== "object") return;
      const account = data.user && typeof data.user === "object" ? data.user : data;
      const next = { ...(authUser || {}) };
      const avatarUrl = currentAvatarUrl(account.avatar_url);
      const displayName = String(account.display_name || account.label || "").trim();
      if (avatarUrl) next.avatar_url = avatarUrl;
      if (displayName) {
        next.display_name = displayName;
        next.label = displayName;
      }
      authUser = next;
      if (window.CW?.AuthState?.user) {
        if (authUser?.avatar_url) window.CW.AuthState.user.avatar_url = authUser.avatar_url;
        if (authUser?.display_name) window.CW.AuthState.user.display_name = authUser.display_name;
      }
    } catch {}
  }

  async function fetchJSON(url) {
    if (window.cwIsAuthSetupPending?.() === true) return { ok: true, items: [] };
    if (window.CW?.API?.j) return window.CW.API.j(url);
    const res = await fetch(url, { cache: "no-store" });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.json();
  }

  function applyAuthStatus(status) {
    const state = window.CW?.AuthState?.apply ? window.CW.AuthState.apply(status) : null;
    authUser = state?.user || status?.user || null;
    isAdmin = Boolean(state?.isAdmin || status?.is_admin || authUser?.is_admin);
    const managed = Boolean(state?.isManaged || SHELL_MANAGED || (authUser && authUser.is_admin === false));
    if (!isAdmin && managed) activeId = String(state?.profileId || authUser?.profile_id || SHELL_PROFILE_ID || "").trim();
    else activeId = isAdmin ? storedId() : "";
  }

  async function refresh() {
    try { await window.__cwAuthBootstrapPromise; } catch {}
    try {
      try {
        applyAuthStatus(await fetchJSON("/api/app-auth/status"));
      } catch {
        const state = window.CW?.AuthState?.read?.() || {};
        authUser = state.user || (SHELL_PROFILE_ID ? { is_admin: false, profile_id: SHELL_PROFILE_ID, permissions: {} } : null);
        isAdmin = Boolean(state.isAdmin) && !SHELL_MANAGED;
        activeId = isAdmin ? storedId() : (state.profileId || SHELL_PROFILE_ID);
      }
      await hydrateCurrentUserProfile();
      if (activeId || isAdmin) {
        const data = await fetchJSON("/api/user-profiles");
        profiles = (Array.isArray(data?.items) ? data.items : [])
          .map((row) => ({
            id: String(row?.id || "").trim(),
            label: String(row?.label || row?.id || "").trim(),
            avatar_url: String(row?.avatar_url || "").trim(),
            instances: normalizeInstances(row?.instances || {}),
          }))
          .filter((row) => row.id && row.label);
      } else {
        profiles = [];
      }
      if (isAdmin && activeId && activeId !== DEFAULT_SCOPE && !profiles.some((row) => row.id === activeId)) {
        activeId = "";
        storeId("");
      }
    } catch (err) {
      console.warn("[OverviewProfile] refresh failed", err);
      profiles = [];
    }
    render();
    readyResolve?.(profiles);
    emit();
    return profiles;
  }

  window.CW = window.CW || {};
  window.CW.OverviewProfile = {
    ready,
    refresh,
    render,
    setActive,
    get profiles() { return profiles.slice(); },
    get isAdmin() { return isAdmin; },
    get id() { return activeId; },
    get isDefaultView() { return isAdmin && activeId === DEFAULT_SCOPE; },
    get label() { return activeId === DEFAULT_SCOPE ? T("profile.menu.adminScope") : activeProfile()?.label || ""; },
    get profile() { return activeProfile(); },
    get filter() { return activeFilter(); },
    instanceForProvider,
    matchesEndpoint,
    matchesSources,
  };

  window.addEventListener("cw-user-profiles-changed", () => refresh());
  window.addEventListener("cw-auth-setup-pending", (event) => {
    if (event?.detail?.pending === false) refresh();
  });
  window.addEventListener("cw:auth-state-changed", (event) => {
    const next = event?.detail?.user;
    if (next && typeof next === "object") {
      authUser = next;
      render();
    }
  });
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", () => refresh(), { once: true });
  else refresh();
})();
