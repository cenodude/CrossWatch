/* assets/js/profile-page.js */
/* CrossWatch managed user profile page */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const accountPage = document.documentElement.dataset.cwPage === "profile";
  const historyPage = document.documentElement.dataset.cwPage === "history";
  const calendarPage = document.documentElement.dataset.cwPage === "calendar";
  const requestsPage = document.documentElement.dataset.cwPage === "requests";
  const $ = (sel, root = document) => root.querySelector(sel);
  const esc = (value) => String(value ?? "").replace(/[&<>"]/g, (m) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[m]));
  const mobilePaging = window.matchMedia("(max-width:760px)");
  const MOBILE_PAGE_SIZES = [10, 20, 50];

  function setupResponsivePaging(state, prefs) {
    state.desktopPageSize = state.pageSize;
    state.mobilePageSize = MOBILE_PAGE_SIZES.includes(Number(prefs.mobilePageSize)) ? Number(prefs.mobilePageSize) : 20;
    Object.defineProperty(state, "pageSize", {
      get() { return mobilePaging.matches ? this.mobilePageSize : this.desktopPageSize; },
      set(value) { if (mobilePaging.matches) this.mobilePageSize = value; else this.desktopPageSize = value; },
    });
  }

  function wireResponsivePaging(select, state, desktopSizes, save, reload) {
    if (!select) return;
    const sizes = () => mobilePaging.matches ? MOBILE_PAGE_SIZES : desktopSizes;
    const sync = () => {
      select.innerHTML = sizes().map(value => `<option value="${value}">${value}</option>`).join("");
      select.value = String(state.pageSize);
    };
    sync();
    select.addEventListener("change", () => {
      const next = Number(select.value);
      if (!sizes().includes(next) || next === state.pageSize) return;
      state.pageSize = next;
      state.page = 1;
      save();
      reload();
    });
    mobilePaging.addEventListener("change", () => {
      sync();
      state.page = 1;
      state.loaded = false;
      if (Number.isInteger(state.seq)) state.seq += 1;
      state.busy = false;
      clearTimeout(state.loadingTimer);
      if (select.closest(".cw-profile-panel")?.classList.contains("active")) reload();
    });
  }

  const API_TIMEOUT_MS = 60 * 1000;
  const profileDateTime = window.CW.ProfileDateTime;
  const DISPLAY_TIME_PATHS = new Set(["/api/profile/collection", "/api/profile/history", "/api/profile/ratings", "/api/profile/watchlist", "/api/playback_progress/items"]);
  const VIEW_AS_PARAM = "as";
  const VIEW_AS_PATHS = [
    "/api/profile/collection", "/api/profile/history", "/api/profile/ratings", "/api/profile/watchlist", "/api/profile/title", "/api/profile/airing", "/api/profile/compare", "/api/profile/hub-accounts",
    "/api/playback_progress/", "/api/watch/currently_watching", "/api/state/wall", "/api/insights", "/api/status",
    "/api/dashboard/widgets", "/api/events/feed", "/api/events/titles", "/api/profile/search", "/api/requests/",
  ];
  const viewAsState = { id: "", label: "" };
  const ADMIN_VIEW = "__default__";
  const viewingAs = () => !!viewAsState.id && viewAsState.id !== ADMIN_VIEW;
  const adminSendScope = () => (viewAsState.id === ADMIN_VIEW ? { has: (account) => account.endsWith(":default") } : null);
  const TRACKER_PICK_KEY = "cw.hub.tracker-instance";
  const TRACKER_PICK_PATHS = new Set([...DISPLAY_TIME_PATHS, "/api/profile/tracker-reviews", "/api/profile/airing"]);
  const pickedTracker = () => { try { return window.localStorage?.getItem(TRACKER_PICK_KEY) || ""; } catch { return ""; } };
  let hubLinkSearch = null;
  let hubLinkProvider = null;
  const readHubLink = () => {
    const raw = String(window.location?.hash || "");
    const at = raw.indexOf("?");
    if (at < 0) return null;
    const query = new URLSearchParams(raw.slice(at + 1));
    const action = { tool: query.get("tool") || "", month: query.get("month") || "", year: query.get("year") || "" };
    const tracker = query.get("tracker") || "";
    const search = String(query.get("q") || "").trim().slice(0, 200);
    const provider = String(query.get("provider") || "").trim().toLowerCase();
    if (!tracker && !search && !provider && !action.tool && !action.month && !action.year) return null;
    if (/^[a-z0-9_]{1,32}$/.test(provider)) hubLinkProvider = { tab: raw.slice(0, at).replace(/^#\/?/, "").split("/")[0].toLowerCase(), provider };
    if (tracker) { try { window.localStorage?.setItem(TRACKER_PICK_KEY, tracker); } catch {} }
    if (search && action.tool) action.q = search;
    else if (search) hubLinkSearch = { tab: raw.slice(0, at).replace(/^#\/?/, "").split("/")[0].toLowerCase(), search, type: query.get("type") || "" };
    for (const name of ["tracker", "tool", "month", "year", "q", "provider", ...(search ? ["type"] : [])]) query.delete(name);
    const rest = query.toString();
    try { window.history.replaceState(window.history.state, "", `${window.location.pathname}${window.location.search}${raw.slice(0, at)}${rest ? `?${rest}` : ""}`); } catch {}
    return action.tool || action.month || action.year ? action : null;
  };
  let hubLinkAction = readHubLink();
  const takeHubSearch = (tab, types = []) => {
    if (!hubLinkSearch || hubLinkSearch.tab !== tab || hubLinkSearch.taken) return { search: "", type: "" };
    hubLinkSearch.taken = true;
    return { search: hubLinkSearch.search, type: types.includes(hubLinkSearch.type) ? hubLinkSearch.type : "" };
  };
  const takeHubProvider = (tab) => {
    if (!hubLinkProvider || hubLinkProvider.tab !== tab) return "";
    const { provider } = hubLinkProvider;
    hubLinkProvider = null;
    return provider;
  };
  const linkedProviderValue = (wanted, rows) => {
    const hits = rows.filter((row) => String(row?.provider || "").toLowerCase() === wanted);
    return hits.length === 1 ? String(hits[0].value || "") : "";
  };
  const holdPrefs = (seeded, saved) => Object.fromEntries(Object.keys(seeded).filter((key) => seeded[key] !== saved[key]).map((key) => [key, [seeded[key], saved[key]]]));
  const heldPrefs = (values, held) => {
    if (!held) return values;
    const out = { ...values };
    for (const [key, [seeded, saved]] of Object.entries(held)) if (out[key] === seeded) out[key] = saved;
    return out;
  };
  const pickHubSearch = (tab, panel) => {
    if (!hubLinkSearch?.taken || hubLinkSearch.tab !== tab) return;
    hubLinkSearch = null;
    const cards = [...(panel?.querySelectorAll("article[data-timeline-key],article[data-playback-key],article[data-collection-key],article[data-compare-key]") || [])];
    if (cards.length === 1) hubSide()?.pick?.(cards[0]);
  };
  const scopeUrl = (url) => {
    const text = String(url || "");
    const parsed = new URL(text, window.location.origin);
    if (parsed.origin !== window.location.origin) return text;
    if (DISPLAY_TIME_PATHS.has(parsed.pathname)) parsed.searchParams.set("display_tz", profileDateTime.timeZone());
    if (TRACKER_PICK_PATHS.has(parsed.pathname) && pickedTracker() && !parsed.searchParams.has("tracker_instance")) parsed.searchParams.set("tracker_instance", pickedTracker());
    if (viewAsState.id && VIEW_AS_PATHS.some((path) => text.startsWith(path)) && !parsed.searchParams.has("user_profile")) parsed.searchParams.set("user_profile", viewAsState.id);
    return `${parsed.pathname}${parsed.search}`;
  };
  window.CW = window.CW || {};
  window.CW.ProfileViewAs = {
    get id() { return viewAsState.id; },
    get active() { return viewingAs(); },
    scope: scopeUrl,
  };

  function cachedViewHost(url) {
    const parsed = new URL(url, location.origin);
    if (parsed.pathname === "/api/profile/airing") return document.querySelector("#my-calendar-feed, #profile-panel-overview.active #profile-airing, #profile-panel-upnext.active #profile-upnext-list");
    if (parsed.pathname === "/api/dashboard/widgets" && parsed.searchParams.get("view") === "hero") {
      return document.querySelector("#profile-panel-overview.active") ? null : document.querySelector("#profile-hero");
    }
    const section = parsed.pathname.startsWith("/api/profile/") && !parsed.searchParams.has("summary_only") ? parsed.pathname.split("/").pop() : "overview";
    return document.querySelector(`#profile-panel-${section}.active`);
  }

  const hubSide = () => (accountPage ? null : window.CW?.HubSide || null);
  const HUB_REFRESH_MS = 5 * 60 * 1000;
  const HUB_OLD_DATA_MS = 6 * 60 * 60 * 1000;
  const hubSources = new Map();
  let hubRefreshing = false;
  let hubForced = false;
  let hubForceQueued = false;
  let hubManualTab = "";
  let hubManualUntil = 0;
  let hubManualTimer = 0;
  const hubLastAttempts = new Map();
  let hubEventPending = false;
  let hubChangeTimer = 0;
  const hubRevisions = new Map();
  let hubMetricsSignature = "";
  let hubOverviewMetrics = [];
  const activeHubTab = () => document.querySelector('[data-profile-tab].active')?.dataset.profileTab || "overview";
  const pageLayout = () => window.CW?.UILayout || null;
  const coversPerRow = () => Number(pageLayout()?.look?.("covers")) || 2;
  const cardStyle = (key) => (pageLayout()?.look?.("overview") === "posters" ? "posters" : pageLayout()?.style?.(key) || "default");
  const sectionsOff = (surface) => pageLayout()?.get(pageLayout().device(), surface)?.hidden || [];
  const sectionsOrder = (surface, keys) => {
    const order = pageLayout()?.order(surface) || [];
    return order.length ? [...keys].sort((a, b) => order.indexOf(a) - order.indexOf(b)) : keys;
  };
  const tabHidden = (key) => !!pageLayout()?.hidden("hub_tabs", key);
  const blockOn = (...keys) => keys.some((key) => !pageLayout()?.hidden("hub_overview", key));

  function hubRequest(url, name = "") {
    if (accountPage) return null;
    const parsed = new URL(url, location.origin);
    const path = parsed.pathname;
    let tab;
    if (path === "/api/playback_progress/items") tab = activeHubTab() === "playback" ? "playback" : "overview";
    else if (path.startsWith("/api/profile/") && ["collection", "history", "ratings", "watchlist", "compare"].includes(path.split("/").pop()) && !parsed.searchParams.has("summary_only")) tab = path.split("/").pop();
    else if (path === "/api/profile/airing") tab = activeHubTab() === "upnext" ? "upnext" : "overview";
    else if (["/api/dashboard/widgets", "/api/state/wall", "/api/insights"].includes(path) && parsed.searchParams.get("view") !== "hero") tab = "overview";
    if (!tab) return null;
    const key = `${profileCacheKey("summary")}:${tab}:${name || path}`;
    let entry = hubSources.get(key);
    if (!entry) {
      entry = {tab, scope:profileCacheKey("summary"), url, checked:0, pending:0, refreshing:false, errors:[]};
      hubSources.set(key, entry);
    }
    entry.url = url;
    entry.pending++;
    renderHubSummary();
    return entry;
  }

  function finishHubRequest(entry, data, failed = false) {
    if (!entry) return;
    entry.pending = Math.max(0, entry.pending - 1);
    const meta = data?._view;
    entry.refreshing = !failed && (!!(meta?.building ?? meta?.refreshing) || !!data?.loading?.length || !!data?.settling);
    entry.checking = !failed && !meta?.error && !!meta?.refreshing;
    entry.errors = failed || meta?.error ? [{message:T("profile.refresh.savedData")}] : data?.errors || [];
    const checked = Number(data?.checked_at || meta?.checked_at || meta?.updated_at);
    if (checked > 0) entry.checked = checked * 1000;
    else if (!entry.errors.length && !entry.refreshing && meta?.ready !== false && !Object.hasOwn(data || {}, "checked_at")) {
      entry.checked = Date.parse(data?.refreshed_at || "") || Date.now();
    }
    renderHubSummary();
  }

  if (!accountPage) {
    window.CW = window.CW || {};
    window.CW.HubSources = { start: (url) => hubRequest(url, "lists"), finish: finishHubRequest };
  }

  function activeHubSources() {
    return [...hubSources.values()].filter(entry => entry.tab === activeHubTab() && entry.scope === profileCacheKey("summary"));
  }

  function renderHubSummary() {
    const bar = $("#profile-hub-summary");
    if (!bar) return;
    const tab = activeHubTab();
    const metrics = $("#profile-hub-metrics");
    const original = $(`#profile-${tab}-metrics`);
    const signature = `${tab}:${original?.innerHTML || JSON.stringify(hubOverviewMetrics)}`;
    if (signature !== hubMetricsSignature) {
      hubMetricsSignature = signature;
      const panel = $(`#profile-panel-${tab}`);
      if (panel) bar.style.setProperty("--hist-tone-rgb", getComputedStyle(panel).getPropertyValue("--hist-tone-rgb"));
      metrics.replaceChildren();
      if (original) {
        for (const [index, source] of [...original.children].entries()) {
          const clone = source.cloneNode(true);
          if (source.tagName === "BUTTON") clone.addEventListener("click", () => original.children[index]?.click());
          metrics.append(clone);
        }
      } else {
        metrics.innerHTML = hubOverviewMetrics.map(([label, value]) => `<span class="cw-hub-records-stat"><strong>${esc(numberFmt.format(value))}</strong><span>${esc(label)}</span></span>`).join("");
      }
    }
    const entries = activeHubSources();
    const manual = hubManualTab === tab && entries.some(entry => entry.checking || entry.pending || entry.refreshing);
    if (hubManualTab && !manual && !hubRefreshing) hubManualTab = "";
    const updating = entries.some(entry => entry.refreshing || entry.pending);
    const spinning = Date.now() < hubManualUntil;
    const busy = spinning || (hubRefreshing && hubForced) || manual || entries.some(entry => !entry.checked && (entry.refreshing || entry.pending));
    const pull = $(".cw-hub-pull-refresh");
    if (pull?.dataset.refreshing) {
      pull.classList.toggle("is-spinning", busy);
      pull.hidden = !busy;
      if (!busy) delete pull.dataset.refreshing;
    }
    const checked = entries.length && entries.every(entry => entry.checked) ? Math.min(...entries.map(entry => entry.checked)) : 0;
    const errors = entries.flatMap(entry => entry.errors);
    const freshness = $("#profile-hub-freshness");
    const minutes = checked ? Math.floor(Math.max(0, Date.now() - checked) / 60000) : 0;
    const age = minutes < 1 ? "just now" : minutes < 60 ? `${minutes} min ago` : minutes < 1440 ? `${Math.floor(minutes / 60)}h ago` : `${Math.floor(minutes / 1440)}d ago`;
    const oldData = updating && checked && Date.now() - checked >= HUB_OLD_DATA_MS;
    freshness.textContent = oldData ? T("profile.refresh.savedUpdating", { age }) : checked ? T("profile.refresh.lastChecked", { age }) : busy ? T("profile.refresh.checking") : T("profile.hero.notChecked");
    freshness.title = checked ? T(tab === "playback" ? "profile.refresh.providersChecked" : "profile.refresh.savedChecked", { time: profileDateTime.format(new Date(checked), { day: "numeric", month: "numeric", year: "numeric", hour: "2-digit", minute: "2-digit" }) }) : "";
    freshness.dataset.stale = String(!!checked && Date.now() - checked >= HUB_REFRESH_MS);
    const button = $("#profile-hub-refresh");
    button.classList.toggle("is-spinning", busy);
    button.disabled = hubRefreshing;
    button.setAttribute("aria-label", T("profile.records.refresh", { title: $(`[data-profile-tab="${tab}"] [data-tab-label]`)?.textContent || (tab === "playback" ? T("profile.playback.title") : tab) }));
    const issues = $("#profile-hub-issues");
    const unique = [...new Map(errors.map(error => [`${error.provider || ""}:${error.instance_id || ""}`, error])).values()];
    const issueSignature = JSON.stringify(unique);
    if (issues.dataset.signature !== issueSignature) {
      issues.dataset.signature = issueSignature;
      const failed = unique.filter(error => error.provider);
      const notice = $("#profile-hub-notice");
      notice.hidden = failed.length === unique.length;
      notice.textContent = notice.hidden ? "" : T("profile.refresh.savedData");
      issues.hidden = !failed.length;
      issues.querySelector("summary").textContent = T("profile.refresh.providersFailed", { count: failed.length });
      issues.querySelector("div").textContent = failed.map(error => [error.instance_label || error.provider_label || error.provider, error.message || T("profile.refresh.failed")].filter(Boolean).join(": ")).join("\n");
      if (!failed.length) issues.open = false;
    }
  }

  async function refreshHub(force = false, changed = false) {
    if (document.hidden) return;
    if (hubRefreshing) {
      if (force) {
        hubForced = true;
        hubManualTab = activeHubTab();
        hubManualUntil = Date.now() + 900;
        hubForceQueued = true;
        renderHubSummary();
      }
      return;
    }
    const tab = activeHubTab();
    hubRefreshing = true;
    hubForced = force;
    if (force) {
      hubManualTab = tab;
      hubManualUntil = Date.now() + 900;
      clearTimeout(hubManualTimer);
      hubManualTimer = setTimeout(renderHubSummary, 920);
    }
    hubEventPending = false;
    hubLastAttempts.set(`${profileCacheKey("summary")}:${tab}`, Date.now());
    if (force || changed) {
      activeHubSources().forEach(entry => window.CW?.ViewCache?.retry(entry.url));
      hubSide()?.markStale();
    }
    renderHubSummary();
    try {
      if (tab === "overview") await Promise.allSettled([loadOverview({force}), loadProfileActivity({preserve:true}), window.CW?.DashboardWidgets?.refresh?.({force:true})]);
      else if (tab === "collection") await loadCollection({quiet:true});
      else if (tab === "playback") await playbackPanel.refresh(force);
      else if (tab === "upnext") await upNextPanel.refresh(force);
      else await ({history:historyPanel, ratings:ratingsPanel, watchlist:watchlistPanel, compare:comparePanel})[tab]?.refresh(force);
    } finally {
      hubRefreshing = false;
      hubForced = false;
      renderHubSummary();
      if (force || changed) {
        hubSide()?.refresh();
        refreshSideActivity();
      }
      if (hubForceQueued) {
        hubForceQueued = false;
        void refreshHub(true);
      }
    }
  }

  function checkHubFreshness() {
    if (document.hidden) return;
    renderHubSummary();
    const entries = activeHubSources();
    if (hubEventPending) { void refreshHub(false, true); return; }
    if (!entries.length || entries.some(entry => entry.pending || entry.refreshing) || Date.now() - (hubLastAttempts.get(`${profileCacheKey("summary")}:${activeHubTab()}`) || 0) < HUB_REFRESH_MS) return;
    if (entries.some(entry => Date.now() - entry.checked >= HUB_REFRESH_MS)) void refreshHub();
  }

  function queueHubChange() {
    clearTimeout(hubChangeTimer);
    hubChangeTimer = setTimeout(() => {
      invalidateLists();
      playbackPanel?.invalidate();
      hubEventPending = true;
      checkHubFreshness();
    }, 400);
  }

  function wireHubSummary() {
    window.addEventListener("cw:item-changed", queueHubChange);
    window.addEventListener("cw:manual-watched-saved", queueHubChange);
    window.addEventListener("cw:editor-send-complete", queueHubChange);
    document.querySelectorAll('[id^="profile-"][id$="-metrics"]').forEach(host => {
      if (host.id === "profile-hub-metrics") return;
      host.hidden = true;
      new MutationObserver(renderHubSummary).observe(host, {childList:true, subtree:true, attributes:true, characterData:true});
    });
    document.querySelectorAll('[data-timeline-refresh],[data-collection-refresh],[data-playback-retry],#profile-playback-sync').forEach(node => { node.hidden = true; });
    $("#profile-hub-refresh")?.addEventListener("click", () => void refreshHub(true));
    setInterval(checkHubFreshness, 30000);
    document.addEventListener("visibilitychange", checkHubFreshness);
    renderHubSummary();
  }

  function wireHubPullRefresh() {
    let refreshing = false;
    window.CW?.MobileUI?.pullRefresh({
      scope: activeHubTab,
      blocked: () => refreshing || hubRefreshing,
      refresh: () => {
        refreshing = true;
        void refreshHub(true).finally(() => {
          refreshing = false;
          renderHubSummary();
        });
      },
    });
  }

  const api = async (url, opt = {}, ms = API_TIMEOUT_MS) => {
    const {viewCache = true, ...fetchOptions} = opt;
    const scoped = scopeUrl(url);
    if (viewCache && !opt.method && window.CW?.ViewCache?.supported(scoped)) {
      const host = cachedViewHost(scoped);
      window.CW.ViewCache.bindRefresh(host, candidate => cachedViewHost(candidate) === host);
      return window.CW.ViewCache.read(scoped, next => api(next, {...fetchOptions, viewCache:false}, ms), {signal:opt.signal, interval:HUB_REFRESH_MS, maxAge:HUB_REFRESH_MS, cacheScope:profileCacheKey("views"), active:() => !document.hidden && !!cachedViewHost(scoped)});
    }
    const controller = typeof AbortController === "function" ? new AbortController() : null;
    const timer = controller ? window.setTimeout(() => controller.abort("timeout"), ms) : 0;
    let res;
    const entry = !opt.method || opt.method === "GET" ? hubRequest(scoped) : null;
    try {
      const method = String(opt.method || "GET").toUpperCase();
      res = await fetch(method === "GET" ? scopeUrl(url) : url, { cache: "no-store", credentials: "same-origin", signal: controller?.signal, ...fetchOptions });
    } catch (error) {
      finishHubRequest(entry, null, true);
      throw error;
    } finally {
      if (timer) window.clearTimeout(timer);
    }
    const data = await res.json().catch(() => ({}));
    finishHubRequest(entry, data, !res.ok || data?.ok === false);
    if (!res.ok || data?.ok === false) throw new Error(data?.error || (typeof data?.detail === "string" ? data.detail : "") || `HTTP ${res.status}`);
    if (opt.method && opt.method !== "GET") invalidateLists();
    return data;
  };
  const OVERVIEW_CACHE_TTL_MS = 10 * 60 * 1000;
  const SNAPSHOT_RETENTION_MS = 24 * 60 * 60 * 1000;
  const profileCacheKey = (name, filter = window.CW?.OverviewProfile?.filter) => {
    const shell = $(".cw-profile-shell");
    const auth = window.CW?.AuthState?.read?.();
    const scope = JSON.stringify([auth?.user?.id || auth?.user?.username || shell?.dataset?.username, auth?.role || document.documentElement.dataset.cwRole, auth?.permissions, auth?.profileId || shell?.dataset?.profileId, viewAsState.id, filter]);
    return `cw.profile.${scope}.${name}.v2`;
  };
  const mobileStateScopes = new WeakMap();
  function restoreMobileState(name, state, fields) {
    const ui = window.CW?.MobileUI;
    if (!ui?.mobile()) return false;
    const key = profileCacheKey(`navigation.${name}`);
    if (mobileStateScopes.get(state) === key) return false;
    mobileStateScopes.set(state, key);
    const saved = ui.recall(key);
    if (!saved) return false;
    for (const field of fields) if (typeof saved[field] === typeof state[field]) state[field] = saved[field];
    return true;
  }
  function rememberMobileState(name, state, fields) {
    if (window.CW?.MobileUI?.mobile()) window.CW.MobileUI.remember(profileCacheKey(`navigation.${name}`), Object.fromEntries(fields.map(field => [field, state[field]])));
  }
  const readCache = (key, ttl = OVERVIEW_CACHE_TTL_MS) => {
    try {
      const entry = JSON.parse(localStorage.getItem(key) || "null");
      if (!entry || !entry.payload || Date.now() - Number(entry.t || 0) > ttl) return null;
      return entry.payload;
    } catch {
      return null;
    }
  };
  const writeCache = (key, payload) => {
    try { localStorage.setItem(key, JSON.stringify({ t: Date.now(), payload })); } catch {}
  };
  function invalidateLists() {
    clearTimeout(hubChangeTimer);
    window.CW?.ViewCache?.discard();
    for (const entry of hubSources.values()) if (entry.scope === profileCacheKey("summary")) window.CW?.ViewCache?.retry(entry.url);
    hubSide()?.markStale();
    overviewScope = "";
    try { sessionStorage.removeItem("cw.hub.lists.v1"); sessionStorage.removeItem("cw.tracker.lists.v1"); } catch {}
  }
  const listPaints = new WeakMap();
  function listSnapshot(url, paint, host) {
    const scope = profileCacheKey("lists");
    const key = `${scope}:${url}`;
    const read = () => {
      try {
        const entries = JSON.parse(sessionStorage.getItem("cw.hub.lists.v1") || "[]");
        return Array.isArray(entries) ? entries.filter(entry => entry?.data && Date.now() - entry.t < SNAPSHOT_RETENTION_MS).slice(-12) : [];
      } catch { return []; }
    };
    const saved = read().find(entry => entry.key === key);
    if (!saved && host) listPaints.delete(host);
    const fingerprint = data => JSON.stringify({...data, refreshed_at:undefined, checked_at:undefined, _view:undefined});
    let signature = saved ? fingerprint(saved.data) : "";
    const render = data => {
      const value = fingerprint(data);
      const previous = host && listPaints.get(host);
      if (!previous || previous.key !== key || previous.value !== value || previous.node !== host?.firstChild) paint(data);
      if (host) listPaints.set(host, {key, value, node:host.firstChild});
    };
    if (saved) render(saved.data);
    return {
      restored: !!saved,
      current: () => scope === profileCacheKey("lists"),
      update(data) {
        if (scope !== profileCacheKey("lists")) return;
        const fresh = fingerprint(data);
        if (fresh !== signature) render(data);
        signature = fresh;
        try {
          const entries = read().filter(entry => entry.key !== key);
          entries.push({key, t:Date.now(), data});
          sessionStorage.setItem("cw.hub.lists.v1", JSON.stringify(entries.slice(-12)));
        } catch {}
      },
    };
  }
  const profileRouteSegment = (value) => {
    try {
      value = decodeURIComponent(String(value || ""));
    } catch {
      value = String(value || "");
    }
    return value.trim().toLowerCase().replace(/-/g, "_");
  };
  const redirectProfileAppHash = () => {
    if (window.location?.pathname !== "/profile") return false;
    const raw = String(window.location?.hash || "");
    if (!raw) return false;
    const tab = profileRouteSegment(raw.replace(/^#\/?/, "").split("?")[0].split("/")[0]);
    if (["overview", "collection", "history", "ratings", "playback", "playback_progress", "watchlist", "compare"].includes(tab)) {
      const url = new URL(window.location.href);
      url.pathname = "/hub";
      if (tab === "playback_progress") url.hash = "playback";
      window.location.replace(`${url.pathname}${url.search}${url.hash}`);
      return true;
    }
    const appTabs = new Set(["main", "snapshots", "playlists", "editor", "settings"]);
    if (!appTabs.has(tab)) return false;
    const doc = document.documentElement;
    const isAdmin = doc?.dataset?.cwRole !== "user";
    const canWrite = doc?.dataset?.cwPermWrite === "on";
    if (isAdmin) {
      window.location.replace(`/${raw}`);
      return true;
    }
    if (canWrite) {
      window.location.replace(`/?main=1${raw}`);
      return true;
    }
    return false;
  };
  if (redirectProfileAppHash()) return;
  window.addEventListener("hashchange", redirectProfileAppHash);
  const post = (url, body) => api(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}) });
  const del = (url) => api(url, { method: "DELETE" });
  const providerLabel = (provider) => window.CW?.ProviderMeta?.label?.(provider) || String(provider || "").toUpperCase();
  const providerKey = (provider) => window.CW?.ProviderMeta?.keyOf?.(provider) || String(provider || "").trim().toUpperCase();
  const providerLogo = (provider) => window.CW?.ProviderMeta?.logoPath?.(provider) || "";
  const providerLogLogo = (provider) => window.CW?.ProviderMeta?.logLogoPath?.(provider) || providerLogo(provider);
  const visibleProviderLabel = (provider) => {
    const raw = String(provider || "").trim();
    if (!raw || raw === "?" || /^unknown$/i.test(raw) || /^none$/i.test(raw)) return "";
    const label = String(providerLabel(raw) || "").trim();
    return (!label || label === "?" || /^unknown$/i.test(label) || /^none$/i.test(label)) ? "" : label;
  };
  const providerIconHtml = (provider, options = {}) => {
    const label = visibleProviderLabel(provider);
    if (!label) return "";
    const key = providerKey(provider).toLowerCase().replace(/[^a-z0-9-]+/g, "");
    const logo = providerLogo(provider);
    const icon = logo
      ? `<img class="cw-profile-provider-logo" src="${esc(logo)}" alt="" loading="lazy" onerror="this.onerror=null;this.hidden=true;this.nextElementSibling.hidden=false">`
      : "";
    const fallbackHidden = logo ? " hidden" : "";
    return `<span class="cw-profile-provider-badge cw-profile-provider-badge--icon" data-provider="${esc(key)}" title="${esc(options.title || label)}" aria-label="${esc(options.title || label)}">${icon}<span class="cw-profile-provider-fallback"${fallbackHidden}>${esc(label.slice(0, 2))}</span></span>`;
  };
  const providerName = (value) => {
    if (!value) return "";
    if (typeof value === "string") return value;
    if (typeof value === "object") return String(value.provider || value.name || value.key || "");
    return String(value);
  };
  const providerOf = (item) => providerName(item?.source) || providerName(item?.provider) || providerName(item?.sources?.[0]) || "";
  const providerRoute = (item) => {
    const source = providerName(item?.source) || providerName(item?.provider);
    const rest = [];
    const push = (value) => {
      const name = providerName(value);
      if (name && name !== source && !rest.includes(name)) rest.push(name);
    };
    for (const row of Array.isArray(item?.targets) ? item.targets : []) push(row);
    for (const row of Array.isArray(item?.sources) ? item.sources : []) push(row);
    return { source: source || rest.shift() || "", sinks: rest, routed: !!source };
  };
  const mediaValue = (item) => String(item?.media_type || item?.type || item?.art_type || "").toLowerCase();
  const mediaType = (item) => /^(tv|show|shows|series|season|episode|anime|anime_episode)$/i.test(mediaValue(item));
  const objectOf = (value) => value && typeof value === "object" && !Array.isArray(value) ? value : {};
  const isEpisodeItem = (item) => /^(episode|anime_episode)$/i.test(mediaValue(item)) || !!(item?.episode_label || item?.episodeLabel || item?.episode_number || item?.season_number || item?.season || objectOf(item?.episode).season_number || objectOf(item?.episode).number);
  const tmdbId = (item) => {
    const ids = objectOf(item?.ids);
    const meta = objectOf(item?.provider_metadata);
    const show = objectOf(item?.show || item?.series || item?.anime);
    const showIds = objectOf(meta.show_ids);
    const nestedShowIds = objectOf(show.ids);
    const idsShowIds = objectOf(ids.show_ids);
    if (mediaValue(item) === "movie") return item?.tmdb || item?.tmdb_id || ids.tmdb || ids.id || "";
    return showIds.tmdb || nestedShowIds.tmdb || objectOf(item?.show_ids).tmdb || idsShowIds.tmdb || show.tmdb || show.tmdb_id || ids.tmdb_show || item?.tmdb_show || ids.show_tmdb || item?.show_tmdb || item?.tmdb || item?.tmdb_id || (isEpisodeItem(item) ? "" : ids.tmdb) || "";
  };
  const showTmdbId = (item) => {
    const ids = objectOf(item?.ids);
    const meta = objectOf(item?.provider_metadata);
    const show = objectOf(item?.show || item?.series || item?.anime);
    const showIds = objectOf(meta.show_ids);
    const nestedShowIds = objectOf(show.ids);
    const directShowIds = objectOf(item?.show_ids);
    const idsShowIds = objectOf(ids.show_ids);
    return String(
      showIds.tmdb || nestedShowIds.tmdb || directShowIds.tmdb || idsShowIds.tmdb || show.tmdb || show.tmdb_id
      || ids.tmdb_show || item?.tmdb_show || ids.show_tmdb || item?.show_tmdb || ""
    ).trim();
  };
  const titleOf = (item) => String(item?.series_title || item?.title || item?.name || item?.show_title || item?.label || T("common.media.untitled"));
  const yearOf = (item) => String(item?.year || item?.release_year || item?.aired_year || "").trim();
  const episodeOf = (item) => {
    const explicit = String(item?.episode_label || item?.episodeLabel || "").trim();
    if (explicit) return explicit;
    const sRaw = [item?.season, item?.season_number, item?.episode?.season_number].find((value) => value !== null && value !== undefined && value !== "");
    const s = sRaw === undefined ? -1 : Number(sRaw);
    const e = Number(item?.episode || item?.episode_number || item?.episode?.episode_number || 0);
    return s >= 0 && e ? `S${String(s).padStart(2, "0")}E${String(e).padStart(2, "0")}` : "";
  };
  const detailView = (item) => {
    const type = String(item?.type || item?.media_type || "").toLowerCase();
    const nested = objectOf(item?.episode);
    const season = Number(item?.season ?? item?.season_number ?? nested.season_number ?? nested.season);
    if (!Number.isInteger(season) || season < 0) return null;
    if (type === "season") return { season };
    if (!/^(episode|anime_episode)$/.test(type)) return null;
    const episode = Number(item?.episode_number ?? nested.episode_number ?? nested.number ?? (typeof item?.episode === "object" ? NaN : item?.episode));
    return Number.isInteger(episode) && episode >= 1 ? { season, episode } : null;
  };
  const poster = (item, size = "w342") => {
    const show = objectOf(item?.show || item?.series || item?.anime);
    const src = String(isEpisodeItem(item)
      ? (item?.show_cover_url || item?.show_cover || item?.show_poster_url || item?.show_poster || item?.series_poster || item?.series_cover || item?.grandparentThumb || show.poster_url || show.poster || show.cover || show.poster_cover || item?.poster_cover || "")
      : (item?.poster_url || item?.poster || item?.cover || item?.poster_cover || ""));
    if (src) return src;
    const episode = isEpisodeItem(item);
    const id = episode ? showTmdbId(item) : tmdbId(item);
    if (!id) return [item?.poster_url, item?.backdrop_url].find((value) => typeof value === "string" && value.trim()) || "/assets/img/placeholder_poster.svg?v=2";
    const kind = mediaType(item) ? "tv" : "movie";
    const title = !isEpisodeItem(item) && (item?.series_title || item?.title) ? `&title=${encodeURIComponent(String(item?.series_title || item?.title))}` : "";
    const year = !mediaType(item) && item?.year ? `&year=${encodeURIComponent(String(item.year))}` : "";
    return `/art/tmdb/${kind}/${encodeURIComponent(id)}?fallback=2&kind=poster&size=${encodeURIComponent(size)}${title}${year}${window.CW?.ArtChoice?.param?.(kind, id) || ""}`;
  };
  const watchlistArtEvidence = (item) => {
    const title = item?.title ? `&title=${encodeURIComponent(String(item.title))}` : "";
    const year = item?.year ? `&year=${encodeURIComponent(String(item.year))}` : "";
    return title + year;
  };
  const tmdbBackdrop = (item) => {
    const id = tmdbId(item);
    if (!id) return "";
    const kind = mediaType(item) ? "tv" : "movie";
    return `/art/tmdb/${kind}/${encodeURIComponent(id)}?fallback=2&kind=backdrop&av=${document.documentElement.dataset.cwArt || "t"}&size=w1280${window.CW?.ArtChoice?.param?.(kind, id) || ""}`;
  };
  const backdrop = (item) => {
    const direct = String(item?.backdrop_url || item?.background_url || item?.background || item?.fanart || "").trim();
    if (direct) return direct;
    return tmdbBackdrop(item);
  };
  const watchlistPreviewArt = (item, size = "w300") => {
    const id = tmdbId(item);
    if (!id) return "";
    const seasonRaw = [item?.season_number, item?.episode?.season_number, item?.episode?.season, item?.season].find((value) => value !== null && value !== undefined && value !== "");
    const season = seasonRaw === undefined ? -1 : Number(seasonRaw);
    const episode = Number(item?.episode_number || item?.episode?.episode_number || item?.episode?.number || item?.episode || 0);
    if (mediaType(item) && season >= 0 && episode > 0) {
      return `/art/tmdb/tv/${encodeURIComponent(String(id))}?fallback=2&kind=still&season=${encodeURIComponent(String(season))}&episode=${encodeURIComponent(String(episode))}&size=${encodeURIComponent(size)}${watchlistArtEvidence(item)}`;
    }
    const kind = mediaType(item) ? "tv" : "movie";
    const locale = encodeURIComponent(window.__CW_LOCALE || navigator.language || "en-US");
    return `/art/tmdb/${kind}/${encodeURIComponent(String(id))}?fallback=2&kind=backdrop&av=${document.documentElement.dataset.cwArt || "t"}&size=${encodeURIComponent(size)}&locale=${locale}${watchlistArtEvidence(item)}${window.CW?.ArtChoice?.param?.(kind, id) || ""}`;
  };
  const heroBackdrop = (item) => tmdbBackdrop(item) || backdrop(item);
  const relTime = (value) => {
    let ts = Number(value || 0);
    if (!Number.isFinite(ts) || ts <= 0) return "";
    if (ts > 100000000000) ts = Math.floor(ts / 1000);
    const delta = Math.max(1, Math.floor(Date.now() / 1000) - ts);
    const units = [["y", 31536000], ["mo", 2592000], ["w", 604800], ["d", 86400], ["h", 3600], ["m", 60]];
    for (const [name, seconds] of units) if (delta >= seconds) return `${Math.floor(delta / seconds)}${name} ago`;
    return `${delta}s ago`;
  };
  const TOAST_ICONS = { ok: "check_circle", bad: "error", warn: "warning", info: "info" };
  const toast = (message, error = false, { detail = "", tone = "", action = null } = {}) => {
    const el = $("#profile-toast");
    if (!el) return;
    const kind = TOAST_ICONS[tone] ? tone : error ? "bad" : "ok";
    const ms = kind === "bad" || kind === "warn" || action ? 7000 : 3600;
    el.dataset.tone = kind;
    el.style.setProperty("--toast-ms", `${ms}ms`);
    el.innerHTML = `<span class="cw-profile-toast-icon" aria-hidden="true"><span class="material-symbols-rounded">${TOAST_ICONS[kind]}</span></span><span class="cw-profile-toast-copy"><span class="cw-profile-toast-text">${esc(message)}</span>${detail ? `<span class="cw-profile-toast-detail">${esc(detail)}</span>` : ""}</span>${action ? `<button type="button" class="cw-btn" data-toast-action>${esc(action.label)}</button>` : ""}<button type="button" class="cw-profile-toast-close" aria-label="${TH("library.actions.dismiss")}"><span class="material-symbols-rounded" aria-hidden="true">close</span></button><span class="cw-profile-toast-bar" aria-hidden="true"></span>`;
    el.classList.toggle("error", kind === "bad");
    el.classList.remove("hidden", "is-in");
    void el.offsetWidth;
    el.classList.add("is-in");
    clearTimeout(el.__timer);
    el.__timer = setTimeout(() => el.classList.add("hidden"), ms);
    el.__action = action?.run || null;
    if (!el.__bound) {
      el.__bound = true;
      el.addEventListener("click", (event) => {
        if (event.target?.closest?.("[data-toast-action]")) el.__action?.();
        else if (!event.target?.closest?.(".cw-profile-toast-close")) return;
        clearTimeout(el.__timer);
        el.classList.add("hidden");
      });
    }
  };
  const empty = (text, symbolName = "inbox", compact = false) => `<div class="cw-page-empty${compact ? " is-compact" : ""}" role="status"><span class="cw-page-empty-art" aria-hidden="true"><span class="material-symbols-rounded">${esc(symbolName)}</span></span><span class="cw-page-empty-text">${esc(text)}</span></div>`;
  const emptySections = (tab, text, symbolName) => `${empty(text, symbolName)}${sectionsOff(`hub_${tab}`).length ? `<a class="cw-btn cw-hub-blocks-none" href="/profile?returnTo=%2Fhub%23${tab}#customize-${tab}" data-hub-customize>${'<span class="material-symbols-rounded" aria-hidden="true">dashboard_customize</span>'}<span>${TH("profile.customize.title")}</span></a>` : ""}`;
  const EMPTY_ICONS = { history: "history", synced: "history", scrobble: "sensors", ratings: "star", watchlist: "bookmark" };
  const SETTINGS_CONFIRM_MS = 4200;
  const armConfirm = (btn, label) => {
    if (!btn) return false;
    const reset = () => {
      clearTimeout(btn.__cwConfirmTimer);
      btn.classList.remove("is-confirming");
      if (btn.__cwConfirmIdle !== undefined) btn.innerHTML = btn.__cwConfirmIdle;
      btn.__cwConfirmIdle = undefined;
    };
    if (btn.classList.contains("is-confirming")) {
      reset();
      return true;
    }
    btn.__cwConfirmIdle = btn.innerHTML;
    btn.classList.add("is-confirming");
    btn.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">warning</span><span>${esc(label)}</span>`;
    btn.__cwConfirmTimer = setTimeout(reset, SETTINGS_CONFIRM_MS);
    return false;
  };
  const canWriteRecords = () => !viewingAs() && (document.documentElement?.dataset?.cwRole !== "user" || document.documentElement?.dataset?.cwPermWrite === "on");
  const RECORD_SELECTION_MAX = 1000;
  const bulkSelections = new Map();
  const recordSelectAll = new Map();
  const pickedAll = (picker) => picker.selected() > 0 && picker.all();
  const selectionFields = (item) => {
    const out = { key: String(item?.key || ""), aliases: Array.isArray(item?.aliases) ? item.aliases : [], present: Array.isArray(item?.present) ? item.present : [] };
    for (const field of ["id", "type", "title", "year", "season", "episode", "ids", "show_ids", "sort_epoch", "rating"]) {
      const value = item?.[field];
      if (value != null && value !== "") out[field] = value;
    }
    return out;
  };
  const skelLines = `<span class="cw-profile-skel-lines"><span class="cw-skel-line cw-skel-line--title"></span><span class="cw-skel-line cw-skel-line--meta"></span></span>`;
  const skelShapes = {
    progress: `<div class="cw-cw-card cw-dash-skeleton cw-dash-skeleton-row cw-profile-skel" aria-hidden="true"><span class="cw-cw-art cw-skel-block"></span>${skelLines}</div>`,
    watchlist: `<div class="cw-hub-feature cw-dash-skeleton cw-profile-skel" aria-hidden="true"><span class="cw-hub-feature-poster cw-skel-block"></span>${skelLines}</div>`,
    activity: `<div class="cw-hub-act-skel cw-dash-skeleton cw-profile-skel" aria-hidden="true">${skelLines}<span class="cw-hub-act-skel-rail">${Array.from({ length: 5 }, () => `<span class="cw-skel-block"></span>`).join("")}</span></div>`,
    collection: `<div class="cw-collection-skel cw-dash-skeleton cw-profile-skel" aria-hidden="true"><span class="cw-collection-skel-art cw-skel-block"></span>${skelLines}</div>`,
    collectionRow: `<div class="cw-collection-skel cw-collection-skel--row cw-dash-skeleton cw-profile-skel" aria-hidden="true"><span class="cw-collection-skel-art cw-skel-block"></span>${skelLines}</div>`,
    tile: `<div class="cw-ov-card cw-dash-skeleton cw-profile-skel" aria-hidden="true"><span class="cw-ov-open"><span class="cw-ov-art cw-skel-block"></span><span class="cw-ov-copy">${skelLines}</span></span></div>`,
    historyCard: `<div class="cw-hist-skel cw-dash-skeleton cw-profile-skel" aria-hidden="true"><span class="cw-hist-skel-art cw-skel-block"></span>${skelLines}</div>`,
  };
  const skeleton = (kind, count) => Array.from({ length: count }, () => skelShapes[kind]).join("");

  function paintOverviewSkeletons() {
    const hosts = [["#profile-progress", "progress", mobilePaging.matches ? 3 : 4], ["#profile-watchlist", "watchlist", 1], ["#profile-activity", "activity", 1]];
    for (const [sel, kind, count] of hosts) {
      const host = $(sel);
      if (!host) continue;
      const block = { progress: "continue", watchlist: "watchlist" }[kind];
      const style = block ? cardStyle(block) : "default";
      if (style !== "default") {
        setCardStyle(host, style);
        host.innerHTML = skelShapes.tile.repeat(CARD_COUNTS[style][block]);
        continue;
      }
      delete host.dataset.cards;
      delete host.dataset.activitySig;
      host.innerHTML = skeleton(kind, count);
    }
  }

  const activityLabel = (row) => {
    const kind = String(row?.kind || "").toLowerCase();
    if (kind === "scheduler") return T("profile.activity.kind.scheduler");
    if (kind === "webhook") return T("profile.activity.kind.webhook");
    if (kind === "watcher") return T("profile.activity.kind.watcher");
    if (kind === "playlist") return T("profile.activity.kind.playlist");
    if (kind === "capture") return T("profile.activity.kind.capture");
    if (kind === "backup") return T("profile.activity.kind.backup");
    if (kind === "download") return T("profile.activity.kind.download");
    return T("profile.activity.kind.sync");
  };
  const activityTone = (row) => {
    const sev = String(row?.severity || "").toLowerCase();
    const status = String(row?.status || "").toLowerCase();
    if (sev === "error" || status === "failed") return "bad";
    if (sev === "warn" || sev === "warning" || ["warning", "unresolved", "blackboxed"].includes(status)) return "warn";
    if (status === "running" || status === "pending") return "live";
    return "ok";
  };
  const isScrobbleActivity = (row) => {
    const kind = String(row?.kind || "").toLowerCase();
    return kind === "watcher" || kind === "webhook" || String(row?.domain || "").toLowerCase() === "scrobble";
  };
  const parseScrobbleSummary = (row) => {
    const summary = String(row?.summary || row?.meta || "").trim();
    const match = summary.match(/^(Watching)\s+(.+?)\s+(?:->|\u2192)\s+([^,]+)(?:,\s*([^,]+))?/i);
    return {
      action: String(row?.scrobble_action || match?.[1] || "").trim(),
      title: String(row?.item_title || (match?.[2] || "") || row?.title || "").trim(),
      destination: String(row?.scrobble_destination || match?.[3] || "").trim(),
      progress: String(row?.progress || match?.[4] || "").trim(),
    };
  };
  const activityFeature = (row) => {
    const feature = String(row?.feature || String(row?.summary || row?.meta || "").match(/\(([^)]+)\)\s*$/)?.[1] || "").trim();
    return feature ? feature[0].toUpperCase() + feature.slice(1).toLowerCase() : "";
  };
  const activityTitle = (row) => {
    const title = String(row?.title || row?.summary || "").trim();
    if (isScrobbleActivity(row)) {
      const parsed = parseScrobbleSummary(row);
      return parsed.title || title || `${activityLabel(row)} activity`;
    }
    if (String(row?.kind || "").toLowerCase() === "sync") {
      const feature = activityFeature(row);
      return feature ? T("profile.activity.featureSync", { feature }) : T("profile.activity.kind.sync");
    }
    return title || `${activityLabel(row)} activity`;
  };
  const summaryRouteSegments = (summary) => {
    const text = String(summary || "");
    const at = text.search(/\s(?:->|→|⇄)\s/);
    if (at < 0) return [];
    const start = text.lastIndexOf(", ", at);
    const body = text.slice(start < 0 ? 0 : start + 2).replace(/\s*\([^)]*\)\s*$/, "");
    return body.split(" · ").map((segment) => {
      const match = segment.match(/^(.+?)\s(->|→|⇄)\s(.+)$/);
      if (!match) return null;
      const more = match[3].match(/\s\+(\d+) more$/);
      const dests = match[3].replace(/\s\+\d+ more$/, "").split(/,\s*/).filter(Boolean);
      return { src: match[1], both: match[2] === "⇄", dests, more: more ? Number(more[1]) : 0 };
    }).filter(Boolean);
  };
  const routeSegmentHtml = (segment) => {
    const arrow = `<span class="cw-route-arrow${segment.both ? " is-two" : ""} cw-profile-activity-route-arrow" aria-hidden="true"></span>`;
    const dests = segment.dests.map((dest) => activityProviderChip(dest) || `<span>${esc(dest)}</span>`).join("");
    const more = segment.more ? `<span>+${segment.more}</span>` : "";
    return `${activityProviderChip(segment.src) || esc(segment.src)}${arrow}${dests}${more}`;
  };
  const routeTilesHtml = (route) => {
    const source = route?.source || {};
    const from = activityLogo(source.provider, "", source.instance);
    const to = (Array.isArray(route?.destinations) ? route.destinations : []).map((dest) => activityLogo(dest?.provider, "", dest?.instance)).join("");
    if (!from || !to) return "";
    const arrow = `<span class="cw-route-arrow${route.both ? " is-two" : ""} cw-profile-activity-route-arrow" aria-hidden="true"></span>`;
    const more = Number(route.more || 0) > 0 ? `<span>+${Number(route.more)}</span>` : "";
    return `<span class="cw-profile-activity-route">${from}${arrow}${to}${more}</span>`;
  };
  const syncActivityBits = (row) => {
    const tiles = (Array.isArray(row?.routes) ? row.routes : []).map(routeTilesHtml).filter(Boolean);
    if (tiles.length) return tiles.map((html) => ({ html }));
    const parts = [];
    const route = String(row?.route || "").trim();
    const summary = String(row?.summary || row?.meta || "").trim();
    const segments = summaryRouteSegments(summary);
    if (segments.length) {
      return segments.map((segment) => ({ html: routeSegmentHtml(segment) }));
    }
    const pairMatch = summary.match(/(\d+\s+pairs?)(?:\s*\(([^)]+)\))?/i);
    if (route) parts.push(route);
    if (pairMatch?.[1]) parts.push(pairMatch[1]);
    return parts;
  };
  const scrobbleActivityBits = (row) => {
    const parts = [];
    const parsed = parseScrobbleSummary(row);
    const code = episodeOf(row);
    if (code) parts.push(code);
    if (parsed.action) parts.push(parsed.action);
    if (activityRouteChip(row?.route)) parts.push(String(row.route));
    else if (parsed.destination || row?.route) parts.push(parsed.destination || String(row.route));
    return parts;
  };
  const activityProviderKey = (value) => {
    const key = providerKey(value);
    return key && window.CW?.ProviderMeta?.get?.(key) ? key : "";
  };
  const activityProviderChip = (value) => {
    const key = activityProviderKey(value);
    if (!key) return "";
    const label = visibleProviderLabel(key) || key;
    const logo = providerLogLogo(key);
    const src = logo ? `<img src="${esc(logo)}" alt="" loading="lazy" onerror="this.onerror=null;this.hidden=true">` : "";
    const text = `<span>${esc(label)}</span>`;
    return `<span class="cw-profile-activity-provider" data-provider="${esc(key.toLowerCase())}" title="${esc(label)}">${src}${text}</span>`;
  };
  const activityRouteChip = (value) => {
    const parts = String(value || "").split(/\s*(?:->|\u2192)\s*/).map((part) => part.trim()).filter(Boolean);
    if (parts.length < 2 || parts.some((part) => !activityProviderKey(part))) return "";
    const nodes = parts.map(activityProviderChip).filter(Boolean);
    if (nodes.length < 2) return "";
    return nodes.map((node, index) => `${index ? `<span class="cw-route-arrow cw-profile-activity-route-arrow" aria-hidden="true"></span>` : ""}${node}`).join("");
  };
  const activityChipHtml = (bit) => {
    if (bit && typeof bit === "object") return `<span class="cw-profile-activity-chip">${bit.html}</span>`;
    const route = activityRouteChip(bit);
    const provider = !route ? activityProviderChip(bit) : "";
    return `<span class="cw-profile-activity-chip">${route || provider || esc(bit)}</span>`;
  };
  const activityMetaBits = (row) => {
    if (String(row?.kind || "").toLowerCase() === "sync") return syncActivityBits(row);
    if (isScrobbleActivity(row)) return scrobbleActivityBits(row);
    const parts = [];
    const meta = String(row?.meta || row?.route || "").trim();
    if (meta && meta !== activityTitle(row)) parts.push(meta);
    return parts;
  };
  const activityEventCount = (row) => {
    const count = Number(row?.event_count || 0);
    return count > 0 ? `${count} event${count === 1 ? "" : "s"}` : "";
  };
  const futureTime = (value) => {
    const ts = Number(value || 0);
    if (!Number.isFinite(ts) || ts <= 0) return "";
    const delta = Math.floor(ts - Date.now() / 1000);
    if (delta <= 0) return relTime(ts);
    const units = [["d", 86400], ["h", 3600], ["m", 60]];
    for (const [name, seconds] of units) if (delta >= seconds) return `in ${Math.floor(delta / seconds)}${name}`;
    return "in less than 1m";
  };
  const schedulerActivityHtml = (status) => {
    const eff = status?.effective || {};
    const enabled = !!eff.enabled || !!status?.running;
    if (!enabled) return null;
    const next = Number(status?.next_run_at || 0);
    const label = status?.last_error ? T("profile.activity.schedulerAttention") : T("profile.activity.automaticSync");
    const nextLabel = next > Date.now() / 1000 ? T("profile.activity.nextSync", { time: futureTime(next) }) : next > 0 ? T("profile.activity.nextSyncDue") : T("profile.activity.waitingNextRun");
    return `<div class="cw-profile-activity-schedule${status?.last_error ? " is-warn" : ""}"><span><span class="material-symbols-rounded" aria-hidden="true">sync</span>${esc(label)}</span><span><span class="material-symbols-rounded" aria-hidden="true">schedule</span>${esc(nextLabel)}</span></div>`;
  };
  const profileActivityRow = (row) => {
    const tone = activityTone(row);
    const badge = activityLabel(row);
    const bits = activityMetaBits(row);
    const time = relTime(row?.created_at);
    const events = activityEventCount(row);
    const detail = bits.length
      ? bits.map(activityChipHtml).join("")
      : `<span class="cw-profile-activity-chip">${esc(badge)}</span>`;
    let statusCode = tone === "bad" ? "failed" : tone === "warn" ? "attention" : tone === "live" ? "inProgress" : ({completed:"completed",skipped:"skipped",stopped:"stopped"}[String(row?.status || "").toLowerCase()] || "");
      if (isScrobbleActivity(row) && tone === "ok") statusCode = parseFloat(parseScrobbleSummary(row).progress) >= 100 ? "completed" : "";
      let status = statusCode ? T(`profile.activity.status.${statusCode}`) : "";
      const statusIcon = tone === "bad" ? "error" : tone === "warn" ? "warning" : tone === "live" ? "sync" : statusCode === "completed" ? "check" : "info";
    return `
      <button class="cw-profile-activity-row cw-profile-activity-row--${esc(String(row?.kind || "sync").toLowerCase())} is-${esc(tone)}" type="button" data-event-group-id="${esc(row?.id || "")}" data-event-domain="${esc(String(row?.domain || "sync").toLowerCase())}">
        <span class="cw-profile-activity-copy">
          <span class="cw-profile-activity-top">
            <strong>${esc(activityTitle(row))}</strong>
            ${status && statusCode !== "completed" ? `<span class="cw-profile-activity-status" role="img" aria-label="${esc(status)}" title="${esc(status)}"><span class="material-symbols-rounded" aria-hidden="true">${statusIcon}</span></span>` : ""}
          </span>
          <span class="cw-profile-activity-meta">${detail}</span>
        </span>
        <small>${esc(time || badge)}</small>
        ${events ? `<span class="cw-profile-activity-count"><span class="material-symbols-rounded" aria-hidden="true">layers</span>${esc(events)}</span>` : ""}
      </button>
    `;
  };
  const waitForOverviewProfile = async () => {
    const ready = window.CW?.OverviewProfile?.ready;
    if (!ready || typeof ready.then !== "function") return;
    await Promise.race([
      ready.catch(() => {}),
      new Promise((resolve) => setTimeout(resolve, 900)),
    ]);
  };

  const ACTIVITY_SPOT_LIMIT = 10;
  const ACTIVITY_TIMELINE_LIMIT = 5;
  const ACTIVITY_FETCH_LIMIT = 30;
  const activitySpot = { payload: null, rows: [], lines: [], shown: null, fallback: false, now: null };
  const DEST_RANK = { fail: 3, pending: 2, ok: 1 };
  const DEST_STATUS = { ok: ["completed", "check"], fail: ["failed", "close"], pending: ["inProgress", "schedule"], skip: ["skipped", "remove"] };
  const CHANGE_KEYS = {
    "history:add": "watched", "history:remove": "unwatched", "ratings:remove": "ratingRemoved",
    "watchlist:add": "watchlist", "watchlist:remove": "watchlistRemoved",
    "collection:add": "collection", "collection:remove": "collectionRemoved",
    "progress:add": "progress", "progress:update": "progress",
  };

  const activityAt = (row) => Number(row?.last_event_at || 0);
  const sameMedia = (a, b) => titleOf(a).toLowerCase() === titleOf(b).toLowerCase() && String(a?.season ?? "") === String(b?.season ?? "") && String(a?.episode ?? "") === String(b?.episode ?? "");
  const isPlayingNow = (row) => row?.domain === "scrobble" && ["running", "paused"].includes(String(row?.status || "")) && !!activitySpot.now && sameMedia(row, activitySpot.now);
  const activityKey = (row) => String(row?.ident || row?.item_key || `${titleOf(row)}|${row?.season ?? ""}|${row?.episode ?? ""}`).toLowerCase();
  const shortAgo = (ts) => relTime(ts).replace(/\s*ago$/, "");
  const activityShow = (entry) => episodeOf(entry.item) ? `show|${titleOf(entry.item).toLowerCase()}` : entry.key;
  const activityRailRows = (rows) => {
    const seen = new Set();
    return rows.filter((entry) => !seen.has(entry.show) && seen.add(entry.show));
  };

  function activityData(payload) {
    const titles = [...(payload?.sync || []), ...(payload?.plays || [])].filter((row) => row?.title).sort((a, b) => activityAt(b) - activityAt(a));
    const byKey = new Map();
    for (const row of titles) {
      const key = activityKey(row);
      if (!byKey.has(key)) {
        const entry = { key, item: row, plays: row.domain === "scrobble" };
        byKey.set(key, Object.assign(entry, { show: activityShow(entry) }));
      }
    }
    activitySpot.fallback = !titles.length;
    if (titles.length) {
      const rows = [...byKey.values()];
      return { rows, rail: activityRailRows(rows).slice(0, ACTIVITY_SPOT_LIMIT), lines: titles.slice(0, ACTIVITY_TIMELINE_LIMIT).map((row) => ({ key: activityKey(row), row })) };
    }
    const history = (overviewPayload?.widgets?.recent_history?.items || [])
      .map((item, index) => ({ key: `history:${index}:${titleOf(item)}`, item, history: true }))
      .map((entry) => Object.assign(entry, { show: activityShow(entry) }));
    return { rows: history, rail: activityRailRows(history).slice(0, ACTIVITY_SPOT_LIMIT), lines: history.slice(0, ACTIVITY_TIMELINE_LIMIT).map((entry) => ({ key: entry.key, history: entry.item })) };
  }

  const activityChange = (row) => {
    const first = (Array.isArray(row?.kinds) ? row.kinds : [])[0] || "";
    if (first.startsWith("ratings:") && first !== "ratings:remove") {
      return row?.rating != null && row.rating !== "" ? T("profile.activity.change.rated", { rating: String(row.rating) }) : T("profile.activity.change.rating");
    }
    return CHANGE_KEYS[first] ? T(`profile.activity.change.${CHANGE_KEYS[first]}`) : "";
  };

  const activityLogo = (provider, state = "", instance = "default") => {
    const label = visibleProviderLabel(provider);
    if (!label) return "";
    const logo = providerLogLogo(providerKey(provider));
    const status = DEST_STATUS[state];
    const name = accountName({ provider, instance: instance || "default" });
    const tip = status ? `${name} · ${T(`profile.activity.status.${status[0]}`)}` : name;
    const mark = logo ? `<img src="${esc(logo)}" alt="" loading="lazy" onerror="this.onerror=null;this.hidden=true;this.nextElementSibling.hidden=false"><b hidden>${esc(label.slice(0, 2))}</b>` : `<b>${esc(label.slice(0, 2))}</b>`;
    return `<span class="cw-hub-act-logo" title="${esc(tip)}" aria-label="${esc(tip)}">${mark}${status ? `<i class="is-${state}" aria-hidden="true"><span class="material-symbols-rounded">${status[1]}</span></i>` : ""}</span>`;
  };

  const activityRoute = (source, dests) => {
    const from = activityLogo(source);
    const to = dests.map((dest) => activityLogo(dest.provider, dest.state)).join("");
    if (!from && !to) return "";
    const arrow = from && to ? `<span class="cw-route-arrow cw-hub-act-arrow" aria-hidden="true"></span>` : "";
    return `<span class="cw-hub-act-route">${from ? `<span class="cw-hub-act-src">${from}${arrow}</span>` : ""}${to}</span>`;
  };

  const activityDests = (row) => {
    const byProvider = new Map();
    for (const dest of Array.isArray(row?.destinations) ? row.destinations : []) {
      const key = `${dest?.provider}|${dest?.instance || "default"}`;
      const current = byProvider.get(key);
      if (!current || (DEST_RANK[dest?.state] || 0) > (DEST_RANK[current.state] || 0)) byProvider.set(key, dest);
    }
    return [...byProvider.values()].map((dest) => ({ provider: dest?.provider, state: DEST_RANK[dest?.state] ? dest.state : "skip" }));
  };

  const activityStatus = (row) => {
    if (row.domain !== "scrobble") return activityChange(row);
    const pct = Number.parseFloat(row.progress);
    const progress = Number.isFinite(pct) ? Math.max(0, Math.min(100, Math.round(pct))) : null;
    if (progress == null) return T("profile.activity.played");
    if (isPlayingNow(row)) return T("profile.activity.playingValue", { progress });
    return T(progress >= 80 ? "profile.activity.watchedValue" : "profile.activity.playedValue", { progress });
  };

  function activityLineHtml(line, index) {
    if (line.history) {
      const item = line.history;
      const meta = esc([episodeOf(item) || yearOf(item), T("profile.activity.change.watched")].filter(Boolean).join(" · "));
      return `<li><button class="cw-hub-act-row" type="button" data-activity-key="${esc(line.key)}" data-activity-line="${index}">
        <span class="cw-hub-act-time">${esc(shortAgo(watchedEpoch(item)))}</span>
        <span class="cw-hub-act-node"><span class="material-symbols-rounded" aria-hidden="true">history</span></span>
        <span class="cw-hub-act-what"><strong>${esc(titleOf(item))}</strong><small>${meta}</small></span>
        ${activityRoute(providerOf(item), [])}
      </button></li>`;
    }
    const row = line.row;
    const live = isPlayingNow(row);
    const play = row.domain === "scrobble";
    const pct = Number.parseFloat(row.progress);
    const meta = esc([episodeOf(row) || yearOf(row), activityStatus(row)].filter(Boolean).join(" · "));
    const bar = live && Number.isFinite(pct) ? `<span class="cw-hub-act-bar" role="progressbar" aria-label="${TH("profile.playback.watchProgress")}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${Math.round(pct)}"><i style="width:${Math.max(0, Math.min(100, Math.round(pct)))}%"></i></span>` : "";
    return `<li><button class="cw-hub-act-row${live ? " is-live" : ""}" type="button" data-activity-key="${esc(line.key)}" data-activity-line="${index}">
      <span class="cw-hub-act-time">${esc(shortAgo(activityAt(row)))}</span>
      <span class="cw-hub-act-node"><span class="material-symbols-rounded" aria-hidden="true">${play ? "play_arrow" : "sync"}</span></span>
      <span class="cw-hub-act-what"><strong>${esc(titleOf(row))}</strong><small>${meta}</small>${bar}</span>
      ${activityRoute(row.source_provider, activityDests(row))}
    </button></li>`;
  }

  const activityRail = (rows, fresh, lines) => `<div class="cw-hub-spot-rail">${rows.map((entry) => {
    const icon = entry.history ? "history" : entry.plays ? "play_arrow" : "sync";
    const live = lines.some((line) => line.row && isPlayingNow(line.row) && activitySpot.rows.find((row) => row.key === line.key)?.show === entry.show);
    const title = titleOf(entry.item);
    return `<button class="cw-hub-spot-pick${live ? " is-live" : ""}${fresh.has(entry.show) ? " is-new" : ""}" type="button" data-activity-key="${esc(entry.key)}" data-activity-show="${esc(entry.show)}" data-profile-poster-key="${esc(storePosterItem(entry.item))}" title="${esc(title)}" aria-label="${esc(T("profile.hero.showDetails", { title }))}"><img src="${esc(poster(entry.item, "w342"))}" alt="" loading="lazy" draggable="false" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'"><span class="cw-hub-act-pick-icon material-symbols-rounded" aria-hidden="true">${icon}</span></button>`;
  }).join("")}</div>`;

  function paintActivity() {
    const host = $("#profile-activity");
    const payload = activitySpot.payload;
    if (!host || !payload) return;
    const { rows, rail, lines } = activityData(payload);
    const footer = schedulerActivityHtml(payload.scheduler) || "";
    const linesHtml = lines.map(activityLineHtml).join("");
    const sig = JSON.stringify([rail.map((entry) => entry.key), linesHtml, footer]);
    if (host.dataset.activitySig === sig) return;
    host.dataset.activitySig = sig;
    activitySpot.rows = rows;
    activitySpot.lines = lines;
    if (!rail.length) {
      activitySpot.shown = new Set();
      host.innerHTML = empty(T("profile.activity.nothingYet"), "history", true) + footer;
      return;
    }
    const fresh = new Set(activitySpot.shown ? rail.map((entry) => entry.show).filter((show) => !activitySpot.shown.has(show)) : []);
    activitySpot.shown = new Set(rail.map((entry) => entry.show));
    const litNode = host.querySelector(".is-lit");
    const lit = litNode ? [litNode.dataset.activityKey, !!litNode.dataset.activityShow] : null;
    const focused = host.contains(document.activeElement) ? document.activeElement.closest("[data-activity-key]") : null;
    const focusLine = focused?.dataset.activityLine;
    const focusKey = focused?.dataset.activityKey;
    const keep = host.querySelector(".cw-hub-act-art:not(.is-leaving)");
    host.innerHTML = `<div class="cw-hub-act"><ol class="cw-hub-act-list">${linesHtml}</ol>${activityRail(rail, fresh, lines)}</div>${footer}`;
    if (keep) host.prepend(keep);
    showActivityArt(host, rows[0]);
    if (lit) focusActivity(...lit);
    if (!focused) return;
    const target = [...host.querySelectorAll("[data-activity-key]")].find((node) => focusLine != null ? node.dataset.activityLine === focusLine : node.dataset.activityKey === focusKey && node.dataset.activityLine == null);
    target?.focus({ preventScroll: true });
  }

  const activityArt = (entry) => spotArt(entry.item).replace('class="cw-hub-spot-art"', `class="cw-hub-spot-art cw-hub-act-art" data-activity-art="${esc(entry.key)}"`);

  function showActivityArt(host, entry) {
    if (host.querySelector(".cw-hub-act-art:not(.is-leaving)")?.dataset.activityArt === entry.key) return;
    host.insertAdjacentHTML("afterbegin", activityArt(entry));
    const next = host.firstElementChild;
    const img = next.querySelector(".cw-hub-spot-bg") || next.querySelector(".cw-hub-spot-under");
    const settle = () => {
      if (!next.isConnected || next.classList.contains("is-leaving")) return;
      const arts = [...host.querySelectorAll(".cw-hub-act-art")];
      arts.slice(arts.indexOf(next) + 1).forEach((node) => {
        if (node.classList.contains("is-leaving")) return;
        node.classList.add("is-leaving");
        setTimeout(() => node.remove(), 600);
      });
    };
    if (!img || img.complete) settle();
    else {
      img.addEventListener("load", settle, { once: true });
      img.addEventListener("error", settle, { once: true });
    }
  }

  function focusActivity(key, wholeShow = false) {
    const host = $("#profile-activity");
    if (!host || !activitySpot.rows.length) return;
    const entry = activitySpot.rows.find((row) => row.key === key) || activitySpot.rows[0];
    const showOf = (nodeKey) => activitySpot.rows.find((row) => row.key === nodeKey)?.show;
    host.querySelectorAll("[data-activity-key]").forEach((node) => {
      const match = node.dataset.activityKey === key || ((wholeShow || !!node.dataset.activityShow) && showOf(node.dataset.activityKey) === entry.show);
      node.classList.toggle("is-lit", !!key && match);
    });
    if (host.querySelector(".cw-hub-act-art")) showActivityArt(host, entry);
  }

  function openActivityLine(index) {
    const history = activitySpot.lines[index]?.history;
    if (history) {
      openMediaItem(overlayItem(history));
      return;
    }
    const line = activitySpot.lines[index]?.row;
    if (!line || !window.openEvents) return;
    if (line.domain === "scrobble") {
      const groupId = (line.destinations || []).map((dest) => dest?.group_id).find((id) => id != null);
      window.openEvents({ domain: "scrobble", visibility: "all", ...(groupId != null ? { groupId: String(groupId), mode: "grouped" } : {}) });
    } else {
      window.openEvents({ domain: "sync", visibility: "all", ...(line.run_id ? { runId: String(line.run_id) } : {}) });
    }
  }

  async function loadProfileActivity({ preserve = false } = {}) {
    const host = $("#profile-activity");
    if (!host || !blockOn("activity")) return;
    await waitForOverviewProfile();
    const cacheKey = profileCacheKey("activity.titles");
    const cached = readCache(cacheKey);
    if (cached) {
      activitySpot.payload = cached;
      paintActivity();
    } else if (!preserve || !host.children.length) {
      Object.assign(activitySpot, { payload: null, rows: [], lines: [] });
      delete host.dataset.activitySig;
      host.innerHTML = skeleton("activity", 1);
    }
    const userProfile = String(window.CW?.OverviewProfile?.id || "").trim();
    const titles = (domain) => {
      const params = new URLSearchParams({ domain, limit: String(ACTIVITY_FETCH_LIMIT) });
      if (userProfile) params.set("user_profile", userProfile);
      return api(`/api/events/titles?${params.toString()}`);
    };
    const includeSchedulerStatus = window.CW?.OverviewProfile?.isAdmin !== false;
    const [syncRes, playRes, schedulerRes] = await Promise.allSettled([
      titles("sync"),
      titles("scrobble"),
      includeSchedulerStatus ? api("/api/scheduling/status") : Promise.resolve(null),
    ]);
    if (cacheKey !== profileCacheKey("activity.titles")) return;
    const pick = (res, field) => res.status === "fulfilled" ? res.value?.items || [] : cached?.[field] || [];
    const next = {
      sync: pick(syncRes, "sync"),
      plays: pick(playRes, "plays"),
      scheduler: schedulerRes.status === "fulfilled" ? schedulerRes.value : cached?.scheduler,
    };
    activitySpot.payload = next;
    paintActivity();
    if (syncRes.status === "fulfilled" && playRes.status === "fulfilled") writeCache(cacheKey, next);
  }

  function openActivityRow(event) {
    const row = event.target?.closest?.("[data-event-group-id]");
    if (!row || !window.openEvents) return;
    const groupId = String(row.dataset.eventGroupId || "").trim();
    const domain = String(row.dataset.eventDomain || "sync").trim();
    if (/^\d+$/.test(groupId)) {
      window.openEvents({ groupId, domain, visibility: "all", mode: "grouped" });
    } else {
      window.openEvents();
    }
  }

  const SIDE_ACTIVITY_LIMIT = 3;
  const sideActivityAsked = new Map();

  async function loadSideActivity(feature, key) {
    sideActivityAsked.set(key, Date.now());
    const params = new URLSearchParams({ limit: String(SIDE_ACTIVITY_LIMIT), visibility: "all", feature });
    const userProfile = String(window.CW?.OverviewProfile?.id || "").trim();
    if (userProfile) params.set("user_profile", userProfile);
    const data = await api(`/api/events/feed?${params.toString()}`);
    writeCache(key, { items: Array.isArray(data.items) ? data.items : [] });
    hubSide()?.render();
  }

  function sideActivityHtml(feature) {
    if (!feature) return "";
    const key = profileCacheKey(`activity.${feature}`);
    const recent = Date.now() - (sideActivityAsked.get(key) || 0) < OVERVIEW_CACHE_TTL_MS;
    if (!recent && !readCache(key)) void loadSideActivity(feature, key).catch(() => {});
    return (readCache(key, SNAPSHOT_RETENTION_MS)?.items || []).slice(0, SIDE_ACTIVITY_LIMIT).map(profileActivityRow).join("");
  }

  function refreshSideActivity() {
    const feature = hubSide()?.feature();
    if (feature) void loadSideActivity(feature, profileCacheKey(`activity.${feature}`)).catch(() => {});
  }

  function wireProfileActivity() {
    $("#profile-activity-view-all")?.addEventListener("click", () => {
      if (window.openEvents) window.openEvents();
    });
    const activityHost = $("#profile-activity");
    activityHost?.addEventListener("click", (event) => {
      const row = event.target.closest?.("[data-activity-line]");
      if (!row) return;
      event.preventDefault();
      openActivityLine(Number(row.dataset.activityLine));
    });
    activityHost?.addEventListener("pointerover", (event) => {
      const node = event.target.closest?.("[data-activity-key]");
      if (node) focusActivity(node.dataset.activityKey, !!node.dataset.activityShow);
    });
    activityHost?.addEventListener("focusin", (event) => {
      const node = event.target.closest?.("[data-activity-key]");
      if (node) focusActivity(node.dataset.activityKey, !!node.dataset.activityShow);
    });
    activityHost?.addEventListener("pointerleave", () => focusActivity(""));
    activityHost?.addEventListener("focusout", (event) => {
      if (!activityHost.contains(event.relatedTarget)) focusActivity("");
    });
    window.addEventListener("cw:overview-profile-changed", () => {
      activitySpot.shown = null;
      loadProfileActivity().catch(() => {
        const host = $("#profile-activity");
        if (!host) return;
        delete host.dataset.activitySig;
        host.innerHTML = empty(T("profile.activity.loadFailed"), "error", true);
      });
    });
  }
  let profile = null;
  let posterSeq = 0;
  const posterItems = new Map();
  const overviewCardItems = new WeakMap();
  const numberFmt = new Intl.NumberFormat((window.CW?.I18n || window.__cwI18n)?.locale);

  function setAvatar(url) {
    const normalized = window.CW?.AccountMenu?.normalizeAvatarUrl?.(url) || String(url || "").trim();
    const nodes = [$("#profile-hero-avatar"), viewingAs() ? null : $("#cw-nav-profile-avatar"), $("#profile-settings-avatar")].filter(Boolean);
    const remove = $("#profile-avatar-remove");
    if (remove) remove.hidden = !normalized;
    for (const node of nodes) {
      if (window.CW?.AccountMenu?.setAvatarNode) {
        window.CW.AccountMenu.setAvatarNode(node, normalized);
        continue;
      }
      const existing = node.querySelector("img")?.getAttribute("src") || "";
      if (normalized && existing === normalized) continue;
      if (normalized) node.innerHTML = `<img src="${esc(normalized)}" alt="">`;
      else node.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">person</span>`;
    }
  }

  function updateSharedProfile(user) {
    if (!window.CW?.AuthState?.user) return;
    window.CW.AuthState.user.display_name = user?.display_name || "";
    window.CW.AuthState.user.avatar_url = String(user?.avatar_url || "");
    window.CW.AuthState.user.preferences = user?.preferences || {};
    try {
      window.dispatchEvent(new CustomEvent("cw:auth-state-changed", { detail: window.CW.AuthState.read?.() || {} }));
    } catch {}
  }

  function bustUrl(url) {
    const text = String(url || "");
    return text ? `${text}${text.includes("?") ? "&" : "?"}v=${Date.now()}` : "";
  }

  function setAvatarUploadState({ visible = false, label = "", percent = 0 } = {}) {
    const host = $("#profile-avatar-upload-status");
    if (!host) return;
    const pct = Math.max(0, Math.min(100, Math.round(Number(percent || 0))));
    host.classList.toggle("hidden", !visible);
    $("#profile-avatar-upload-label").textContent = label || T("profile.account.uploadingPicture");
    $("#profile-avatar-upload-percent").textContent = `${pct}%`;
    $("#profile-avatar-upload-bar").style.width = `${pct}%`;
  }

  function uploadAvatar(dataUrl, contentType, onProgress) {
    return new Promise((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      xhr.open("POST", "/api/profile/avatar");
      xhr.responseType = "json";
      xhr.timeout = 120000;
      xhr.setRequestHeader("Content-Type", "application/json");
      xhr.upload.onprogress = (event) => {
        if (!event.lengthComputable) return;
        onProgress?.(Math.min(98, Math.round((event.loaded / event.total) * 100)));
      };
      xhr.onload = () => {
        const data = xhr.response || {};
        if (xhr.status < 200 || xhr.status >= 300 || data?.ok === false) {
          reject(new Error(data?.error || `HTTP ${xhr.status}`));
          return;
        }
        resolve(data);
      };
      xhr.onerror = () => reject(new Error(T("profile.avatar.uploadFailed")));
      xhr.ontimeout = () => reject(new Error(T("profile.avatar.uploadTimeout")));
      xhr.send(JSON.stringify({ data: dataUrl, content_type: contentType }));
    });
  }

  const readFileAsDataUrl = (file, onProgress) => new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onerror = () => reject(new Error(T("profile.avatar.readFailed")));
    reader.onprogress = (event) => {
      if (!event.lengthComputable) return;
      onProgress?.(Math.min(45, Math.round((event.loaded / event.total) * 45)));
    };
    reader.onload = () => resolve(String(reader.result || ""));
    reader.readAsDataURL(file);
  });

  const loadImage = (url) => new Promise((resolve, reject) => {
    const img = new Image();
    img.onload = () => resolve(img);
    img.onerror = () => reject(new Error(T("profile.avatar.decodeFailed")));
    img.src = url;
  });

  const canvasToBlob = (canvas, type, quality) => new Promise((resolve) => {
    try { canvas.toBlob(resolve, type, quality); } catch { resolve(null); }
  });

  async function prepareAvatarUpload(file) {
    const previewUrl = URL.createObjectURL(file);
    try {
      const img = await loadImage(previewUrl);
      const size = 320;
      const canvas = document.createElement("canvas");
      canvas.width = size;
      canvas.height = size;
      const ctx = canvas.getContext("2d", { alpha: false });
      if (!ctx) throw new Error(T("profile.avatar.prepareFailed"));
      ctx.fillStyle = "#101217";
      ctx.fillRect(0, 0, size, size);
      const source = Math.min(img.naturalWidth || img.width, img.naturalHeight || img.height);
      const sx = Math.max(0, ((img.naturalWidth || img.width) - source) / 2);
      const sy = Math.max(0, ((img.naturalHeight || img.height) - source) / 2);
      ctx.drawImage(img, sx, sy, source, source, 0, 0, size, size);
      const blob = await canvasToBlob(canvas, "image/webp", 0.84) || await canvasToBlob(canvas, "image/jpeg", 0.88);
      if (!blob) throw new Error(T("profile.avatar.compressFailed"));
      const dataUrl = await readFileAsDataUrl(blob);
      return { previewUrl, dataUrl, contentType: blob.type || "image/jpeg" };
    } catch {
      const dataUrl = await readFileAsDataUrl(file);
      return { previewUrl, dataUrl, contentType: file.type };
    }
  }

  function renderProfile(data) {
    profile = data?.user || profile || {};
    profileDateTime.configure(profile.preferences);
    const display = String(profile.display_name || profile.label || profile.username || T("navigation.account.profileFallback"));
    const viewed = viewingAs();
    $("#profile-display-name").textContent = display;
    $("#profile-username").textContent = viewed ? T("profile.account.openedBy", { name: profile.username || "" }) : `@${profile.username || ""}`;
    $("#profile-role").textContent = viewed ? T("navigation.account.profileFallback") : (profile.is_admin ? T("profile.role.admin") : T("profile.role.managed"));
    const input = $("#profile-display-input");
    if (input) input.value = display;
    renderTwoFactor(!!profile.totp_enabled);
    setAvatar(profile.avatar_url || "");
    renderMemberSince(viewingAs() ? {} : profile);
    renderPreferences(profile);
    renderSessions(profile);
    updateSharedProfile(profile);
  }

  function renderMemberSince(user) {
    const host = $("#profile-member-since");
    if (!host) return;
    const ts = Number(user?.created_at || 0);
    if (!Number.isFinite(ts) || ts <= 0) {
      host.classList.add("hidden");
      return;
    }
    const when = new Date(ts * 1000);
    host.querySelector("span:last-child").textContent =
      T("profile.account.memberSince", { date: profileDateTime.format(when, { month: "long", year: "numeric" }) });
    host.classList.remove("hidden");
  }

  function renderHeroChips({ services }) {
    const host = $("#profile-hero-chips");
    if (!host) return;
    const chips = [["hub", numberFmt.format(services || 0), "services"]];
    host.innerHTML = chips.map(([icon, value, label]) => `
      <div class="cw-profile-chip">
        <span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span>
        <div><strong>${esc(value)}</strong><small>${esc(label)}</small></div>
      </div>`).join("");
  }

  let profileTimezoneNames = [];

  function renderTimezoneOptions(selected = $("#profile-pref-timezone")?.value || "auto") {
    const zone = $("#profile-pref-timezone");
    if (!zone) return;
    const query = String($("#profile-timezone-search")?.value || "").trim().toLowerCase().replaceAll("_", " ");
    const matches = profileTimezoneNames.filter((name) => name.replaceAll("_", " ").toLowerCase().includes(query));
    const names = [...new Set([selected === "auto" ? "" : selected, ...matches].filter(Boolean))];
    zone.innerHTML = `<option value="auto">${TH("profile.settings.autoBrowser")}</option>` + names.map((name) => `<option value="${esc(name)}">${esc(name.replaceAll("_", " "))}</option>`).join("");
    zone.value = selected;
    const status = $("#profile-timezone-results");
    if (status) {
      status.hidden = !query;
      status.textContent = matches.length ? T("profile.settings.timezoneMatches", { count: matches.length }) : T("profile.settings.noTimezones");
    }
  }

  const WIDGET_DISPLAY_PREFS = [["profile-pref-history-display", "history_display"], ["profile-pref-ratings-display", "ratings_display"], ["profile-pref-scrobble-display", "scrobble_display"]];

  function renderPreferences(user) {
    const prefs = user?.preferences || {};
    window.CW?.ProfileMediaModal?.setStyle?.(prefs.media_card);
    const mediaCard = $("#profile-media-card");
    if (mediaCard) {
      mediaCard.value = prefs.media_card || "full";
      window.CW.IconSelect?.enhance?.(mediaCard, { className: "cw-plain-select" });
    }
    const card = $("#profile-pref-playing-card");
    const quick = $("#profile-pref-quick-add");
    if (card) card.checked = prefs.playing_card !== false;
    if (quick) quick.checked = prefs.quick_add !== false;
    const zone = $("#profile-pref-timezone");
    if (zone) {
      let names = [];
      try { names = Intl.supportedValuesOf("timeZone"); } catch {}
      profileTimezoneNames = [...new Set(["UTC", profileDateTime.timeZone(), prefs.timezone, ...names].filter((name) => name && name !== "auto"))].sort();
      renderTimezoneOptions(prefs.timezone || "auto");
    }
    const format = $("#profile-pref-time-format");
    if (format) {
      format.value = prefs.time_format || "auto";
      window.CW.IconSelect?.enhance?.(format, { className: "cw-plain-select" });
    }
    const dateFormat = $("#profile-pref-date-format");
    if (dateFormat) {
      dateFormat.value = prefs.date_format || "auto";
      window.CW.IconSelect?.enhance?.(dateFormat, { className: "cw-plain-select" });
    }
    const weekStart = $("#profile-pref-week-start");
    if (weekStart) {
      weekStart.value = prefs.week_start || "auto";
      window.CW.IconSelect?.enhance?.(weekStart, { className: "cw-plain-select" });
    }
    const start = $("#profile-pref-start-page");
    if (start) {
      start.value = prefs.start_page || start.dataset.default;
      window.CW.IconSelect?.enhance?.(start, { className: "cw-plain-select" });
    }
    const theme = $("#profile-pref-theme");
    if (theme) {
      theme.value = prefs.theme || "";
      window.CW.IconSelect?.enhance?.(theme, { className: "cw-plain-select" });
    }
    for (const [id, key] of WIDGET_DISPLAY_PREFS) {
      const select = $(`#${id}`);
      if (!select) continue;
      select.value = prefs[key] || "auto";
      window.CW.IconSelect?.enhance?.(select, { className: "cw-plain-select" });
    }
  }

  function renderTwoFactor(enabled) {
    renderAccountSummary({ twoStep: !!enabled });
    const state = $("#profile-2fa-state");
    if (state) {
      state.textContent = enabled ? T("common.status.on") : T("common.status.off");
      state.classList.toggle("is-enabled", enabled);
    }
    const copy = $("#profile-2fa-copy");
    if (copy) copy.textContent = enabled ? T("profile.security.twoStepOn") : T("profile.security.twoStepHint");
    for (const [sel, hide] of [["#profile-2fa-setup-btn", enabled], ["#profile-recovery-btn", !enabled], ["#profile-2fa-disable-btn", !enabled]]) {
      const node = $(sel);
      if (node) node.hidden = hide;
    }
  }

  function friendlyAgo(value) {
    let ts = Number(value || 0);
    if (!Number.isFinite(ts) || ts <= 0) return "";
    if (ts > 100000000000) ts = Math.floor(ts / 1000);
    const delta = Math.max(0, Math.floor(Date.now() / 1000) - ts);
    const units = [["year", 31536000], ["month", 2592000], ["week", 604800], ["day", 86400], ["hour", 3600], ["minute", 60]];
    for (const [name, seconds] of units) {
      const count = Math.floor(delta / seconds);
      if (count >= 1) return `${count} ${name}${count === 1 ? "" : "s"} ago`;
    }
    return "just now";
  }

  function describeAgent(value) {
    const ua = String(value || "").trim();
    if (!ua) return { name: T("profile.devices.unknown"), icon: "devices" };
    if (!/mozilla\//i.test(ua)) return { name: T("profile.devices.app"), icon: "apps" };
    const browsers = [[/edg(?:e|a|ios)?\//i, "Edge"], [/opr\/|opera/i, "Opera"], [/firefox\/|fxios/i, "Firefox"], [/chrome\/|crios/i, "Chrome"], [/safari\//i, "Safari"]];
    const systems = [[/iphone|ipad|ipod/i, "iOS"], [/android/i, "Android"], [/windows nt/i, "Windows"], [/cros/i, "ChromeOS"], [/mac os x|macintosh/i, "macOS"], [/linux/i, "Linux"]];
    const browser = browsers.find(([re]) => re.test(ua))?.[1] || T("profile.devices.browser");
    const os = systems.find(([re]) => re.test(ua))?.[1] || "";
    const icon = /ipad|tablet/i.test(ua) ? "tablet" : /mobi|iphone|android/i.test(ua) ? "smartphone" : "computer";
    return { name: os ? `${browser} on ${os}` : browser, icon };
  }

  function renderSessions(user) {
    const host = $("#profile-sessions");
    if (!host) return;
    const current = user?.current_session;
    const others = (Array.isArray(user?.other_sessions) ? user.other_sessions : [])
      .slice()
      .sort((a, b) => Number(b?.created_at || 0) - Number(a?.created_at || 0));
    const rows = current ? [{ ...current, current: true }, ...others] : others;
    renderAccountSummary({ devices: rows.length });
    const revokeAll = $("#profile-revoke-sessions");
    if (revokeAll) revokeAll.hidden = !others.length;
    host.innerHTML = rows.length ? rows.map((row) => {
      const agent = describeAgent(row.ua);
      const since = friendlyAgo(row.created_at);
      const meta = [since ? T("profile.devices.signedIn", { time: since }) : "", row.ip].filter(Boolean).join(" · ");
      const badge = row.current ? `<em class="cw-set-badge">${TH("profile.devices.thisDevice")}</em>` : "";
      const action = row.current ? "" : `<button class="cw-set-btn cw-set-btn--danger cw-danger-confirm" type="button" data-session-kill="${esc(row.id)}"><span class="material-symbols-rounded" aria-hidden="true">logout</span><span>${TH("profile.devices.signOut")}</span></button>`;
      return `<div class="cw-set-session${row.current ? " is-current" : ""}"><span class="cw-set-device material-symbols-rounded" aria-hidden="true">${esc(agent.icon)}</span><span class="cw-set-copy"><strong title="${esc(row.ua || "")}"><span>${esc(agent.name)}</span>${badge}</strong><small>${esc(meta)}</small></span>${action}</div>`;
    }).join("") : empty(T("profile.devices.none"), "devices", true);
  }

  function overlayItem(item) {
    const type = mediaType(item) ? "show" : "movie";
    const tmdb = tmdbId(item);
    const ids = { ...(objectOf(item?.ids)) };
    if (tmdb) ids.tmdb = tmdb;
    return {
      ...item,
      ids,
      title: titleOf(item),
      type,
      media_type: type === "show" ? "tv" : "movie",
      tmdb,
      tmdb_id: tmdb,
      year: yearOf(item),
      poster_url: poster(item),
      backdrop_url: backdrop(item),
      episode_label: episodeOf(item),
      detail_view: detailView(item) || item?.detail_view || null,
    };
  }

  function storePosterItem(item) {
    const key = `profile-${++posterSeq}`;
    posterItems.set(key, overlayItem(item || {}));
    return key;
  }

  function prunePosterItems() {
    if (posterItems.size <= 600) return;
    const live = new Set();
    document.querySelectorAll("[data-profile-poster-key]").forEach((node) => {
      const key = node.dataset.profilePosterKey;
      if (key) live.add(key);
    });
    for (const key of [...posterItems.keys()]) {
      if (!live.has(key)) posterItems.delete(key);
    }
  }

  const progressOf = (item) => {
    const live = Number(item?.live_progress_percent);
    const raw = item?.live_progress_percent != null && Number.isFinite(live) ? live : (item?.progress_percent ?? item?.progress ?? item?.percent);
    const value = Number(raw);
    return raw == null || !Number.isFinite(value) ? null : Math.max(0, Math.min(100, value));
  };
  const remainingOf = (item) => {
    const live = Number(item?.live_remaining_seconds);
    const seconds = item?.live_remaining_seconds != null && Number.isFinite(live) ? live : Number(item?.remaining_seconds ?? (Number(item?.remaining_minutes) * 60));
    if (!Number.isFinite(seconds) || seconds <= 0) return "";
    const minutes = Math.max(1, Math.round(seconds / 60));
    return minutes >= 60 ? `${Math.floor(minutes / 60)}h ${minutes % 60}m left` : `${minutes}m left`;
  };
  const liveState = (item) => String(item?.live_state || "").toLowerCase();
  const pausedEpoch = (item) => {
    const live = Number(item?.live_updated);
    return Number.isFinite(live) && live > 0 ? live : epochOf(item?.paused_at || item?.updated_at || item?.progress_at || item?.sort_epoch);
  };
  const pausedLabel = (item) => {
    const live = liveState(item);
    if (live === "playing") return T("profile.playback.playingNow");
    if (live === "buffering") return T("profile.playback.bufferingNow");
    const epoch = pausedEpoch(item);
    return epoch ? T("profile.playback.pausedAgo", { time: relTime(epoch) }) : "";
  };

  const liveRouteProviders = (item) => {
    const refs = new Map();
    for (const route of Array.isArray(item?.live_routes) ? item.live_routes : []) {
      for (const side of ["source", "destination"]) {
        const provider = providerKey(route?.[side]);
        if (!provider) continue;
        const instance = String(route[`${side}_instance`] || "default");
        const label = String(route[`${side}_label`] || (instance === "default" ? T("common.labels.default") : instance));
        const method = route.kind === "webhook" ? "webhook" : "watcher";
        refs.set(`${provider}:${instance}`, { provider, instance, title: `${visibleProviderLabel(provider)} · ${label}: active ${method} route` });
      }
    }
    return [...refs.values()];
  };
  const progressProviders = (item) => {
    const out = [];
    const push = (value) => {
      const name = providerKey(providerName(value));
      if (!name || name.toLowerCase() === "combined" || out.includes(name)) return;
      out.push(name);
    };
    for (const row of Array.isArray(item?.providers) ? item.providers : []) push(row);
    for (const row of Array.isArray(item?.sources) ? item.sources : []) push(row);
    if (!out.length) {
      push(item?.provider);
      push(item?.source);
    }
    for (const ref of liveRouteProviders(item)) push(ref);
    return out;
  };

  let hubSeasons = {};
  let hubProgressItems = null;
  let hubUpNext = [];

  function seasonProgressOf(item) {
    if (!isEpisodeItem(item)) return null;
    const season = Number(item?.season ?? item?.season_number ?? objectOf(item?.episode).season_number);
    const tmdb = tmdbId(item);
    const progress = Number.isInteger(season) && tmdb ? hubSeasons[`${tmdb}:${season}`] : null;
    return progress?.episodes?.length ? progress : null;
  }

  function overviewCardLogo(id, show) {
    if (!id) return "";
    const kind = show ? "tv" : "movie";
    const url = `/art/tmdb/${kind}/${encodeURIComponent(id)}?kind=logo&av=${encodeURIComponent(document.documentElement.dataset.cwArt || "t")}&size=w500${window.CW?.ArtChoice?.param?.(kind, id) || ""}`;
    return `<span class="cw-cw-logo"><img src="${esc(url)}"${clearLogoAttrs(url)} alt="" draggable="false" loading="lazy" decoding="async" onerror="this.remove()"></span>`;
  }

  const clearLogoFits = new Map();
  const clearLogoLooks = new Map();
  function clearLogoLook(url) {
    try { return clearLogoLooks.get(new URL(url, document.baseURI).href) || null; } catch { return null; }
  }
  function clearLogoAttrs(url) {
    const look = clearLogoLook(url);
    return look ? ` class="${look.cls}" style="${look.style}"` : "";
  }
  function clearLogoFit(img) {
    const src = img.currentSrc || img.src;
    if (clearLogoFits.has(src)) return clearLogoFits.get(src);
    let fit = null;
    try {
      const w = Math.min(160, img.naturalWidth);
      const h = Math.max(1, Math.round(img.naturalHeight * w / img.naturalWidth));
      const canvas = document.createElement("canvas");
      canvas.width = w;
      canvas.height = h;
      const ctx = canvas.getContext("2d", {willReadFrequently:true});
      ctx.drawImage(img, 0, 0, w, h);
      const data = ctx.getImageData(0, 0, w, h).data;
      let x0 = w, y0 = h, x1 = -1, y1 = -1, ink = 0, dark = 0;
      for (let y = 0; y < h; y++) {
        for (let x = 0; x < w; x++) {
          const i = (y * w + x) * 4;
          const a = data[i + 3];
          if (a < 24) continue;
          x0 = Math.min(x0, x);
          x1 = Math.max(x1, x);
          y0 = Math.min(y0, y);
          y1 = Math.max(y1, y);
          ink += a;
          if (0.2126 * data[i] + 0.7152 * data[i + 1] + 0.0722 * data[i + 2] < 77) dark += a;
        }
      }
      if (x1 >= x0 && y1 >= y0) fit = {x:x0 / w, y:y0 / h, width:(x1 + 1 - x0) / w, height:(y1 + 1 - y0) / h, ratio:(x1 + 1 - x0) / (y1 + 1 - y0), dark:dark / ink > 0.4};
    } catch {}
    clearLogoFits.set(src, fit);
    return fit;
  }

  function fitClearLogo(img) {
    const src = img.currentSrc || img.src;
    const fit = img.naturalWidth && img.naturalHeight ? clearLogoFit(img) : null;
    if (!fit) {
      img.classList.add("is-raw");
      clearLogoLooks.set(src, {cls:"is-raw", style:""});
      return;
    }
    const width = Math.min(5.6, Math.min(1, Math.sqrt(2.4 / fit.ratio)) * fit.ratio);
    const full = width / fit.ratio / fit.height;
    const vars = {
      "--logo-w": (full * img.naturalWidth / img.naturalHeight).toFixed(4),
      "--logo-c": fit.width.toFixed(4),
      "--logo-x": fit.x.toFixed(4),
      "--logo-b": (1 - fit.y - fit.height).toFixed(4),
    };
    for (const [name, value] of Object.entries(vars)) img.style.setProperty(name, value);
    img.classList.add("is-fit");
    img.classList.toggle("is-dark", fit.dark);
    clearLogoLooks.set(src, {cls:fit.dark ? "is-fit is-dark" : "is-fit", style:Object.entries(vars).map(([name, value]) => `${name}:${value}`).join(";")});
  }

  document.addEventListener("load", event => {
    if (event.target instanceof HTMLImageElement && event.target.matches(".cw-cw-logo img,.cw-un-logo img,.cw-cal-logo img")) fitClearLogo(event.target);
  }, true);

  const CARD_COUNTS = {
    compact: { continue: 6, upnext: 6, airing: 6, watchlist: 5 },
    artwork: { continue: 4, upnext: 3, watchlist: 13 },
    posters: { continue: 10, upnext: 10, airing: 10, watchlist: 10 },
  };
  const cardCount = (key) => CARD_COUNTS[cardStyle(key)]?.[key] || (mobilePaging.matches ? 3 : 4);

  function setCardStyle(host, style) {
    if ((host.dataset.cards || "default") === style) return;
    for (const node of host.querySelectorAll("[data-profile-poster-key]")) posterItems.delete(node.dataset.profilePosterKey);
    host.replaceChildren();
    delete host.dataset.featureSig;
    if (style === "default") delete host.dataset.cards;
    else host.dataset.cards = style;
  }

  function styledCard(style, item, { title, sub = "", end = "", pct = null, wide = "", date = "", logo = "", menu = "" }) {
    const key = storePosterItem(item);
    const cover = poster(item, "w342");
    const art = style === "posters" || !wide ? cover : wide;
    const track = pct == null ? "" : `<span class="cw-ov-track" role="progressbar" aria-label="${TH("profile.playback.watchProgress")}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${Math.round(pct)}"><i style="width:${pct}%"></i></span>`;
    return `<article class="cw-ov-card${wide || style !== "compact" ? "" : " is-tall"}" data-profile-poster-key="${esc(key)}">
      <button class="cw-ov-open" type="button" aria-label="${esc([title, sub, style === "compact" ? date : "", end].filter(Boolean).join(", "))}">
        ${date && style === "compact" ? `<span class="cw-ov-date">${esc(date)}</span>` : `<span class="cw-ov-art"><img src="${esc(art)}" alt="" draggable="false" loading="lazy" decoding="async" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'"></span>`}
        <span class="cw-ov-copy">${style === "artwork" ? logo : ""}<strong class="cw-ov-title">${esc(title)}</strong>${sub ? `<small>${esc(sub)}</small>` : ""}</span>
        ${end || track ? `<span class="cw-ov-end">${end ? `<span>${esc(end)}</span>` : ""}${track}</span>` : ""}
      </button>${menu}
    </article>`;
  }

  function styledProgress(style, item, index) {
    const pct = progressOf(item) ?? 0;
    const left = remainingOf(item);
    const code = episodeOf(item) || yearOf(item);
    const lead = style === "artwork" && !index;
    return styledCard(style, item, {
      title: titleOf(item), pct, end: left || `${Math.round(pct)}%`,
      sub: style === "compact" ? [code, pausedLabel(item)].filter(Boolean).join(" · ") : lead ? [code, left || `${Math.round(pct)}%`].filter(Boolean).join(" · ") : code,
      wide: watchlistPreviewArt(item, lead ? "w1280" : style === "artwork" ? "w780" : "w300"),
      logo: overviewCardLogo(tmdbId(item), mediaType(item) || isEpisodeItem(item)), menu: cardActionsButton("data-overview-progress-menu"),
    });
  }

  function styledUpNext(style, row) {
    const tmdb = String(row.show_ids?.tmdb || row.art?.tmdb || "");
    const code = `S${String(row.season).padStart(2, "0")}E${String(row.episode).padStart(2, "0")}`;
    const item = { ...row, type: "show", tmdb, ids: { tmdb }, episode_label: code, detail_view: { season: row.season, episode: row.episode } };
    const left = Number(row.aired_episodes_left);
    return styledCard(style, item, {
      title: titleOf(row), sub: style === "posters" ? code : [code, row.episode_title].filter(Boolean).join(" · "),
      end: style === "compact" && Number.isInteger(left) && left > 0 ? T("profile.overview.airedLeft", { count: left }) : "",
      wide: style === "artwork" && tmdb ? episodeArt(row, tmdb) : "", logo: overviewCardLogo(tmdb, true),
    });
  }

  function styledWatchlist(style, item, index) {
    const lead = style === "artwork" && !index;
    return styledCard(style, item, {
      title: titleOf(item), sub: style === "posters" ? "" : [yearOf(item), mediaKindLabel(item)].filter(Boolean).join(" · "),
      end: style === "compact" ? relTime(item.added_epoch) : "",
      wide: lead ? heroBackdrop(item) : "", logo: lead ? overviewCardLogo(tmdbId(item), mediaType(item) || isEpisodeItem(item)) : "",
    });
  }

  const episodeArt = (row, tmdb) => `/art/tmdb/tv/${encodeURIComponent(tmdb)}?fallback=2&av=${encodeURIComponent(document.documentElement.dataset.cwArt || "t")}&size=w780&kind=${row.has_still ? `still&season=${encodeURIComponent(row.season)}&episode=${encodeURIComponent(row.episode)}` : `backdrop${window.CW?.ArtChoice?.param?.("tv", tmdb) || ""}`}`;

  function progressCard(item) {
    const key = storePosterItem(item);
    const pct = progressOf(item) ?? 0;
    const art = watchlistPreviewArt(item) || poster(item, "w780");
    const episode = episodeOf(item);
    const sub = [episode || yearOf(item), `${Math.round(pct)}% watched`].filter(Boolean).join(" · ");
    const remainingLabel = remainingOf(item);
    const routes = liveRouteProviders(item);
    const providerIcons = progressProviders(item).map((provider) => providerIconHtml(provider, {
      title: routes.filter((ref) => ref.provider === provider).map((ref) => ref.title).join("\n"),
    })).filter(Boolean).join("");
    const providerStrip = providerIcons ? `<span class="cw-cw-providers">${providerIcons}</span>` : "";
    const front = `<button class="cw-cw-open" type="button" aria-label="Show details for ${esc(titleOf(item))}">
      <span class="cw-cw-art"><img src="${esc(art)}" alt="" draggable="false" loading="lazy" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'">
        ${remainingLabel ? `<span class="cw-cw-remaining">${esc(remainingLabel)}</span>` : ""}
        <span class="cw-cw-copy">${overviewCardLogo(tmdbId(item), mediaType(item) || isEpisodeItem(item))}<span class="cw-cw-title">${esc(titleOf(item))}</span><span class="cw-cw-sub">${esc(sub)}</span></span>
      </span>
      <span class="cw-cw-foot">${providerStrip}<span>${esc(pausedLabel(item))}</span></span>
      <span class="cw-cw-track" role="progressbar" aria-label="${TH("profile.playback.watchProgress")}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${Math.round(pct)}"><i style="width:${pct}%"></i></span>
    </button>${cardActionsButton("data-overview-progress-menu")}`;
    const seasonProgress = seasonProgressOf(item);
    if (!seasonProgress) return `<article class="cw-cw-card" data-profile-poster-key="${esc(key)}">${front}</article>`;
    const seasonNumber = Number(item?.season ?? item?.season_number ?? objectOf(item?.episode).season_number);
    const episodeNumber = Number(item?.episode ?? item?.episode_number ?? objectOf(item?.episode).number);
    return window.CW.AiringCard.flip({key:`progress:${tmdbId(item)}:${seasonNumber}`, season:seasonNumber, episode:episodeNumber, season_progress:seasonProgress}, {
      front, className:"cw-cw-card", attrs:`data-profile-poster-key="${esc(key)}"`, image:art,
      openAttributes:`data-profile-poster-key="${esc(key)}"`, title:titleOf(item),
    });
  }

  function upNextCard(item) {
    const tmdb = String(item.show_ids?.tmdb || item.art?.tmdb || "");
    const code = `S${String(item.season).padStart(2, "0")}E${String(item.episode).padStart(2, "0")}`;
    const key = storePosterItem({...item, type:"show", tmdb, ids:{tmdb}, episode_label:code, detail_view:{season:item.season, episode:item.episode}});
    const art = tmdb ? `/art/tmdb/tv/${encodeURIComponent(tmdb)}?fallback=2&av=${encodeURIComponent(document.documentElement.dataset.cwArt || "t")}&size=w780&kind=${item.has_still ? `still&season=${encodeURIComponent(item.season)}&episode=${encodeURIComponent(item.episode)}` : "backdrop"}` : "/assets/img/placeholder_poster.svg?v=2";
    const left = Number(item.aired_episodes_left);
    const badge = Number.isInteger(left) && left > 0 ? T("profile.overview.airedLeft", { count: left }) : T("profile.overview.upNext");
    const sub = [code, item.episode_title].filter(Boolean).join(" · ");
    const watched = Date.parse(item.date || "");
    const front = `<button class="cw-cw-open" type="button" aria-label="${esc([titleOf(item), sub, badge].join(", "))}">
      <span class="cw-cw-art"><img src="${esc(art)}" alt="" draggable="false" loading="lazy" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'">
        <span class="cw-cw-remaining">${esc(badge)}</span>
        <span class="cw-cw-copy">${overviewCardLogo(tmdb, true)}<span class="cw-cw-title">${esc(titleOf(item))}</span><span class="cw-cw-sub">${esc(sub)}</span></span>
      </span>
      <span class="cw-cw-foot"><span></span><span>${esc(Number.isFinite(watched) ? T("profile.overview.watchedAgo", { time: relTime(watched) }) : "")}</span></span>
    </button>`;
    const seasonProgress = item.season_progress?.episodes?.length ? item.season_progress : hubSeasons[`${tmdb}:${item.season}`];
    if (!seasonProgress?.episodes?.length) return `<article class="cw-cw-card is-up-next" data-profile-poster-key="${esc(key)}">${front}</article>`;
    return window.CW.AiringCard.flip({key:`next:${tmdb}:${item.season}`, season:item.season, episode:item.episode, season_progress:seasonProgress}, {
      front, className:"cw-cw-card is-up-next", attrs:`data-profile-poster-key="${esc(key)}"`, image:art, openAttributes:`data-profile-poster-key="${esc(key)}"`, title:titleOf(item),
    });
  }

  function mediaKindLabel(item) {
    const raw = String(item?.type || item?.media_type || "").toLowerCase();
    if (/episode/.test(raw) || item?.season || item?.episode) return T("common.media.episode");
    if (/tv|show|series|season|anime/.test(raw)) return T("common.media.show");
    if (/movie|film/.test(raw)) return T("common.media.movie");
    return episodeOf(item) ? T("common.media.show") : T("common.media.movie");
  }

  const featureId = (item) => String(item?.key || tmdbId(item) || titleOf(item) || "");
  const featureKey = (kind) => profileCacheKey(kind === "trending" ? "feature.trending" : "feature");
  const featurePick = (kind) => { try { return window.localStorage?.getItem(featureKey(kind)) || ""; } catch { return ""; } };
  const canQuickAdd = () => typeof window.openManualWatchedModal === "function" && !viewingAs() && (document.documentElement.dataset.cwRole !== "user" || document.documentElement.dataset.cwPermWrite === "on");
  const trendingLoads = new Map();
  let featureRequest = 0;

  const trendingItem = (row) => {
    const type = row?.type === "movie" ? "movie" : "show";
    const tmdb = String(row?.tmdb || "");
    return { key: `trending:${type}:${tmdb}`, tmdb, ids: { tmdb }, type, title: String(row?.title || ""), year: row?.year || "", overview: String(row?.overview || ""), vote_average: Number(row?.vote_average) || 0 };
  };

  function loadTrending(type) {
    if (!trendingLoads.has(type)) {
      trendingLoads.set(type, api(`/api/metadata/trending?typ=${encodeURIComponent(type)}&limit=12`)
        .then((res) => {
          const rows = res?.ok && Array.isArray(res.results) ? res.results.map(trendingItem).filter((row) => row.tmdb && row.title) : [];
          return rows.length ? rows : null;
        })
        .catch(() => null));
    }
    return trendingLoads.get(type);
  }

  function addToWatchlist(item) {
    if (!item?.tmdb || !canQuickAdd()) return;
    void window.openManualWatchedModal({ action: "watchlist", item: { tmdb: String(item.tmdb), type: item.type === "movie" ? "movie" : "show", title: item.title || "", year: item.year || "" } });
  }

  function featureFan(items, selected = "") {
    if (!items.length) return "";
    return `<div class="cw-hub-feature-fan">${items.map((item) => `<button class="cw-hub-feature-pick" type="button" data-feature-pick="${esc(featureId(item))}"${selected ? ` aria-pressed="${featureId(item) === selected}"` : ""} title="${esc(titleOf(item))}" aria-label="${esc(T("profile.overview.featureTitle", { title: titleOf(item) }))}"><img src="${esc(poster(item, "w342"))}" alt="" loading="lazy" draggable="false" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'"></button>`).join("")}</div>`;
  }

  function watchlistFeature(item, fan = [], trending = false) {
    const key = storePosterItem(item);
    const title = titleOf(item);
    const meta = [yearOf(item), mediaKindLabel(item)].filter(Boolean).join(" · ");
    const art = poster(item, "w342");
    const bg = heroBackdrop(item);
    const providers = trending ? "" : progressProviders(item).map(providerIconHtml).filter(Boolean).join("");
    const details = (primary) => `<button class="cw-btn${primary ? " primary" : ""}" type="button" data-profile-poster-key="${esc(key)}">${TH("dashboard.details.view")}</button>`;
    const actions = trending && canQuickAdd()
      ? `<button class="cw-btn primary" type="button" data-trend-add="${esc(key)}"><span class="material-symbols-rounded" aria-hidden="true">bookmark_add</span>${TH("profile.media.addWatchlist")}</button>${details(false)}`
      : details(true);
    return `<article class="cw-hub-feature${trending ? " is-trending" : ""}">
      ${bg ? `<img class="cw-hub-feature-bg" src="${esc(bg)}" alt="" aria-hidden="true" loading="lazy" onerror="this.remove()">` : ""}<span class="cw-hub-feature-shade" aria-hidden="true"></span>
      <button class="cw-hub-feature-poster" type="button" data-profile-poster-key="${esc(key)}" aria-label="${esc(T("profile.hero.showDetails", { title }))}"><img src="${esc(art)}" alt="" loading="lazy" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'"><span class="cw-hub-feature-score" data-feature-score aria-hidden="true" hidden><svg viewBox="0 0 36 36"><circle class="cw-hub-feature-score-track" cx="18" cy="18" r="15.9155"/><circle class="cw-hub-feature-score-value" cx="18" cy="18" r="15.9155"/></svg><b></b></span></button>
      <div class="cw-hub-feature-copy">
        <div class="cw-hub-feature-head">
          ${trending ? `<p class="cw-hub-feature-note"><span class="material-symbols-rounded" aria-hidden="true">trending_up</span>${TH("profile.overview.trendingNote")}</p>` : ""}
          <h3>${esc(title)}</h3>
          <p class="cw-hub-feature-meta" data-feature-meta>${esc(meta)}</p>
        </div>
        <p class="cw-hub-feature-overview" data-feature-overview hidden></p>
        <div class="cw-hub-feature-foot">
          <div class="cw-hub-feature-foot-main">
            ${providers ? `<span class="cw-hub-providers">${providers}</span>` : ""}
            <div class="cw-hub-feature-actions">${actions}</div>
          </div>
          ${featureFan(fan, fan.includes(item) ? featureId(item) : "")}
        </div>
      </div>
    </article>`;
  }

  function featureFacts(host, item, meta, show) {
    const score = Number(meta.detail?.vote_average) || (Number(meta.score) || 0) / 10;
    const votes = Number(meta.vote_count || meta.detail?.vote_count) || 0;
    const ring = host.querySelector("[data-feature-score]");
    if (ring && score > 0) {
      ring.style.setProperty("--score", String(Math.round(score * 10)));
      ring.dataset.tone = score >= 7.5 ? "high" : score >= 6 ? "mid" : "low";
      ring.querySelector("b").textContent = score.toFixed(1);
      ring.hidden = false;
    }
    const line = host.querySelector("[data-feature-meta]");
    if (!line) return;
    const compact = new Intl.NumberFormat(window.__CW_LOCALE || undefined, { notation: "compact", maximumFractionDigits: 1 });
    const runtime = Number(meta.runtime_minutes) || 0;
    const parts = [yearOf(item) || meta.year, mediaKindLabel(item)].filter(Boolean).map((part) => esc(part));
    if (score > 0) parts.push(`<span class="cw-hub-feature-rating" title="${esc(votes ? T("profile.media.tmdbScoreVotes", { votes }) : T("profile.media.tmdbScore"))}"><span class="material-symbols-rounded" aria-hidden="true">star</span>${esc(score.toFixed(1))}<small>TMDB</small></span>`);
    if (votes) parts.push(esc(T("profile.media.votes", { votes: compact.format(votes) })));
    if (!show && runtime) parts.push(esc(`${runtime} min`));
    if (meta.certification) parts.push(`<span class="cw-hub-feature-cert">${esc(meta.certification)}</span>`);
    line.innerHTML = parts.join('<span class="cw-hub-feature-dot" aria-hidden="true">·</span>');
  }

  function paintFeature(host, list, kind, swapped) {
    const pick = featurePick(kind);
    const item = (pick && list.find((entry) => featureId(entry) === pick)) || list[0];
    const fan = mobilePaging.matches ? list.slice(0, 10) : list.filter((entry) => entry !== item).slice(0, 6);
    const trending = kind === "trending";
    const sig = JSON.stringify([kind, featureId(item), poster(item, "w342"), heroBackdrop(item), trending ? [] : progressProviders(item), fan.map((entry) => [featureId(entry), poster(entry, "w185")])]);
    if (host.dataset.featureSig === sig && host.querySelector(".cw-hub-feature")) return;
    host.dataset.featureSig = sig;
    host.innerHTML = watchlistFeature(item, fan, trending);
    if (swapped) host.querySelector(".cw-hub-feature")?.classList.add("is-swapped");
    host.querySelectorAll("[data-feature-pick]").forEach((button) => button.addEventListener("click", () => {
      try { window.localStorage?.setItem(featureKey(kind), button.dataset.featurePick); } catch {}
      paintFeature(host, list, kind, true);
      host.querySelector(".cw-hub-feature-poster")?.focus({ preventScroll: true });
    }));
    const id = tmdbId(item);
    if (!id) return;
    const show = mediaType(item) || isEpisodeItem(item);
    const descriptor = { ...item, type: show ? "show" : "movie", tmdb: id, ids: { ...objectOf(item.ids), tmdb: id } };
    const put = (meta) => {
      if (!meta || host.dataset.featureSig !== sig) return;
      const text = String(meta.overview || meta.detail?.overview || "").trim();
      const node = host.querySelector("[data-feature-overview]");
      if (node && text) {
        node.textContent = text;
        node.hidden = false;
      }
      featureFacts(host, item, meta, show);
    };
    put(window.CW?.Meta?.peek?.(descriptor));
    void window.CW?.Meta?.get?.(descriptor, "detail")?.then(put).catch(() => {});
  }

  function renderWatchlistFeature(host, items, { empty = false } = {}) {
    if (!host) return;
    const list = (Array.isArray(items) ? items : []).filter(Boolean);
    const token = String(++featureRequest);
    host.dataset.featureToken = token;
    const style = list.length ? cardStyle("watchlist") : "default";
    setCardStyle(host, style);
    if (style !== "default") return renderOverviewCards(host, list.slice(0, CARD_COUNTS[style].watchlist), (item, index) => styledWatchlist(style, item, index), "");
    if (list.length) return paintFeature(host, list, "watchlist", false);
    if (!host.querySelector(".cw-hub-feature.is-trending") || !empty) {
      delete host.dataset.featureSig;
      renderOverviewCards(host, [], () => "", T("profile.overview.noWatchlist"), "bookmark");
    }
    if (!empty) return;
    void loadTrending("movie").then((rows) => {
      if (rows?.length && host.dataset.featureToken === token) paintFeature(host, rows.slice(0, 5), "trending", false);
    });
  }

  const sideFaceKey = () => profileCacheKey("side.face");
  const sideTypeKey = () => profileCacheKey("side.trending");
  const storedValue = (key) => { try { return window.localStorage?.getItem(key) || ""; } catch { return ""; } };
  const storeValue = (key, value) => { try { window.localStorage?.setItem(key, value); } catch {} };
  const HISTORY_VIEW_KEY = "cw.history.view";
  const sideTrendType = () => storedValue(sideTypeKey()) === "show" ? "show" : "movie";

  const trendSpot = new Map();
  const warmedBackdrops = new Set();
  let spotRows = [];

  function warmBackdrop(item) {
    const url = item ? heroBackdrop(item) : "";
    if (!url || warmedBackdrops.has(url)) return;
    warmedBackdrops.add(url);
    const img = new Image();
    img.decoding = "async";
    img.src = url;
  }

  function warmNeighbours(index) {
    const run = () => [index - 1, index + 1].forEach((at) => warmBackdrop(spotRows[at]));
    if (typeof window.requestIdleCallback === "function") window.requestIdleCallback(run, { timeout: 2000 });
    else setTimeout(run, 400);
  }

  function spotHero(item, rank) {
    const key = storePosterItem(item);
    const title = titleOf(item);
    const score = Number(item.vote_average) || 0;
    const meta = [yearOf(item), mediaKindLabel(item)].filter(Boolean).map((part) => esc(part));
    if (score > 0) meta.push(`<span class="cw-hub-feature-rating"><span class="material-symbols-rounded" aria-hidden="true">star</span>${esc(score.toFixed(1))}<small>TMDB</small></span>`);
    const add = canQuickAdd() ? `<button class="cw-btn primary" type="button" data-trend-add="${esc(key)}"><span class="material-symbols-rounded" aria-hidden="true">bookmark_add</span>${TH("profile.media.addWatchlist")}</button>` : "";
    return `<article class="cw-hub-spot-hero">
      <span class="cw-hub-spot-rank" aria-hidden="true">${rank}</span>
      <div class="cw-hub-spot-copy">
        <h3>${esc(title)}</h3>
        <p class="cw-hub-feature-meta">${meta.join('<span class="cw-hub-feature-dot" aria-hidden="true">·</span>')}</p>
        ${item.overview ? `<p class="cw-hub-spot-overview">${esc(item.overview)}</p>` : ""}
        <div class="cw-hub-spot-actions">${add}<button class="cw-btn${add ? "" : " primary"}" type="button" data-profile-poster-key="${esc(key)}">${TH("dashboard.details.view")}</button></div>
      </div>
    </article>`;
  }

  function spotArt(item) {
    const bg = heroBackdrop(item);
    return `<div class="cw-hub-spot-art" aria-hidden="true"><img class="cw-hub-spot-under" src="${esc(poster(item, "w342"))}" alt="" decoding="async" onerror="this.remove()">${bg ? `<img class="cw-hub-spot-bg" src="${esc(bg)}" alt="" decoding="async" fetchpriority="high" onload="this.classList.add('is-loaded')" onerror="this.remove()">` : ""}<span class="cw-hub-spot-shade"></span></div>`;
  }

  function spotRail(rows, selected) {
    return `<div class="cw-hub-spot-rail">${rows.map((item, index) => `<button class="cw-hub-spot-pick" type="button" data-spot-pick="${index}" aria-pressed="${index === selected}" title="${esc(titleOf(item))}" aria-label="${esc(T("profile.overview.featureTitle", { title: titleOf(item) }))}"><img src="${esc(poster(item, "w342"))}" alt="" loading="lazy" draggable="false" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'"><span class="cw-hub-spot-num" aria-hidden="true">${index + 1}</span></button>`).join("")}</div>`;
  }

  function pickSpot(index) {
    const host = $("#profile-trending");
    const item = spotRows[index];
    const hero = host?.querySelector(".cw-hub-spot-hero");
    if (!item || !hero) return;
    trendSpot.set(sideTrendType(), index);
    hero.outerHTML = spotHero(item, index + 1);
    const art = host.querySelector(".cw-hub-spot-art");
    if (art) art.outerHTML = spotArt(item);
    host.querySelector(".cw-hub-spot-hero")?.classList.add("is-swapped");
    host.querySelectorAll("[data-spot-pick]").forEach((button) => button.setAttribute("aria-pressed", String(Number(button.dataset.spotPick) === index)));
    warmNeighbours(index);
  }

  async function paintTrending() {
    const card = $("#profile-side-flip");
    const host = $("#profile-trending");
    if (!card || !host) return;
    const type = sideTrendType();
    card.querySelectorAll("[data-trend-type]").forEach((button) => button.setAttribute("aria-pressed", String(button.dataset.trendType === type)));
    const rows = await loadTrending(type);
    if (sideTrendType() !== type) return;
    const list = (rows || []).slice(0, 10);
    const sig = `${type}:${list.map((row) => row.tmdb).join(",")}:${canQuickAdd()}`;
    if (host.dataset.trendSig === sig) return;
    host.dataset.trendSig = sig;
    spotRows = list;
    if (!list.length) {
      host.innerHTML = empty(T("profile.overview.trendingUnavailable"), "trending_up", true);
      return;
    }
    const selected = Math.min(trendSpot.get(type) || 0, list.length - 1);
    host.innerHTML = `${spotArt(list[selected])}<div class="cw-hub-spot">${spotHero(list[selected], selected + 1)}${spotRail(list, selected)}</div>`;
    host.querySelector(".cw-hub-spot-rail")?.addEventListener("pointerover", (event) => {
      const pick = event.target.closest?.("[data-spot-pick]");
      if (pick) warmBackdrop(spotRows[Number(pick.dataset.spotPick)]);
    });
    host.querySelector(".cw-hub-spot-rail")?.addEventListener("focusin", (event) => {
      const pick = event.target.closest?.("[data-spot-pick]");
      if (pick) warmBackdrop(spotRows[Number(pick.dataset.spotPick)]);
    });
    warmNeighbours(selected);
  }

  function setSideFace(face, { animate = true, save = false, focus = false } = {}) {
    const card = $("#profile-side-flip");
    if (!card) return;
    if (save) storeValue(sideFaceKey(), face);
    const trending = face === "trending";
    card.classList.toggle("is-instant", !animate);
    card.dataset.face = trending ? "trending" : "activity";
    const front = card.querySelector(".cw-hub-flip-front");
    const back = card.querySelector(".cw-hub-flip-back");
    front.inert = trending;
    back.inert = !trending;
    front.setAttribute("aria-hidden", String(trending));
    back.setAttribute("aria-hidden", String(!trending));
    if (trending) void paintTrending();
    if (focus) (trending ? back : front).querySelector("[data-hub-flip]")?.focus({ preventScroll: true });
  }

  async function syncSideFlip(hasWatchlist) {
    const card = $("#profile-side-flip");
    if (!card) return;
    const rows = hasWatchlist ? await loadTrending(sideTrendType()) : null;
    const allowed = !!rows?.length;
    card.querySelector('.cw-hub-flip-front [data-hub-flip]')?.toggleAttribute("hidden", !allowed);
    const want = allowed && storedValue(sideFaceKey()) === "trending" ? "trending" : "activity";
    if (card.dataset.face !== want) setSideFace(want, { animate: false });
  }

  document.addEventListener("click", (event) => {
    const add = event.target.closest?.("[data-trend-add]");
    if (add) {
      event.preventDefault();
      event.stopPropagation();
      addToWatchlist(posterItems.get(add.dataset.trendAdd));
      return;
    }
    const flip = event.target.closest?.("#profile-side-flip [data-hub-flip]");
    if (flip) {
      event.preventDefault();
      setSideFace(flip.dataset.hubFlip, { save: true, focus: true });
      return;
    }
    const spot = event.target.closest?.("#profile-trending [data-spot-pick]");
    if (spot) {
      event.preventDefault();
      pickSpot(Number(spot.dataset.spotPick));
      return;
    }
    const type = event.target.closest?.("#profile-side-flip [data-trend-type]");
    if (type) {
      event.preventDefault();
      storeValue(sideTypeKey(), type.dataset.trendType === "show" ? "show" : "movie");
      void paintTrending();
    }
  });

  const watchedEpoch = (item) => {
    return epochOf(item?.ts || item?.sort_epoch || item?.last_watched_at || item?.watched_at || 0);
  };

  const newestItem = (rows) => {
    if (!Array.isArray(rows) || !rows.length) return null;
    return rows.reduce((best, row) => (watchedEpoch(row) > watchedEpoch(best) ? row : best), rows[0]) || null;
  };

  function bindLastWatchedPreview(node) {
    if (!node || node.dataset.previewBound === "1") return;
    node.dataset.previewBound = "1";
    const openLast = (event) => {
      const current = posterItems.get(node.dataset.profilePosterKey || "");
      const modal = window.CW?.ProfileMediaModal;
      if (current && modal?.canOpen?.(current)) {
        event?.preventDefault?.();
        event?.stopPropagation?.();
        void modal.open(current, { view: current.detail_view, cw: mediaTracker() });
        return;
      }
      const open = window.CW?.WatchlistPreview?.openPreviewDrawer || window.openPreviewDrawer;
      if (!current || !open) return;
      event?.preventDefault?.();
      event?.stopPropagation?.();
      void open(current);
    };
    node.addEventListener("click", openLast);
    node.addEventListener("keydown", (event) => {
      if (event.key !== "Enter" && event.key !== " ") return;
      openLast(event);
    });
  }

  let heroLastItem = null;
  let heroLiveItem = null;
  let heroPickItem = null;
  let heroPickTimer = 0;
  let heroMediaRequest = 0;
  const HERO_PICK_MS = 150;

  function setHeroPick(item) {
    clearTimeout(heroPickTimer);
    const mark = (value) => (value ? [value.type, value.tmdb || value.title, value.season, value.episode].join(":") : "");
    if (mark(item) === mark(heroPickItem)) {
      heroPickItem = item;
      return;
    }
    heroPickTimer = setTimeout(() => {
      heroPickItem = item;
      renderHeroMedia();
      paintHeroState();
    }, item ? HERO_PICK_MS : 0);
  }

  function paintHeroState() {
    const item = heroPickItem || heroLastItem;
    const hero = $("#profile-hero");
    paintHeroArt(item);
    hero?.classList.toggle("has-last", !!item);
    hero?.classList.toggle("no-last", !item);
  }

  function renderHeroMedia() {
    const item = heroLiveItem || heroPickItem || heroLastItem;
    const host = $("#profile-hero-media");
    if (!host) return;
    const request = ++heroMediaRequest;
    const title = item ? titleOf(item) : T("profile.hero.tagline");
    const label = host.querySelector("strong");
    const logo = host.querySelector("img");
    const key = host.dataset.profilePosterKey;
    if (item && key) posterItems.set(key, overlayItem(item));
    else host.dataset.profilePosterKey = item ? storePosterItem(item) : "";
    host.setAttribute("aria-label", item ? T("profile.hero.showDetails", { title }) : title);
    host.setAttribute("role", item ? "button" : "group");
    host.tabIndex = item ? 0 : -1;
    bindLastWatchedPreview(host);
    const id = item ? tmdbId(item) : "";
    const show = item && (mediaType(item) || isEpisodeItem(item));
    const url = id ? `/art/tmdb/${show ? "tv" : "movie"}/${encodeURIComponent(id)}?kind=logo&av=${document.documentElement.dataset.cwArt || "t"}&size=w500${window.CW?.ArtChoice?.param?.(show ? "tv" : "movie", id) || ""}` : "";
    const descriptor = item && id ? {...item, type:show ? "show" : "movie", tmdb:id, ids:{...item.ids, tmdb:id}} : null;
    let shownMeta = descriptor ? window.CW?.Meta?.peek?.(descriptor) : null;
    let swapped = host.dataset.heroTitle === title && logo.dataset.url === url;
    const write = () => {
      const meta = shownMeta;
      $("#profile-hero-summary").textContent = item ? [meta?.year || yearOf(item), show ? T("profile.hero.tvSeries") : T("common.media.movie"), episodeOf(item)].filter(Boolean).join(" · ") : "";
      const seasons = Number(meta?.detail?.number_of_seasons || 0);
      const runtime = Number(meta?.runtime_minutes || 0);
      const extra = item ? [show ? seasons ? `${seasons} ${seasons === 1 ? "season" : "seasons"}` : "" : runtime ? `${runtime} min` : "", show ? meta?.detail?.status : "", ...(Array.isArray(meta?.genres) ? meta.genres.slice(0, 2) : [])].filter(Boolean).join(" · ") : "";
      $("#profile-hero-extra").textContent = extra ? ` · ${extra}` : "";
    };
    const apply = meta => {
      if (request !== heroMediaRequest) return;
      if (meta) shownMeta = meta;
      if (swapped) write();
    };
    if (swapped) write();
    else {
      const swap = window.CW?.HeroSwap;
      Promise.resolve(swap ? swap.preload(url) : "slow").then((result) => {
        if (request !== heroMediaRequest) return;
        const reveal = () => {
          host.dataset.heroTitle = title;
          label.textContent = title;
          logo.dataset.url = url;
          logo.alt = title;
          logo.onload = () => { if (logo.dataset.url === url) { logo.hidden = false; label.hidden = true; } };
          logo.onerror = () => { logo.hidden = true; label.hidden = false; };
          logo.hidden = result !== "ready";
          label.hidden = result === "ready";
          if (url) logo.src = url;
          else logo.removeAttribute("src");
          swapped = true;
          write();
        };
        if (swap) swap.fade(host, reveal);
        else reveal();
      });
    }
    if (descriptor) void window.CW?.Meta?.get?.(descriptor, "detail", {seriesInfo:true})?.then(apply).catch(() => {});
  }

  function paintHeroArt(item) {
    const art = item ? heroBackdrop(item) : "";
    const artHost = $("#profile-hero-art");
    if (!artHost || artHost.dataset.url === art) return;
    artHost.dataset.url = art;
    const paint = (result) => {
      if (artHost.dataset.url !== art) return;
      artHost.style.backgroundImage = art && result !== "failed" ? `url("${art.replace(/"/g, "%22")}")` : "";
    };
    if (art && window.CW?.HeroSwap) window.CW.HeroSwap.preload(art, 4000).then(paint);
    else paint("none");
  }

  function renderHero(scrobbleItems, historyItems) {
    const item = newestItem([...(scrobbleItems || []), ...(historyItems || [])]);
    heroLastItem = item;
    renderHeroMedia();
    const last = $(".cw-profile-last");
    paintHeroState();
    last?.classList.toggle("hidden", !item);
    if (!item) {
      if (last) {
        delete last.dataset.profilePosterKey;
        last.removeAttribute("aria-label");
      }
      return;
    }
    const key = storePosterItem(item);
    if (last) {
      last.dataset.profilePosterKey = key;
      last.setAttribute("aria-label", T("profile.hero.showDetails", { title: titleOf(item) }));
      bindLastWatchedPreview(last);
    }
    $("#profile-last-title").textContent = titleOf(item);
    $("#profile-last-meta").textContent = [episodeOf(item), relTime(watchedEpoch(item))].filter(Boolean).join(" · ");
  }

  function renderNowRoute(item) {
    const route = providerRoute(item);
    const sourceHtml = providerIconHtml(route.source);
    const sinkHtml = route.sinks.map(providerIconHtml).filter(Boolean).join("");
    const sep = sourceHtml && sinkHtml && route.routed
      ? `<span class="cw-route-arrow cw-profile-provider-sep" aria-hidden="true"></span>`
      : "";
    const badges = `${sourceHtml}${sep}${sinkHtml}`;
    const providerNode = $("#profile-now-provider");
    if (providerNode) {
      providerNode.innerHTML = badges;
      providerNode.hidden = !badges;
    }
  }

  const nowStreamKey = (row) => String(row?._key || row?.key || [providerOf(row), row?.provider_instance, row?.title, row?.season, row?.episode].join(":"));
  const nowStreams = (payload) => {
    const streams = Array.isArray(payload?.streams) ? payload.streams : [];
    const list = streams.length ? streams : (payload && payload.title ? [payload] : []);
    const playing = (row) => /play|start|resume|watch/i.test(String(row?.state || ""));
    return [...list.filter(playing), ...list.filter((row) => !playing(row))];
  };
  let nowPicked = "";

  function nowPlayingItem(payload, picked = "") {
    const streams = nowStreams(payload);
    const item = (picked && streams.find((row) => nowStreamKey(row) === picked)) || streams[0];
    if (!item) return null;
    const pct = Number(item.progress ?? item.progress_percent ?? item.percent);
    return { ...item, _pct: Number.isFinite(pct) ? Math.max(0, Math.min(100, pct)) : 0 };
  }

  const nowAccount = (instance, label) => {
    const text = String(label || "").trim();
    if (text) return text;
    const raw = String(instance || "").trim();
    return !raw || raw.toLowerCase() === "default" ? T("library.playing.default") : raw;
  };

  function nowRouteSummary(item) {
    const routes = (Array.isArray(item?.routes) ? item.routes : []).filter((route) => route && route.source && route.destination);
    if (!routes.length) return null;
    const first = routes[0];
    const same = routes.filter((route) => providerKey(route.source) === providerKey(first.source));
    const names = [...new Set(same.map((route) => visibleProviderLabel(route.destination)).filter(Boolean))].slice(0, 2);
    const shown = same.filter((route) => names.includes(visibleProviderLabel(route.destination))).length;
    const extra = Math.max(0, routes.length - shown);
    const text = `${visibleProviderLabel(first.source)}${names.length ? ` → ${names.join(", ")}` : ""}${extra ? ` +${extra}` : ""}`;
    const title = routes.map((route) => `${T(route.kind === "webhook" ? "library.card.webhook" : "library.card.watcher")}: ${visibleProviderLabel(route.source)} (${nowAccount(route.source_instance, route.source_label)}) → ${visibleProviderLabel(route.destination)} (${nowAccount(route.destination_instance, route.destination_label)})`).join("\n");
    return { text, title };
  }

  function renderNowNav(payload, item) {
    const nav = $("#profile-now-nav");
    if (!nav) return;
    const streams = nowStreams(payload);
    const index = item ? Math.max(0, streams.findIndex((row) => nowStreamKey(row) === nowStreamKey(item))) : 0;
    nav.hidden = streams.length <= 1;
    const count = nav.querySelector("[data-now-count]");
    if (count) count.textContent = `${index + 1} / ${streams.length}`;
    if (nav.dataset.wired) return;
    nav.dataset.wired = "1";
    nav.addEventListener("click", (event) => {
      const button = event.target.closest("[data-now-step]");
      if (!button) return;
      const list = nowStreams(nowPlayingPayload);
      if (list.length < 2) return;
      const current = Math.max(0, list.findIndex((row) => nowStreamKey(row) === nowStreamKey(heroLiveItem)));
      const step = Number(button.dataset.nowStep) || 1;
      nowPicked = nowStreamKey(list[(current + step + list.length) % list.length]);
      renderNowPlaying(nowPlayingPayload);
    });
  }

  const nowAllRoutes = (payload) => nowStreams(payload).flatMap((row) => (Array.isArray(row?.routes) ? row.routes : [])
    .filter((route) => route && route.source && route.destination)
    .map((route) => ({ route, row })));

  function setNowRoutesOpen(open) {
    const button = $("#profile-now-routes");
    const list = $("#profile-now-route-list");
    if (!button || !list) return;
    const show = !!open && !button.hidden && list.childElementCount > 0;
    list.hidden = !show;
    button.setAttribute("aria-expanded", String(show));
  }

  function nowRouteNode(route, row, current, many) {
    const key = nowStreamKey(row);
    const node = document.createElement("button");
    node.type = "button";
    node.className = "cw-profile-now-route";
    node.dataset.nowStream = key;
    node.setAttribute("aria-pressed", String(key === current));
    const icon = document.createElement("span");
    icon.className = "material-symbols-rounded";
    icon.setAttribute("aria-hidden", "true");
    icon.textContent = route.kind === "webhook" ? "webhook" : "sensors";
    const copy = document.createElement("span");
    const head = document.createElement("strong");
    head.textContent = `${visibleProviderLabel(route.source)} → ${visibleProviderLabel(route.destination)}`;
    const sub = document.createElement("small");
    sub.textContent = [
      T(route.kind === "webhook" ? "library.card.webhook" : "library.card.watcher"),
      `${nowAccount(route.source_instance, route.source_label)} → ${nowAccount(route.destination_instance, route.destination_label)}`,
      many ? titleOf(row) : "",
    ].filter(Boolean).join(" · ");
    copy.append(head, sub);
    node.append(icon, copy);
    return node;
  }

  function renderNowRouteList(payload, item) {
    const button = $("#profile-now-routes");
    const list = $("#profile-now-route-list");
    if (!button || !list) return;
    const current = item ? nowStreamKey(item) : "";
    const entries = nowAllRoutes(payload);
    const many = new Set(entries.map(({ row }) => nowStreamKey(row))).size > 1;
    const signature = JSON.stringify([current, entries.map(({ route, row }) => [nowStreamKey(row), titleOf(row), route])]);
    if (list.dataset.signature !== signature) {
      list.dataset.signature = signature;
      list.replaceChildren(...entries.map(({ route, row }) => nowRouteNode(route, row, current, many)));
    }
    if (button.hidden || !entries.length) setNowRoutesOpen(false);
    if (list.dataset.wired) return;
    list.dataset.wired = "1";
    button.addEventListener("click", () => setNowRoutesOpen(list.hidden));
    list.addEventListener("click", (event) => {
      const node = event.target.closest("[data-now-stream]");
      if (!node) return;
      nowPicked = node.dataset.nowStream;
      setNowRoutesOpen(false);
      renderNowPlaying(nowPlayingPayload);
      button.focus();
    });
    document.addEventListener("keydown", (event) => {
      if (event.key !== "Escape" || list.hidden) return;
      setNowRoutesOpen(false);
      button.focus();
    });
    document.addEventListener("pointerdown", (event) => {
      if (!list.hidden && !list.contains(event.target) && !button.contains(event.target)) setNowRoutesOpen(false);
    });
  }

  const NOW_PLAYING_VIEWS = new Set(["overview", "playback"]);
  let nowPlayingPayload = null;

  function renderNowPlaying(payload) {
    nowPlayingPayload = payload;
    activitySpot.now = nowPlayingItem(payload);
    paintActivity();
    const hero = $("#profile-hero");
    const layer = $("#profile-hero-now");
    const panel = $("#profile-now");
    if (!hero || !layer || !panel) return;
    const item = NOW_PLAYING_VIEWS.has(document.body.dataset.profileView || "overview") ? nowPlayingItem(payload, nowPicked) : null;
    heroLiveItem = item;
    renderNowNav(payload, item);
    renderHeroMedia();
    if (!item) {
      setNowRoutesOpen(false);
      hero.classList.remove("is-playing");
      layer.style.backgroundImage = "";
      const posterNode = $("#profile-now-poster");
      if (posterNode?.dataset.url) {
        delete posterNode.dataset.url;
        posterNode.onerror = null;
        posterNode.src = "/assets/img/placeholder_poster.svg?v=2";
      }
      panel.classList.add("hidden");
      return;
    }
    const art = heroBackdrop(item);
    layer.style.backgroundImage = art ? `url("${String(art).replace(/"/g, "%22")}")` : "";
    const posterNode = $("#profile-now-poster");
    const posterUrl = poster(item, "w342");
    if (posterNode && posterNode.dataset.url !== posterUrl) {
      posterNode.dataset.url = posterUrl;
      posterNode.onerror = () => {
        posterNode.onerror = null;
        posterNode.src = "/assets/img/placeholder_poster.svg?v=2";
      };
      posterNode.src = posterUrl;
    }
    $("#profile-now-title").textContent = titleOf(item);
    const routes = nowRouteSummary(item);
    const metaText = $("#profile-now-meta [data-now-text]");
    const routeButton = $("#profile-now-routes");
    if (routes) {
      const providerNode = $("#profile-now-provider");
      if (providerNode) { providerNode.innerHTML = ""; providerNode.hidden = true; }
      metaText.textContent = episodeOf(item) || yearOf(item);
      routeButton.querySelector("[data-now-routes-text]").textContent = routes.text;
      routeButton.title = routes.title;
      routeButton.setAttribute("aria-label", T("library.card.showAllRoutes", { count: nowAllRoutes(payload).length }));
      routeButton.hidden = false;
    } else {
      renderNowRoute(item);
      metaText.textContent = [visibleProviderLabel(providerOf(item)), episodeOf(item) || yearOf(item)].filter(Boolean).join(" - ");
      routeButton.hidden = true;
    }
    renderNowRouteList(payload, item);
    const pct = item._pct;
    $("#profile-now-fill").style.width = `${pct}%`;
    $("#profile-now-pct").textContent = pct ? `${Math.round(pct)}%` : "";
    const runtime = durationMinutes(item);
    const left = runtime > 0 && pct > 0 ? Math.max(0, Math.round(runtime * (1 - pct / 100))) : 0;
    $("#profile-now-left").textContent = left ? `${left} min left` : "";
    panel.classList.remove("hidden");
    hero.classList.add("is-playing");
  }

  let nowPlayingRequest = null;

  function refreshNowPlaying() {
    if (!nowPlayingRequest) {
      const scope = profileCacheKey("summary");
      nowPlayingRequest = api("/api/watch/currently_watching")
        .then(data => {
          if (scope !== profileCacheKey("summary")) return;
          const revision = data?.hub_revision;
          if (typeof revision === "string") {
            const previous = hubRevisions.get(scope);
            hubRevisions.set(scope, revision);
            if (previous !== undefined && previous !== revision) {
              window.CW?.ViewCache?.discard();
              overviewScope = "";
              playbackPanel.invalidate();
              hubEventPending = true;
              setTimeout(checkHubFreshness, 500);
            }
          }
          renderNowPlaying(data);
        })
        .catch(() => renderNowPlaying(null))
        .finally(() => { nowPlayingRequest = null; });
    }
    return nowPlayingRequest;
  }

  function durationMinutes(item) {
    const direct = Number(item?.runtime_minutes || item?.duration_minutes);
    if (Number.isFinite(direct) && direct > 0) return direct;
    const ms = Number(item?.duration_ms);
    if (Number.isFinite(ms) && ms > 0) return ms / 60000;
    const raw = Number(item?.duration || item?.runtime);
    if (!Number.isFinite(raw) || raw <= 0) return 0;
    if (raw > 10000) return raw / 60000;
    if (raw > 300) return raw / 60;
    return raw;
  }

  function patchOverviewNode(current, next) {
    if (current.nodeType === Node.ELEMENT_NODE && current.hasAttribute("data-airing-open")) return;
    if (current.nodeType !== next.nodeType || current.nodeName !== next.nodeName) { current.replaceWith(next); return; }
    if (current.nodeType === Node.TEXT_NODE) {
      if (current.textContent !== next.textContent) current.textContent = next.textContent;
      return;
    }
    if (current.nodeType !== Node.ELEMENT_NODE) return;
    for (const attr of [...current.attributes]) if (!next.hasAttribute(attr.name)) current.removeAttribute(attr.name);
    for (const attr of next.attributes) if (current.getAttribute(attr.name) !== attr.value) current.setAttribute(attr.name, attr.value);
    const oldChildren = [...current.childNodes], newChildren = [...next.childNodes];
    for (let index = 0; index < Math.max(oldChildren.length, newChildren.length); index++) {
      if (!newChildren[index]) oldChildren[index].remove();
      else if (!oldChildren[index]) current.append(newChildren[index]);
      else patchOverviewNode(oldChildren[index], newChildren[index]);
    }
  }

  function renderOverviewCards(host, items, card, message, symbolName = "inbox") {
    const existing = new Map([...host.children].map(node => [node.dataset.overviewKey, node]));
    const seen = new Map();
    const keep = new Set();
    for (const [index, item] of items.entries()) {
      const identity = JSON.stringify([item.key || item.id || tmdbId(item) || titleOf(item), mediaKindLabel(item), episodeOf(item)]);
      const occurrence = seen.get(identity) || 0;
      seen.set(identity, occurrence + 1);
      const key = `${identity}:${occurrence}`;
      const template = document.createElement("template");
      template.innerHTML = card(item, index);
      const next = template.content.firstElementChild;
      next.dataset.overviewKey = key;
      const current = existing.get(key);
      if (current) {
        const generatedKey = next.dataset.profilePosterKey, retainedKey = current.dataset.profilePosterKey;
        posterItems.set(retainedKey, posterItems.get(generatedKey));
        posterItems.delete(generatedKey);
        next.dataset.profilePosterKey = retainedKey;
        patchOverviewNode(current, next);
      }
      const node = current || next;
      overviewCardItems.set(node, item);
      keep.add(node);
      if (host.children[index] !== node) host.insertBefore(node, host.children[index] || null);
    }
    for (const node of [...host.children]) if (!keep.has(node)) { posterItems.delete(node.dataset.profilePosterKey); node.remove(); }
    if (!items.length) {
      const html = empty(message, symbolName, true);
      if (host.innerHTML !== html) host.innerHTML = html;
    }
  }

  function renderProgressItems(progressItems) {
    hubProgressItems = progressItems;
    const paused = new Set(progressItems.map((item) => String(tmdbId(item) || "")).filter(Boolean));
    const day = (value) => String(value || "").slice(0, 10);
    const stalledBefore = Date.now() - 180 * 86400000;
    const rank = (row) => {
      const last = Date.parse(row.date || "");
      if (Number.isFinite(last) && last < stalledBefore) return 2;
      return day(row.date) && row.air_date && day(row.air_date) > day(row.date) ? 0 : 1;
    };
    const upNext = hubUpNext
      .filter((row) => !paused.has(String(row.show_ids?.tmdb || "")) && row.cw_note?.status !== "on_hold")
      .map((row, index) => ({ row, index, rank: rank(row) }))
      .sort((a, b) => a.rank - b.rank || a.index - b.index)
      .slice(0, cardCount("upnext"))
      .map(({ row }) => row);
    const progressHost = $("#profile-progress");
    const upNextHost = $("#profile-upnext-row");
    progressHost?.closest(".cw-hub-section")?.toggleAttribute("hidden", !progressItems.length && upNext.length > 0 && blockOn("upnext"));
    upNextHost?.closest(".cw-hub-section")?.toggleAttribute("hidden", !upNext.length);
    const cards = (host, key, standard, styled, items, message, symbolName) => {
      const style = items.length ? cardStyle(key) : "default";
      setCardStyle(host, style);
      renderOverviewCards(host, items, style === "default" ? standard : (item, index) => styled(style, item, index), message, symbolName);
    };
    if (progressHost && blockOn("continue")) cards(progressHost, "continue", progressCard, styledProgress, progressItems.slice(0, cardCount("continue")), T("profile.overview.noProgress"), "play_circle");
    if (upNextHost && blockOn("upnext")) cards(upNextHost, "upnext", upNextCard, styledUpNext, upNext, "", "queue_play_next");
  }

  let airingRequest = 0;
  let airingSignature = "";
  let airingShown = null;
  let airingPremieres = [];
  const airingDay = () => {
    const day = new Date();
    return `${day.getFullYear()}-${String(day.getMonth() + 1).padStart(2, "0")}-${String(day.getDate()).padStart(2, "0")}`;
  };

  function renderPremieres(rows) {
    const button = $("#profile-airing-premieres");
    airingPremieres = Array.isArray(rows) ? rows : [];
    if (!button) return;
    const label = T("profile.airing.premieres", { count: airingPremieres.length });
    button.hidden = !airingPremieres.length;
    button.dataset.count = String(airingPremieres.length);
    button.setAttribute("aria-label", label);
    button.lastElementChild.textContent = label;
  }

  function showCalendarDay(iso) {
    const host = $("#profile-airing-days");
    const node = host?.querySelector(`[data-calendar-date="${CSS.escape(iso)}"]`);
    if (!node) return;
    host.scrollTo({left:host.scrollLeft + node.getBoundingClientRect().left - host.getBoundingClientRect().left, behavior:matchMedia("(prefers-reduced-motion: reduce)").matches ? "instant" : "smooth"});
    node.querySelector("[data-airing-key]")?.focus({preventScroll:true});
  }

  function airingWhen(iso) {
    const start = new Date(`${airingDay()}T12:00:00`);
    const date = new Date(`${iso}T12:00:00`);
    const offset = Math.round((date - start) / 86400000);
    const when = offset <= 0 ? T("common.time.today") : offset === 1 ? T("common.time.tomorrow") : T("profile.airing.inDays", { count: offset });
    const shown = date.toLocaleDateString((window.CW?.I18n || window.__cwI18n)?.locale, { weekday:"short", day:"numeric", month:"short", ...(date.getFullYear() !== start.getFullYear() ? { year:"numeric" } : {}) });
    return { offset, when, shown };
  }

  function openPremieres(anchor) {
    openCardActions(anchor, airingPremieres.map((row) => {
      const { offset, when, shown } = airingWhen(row.air_date);
      const tmdb = row.show_ids?.tmdb;
      const inCalendar = offset < 30 && cardStyle("airing") !== "compact" && !!$("#profile-airing-days")?.querySelector(`[data-calendar-date="${CSS.escape(row.air_date)}"]`);
      return {
        label: `${row.title} · ${T("common.media.seasonN", { n: String(row.season) })} · ${shown} · ${when}`,
        icon: inCalendar ? "calendar_month" : "info",
        run: () => inCalendar ? showCalendarDay(row.air_date) : openMediaItem(overlayItem({ type:"show", tmdb, ids:{ tmdb }, title:row.title, year:row.year })),
      };
    }), { title: T("profile.airing.premieresTitle") });
  }

  function renderAiring(data = {}, day = airingDay()) {
    const host = $("#profile-airing-days");
    if (!host) return;
    airingShown = [data, day];
    const seasons = data.seasons && typeof data.seasons === "object" ? data.seasons : {};
    const upNext = Array.isArray(data.next) ? data.next : [];
    const seasonsChanged = JSON.stringify(seasons) !== JSON.stringify(hubSeasons);
    const upNextChanged = JSON.stringify(upNext) !== JSON.stringify(hubUpNext);
    hubSeasons = seasons;
    hubUpNext = upNext;
    if ((seasonsChanged || upNextChanged) && hubProgressItems) renderProgressItems(hubProgressItems);
    if (!blockOn("airing")) return;
    renderPremieres(data.premieres);
    const style = cardStyle("airing");
    const signature = JSON.stringify([profileCacheKey("airing"), style, day, data.airing || [], data.metadata_available, data.unavailable]);
    if (signature === airingSignature) return;
    airingSignature = signature;
    const airingCards = window.CW.AiringCard?.capture(host) || [];
    const scroll = host.scrollLeft;
    const focused = host.contains(document.activeElement) ? document.activeElement.dataset.airingKey : null;
    for (const node of host.querySelectorAll('[data-profile-poster-key]')) posterItems.delete(node.dataset.profilePosterKey);
    const listed = ["compact", "posters"].includes(style) && !!data.airing?.length;
    setCardStyle(host, listed ? style : style === "artwork" ? style : "default");
    host.classList.toggle("trk-calendar", !listed);
    const byDay = new Map();
    for (const row of data.airing || []) {
      if (!byDay.has(row.air_date)) byDay.set(row.air_date, []);
      byDay.get(row.air_date).push(row);
    }
    const dates = Array.from({length:30}, (_, offset) => {
      const date = new Date(`${day}T12:00:00`);
      date.setDate(date.getDate() + offset);
      const iso = `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}-${String(date.getDate()).padStart(2, "0")}`;
      return {date, iso};
    });
    host.innerHTML = listed ? airingList(style, data.airing, dates) : dates.map(({date, iso}, offset) => {
      const start = Math.min(16, Math.floor(offset / 14) * 14);
      const counts = dates.slice(start, start + 14).map(({iso}) => byDay.get(iso)?.length || 0);
      const time = `<time datetime="${iso}"><span>${esc(date.toLocaleDateString((window.CW?.I18n || window.__cwI18n)?.locale, {weekday:"short"}))}</span><strong>${date.getDate()}</strong></time>`;
      const rows = byDay.get(iso) || [];
      const cards = rows.map(row => {
        const tmdb = row.show_ids?.tmdb || row.art?.tmdb;
        const image = tmdb ? episodeArt(row, tmdb) : "";
        const episode = `S${String(row.season).padStart(2, "0")} · E${String(row.episode).padStart(2, "0")}`;
        const label = offset === 0 ? T("common.time.today") : row.episode === 1 ? T("profile.airing.premiere") : offset === 1 ? T("common.time.tomorrow") : T("profile.airing.inDays", { count: offset });
        const key = storePosterItem({...row, type:"show", tmdb, ids:{tmdb}, episode_label:episode});
        return window.CW.AiringCard.render(row, {image, dateHtml:time, label, logo:style === "artwork" ? overviewCardLogo(tmdb, true) : "", openAttributes:`data-profile-poster-key="${esc(key)}"`, ariaLabel:`${profileDateTime.format(new Date(`${iso}T00:00:00Z`), { timeZone: "UTC", day: "numeric", month: "numeric", year: "numeric" })}: ${row.title}, ${episode}`});
      }).join("");
      return `<div class="trk-calendar-day${rows.length ? " has-releases" : ""}${offset === 0 ? " is-today" : ""}" data-calendar-date="${iso}" style="--calendar-releases:${Math.max(1, counts.reduce((sum, n) => sum + n, 0))};--calendar-empty-days:${counts.filter(n => !n).length}">${cards || time + (offset === 0 ? `<span class="trk-calendar-today">${TH("common.time.today")}</span>` : "")}</div>`;
    }).join("");
    host.scrollLeft = scroll;
    window.CW.AiringCard?.restore(host, airingCards);
    if (focused) [...host.querySelectorAll('[data-airing-key]')].find(node => node.dataset.airingKey === focused)?.focus({preventScroll:true});
    const notice = $("#profile-airing-notice");
    notice.textContent = data.metadata_available === false ? T("profile.airing.needsTmdb") : data.unavailable ? T("profile.airing.someUnavailable") : Array.isArray(data.airing) && !data.airing.length ? T("profile.airing.none") : "";
    notice.hidden = !notice.textContent;
  }

  function airingList(style, rows, dates) {
    const locale = (window.CW?.I18n || window.__cwI18n)?.locale;
    return rows.filter((row) => dates.some((day) => day.iso === row.air_date)).slice(0, CARD_COUNTS[style].airing).map((row) => {
      const offset = dates.findIndex((day) => day.iso === row.air_date);
      const { date } = dates[offset];
      const code = `S${String(row.season).padStart(2, "0")}E${String(row.episode).padStart(2, "0")}`;
      const when = offset === 0 ? T("common.time.today") : offset === 1 ? T("common.time.tomorrow") : `${date.toLocaleDateString(locale, { weekday: "short" })} ${date.getDate()}`;
      const tmdb = row.show_ids?.tmdb || row.art?.tmdb;
      return styledCard(style, { ...row, type: "show", tmdb, ids: { tmdb }, episode_label: code }, {
        title: titleOf(row), date: when, sub: style === "posters" ? when : [code, row.episode_title].filter(Boolean).join(" · "),
        end: style === "posters" ? "" : row.episode === 1 ? T("profile.airing.premiere") : offset > 1 ? T("profile.airing.inDays", { count: offset }) : "",
      }).replace("<article", `<article data-calendar-date="${esc(row.air_date)}"`);
    }).join("");
  }

  function readAiringCache() {
    try {
      for (let index = localStorage.length - 1; index >= 0; index--) {
        const name = localStorage.key(index) || "";
        if (name.startsWith("cw.profile.") && /\.airing\.\d{4}-\d{2}-\d{2}\.v2$/.test(name)) localStorage.removeItem(name);
      }
    } catch {}
    return readCache(profileCacheKey("airing"), SNAPSHOT_RETENTION_MS);
  }

  async function loadAiring() {
    const request = ++airingRequest;
    const day = airingDay();
    const key = profileCacheKey("airing");
    const current = () => request === airingRequest && day === airingDay() && key === profileCacheKey("airing");
    const cached = readAiringCache();
    renderAiring(cached || {}, day);
    try {
      const data = await api(`/api/profile/airing?day=${day}`);
      if (!current()) return;
      renderAiring(data, day);
      if (data?.ok) writeCache(key, data);
    } catch (error) {
      if (error.name !== "AbortError" && current()) window.CW?.ViewCache?.status($("#profile-airing"), {ready:!!cached, error:"refresh_failed"}, "upcoming episodes", () => { window.CW.ViewCache.retry(`/api/profile/airing?day=${day}`); void loadAiring(); }, "/api/profile/airing");
    }
  }

  let overviewPayload = null;
  let overviewPagingDirty = false;
  let overviewRequest = 0;
  let overviewLoadingTimer = null;
  let overviewProgressResume = null;
  let overviewStartedAt = 0;
  let overviewScope = "";
  let overviewHeroSignature = "";

  function renderOverview(payload = {}) {
    overviewPayload = payload;
    if (activitySpot.fallback) paintActivity();
    renderHubReviews();
    prunePosterItems();
    const widgets = payload.widgets || {};
    const wall = payload.wall || { items: [] };
    const progress = payload.progress;
    const status = payload.status || null;
    const history = widgets?.recent_history?.items || [];
    const scrobble = widgets?.recent_scrobble?.items || [];
    const progressItems = Array.isArray(progress?.items) ? progress.items : [];
    hubOverviewMetrics = [];
    if (Number.isFinite(progress?.total) && blockOn("continue")) hubOverviewMetrics.push([T("profile.overview.continueWatching"), progress.total]);
    if (Number.isFinite(wall?.total) && blockOn("watchlist")) hubOverviewMetrics.push([T("profile.overview.watchlistTitles"), wall.total]);
    if (status) hubOverviewMetrics.push([T("settings.sync.providers"), connectedServices(status)]);
    renderHubSummary();
    const heroSignature = JSON.stringify([scrobble, history]);
    if (payload.widgets && overviewHeroSignature !== heroSignature) { overviewHeroSignature = heroSignature; renderHero(scrobble, history); }
    const watchlistItems = Array.isArray(wall?.items) ? wall.items : [];
    renderHeroChips({
      services: connectedServices(status),
    });
    if (payload.progress) renderProgressItems(progressItems);
    if (payload.wall) {
      const known = Number.isFinite(wall?.total) || watchlistItems.length > 0;
      if (blockOn("watchlist")) renderWatchlistFeature($("#profile-watchlist"), watchlistItems, { empty: known && !watchlistItems.length });
      if (known) void syncSideFlip(watchlistItems.length > 0 && blockOn("watchlist") && blockOn("activity"));
    }
  }

  async function loadOverview({force = false, reuse = false} = {}) {
    const cacheKey = profileCacheKey(mobilePaging.matches ? "overview.mobile" : "overview");
    const sources = activeHubSources();
    if (reuse && !force && overviewPayload && overviewScope === cacheKey && Date.now() - overviewStartedAt < HUB_REFRESH_MS && sources.length && sources.every(entry => entry.checked && !entry.errors.length && !entry.refreshing && !entry.pending)) return;
    if (blockOn("airing", "upnext", "continue")) void loadAiring();
    clearTimeout(overviewLoadingTimer);
    overviewStartedAt = Date.now();
    overviewProgressResume = null;
    const request = ++overviewRequest;
    overviewScope = cacheKey;
    const cached = readCache(cacheKey, SNAPSHOT_RETENTION_MS);
    if (cached) renderOverview(cached);
    else paintOverviewSkeletons();
    const next = { ...cached };
    const current = () => request === overviewRequest && cacheKey === profileCacheKey(mobilePaging.matches ? "overview.mobile" : "overview");
    const update = (key, value) => {
      if (!current()) return;
      next[key] = value;
      renderOverview(next);
      writeCache(cacheKey, next);
    };
    void refreshNowPlaying();
    const listed = blockOn("activity");
    const widgetParams = new URLSearchParams(listed ? {
      include: "history,scrobble",
      history_limit: mobilePaging.matches ? "3" : "8",
      scrobble_limit: mobilePaging.matches ? "3" : "8",
    } : { include: "history,scrobble", history_limit: "1", scrobble_limit: "1", view: "hero" });
    if (listed && cached?.widgets?.version) widgetParams.set("known_version", cached.widgets.version);

    await Promise.allSettled([
      api(`/api/dashboard/widgets?${widgetParams.toString()}`, listed ? {} : {viewCache:false}).then(value => {
        if (!value?.not_modified) update("widgets", value);
      }),
      !blockOn("watchlist") ? Promise.resolve(update("wall", {items:[]})) : api(`/api/state/wall?limit=${Math.max(mobilePaging.matches ? 10 : 8, cardCount("watchlist"))}&hub=1`).then(value => update("wall", value)),
      api("/api/status").then(value => update("status", value)),
      refreshOverviewProgress(current, update, force),
    ]);
    if (current()) renderOverview({...next, widgets:next.widgets || {}, wall:next.wall || {items:[]}, progress:next.progress || {items:[]}});
  }

  function overviewCovers() {
    const admin = document.documentElement.dataset.cwRole === "admin";
    const read = (name) => {
      const key = profileCacheKey(name, {});
      const exact = readCache(key, SNAPSHOT_RETENTION_MS);
      if (exact || admin) return exact;
      const end = `].${name}.v2`;
      const start = key.slice(0, -`{}${end}`.length);
      const time = (item) => { try { return Number(JSON.parse(localStorage.getItem(item))?.t) || 0; } catch { return 0; } };
      const newest = Object.keys(localStorage).filter((item) => item.startsWith(start) && item.endsWith(end)).sort((a, b) => time(b) - time(a))[0];
      return newest ? readCache(newest, SNAPSHOT_RETENTION_MS) : null;
    };
    const saved = read("overview") || read("overview.mobile") || {};
    const airing = read("airing") || {};
    const activity = read("activity.titles") || {};
    const shell = $(".cw-profile-shell")?.dataset || {};
    const stored = (key) => {
      try { return JSON.parse(localStorage.getItem(key) || "{}") || {}; } catch { return {}; }
    };
    const own = stored("cw.profileWidgets.data.v1");
    const profile = window.CW?.OverviewProfile?.id || shell.profileId || (admin ? "all" : "");
    const sync = profile ? stored("cw.dashboardWidgets.data.v1") : {};
    const syncLists = sync.scope === `main:${profile}` ? sync.payload || {} : {};
    const lists = { ...syncLists, ...(own.scope === `profile:${(!admin && profile) || "all"}:${shell.username}` ? own.payload : {}) };
    const shows = (rows) => (rows || []).map((row) => ({ type: "show", title: row.title, year: row.year, tmdb: row.show_ids?.tmdb || row.art?.tmdb }));
    const small = (item) => poster(item, "w342");
    const wide = (item) => watchlistPreviewArt(item) || small(item);
    const pick = (rows, art = small) => {
      const found = new Map();
      for (const item of Array.isArray(rows) ? rows : []) {
        const src = art(item);
        if (src && !src.includes("placeholder") && !found.has(src)) found.set(src, { src, progress: progressOf(item) });
      }
      return [...found.values()].slice(0, 6);
    };
    return {
      continue: pick(saved.progress?.items, wide),
      upnext: pick(shows(airing.next), wide),
      airing: pick(shows(airing.airing), wide),
      watchlist: pick(saved.wall?.items || (profile ? stored(`cw.wall.preview.v2.${profile}`).items : null)),
      activity: pick([...(activity.sync || []), ...(activity.plays || [])]),
      history: pick(lists.recent_history?.items || saved.widgets?.recent_history?.items),
      ratings: pick(lists.latest_ratings?.items),
      scrobble: pick(lists.recent_scrobble?.items || saved.widgets?.recent_scrobble?.items),
    };
  }

  async function refreshOverviewProgress(current, update, force = false) {
    if (!blockOn("continue", "upnext")) return void update("progress", {items:[]});
    const value = await api(`/api/playback_progress/items?page=1&page_size=${Math.max(mobilePaging.matches ? 3 : 8, cardCount("continue"))}${force ? "&force_refresh=true" : ""}`);
    if (!current()) return;
    update("progress", value || {items:[]});
    overviewProgressResume = value?.loading?.length ? () => {
      if (current() && !document.hidden && $("#profile-panel-overview")?.classList.contains("active")) {
        overviewProgressResume = null;
        void refreshOverviewProgress(current, update).catch(() => {});
      }
    } : null;
    if (overviewProgressResume) overviewLoadingTimer = setTimeout(() => overviewProgressResume?.(), 1500);
  }

  async function loadHeroPreview({quiet = false} = {}) {
    const key = profileCacheKey(mobilePaging.matches ? "overview.mobile" : "overview");
    const cached = readCache(key, SNAPSHOT_RETENTION_MS);
    if (!quiet && cached?.widgets) renderHero(cached.widgets.recent_scrobble?.items || [], cached.widgets.recent_history?.items || []);
    const widgets = await api("/api/dashboard/widgets?include=history,scrobble&history_limit=1&scrobble_limit=1&view=hero");
    if (key !== profileCacheKey(mobilePaging.matches ? "overview.mobile" : "overview") || $("#profile-panel-overview")?.classList.contains("active")) return;
    renderHero(widgets.recent_scrobble?.items || [], widgets.recent_history?.items || []);
  }

  mobilePaging.addEventListener("change", () => {
    overviewPagingDirty = true;
    if (overviewPayload) renderOverview(overviewPayload);
    if ($("#profile-panel-overview")?.classList.contains("active")) {
      overviewPagingDirty = false;
      void loadOverview().catch(() => {});
      void loadProfileActivity({preserve:true}).catch(() => {});
    }
  });

  const COLLECTION_PREFS_KEY = "cw.profile.collection";
  const COLLECTION_PAGE_SIZES = [24, 48, 72, 96];
  const COLLECTION_SHELF_MODES = ["synced", "shelf", "all", "unwatched", "not_on_server", "not_on_shelf"];
  const COLLECTION_SHELF_EMPTY = {
    shelf: T("profile.shelf.emptyShelf"),
    unwatched: T("profile.shelf.emptyUnwatched"),
    not_on_server: T("profile.shelf.emptyNotOnServer"),
    not_on_shelf: T("profile.shelf.emptyNotOnShelf"),
  };

  function readCollectionPrefs() {
    try {
      const raw = JSON.parse(window.localStorage?.getItem(COLLECTION_PREFS_KEY) || "{}");
      return raw && typeof raw === "object" ? raw : {};
    } catch {
      return {};
    }
  }

  const typeCount = (counts, key) => key === "movie_show" ? (Number(counts.movie) || 0) + (Number(counts.show) || 0) : Number(counts[key]) || 0;
  const typeShown = (counts, key) => key === "movie_show"
    ? Number(counts.movie) > 0 && Number(counts.show) > 0 && (Number(counts.season) > 0 || Number(counts.episode) > 0)
    : Number(counts[key]) > 0;

  function rememberedFilters(prefs, types, sortSelect) {
    const out = {
      trackerStatus: typeof prefs.trackerStatus === "string" && /^[a-z_]{1,20}$/.test(prefs.trackerStatus) ? prefs.trackerStatus : "",
      trackerTag: typeof prefs.trackerTag === "string" ? prefs.trackerTag.slice(0, 40) : "",
    };
    if (types.includes(prefs.type)) out.type = prefs.type;
    if ([...(sortSelect?.options || [])].some((option) => option.value === prefs.sort)) out.sort = prefs.sort;
    return out;
  }

  const collectionPrefs = readCollectionPrefs();

  const collectionState = {
    trackerStatus: "",
    trackerTag: "",
    loaded: false,
    loading: false,
    page: 1,
    pageSize: COLLECTION_PAGE_SIZES.includes(Number(collectionPrefs.pageSize)) ? Number(collectionPrefs.pageSize) : 24,
    view: collectionPrefs.view === "list" ? "list" : "grid",
    timeline: collectionPrefs.timeline === true,
    zoom: Number.isInteger(collectionPrefs.zoom) ? collectionPrefs.zoom : 0,
    months: [],
    type: "all",
    provider: "",
    coverage: "all",
    missing: "",
    search: "",
    sort: "collected_at",
    shelf: COLLECTION_SHELF_MODES.includes(collectionPrefs.shelf) ? collectionPrefs.shelf : "synced",
    display: collectionPrefs.display === "shelf" ? "shelf" : "poster",
    statsOpen: collectionPrefs.statsOpen === true,
    shelfStats: null,
    shelfFilter: "",
    shelfLocations: [],
    accounts: [],
    items: [],
    total: 0,
    pageCount: 1,
    selected: new Map(),
    cols: (collectionPrefs.cols && typeof collectionPrefs.cols === "object") ? { ...collectionPrefs.cols } : {},
  };

  setupResponsivePaging(collectionState, collectionPrefs);
  bulkSelections.set("profile-collection-bulk", { entries: () => [...collectionState.selected.values()], reload: () => loadCollection({ quiet: true }) });

  function saveCollectionPrefs() {
    try {
      window.localStorage?.setItem(COLLECTION_PREFS_KEY, JSON.stringify(heldPrefs({ type: collectionState.type, sort: collectionState.sort, trackerStatus: collectionState.trackerStatus, trackerTag: collectionState.trackerTag, view: collectionState.view, pageSize: collectionState.desktopPageSize, mobilePageSize: collectionState.mobilePageSize, cols: collectionState.cols, timeline: collectionState.timeline, zoom: collectionState.zoom, shelf: collectionState.shelf, display: collectionState.display, statsOpen: collectionState.statsOpen }, collectionState.linkHeld)));
    } catch {}
  }

  function lockCollectionPager() {
    $("#profile-collection-pages")?.querySelectorAll("button").forEach((btn) => { btn.disabled = true; });
  }

  function epochOf(value) {
    const numeric = Number(value || 0);
    if (Number.isFinite(numeric) && numeric > 0) return numeric > 1e12 ? Math.floor(numeric / 1000) : numeric;
    const parsed = Date.parse(String(value || "").trim());
    return Number.isFinite(parsed) ? Math.floor(parsed / 1000) : 0;
  }

  function collectionKind(item) {
    const raw = String(item?.type || item?.media_type || "").toLowerCase();
    if (raw === "season") return ["stacks", T("common.media.season")];
    if (/episode/.test(raw) || item?.episode || item?.episode_number) return ["play_circle", T("common.media.episode")];
    if (/show|tv|series|anime/.test(raw)) return ["tv", T("common.media.show")];
    return ["movie", T("common.media.movie")];
  }

  function collectionSourceProviders(item) {
    const out = [];
    const push = (value) => {
      const name = providerName(value);
      if (name && !out.some((existing) => String(existing).toLowerCase() === name.toLowerCase())) out.push(name);
    };
    for (const row of Array.isArray(item?.providers) ? item.providers : []) push(row);
    for (const row of Array.isArray(item?.sources) ? item.sources : []) push(row);
    const byProvider = item?.sources_by_provider || item?.sourcesByProvider;
    if (byProvider && typeof byProvider === "object") Object.keys(byProvider).forEach(push);
    return out;
  }

  function collectionLibrarySummary(item) {
    const libraries = Array.isArray(item?.libraries) ? item.libraries.filter(Boolean) : [];
    if (!libraries.length) return "";
    if (libraries.length === 1) return libraries[0];
    return `${libraries[0]} +${libraries.length - 1}`;
  }

  function collectionProviderStrip(item) {
    const entries = collectionSourceProviders(item)
      .map((provider) => ({ html: providerIconHtml(provider), title: visibleProviderLabel(provider) || String(provider), missing: false }))
      .filter((entry) => entry.html);
    return providerChipStrip(entries, "cw-profile-provider-badge cw-profile-provider-badge--icon");
  }

  const QUALITY_RESOLUTION = { uhd_4k: "Ultra HD 4K", hd_1080p: "1080p", hd_1080i: "1080i", hd_720p: "720p", sd_576p: "576p", sd_576i: "576i", sd_480p: "480p", sd_480i: "480i" };
  const QUALITY_HDR = { dolby_vision: ["DV", "Dolby Vision"], hdr10_plus: ["HDR10+", "HDR10+"], hdr10: ["HDR10", "HDR10"], hlg: ["HLG", "HLG"] };
  const QUALITY_AUDIO = {
    dolby_atmos: "Dolby TrueHD Atmos", dolby_digital_plus_atmos: "Dolby Digital Plus Atmos", dolby_truehd: "Dolby TrueHD", dolby_digital_plus: "Dolby Digital Plus",
    dolby_digital: "Dolby Digital", dolby_prologic: "Dolby Pro Logic", dts_x: "DTS:X", dts_ma: "DTS-HD MA", dts_hr: "DTS-HD HRA", dts: "DTS", auro_3d: "Auro-3D",
    lpcm: "LPCM", flac: "FLAC", aac: "AAC", mp3: "MP3", mp2: "MP2", ogg: "Ogg", ogg_opus: "Opus", wma: "WMA",
  };
  const QUALITY_FORMAT = { "4k_bluray": "4K Blu-ray", bluray: "Blu-ray", hd_dvd: "HD DVD", dvd: "DVD", digital: T("profile.shelf.formatDigital"), vhs: "VHS", laserdisc: "LaserDisc", vcd: "VCD", betamax: "Betamax" };
  const QUALITY_LOGOS = {
    uhd: ["4k-uhd.svg", 14.9], uhd_bluray: ["uhd-bluray.svg", 12], bluray: ["bluray.svg", 16.4], dvd: ["dvd.svg", 12.6],
    dolby_vision: ["dolby-vision.svg", 8.2], hdr10_plus: ["hdr10-plus.svg", 12.8], hdr10: ["hdr10.svg", 11.9],
    atmos: ["dolby-atmos.svg", 10.1], dts_x: ["dts-x.png", 11.5],
  };

  function collectionQuality(item) {
    const media = item?.media_info && typeof item.media_info === "object" ? item.media_info : {};
    const fmt = String(item?.format || "").toLowerCase();
    const res = String(media.resolution || "");
    const hdr = QUALITY_HDR[String(media.hdr || "")];
    const audio = String(media.audio || "");
    const physical = !!QUALITY_FORMAT[fmt] && fmt !== "digital";
    const fourK = res === "uhd_4k" || fmt === "4k_bluray";
    const segments = [];
    const disc = physical ? (fourK && (fmt === "bluray" || fmt === "4k_bluray") ? "uhd_bluray" : fmt) : "";
    if (physical) segments.push({ label: (fmt === "bluray" && fourK ? "4K Blu-ray" : QUALITY_FORMAT[fmt]).toUpperCase(), logo: QUALITY_LOGOS[disc], disc: true });
    else if (fourK) segments.push({ label: "4K", logo: QUALITY_LOGOS.uhd });
    if (hdr) segments.push({ label: hdr[0], logo: QUALITY_LOGOS[media.hdr] });
    if (audio === "dolby_atmos" || audio === "dolby_digital_plus_atmos") segments.push({ label: "ATMOS", logo: QUALITY_LOGOS.atmos });
    else if (audio === "dts_x") segments.push({ label: "DTS:X", logo: QUALITY_LOGOS.dts_x });
    if (!segments.length) return null;
    const video = [fourK ? QUALITY_RESOLUTION.uhd_4k : QUALITY_RESOLUTION[res], hdr?.[1]].filter(Boolean).join(" · ");
    const sound = [[QUALITY_AUDIO[audio], media.audio_channels].filter(Boolean).join(" "), QUALITY_FORMAT[fmt] && (fmt === "bluray" && fourK ? "4K Blu-ray" : QUALITY_FORMAT[fmt])].filter(Boolean).join(" · ");
    const segmentHtml = (seg) => seg.logo
      ? `<span class="cw-collection-quality-seg is-logo"><img class="cw-collection-quality-logo" src="/assets/img/quality/${esc(seg.logo[0])}" style="--q-h:${Number(seg.logo[1]) || 10}" alt="${esc(seg.label)}" loading="lazy" decoding="async"></span>`
      : `<span class="cw-collection-quality-seg">${esc(seg.label)}</span>`;
    const discIcon = physical && !QUALITY_LOGOS[disc] ? `<span class="material-symbols-rounded" aria-hidden="true">album</span>` : "";
    const pill = `<span class="cw-collection-quality">${discIcon}${segments.slice(0, 3).map(segmentHtml).join("")}</span>`;
    const tip = `<span class="cw-collection-quality-tip" aria-hidden="true">${video ? `<strong>${esc(video)}</strong>` : ""}${sound ? `<span>${esc(sound)}</span>` : ""}</span>`;
    return { html: pill + (video || sound ? tip : ""), label: [video, sound].filter(Boolean).join(", ") };
  }

  const qualityNames = ({ resolution = "", hdr = "", format = "" }) => ({
    picture: [resolution === "uhd_4k" ? "4K" : QUALITY_RESOLUTION[resolution], QUALITY_HDR[hdr]?.[0]].filter(Boolean).join(" "),
    format: QUALITY_FORMAT[format] || "",
  });

  function collectionCard(item) {
    const key = storePosterItem(item);
    const [icon, kind] = collectionKind(item);
    const title = titleOf(item);
    const year = yearOf(item);
    const episode = episodeOf(item);
    const added = epochOf(item?.last_collected_at || item?.collected_at || item?.first_collected_at);
    const when = added ? relTime(added) : "";
    const art = poster(item, "w342");
    const providerStrip = collectionProviderStrip(item);
    const shelfInfo = item?.shelf && typeof item.shelf === "object" ? item.shelf : null;
    const shelfStatus = shelfInfo?.status && shelfInfo.status !== "owned" ? window.CW?.Shelf?.statuses?.[shelfInfo.status] || shelfInfo.status : "";
    const meta = [kind, episode || year, shelfStatus, shelfInfo?.edition, when, collectionLibrarySummary(item)].filter(Boolean).join(" · ");
    const shelfPill = shelfInfo ? window.CW?.Shelf?.pill?.({ format: (shelfInfo.formats || [])[0] || "", media: item?.media_info || {}, copies: Number(shelfInfo.copies) || 0, service: shelfInfo.service }) || "" : "";
    const quality = shelfPill ? null : collectionQuality(item);
    const ariaTitle = quality?.label ? `${title}, ${quality.label}` : title;
    const inner = `<span class="cw-collection-poster${quality || shelfPill ? " has-quality" : ""}">
        <img src="${esc(art)}" alt="" loading="lazy" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'">
        <span class="cw-collection-badge" title="${esc(kind)}"><span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span></span>
        ${shelfPill || (quality ? quality.html : "")}
      </span>
      <span class="cw-collection-info">
        <strong class="cw-collection-name">${esc(title)}</strong>
        ${trackerMetaLine(`<span class="cw-collection-meta">${esc(meta)}</span>`, item)}
      </span>`;
    const selectKey = String(item?.key || key);
    return `<article class="cw-collection-card cw-tl-card${collectionState.selected.has(selectKey) ? " is-selected" : ""}${shelfInfo?.status === "wishlist" ? " is-wishlist" : ""}" data-collection-key="${esc(selectKey)}">
      <button class="cw-collection-open" type="button" data-profile-poster-key="${esc(key)}" aria-label="Show details for ${esc(ariaTitle)}">${inner}</button>
      ${collectionSelectable() && !item?.shelf_only ? collectionSelectBox(selectKey) : ""}
      <span class="cw-collection-card-foot"><span class="cw-collection-sources">${providerStrip}</span>${cardActionsButton(`data-collection-actions="${esc(selectKey)}"`, T("profile.cards.actionsFor", { title }))}</span>
    </article>`;
  }

  const collectionSelectable = () => canWriteRecords();

  function collectionSelectBox(key) {
    const checked = collectionState.selected.has(key) ? " checked" : "";
    return `<label class="cw-tl-select" title="${TH("common.selection.select")}"><input type="checkbox" data-collection-select-item="${esc(key)}"${checked} aria-label="${TH("common.selection.select")}"><span class="material-symbols-rounded" aria-hidden="true">check</span></label>`;
  }

  function collectionSelectionEntry(item) {
    const present = [];
    const byProvider = item?.sources_by_provider && typeof item.sources_by_provider === "object" ? item.sources_by_provider : {};
    for (const [provider, instances] of Object.entries(byProvider)) {
      for (const instance of Array.isArray(instances) && instances.length ? instances : ["default"]) {
        present.push({ provider: String(provider).toUpperCase(), instance: String(instance || "default") });
      }
    }
    return selectionFields({ ...item, present: Array.isArray(item?.present) ? item.present : present });
  }

  function syncCollectionSelection() {
    const grid = $("#profile-collection-grid");
    refreshProviderStrips(grid);
    const bar = $("#profile-collection-bulk");
    if (!collectionSelectable()) {
      collectionState.selected.clear();
      if (bar) bar.hidden = true;
      window.CW?.SelectionBar?.update(bar, 0);
      return;
    }
    grid?.querySelectorAll("article[data-collection-key]").forEach((node) => {
      const on = collectionState.selected.has(node.dataset.collectionKey);
      node.classList.toggle("is-selected", on);
      const box = node.querySelector("[data-collection-select-item]");
      if (box) box.checked = on;
    });
    grid?.classList.toggle("has-selection", collectionState.selected.size > 0);
    $("#profile-panel-collection")?.dispatchEvent(new CustomEvent("cw:records-selection"));
    if (!bar) return;
    bar.hidden = collectionState.selected.size === 0;
    const copy = bar.querySelector("[data-collection-copy]");
    if (copy) copy.hidden = collectionState.shelf !== "synced";
    const label = bar.querySelector("[data-collection-count]");
    if (label && collectionState.selected.size) label.textContent = numberFmt.format(collectionState.selected.size);
    window.CW?.SelectionBar?.update(bar, collectionState.selected.size);
  }

  const collectionPickSig = () => JSON.stringify([collectionState.type, collectionState.provider, collectionState.search, collectionState.sort, collectionState.coverage, collectionState.missing, collectionState.shelf, collectionState.trackerStatus, collectionState.trackerTag, collectionState.selected.size]);
  let collectionPicked = "";
  recordSelectAll.set("collection", { total: () => collectionState.total, selected: () => collectionState.selected.size, all: () => collectionPicked === collectionPickSig(), ready: () => collectionSelectable() && collectionState.shelf === "synced" && collectionState.total > 0, searching: () => !!String(collectionState.search || "").trim(), run: () => selectCollection("all"), clear: () => selectCollection("none") });

  async function selectCollection(mode) {
    if (!collectionSelectable()) return;
    if (mode === "none") collectionState.selected.clear();
    if (mode === "visible") {
      collectionState.items.forEach((item) => {
        if (item?.key) collectionState.selected.set(String(item.key), collectionSelectionEntry(item));
      });
    }
    if (mode === "all") {
      const params = new URLSearchParams({
        type: collectionState.type,
        provider: collectionState.provider,
        search: collectionState.search,
        sort: collectionState.sort,
        page: "1",
        page_size: "1",
        include_keys: "true",
      });
      setCollectionCoverageParams(params);
      if (collectionState.trackerStatus) params.set("tracker_status", collectionState.trackerStatus);
      if (collectionState.trackerTag) params.set("tracker_tag", collectionState.trackerTag);
      try {
        const data = await api(`/api/profile/collection?${params.toString()}`);
        (Array.isArray(data.selection) ? data.selection : []).forEach((entry) => {
          if (entry?.key) collectionState.selected.set(String(entry.key), selectionFields(entry));
        });
        collectionPicked = collectionPickSig();
        if (data.selection_truncated) toast(T("profile.selection.firstResults", { count: RECORD_SELECTION_MAX }));
      } catch (e) {
        toast(e.message || T("profile.selection.selectAllFailed"), true);
      }
    }
    syncCollectionSelection();
  }

  async function fetchCollectionSelection(search = collectionState.search) {
    const params = new URLSearchParams({ type: collectionState.type, provider: collectionState.provider, search, sort: collectionState.sort, page: "1", page_size: "1", include_keys: "true" });
    setCollectionCoverageParams(params);
    const data = await api(`/api/profile/collection?${params.toString()}`);
    return (Array.isArray(data.selection) ? data.selection : []).map(selectionFields);
  }

  function copyCollectionSelection() {
    if (!collectionSelectable() || !collectionState.selected.size || collectionState.shelf !== "synced") return;
    copyInQuickAdd({
      kind: "collection",
      missing: collectionState.missing ? `${collectionState.missing.toUpperCase()}:default` : "",
      lookup: fetchCollectionSelection,
      selected: collectionState.selected,
      sync: syncCollectionSelection,
      entries: [...collectionState.selected.values()],
      knows: (row) => collectionState.accounts.some((account) => String(account?.provider || "").toLowerCase() === String(row.provider || "").toLowerCase()),
      clearSelection: () => {
        collectionState.selected.clear();
        syncCollectionSelection();
      },
      reload: () => loadCollection({ quiet: true }),
    });
  }

  function removeCollectionSelection() {
    if (!collectionSelectable() || !collectionState.selected.size) return;
    removeInQuickAdd({
      kind: "collection",
      entries: [...collectionState.selected.values()],
      clearSelection: () => {
        collectionState.selected.clear();
        syncCollectionSelection();
      },
      reload: () => loadCollection({ quiet: true }),
    });
  }

  const collectionDateFmt = (epoch) => {
    if (!epoch) return "";
    try {
      return profileDateTime.formatter({ day: "2-digit", month: "2-digit", year: "numeric" }).format(new Date(epoch * 1000));
    } catch {
      return "";
    }
  };

  const collectionIsoFmt = (iso) => {
    const raw = String(iso || "").trim();
    if (!raw) return "";
    const parsed = Date.parse(raw.length <= 10 ? raw + "T00:00:00Z" : raw);
    if (!Number.isFinite(parsed)) return "";
    try {
      return profileDateTime.format(new Date(parsed), { day: "2-digit", month: "2-digit", year: "numeric", timeZone: "UTC" });
    } catch {
      return "";
    }
  };

  const COLLECTION_COLUMNS = [
    { key: "poster", label: T("profile.collection.columns.poster"), width: 78, min: 62, max: 130 },
    { key: "title", label: T("profile.collection.columns.title"), width: 300, min: 170, max: 900, flex: 1.7 },
    { key: "rel", label: T("profile.collection.columns.release"), width: 130, min: 96, max: 240 },
    { key: "genre", label: T("profile.collection.columns.genre"), width: 180, min: 110, max: 420, flex: 1 },
    { key: "added", label: T("profile.collection.columns.added"), width: 140, min: 108, max: 260 },
    { key: "type", label: T("profile.collection.columns.type"), width: 112, min: 84, max: 200 },
    { key: "providers", label: T("settings.sync.providers"), width: 130, min: 84, max: 280 },
  ];

  const collectionColumnWidth = (col) => {
    const stored = Number(collectionState.cols?.[col.key]);
    const value = Number.isFinite(stored) && stored > 0 ? stored : col.width;
    return Math.max(col.min, Math.min(col.max, Math.round(value)));
  };

  function applyCollectionColumns() {
    const grid = $("#profile-collection-grid");
    if (!grid) return;
    grid.style.setProperty("--cch-cols", COLLECTION_COLUMNS.map((col) => {
      const width = collectionColumnWidth(col);
      return col.flex ? `minmax(${width}px,${col.flex}fr)` : `${width}px`;
    }).join(" "));
  }

  function collectionListHead() {
    const cells = COLLECTION_COLUMNS.map((col, index) => {
      const handle = index < COLLECTION_COLUMNS.length - 1
        ? `<span class="cw-collection-resize" role="separator" aria-orientation="vertical" title="${TH("profile.collection.resize")}" data-collection-resize="${esc(col.key)}"></span>`
        : "";
      return `<span class="cw-collection-cell cw-collection-cell--${esc(col.key)}">${esc(col.label)}${handle}</span>`;
    }).join("");
    return `<div class="cw-collection-row cw-collection-row--head" role="presentation">${cells}</div>`;
  }

  const collectionReleaseIso = (item, meta) => {
    const movie = /^movie$/i.test(String(item?.type || item?.media_type || ""));
    const fromMeta = meta ? (movie ? (meta.detail?.release_date || meta.release?.date || "") : (meta.detail?.first_air_date || meta.release?.date || "")) : "";
    return String(fromMeta || item?.release_date || item?.first_air_date || item?.released || item?.premiered || "").trim();
  };

  const collectionGenreText = (item, meta) => {
    const raw = (meta && (meta.genres || meta.detail?.genres)) || item?.genres || item?.genre || [];
    const list = Array.isArray(raw) ? raw : String(raw || "").split(",");
    return list.map((g) => (typeof g === "string" ? g : (g?.name || g?.title || ""))).map((g) => String(g).trim()).filter(Boolean).slice(0, 3).join(", ");
  };

  function collectionShelfPill(item) {
    const info = item?.shelf && typeof item.shelf === "object" ? item.shelf : null;
    if (!info) return "";
    const pill = window.CW?.Shelf?.pill?.({ format: (info.formats || [])[0] || "", copies: Number(info.copies) || 0, service: info.service }) || "";
    const status = info.status && info.status !== "owned" ? `<span class="cw-collection-pill">${esc(window.CW?.Shelf?.statuses?.[info.status] || info.status)}</span>` : "";
    return `${pill}${status}`;
  }

  function collectionListRow(item, index) {
    const key = storePosterItem(item);
    const [icon, kind] = collectionKind(item);
    const title = titleOf(item);
    const year = yearOf(item);
    const episode = episodeOf(item);
    const added = epochOf(item?.last_collected_at || item?.collected_at || item?.first_collected_at);
    const art = poster(item, "w342");
    const providerStrip = collectionProviderStrip(item);
    const stamp = episode || year;
    const stored = recallCollectionMeta(item);
    const release = collectionIsoFmt(collectionReleaseIso(item, null)) || stored?.r || "";
    const genres = collectionGenreText(item, null) || stored?.g || "";
    const selectKey = String(item?.key || key);
    const img = `<img src="${esc(art)}" alt="" loading="lazy" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'">`;
    const cells = `<span class="cw-collection-cell cw-collection-cell--title">
        ${collectionSelectable() && !item?.shelf_only ? collectionSelectBox(selectKey) : ""}
        <strong>${esc(title)}</strong>
        ${stamp ? `<span class="cw-collection-pill">${esc(stamp)}</span>` : ""}
        ${collectionShelfPill(item)}
        ${trackerBadges(item)}
      </span>
      <span class="cw-collection-cell cw-collection-cell--rel">${esc(release || "—")}</span>
      <span class="cw-collection-cell cw-collection-cell--genre">${esc(genres || "—")}</span>
      <span class="cw-collection-cell cw-collection-cell--added">
        <strong>${esc(collectionDateFmt(added) || "—")}</strong>
        ${added ? `<small>${esc(relTime(added))}</small>` : ""}
      </span>
      <span class="cw-collection-cell cw-collection-cell--type"><span class="cw-collection-pill cw-collection-pill--type"><span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span>${esc(kind)}</span></span>
      <span class="cw-collection-cell cw-collection-cell--providers"><span class="cw-collection-sources">${providerStrip}</span>${cardActionsButton(`data-collection-actions="${esc(selectKey)}"`, T("profile.cards.actionsFor", { title }))}</span>`;
    if (selectKey) {
      return `<article class="cw-collection-row cw-tl-row${collectionState.selected.has(selectKey) ? " is-selected" : ""}" data-collection-index="${index}" data-collection-key="${esc(selectKey)}">
      <button class="cw-collection-cell cw-collection-cell--poster cw-collection-open" type="button" data-profile-poster-key="${esc(key)}" aria-label="Show details for ${esc(title)}">${img}</button>
      ${cells}
    </article>`;
    }
    return `<button class="cw-collection-row" type="button" data-collection-index="${index}" data-profile-poster-key="${esc(key)}" aria-label="Show details for ${esc(title)}">
      <span class="cw-collection-cell cw-collection-cell--poster">${img}</span>
      ${cells}
    </button>`;
  }

  function applyCollectionMeta() {
    const grid = $("#profile-collection-grid");
    if (!grid || collectionState.view !== "list") return;
    grid.querySelectorAll("[data-collection-index]").forEach((row) => {
      const item = collectionState.items[Number(row.dataset.collectionIndex)];
      if (!item) return;
      const meta = window.CW?.Meta?.peek?.(item) || null;
      const relCell = row.querySelector(".cw-collection-cell--rel");
      const genreCell = row.querySelector(".cw-collection-cell--genre");
      const stored = meta ? null : recallCollectionMeta(item);
      const release = meta ? collectionIsoFmt(collectionReleaseIso(item, meta)) : (stored?.r || "");
      const genres = meta ? collectionGenreText(item, meta) : (stored?.g || "");
      if (meta) rememberCollectionMeta(item, release, genres);
      if (relCell) relCell.textContent = release || "—";
      if (genreCell) {
        genreCell.textContent = genres || "—";
        genreCell.title = genres;
      }
    });
    saveCollectionMetaCache();
  }

  let collectionMetaSeq = 0;
  const COLLECTION_META_TTL_MS = 7 * 24 * 60 * 60 * 1000;
  const COLLECTION_META_MAX = 4000;
  let collectionMetaStore = null;
  let collectionMetaDirty = false;

  const collectionMetaKey = (item) => {
    try {
      return String(window.CW?.Meta?.key?.(item) || "");
    } catch {
      return "";
    }
  };

  function collectionMetaCache() {
    if (collectionMetaStore) return collectionMetaStore;
    const stored = readCache(profileCacheKey("collection_meta"), COLLECTION_META_TTL_MS);
    collectionMetaStore = new Map(Object.entries(stored && typeof stored === "object" ? stored : {}));
    return collectionMetaStore;
  }

  function saveCollectionMetaCache() {
    if (!collectionMetaDirty || !collectionMetaStore) return;
    collectionMetaDirty = false;
    let entries = [...collectionMetaStore.entries()];
    if (entries.length > COLLECTION_META_MAX) entries = entries.slice(-COLLECTION_META_MAX);
    writeCache(profileCacheKey("collection_meta"), Object.fromEntries(entries));
  }

  function rememberCollectionMeta(item, release, genres) {
    const key = collectionMetaKey(item);
    if (!key || (!release && !genres)) return;
    const cache = collectionMetaCache();
    const prev = cache.get(key);
    if (prev && prev.r === release && prev.g === genres) return;
    cache.delete(key);
    cache.set(key, { r: release, g: genres });
    collectionMetaDirty = true;
  }

  function recallCollectionMeta(item) {
    const key = collectionMetaKey(item);
    return key ? collectionMetaCache().get(key) || null : null;
  }

  async function hydrateCollectionMeta() {
    if (collectionState.view !== "list" || !collectionState.items.length) return;
    const meta = window.CW?.Meta;
    if (typeof meta?.batch !== "function") return;
    const token = ++collectionMetaSeq;
    try {
      await meta.batch(collectionState.items, "row");
    } catch {
      return;
    }
    if (token === collectionMetaSeq) applyCollectionMeta();
  }

  function startCollectionResize(event, key) {
    const col = COLLECTION_COLUMNS.find((entry) => entry.key === key);
    if (!col || (event.button != null && event.button !== 0)) return;
    event.preventDefault();
    event.stopPropagation();
    const startX = event.clientX;
    const startWidth = collectionColumnWidth(col);
    document.body.classList.add("cw-column-resizing");
    const onMove = (moveEvent) => {
      collectionState.cols[col.key] = Math.max(col.min, Math.min(col.max, startWidth + moveEvent.clientX - startX));
      applyCollectionColumns();
    };
    const finish = () => {
      document.removeEventListener("pointermove", onMove);
      document.removeEventListener("pointerup", finish);
      document.removeEventListener("pointercancel", finish);
      document.body.classList.remove("cw-column-resizing");
      saveCollectionPrefs();
    };
    document.addEventListener("pointermove", onMove);
    document.addEventListener("pointerup", finish);
    document.addEventListener("pointercancel", finish);
  }

  function renderCollectionTypeChips(counts = {}) {
    const host = $("#profile-collection-types");
    if (!host) return;
    const rows = [
      ["all", "apps", T("profile.types.all")],
      ["movie_show", "video_library", T("profile.types.moviesShows")],
      ["movie", "movie", T("common.media.movies")],
      ["show", "tv", T("common.media.shows")],
      ["season", "stacks", T("common.media.seasons")],
      ["episode", "play_circle", T("common.media.episodes")],
    ];
    const shown = rows.filter(([key], index) => !index || typeShown(counts, key) || collectionState.type === key);
    host.parentElement.hidden = shown.length < 2;
    host.innerHTML = shown.map(([key, icon, label]) => {
      const count = typeCount(counts, key);
      return `<button class="${collectionState.type === key ? "active" : ""}" type="button" data-collection-type="${esc(key)}" aria-pressed="${collectionState.type === key}">
        <span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span>
        <span>${esc(label)}</span>
        <strong>${esc(numberFmt.format(count))}</strong>
      </button>`;
    }).join("");
  }

  function renderCollectionProviders(providers = []) {
    const select = $("#profile-collection-provider");
    if (!select) return;
    if (collectionState.linkProvider) {
      const value = linkedProviderValue(collectionState.linkProvider, (providers || []).map((row) => ({ provider: row?.provider, value: String(row?.provider || "").toLowerCase() })));
      collectionState.linkProvider = "";
      if (value !== collectionState.provider) {
        collectionState.provider = value;
        void loadCollection({ reset: true });
      }
    }
    const current = collectionState.provider;
    const options = [`<option value="">${TH("profile.records.allProviders")}</option>`].concat((providers || []).map((row) => {
      const key = String(row?.provider || "").toLowerCase();
      const label = visibleProviderLabel(key) || key.toUpperCase();
      const count = Number(row?.count || 0);
      return `<option value="${esc(key)}" data-provider="${esc(key)}" data-label="${esc(label)}">${esc(label)} (${esc(numberFmt.format(count))})</option>`;
    }));
    select.innerHTML = options.join("");
    select.value = current;
    enhanceCollectionProviderSelect(select);
  }

  let collectionCoverageOptions = null;
  function renderCollectionCoverage() {
    const select = $("#profile-collection-coverage");
    if (!select) return;
    collectionCoverageOptions ??= select.innerHTML;
    const available = collectionState.partial != null;
    select.hidden = !available;
    select.closest(".cw-hub-field")?.toggleAttribute("hidden", !available);
    if (!available) Object.assign(collectionState, { coverage: "all", missing: "" });
    const rows = available ? collectionState.accounts.filter((row) => Number(row?.missing) > 0 || String(row?.provider || "").toLowerCase() === collectionState.missing) : [];
    if (collectionState.missing && !rows.some((row) => String(row?.provider || "").toLowerCase() === collectionState.missing)) collectionState.missing = "";
    const html = collectionCoverageOptions + rows.map((row) => {
      const key = String(row.provider || "").toLowerCase();
      return `<option value="${esc(`missing:${key}`)}" data-provider="${esc(key)}">${esc(T("profile.side.missingOn", { name: visibleProviderLabel(key) || key.toUpperCase() }))} (${esc(numberFmt.format(Number(row.missing) || 0))})</option>`;
    }).join("");
    if (select.dataset.signature !== html) {
      select.dataset.signature = html;
      select.innerHTML = html;
    }
    select.value = collectionState.missing ? `missing:${collectionState.missing}` : collectionState.coverage;
    if (typeof window.CW?.IconSelect?.enhance !== "function") return;
    const icons = { all: "filter_list", partial: "sync_problem", full: "done_all" };
    window.CW.IconSelect.enhance(select, {
      className: "cw-profile-collection-select",
      menuClassName: "cw-profile-collection-menu",
      menuMinWidth: 230,
      getOptionData: (value, option) => {
        const logo = option?.dataset?.provider ? providerLogLogo(option.dataset.provider) : "";
        return { label: option?.textContent?.trim() || T("profile.coverage.label"), icons: [logo ? { src: logo, alt: "" } : { symbol: icons[value] || "filter_list" }] };
      },
    });
  }

  function enhanceCollectionProviderSelect(select = $("#profile-collection-provider")) {
    if (!select || typeof window.CW?.IconSelect?.enhance !== "function") return;
    window.CW.IconSelect.enhance(select, {
      sortAlphabetically: true,
      className: "cw-profile-collection-select",
      menuClassName: "cw-profile-collection-menu",
      menuMinWidth: 260,
      getOptionData: (value, option) => {
        if (!value) return { label: T("profile.records.allProviders"), icons: [{ symbol: "hub" }] };
        const provider = option?.dataset?.provider || value;
        const label = option?.dataset?.label || visibleProviderLabel(provider) || String(provider || "").toUpperCase();
        const logo = providerLogLogo(provider);
        return {
          label: option?.textContent?.trim() || label,
          icons: logo ? [{ src: logo, alt: label }] : [{ text: label.slice(0, 2) || "?" }],
        };
      },
    });
  }

  function enhanceCollectionShelfSelect(select = $("#profile-collection-shelf")) {
    if (!select || typeof window.CW?.IconSelect?.enhance !== "function") return;
    const shelfIcons = { synced: "sync", shelf: "shelves", all: "library_books", unwatched: "visibility_off", not_on_server: "cloud_off", not_on_shelf: "dns" };
    window.CW.IconSelect.enhance(select, {
      className: "cw-profile-collection-select",
      menuClassName: "cw-profile-collection-menu",
      menuMinWidth: 220,
      getOptionData: (value, option) => ({
        label: option?.textContent?.trim() || T("profile.collection.synced"),
        icons: [{ symbol: shelfIcons[value] || "sync" }],
      }),
    });
  }

  function renderShelfFilter() {
    const select = $("#profile-collection-shelf-filter");
    if (!select) return;
    const hide = collectionState.shelf === "synced" || collectionState.shelf === "not_on_shelf";
    const formats = window.CW?.Shelf?.formats || {};
    const present = Object.keys(collectionState.shelfStats?.formats || {});
    const wanted = collectionState.shelfFilter;
    const formatKeys = [...new Set([...Object.keys(formats).filter((key) => present.includes(key)), ...(wanted.startsWith("format:") ? [wanted.slice(7)] : [])])];
    const locations = [...new Set([...collectionState.shelfLocations, ...(wanted.startsWith("location:") ? [wanted.slice(9)] : [])])];
    const options = [["", T("profile.collection.wholeShelf")], ["lent", T("profile.shelf.lentOut")], ["price", T("profile.shelf.noPrice")], ...formatKeys.map((key) => [`format:${key}`, formats[key] || key]), ...locations.map((name) => [`location:${name}`, T("profile.shelf.shelfNamed", { name })])];
    select.innerHTML = options.map(([value, label]) => `<option value="${esc(value)}"${value === wanted ? " selected" : ""}>${esc(label)}</option>`).join("");
    select.value = wanted;
    select.hidden = hide;
    if (typeof window.CW?.IconSelect?.enhance === "function") {
      const icons = { lent: "handshake", price: "money_off" };
      window.CW.IconSelect.enhance(select, {
        className: "cw-profile-collection-select",
        menuClassName: "cw-profile-collection-menu",
        menuMinWidth: 220,
        getOptionData: (value, option) => ({
          label: option?.textContent?.trim() || T("profile.collection.wholeShelf"),
          icons: [{ symbol: icons[value] || (String(value).startsWith("format:") ? "album" : String(value).startsWith("location:") ? "shelves" : "filter_alt") }],
        }),
      });
    }
    const wrap = select.nextElementSibling;
    if (wrap?.classList?.contains("cw-icon-select")) wrap.style.display = hide ? "none" : "";
  }

  function enhanceCollectionSortSelect(select = $("#profile-collection-sort")) {
    if (!select || typeof window.CW?.IconSelect?.enhance !== "function") return;
    const sortIcons = {
      price_desc: "payments",
      purchased_desc: "shopping_bag",
      collected_at: "schedule",
      collected_at_asc: "history",
      title: "sort_by_alpha",
      title_desc: "sort_by_alpha",
      year_desc: "calendar_month",
      year_asc: "calendar_month",
    };
    window.CW.IconSelect.enhance(select, {
      className: "cw-profile-collection-select",
      menuClassName: "cw-profile-collection-menu",
      menuMinWidth: 230,
      getOptionData: (value, option) => ({
        label: option?.textContent?.trim() || T("common.labels.sort"),
        icons: [{ symbol: sortIcons[value] || "sort" }],
      }),
    });
  }

  function renderCollectionMetrics(data = {}) {
    const host = $("#profile-collection-metrics");
    if (!host) return;
    const counts = data.counts || {};
    const providers = Array.isArray(data.providers) ? data.providers.length : 0;
    const values = [
      [T("common.media.movies"), counts.movie || 0],
      [T("common.media.shows"), counts.show || 0],
      [T("settings.sync.providers"), providers],
      [T("profile.shelf.items"), counts.all ?? data.total ?? 0],
    ];
    host.innerHTML = values.map(([label, value]) => `<span class="cw-hub-records-stat"><strong>${esc(numberFmt.format(Number(value) || 0))}</strong><span>${esc(label)}</span></span>`).join("");
  }

  function collectionPageSize() {
    return shelfViewOn() ? 120 : collectionState.pageSize;
  }

  function shelfViewOn() {
    return collectionState.display === "shelf" && collectionState.shelf !== "synced" && collectionState.view !== "list";
  }

  function shelfStatsHtml() {
    const stats = collectionState.shelfStats;
    if (!stats || !stats.titles) return "";
    const formats = window.CW?.Shelf?.formats || {};
    const status = stats.status || {};
    const byCount = (obj) => Object.entries(obj || {}).sort((a, b) => b[1] - a[1]);
    const spent = Number(stats.spent) > 0 ? window.CW?.Shelf?.money?.(stats.spent, stats.currency || "") || String(stats.spent) : "";
    const pct = Math.round((Number(stats.uhd) || 0) / stats.titles * 100);
    const facts = [
      [numberFmt.format(stats.titles), stats.titles === 1 ? "title" : "titles"],
      [numberFmt.format(stats.copies), stats.copies === 1 ? "copy" : "copies"],
      ...(spent ? [[spent, "spent"]] : []),
      [`${pct}%`, "in 4K"],
    ];
    const mix = byCount(stats.formats).map(([key, count]) => [formats[key] || key, count]);
    const list = (rows) => rows.map(([label, count]) => `${label} ${numberFmt.format(count)}`).join(" · ");
    const statusText = [["owned", "owned"], ["ordered", "ordered"], ["wishlist", "on the wishlist"]].filter(([key]) => status[key]).map(([key, label]) => `${numberFmt.format(status[key])} ${label}`).join(", ");
    const details = [
      [T("profile.shelf.pictureSound"), list(byCount(stats.picture))],
      [T("profile.shelf.decades"), list(Object.entries(stats.decades || {}).sort((a, b) => b[0].localeCompare(a[0])))],
      [T("profile.shelf.status"), statusText],
      [T("profile.shelf.lentOut"), stats.lent ? T("profile.nouns.title", { count: stats.lent }) : T("profile.shelf.nothing")],
    ].filter(([, value]) => value);
    const note = spent && !stats.currency ? `<p class="cw-shelf-sum-note">${TH("profile.shelf.noCurrency")}</p>` : "";
    return `<details class="cw-shelf-sum"${collectionState.statsOpen ? " open" : ""}>
      <summary><span class="material-symbols-rounded" aria-hidden="true">shelves</span><span class="cw-shelf-sum-facts">${facts.map(([value, label]) => `<span><b>${esc(value)}</b> ${esc(label)}</span>`).join("")}</span><span class="cw-shelf-sum-toggle"><span>${collectionState.statsOpen ? TH("common.actions.hide") : TH("dashboard.mobile.more")}</span><span class="material-symbols-rounded" aria-hidden="true">expand_more</span></span></summary>
      <div class="cw-shelf-sum-body">
        ${mix.length ? `<div class="cw-shelf-mix" aria-label="${TH("profile.shelf.formats")}"><div class="cw-shelf-mix-bar">${mix.map(([label, count], i) => `<span data-i="${Math.min(i, 5)}" style="flex:${count}" title="${esc(`${label} ${count}`)}"></span>`).join("")}</div><div class="cw-shelf-mix-key">${mix.map(([label, count], i) => `<span data-i="${Math.min(i, 5)}">${esc(label)} <b>${esc(numberFmt.format(count))}</b></span>`).join("")}</div></div>` : ""}
        ${details.length ? `<dl class="cw-shelf-sum-list">${details.map(([label, value]) => `<div><dt>${esc(label)}</dt><dd>${esc(value)}</dd></div>`).join("")}</dl>` : ""}
        ${note}
      </div>
    </details>`;
  }

  function shelfItem(item) {
    const info = item?.shelf || {};
    const title = titleOf(item);
    const type = mediaType(item) ? "tv" : "movie";
    const format = (info.formats || [])[0] || "";
    const shelf = window.CW?.Shelf || {};
    const disc = shelf.discUrl?.(type, tmdbId(item), format) || "";
    const statusLabel = info.status && info.status !== "owned" ? shelf.statuses?.[info.status] || info.status : "";
    const pill = shelf.pill?.({ format, media: item?.media_info || {}, service: info.service }) || "";
    const copyCount = Number(info.copies) || 0;
    const note = [yearOf(item), info.edition, copyCount > 1 ? T("profile.shelf.copies", { count: copyCount }) : "", info.lent ? T("profile.shelf.lentOut") : ""].filter(Boolean).join(" · ");
    const label = [title, shelf.label?.(info), statusLabel].filter(Boolean).join(", ");
    const kind = shelf.caseKind?.(format, info.packaging) || "plain";
    const cover = shelf.caseHtml?.({ format, packaging: info.packaging, poster: poster(item, "w342") }) || `<span class="cw-case" data-case="plain"><img class="cw-case-art" src="${esc(poster(item, "w342"))}" alt=""></span>`;
    return `<div class="cw-shelfv-item${disc ? " has-disc" : ""}${info.status === "wishlist" ? " is-wishlist" : ""}" data-case="${esc(kind)}" data-shelf-pop="${collectionState.items.indexOf(item)}">
      <button type="button" class="cw-shelfv-art" data-profile-poster-key="${esc(storePosterItem(item))}" aria-label="${esc(label)}">
        ${shelf.sceneHtml?.({ cover, disc, reflection: true }) || cover}
        ${statusLabel ? `<span class="cw-shelfv-status" data-status="${esc(info.status)}">${esc(statusLabel)}</span>` : ""}
      </button>
      <span class="cw-shelfv-base" aria-hidden="true"></span>
      <span class="cw-shelfv-cap"><strong title="${esc(title)}">${esc(title)}</strong>${note ? `<small>${esc(note)}</small>` : ""}${pill ? `<span>${pill}</span>` : ""}</span>
    </div>`;
  }

  function shelfViewHtml() {
    const groups = new Map();
    for (const item of collectionState.items) {
      const name = String(item?.shelf?.shelves?.[0] || "").trim();
      if (!groups.has(name)) groups.set(name, []);
      groups.get(name).push(item);
    }
    const ordered = [...groups.entries()].sort(([a], [b]) => (!a ? 1 : !b ? -1 : a.localeCompare(b, undefined, { numeric: true, sensitivity: "base" })));
    const rows = ordered.map(([name, items], rowIndex) => {
      const copies = items.reduce((sum, item) => sum + (Number(item?.shelf?.copies) || 0), 0);
      const summary = [`${numberFmt.format(items.length)} ${items.length === 1 ? "title" : "titles"}`, `${numberFmt.format(copies)} ${copies === 1 ? "copy" : "copies"}`].join(" · ");
      return `<section class="cw-shelfv-row">
        <div class="cw-shelfv-head"><span class="material-symbols-rounded" aria-hidden="true">shelves</span><h3>${esc(name || T("profile.shelf.noShelf"))}</h3><span>${esc(summary)}</span>${rowIndex === 0 ? window.CW?.Shelf?.casesSwitch?.() || "" : ""}</div>
        <div class="cw-shelfv-rack">${items.map(shelfItem).join("")}</div>
      </section>`;
    }).join("");
    return `<div class="cw-shelfv">${rows}</div>`;
  }

  function shelfPopHtml(item) {
    const sub = [yearOf(item), mediaType(item) ? T("common.media.show") : T("common.media.movie")].filter(Boolean).join(" · ");
    return window.CW?.Shelf?.popHtml?.({ title: titleOf(item), sub, info: item?.shelf || {}, media: item?.media_info || {} }) || "";
  }

  function hideShelfPop() {
    window.CW?.Shelf?.popHide?.();
  }

  function showShelfPop(itemNode) {
    const item = collectionState.items[Number(itemNode?.dataset.shelfPop)];
    if (item) window.CW?.Shelf?.popShow?.(itemNode, shelfPopHtml(item), itemNode.querySelector(".cw-shelfv-art") || itemNode);
  }

  function wireShelfPop() {
    const grid = $("#profile-collection-grid");
    if (!grid || grid.dataset.shelfPopWired) return;
    grid.dataset.shelfPopWired = "1";
    grid.addEventListener("pointerover", (event) => {
      if (event.pointerType && event.pointerType !== "mouse") return;
      const itemNode = event.target?.closest?.(".cw-shelfv-item[data-shelf-pop]");
      if (itemNode) showShelfPop(itemNode);
    });
    grid.addEventListener("pointerout", (event) => {
      const itemNode = event.target?.closest?.(".cw-shelfv-item[data-shelf-pop]");
      if (itemNode && !itemNode.contains(event.relatedTarget)) hideShelfPop();
    });
    grid.addEventListener("focusin", (event) => {
      const itemNode = event.target?.closest?.(".cw-shelfv-item[data-shelf-pop]");
      if (itemNode) showShelfPop(itemNode);
    });
    grid.addEventListener("focusout", hideShelfPop);
    grid.addEventListener("click", hideShelfPop);
  }

  function renderShelfStats() {
    const host = $("#profile-collection-shelfstats");
    if (!host) return;
    const html = collectionState.shelf !== "synced" ? shelfStatsHtml() : "";
    host.hidden = !html;
    host.innerHTML = html;
    host.querySelector(".cw-shelf-sum")?.addEventListener("toggle", (event) => {
      collectionState.statsOpen = event.target.open;
      const label = event.target.querySelector(".cw-shelf-sum-toggle>span:first-child");
      if (label) label.textContent = event.target.open ? T("common.actions.hide") : T("dashboard.mobile.more");
      saveCollectionPrefs();
    });
  }

  function paintCollectionItems() {
    const grid = $("#profile-collection-grid");
    if (!grid) return;
    const list = collectionState.view === "list";
    grid.dataset.view = list ? "list" : "grid";
    if (collectionState.items.length && shelfViewOn()) {
      grid.dataset.view = "shelf";
      grid.classList.remove("is-grouped");
      hideShelfPop();
      wireShelfPop();
      grid.innerHTML = shelfViewHtml();
      syncCollectionSelection();
      return;
    }
    grid.classList.remove("is-grouped");
    if (!collectionState.items.length) {
      grid.innerHTML = empty(!collectionState.search && COLLECTION_SHELF_EMPTY[collectionState.shelf] || T("profile.collection.noMatch"), collectionState.search ? "search_off" : "video_library");
      syncCollectionSelection();
      return;
    }
    if (list) {
      grid.innerHTML = collectionListHead() + collectionState.items.map(collectionListRow).join("");
      applyCollectionColumns();
      applyCollectionMeta();
      void hydrateCollectionMeta();
      syncCollectionSelection();
      return;
    }
    const groups = [];
    if (collectionState.timeline && String(collectionState.sort || "").startsWith("collected_at")) {
      for (const item of collectionState.items) {
        const epoch = epochOf(item?.last_collected_at || item?.collected_at || item?.first_collected_at);
        const key = timelineDayKey(epoch);
        const last = groups[groups.length - 1];
        if (last && last.key === key) last.items.push(item);
        else groups.push({ key, epoch, items: [item] });
      }
    }
    if (!groups.some((group) => group.epoch)) {
      grid.innerHTML = collectionState.items.map(collectionCard).join("");
    } else {
      const dayFmt = timelineFormatter({ weekday: "long", day: "numeric", month: "long", year: "numeric" });
      grid.classList.add("is-grouped");
      grid.innerHTML = groups.map((group) => `<section class="cw-collection-day" data-timeline-month="${esc(timelineMonthKey(group.epoch))}">
        <div class="cw-hist-day-head">
          <span class="material-symbols-rounded" aria-hidden="true">inventory_2</span>
          <h3>${esc(group.epoch ? dayFmt(group.epoch) : T("profile.records.noDate"))}</h3>
          <span class="cw-hist-day-count">${esc(`${numberFmt.format(group.items.length)} ${group.items.length === 1 ? "title" : "titles"}`)}</span>
        </div>
        <div class="cw-collection-day-body">${group.items.map(collectionCard).join("")}</div>
      </section>`).join("");
    }
    syncCollectionSelection();
  }

  function setCollectionView(view) {
    const next = view === "list" ? "list" : "grid";
    if (next === collectionState.view) return;
    collectionState.view = next;
    saveCollectionPrefs();
    syncCollectionViewButtons();
    paintCollectionItems();
  }

  function syncCollectionViewButtons() {
    document.querySelectorAll("[data-collection-view]").forEach((btn) => {
      const active = btn.dataset.collectionView === collectionState.view;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-pressed", String(active));
    });
    document.querySelectorAll("[data-collection-display]").forEach((btn) => {
      const on = shelfViewOn();
      btn.hidden = false;
      btn.classList.toggle("active", on);
      btn.setAttribute("aria-pressed", String(on));
      btn.title = on ? T("profile.collection.backToCollection") : T("profile.collection.showShelf");
      btn.setAttribute("aria-label", btn.title);
    });
    const shelfSelect = $("#profile-collection-shelf");
    if (shelfSelect && shelfSelect.value !== collectionState.shelf) {
      shelfSelect.value = collectionState.shelf;
      enhanceCollectionShelfSelect(shelfSelect);
    }
    document.querySelectorAll("[data-collection-timeline]").forEach((btn) => {
      btn.classList.toggle("active", collectionState.timeline);
      btn.setAttribute("aria-pressed", String(collectionState.timeline));
      btn.title = collectionState.timeline ? T("profile.records.hideTimeline") : T("profile.records.showTimeline");
      btn.setAttribute("aria-label", btn.title);
    });
  }

  function renderCollection(data = {}) {
    const grid = $("#profile-collection-grid");
    if (!grid) return;
    collectionState.total = Number(data.total || 0);
    collectionState.shelfStats = data.shelf_stats && typeof data.shelf_stats === "object" ? data.shelf_stats : null;
    collectionState.shelfLocations = Array.isArray(data.shelf_locations) ? data.shelf_locations : [];
    renderShelfFilter();
    renderShelfStats();
    renderCollectionMetrics(data);
    renderCollectionTypeChips(data.counts || {});
    renderCollectionProviders(data.providers || []);
    paintCollectionItems();
    renderCollectionPager(data);
    collectionState.accounts = Array.isArray(data.providers) ? data.providers : [];
    collectionState.partial = data.partial == null ? null : Number(data.partial) || 0;
    renderCollectionCoverage();
    hubSide()?.listChanged("collection");
    if (collectionState.search) pickHubSearch("collection", $("#profile-panel-collection"));
    $("#profile-panel-collection")?.dispatchEvent(new CustomEvent("cw:records-loaded"));
  }

  function syncCollectionTrackerFilters() {
    ensureTrackerFilters($("#profile-panel-collection"), "collection", { status: collectionState.trackerStatus, tag: collectionState.trackerTag }, (name, value) => {
      if (name === "status") collectionState.trackerStatus = value;
      else collectionState.trackerTag = value;
      void loadCollection({ reset: true });
    });
  }

  function setCollectionCoverageParams(params) {
    if (collectionState.missing) params.set("missing", collectionState.missing);
    else if (collectionState.coverage !== "all") params.set("coverage", collectionState.coverage);
  }

  function clearCollectionFilters() {
    Object.assign(collectionState, { type: "all", provider: "", coverage: "all", missing: "", sort: "collected_at", shelf: "synced", shelfFilter: "", trackerStatus: "", trackerTag: "" });
    syncCollectionTrackerFilters();
    collectionState.selected.clear();
    for (const [id, value] of [["provider", ""], ["sort", "collected_at"]]) {
      const select = $(`#profile-collection-${id}`);
      if (select) select.value = value;
    }
    enhanceCollectionProviderSelect();
    enhanceCollectionSortSelect();
    renderShelfFilter();
    saveCollectionPrefs();
    syncCollectionViewButtons();
    void loadCollection({ reset: true });
  }

  function collectionSideModel() {
    return {
      accounts: collectionState.accounts.map((row) => {
        const value = String(row?.provider || "").toLowerCase();
        return {
          provider: value, label: visibleProviderLabel(value) || value.toUpperCase(), count: Number(row?.count) || 0, value, active: collectionState.provider === value,
          missing: row?.missing, missingValue: value, missingActive: collectionState.missing === value,
        };
      }),
      attention: collectionState.partial == null ? [] : [
        { icon: "sync_problem", label: T("profile.records.coveragePartial"), count: collectionState.partial, filter: "coverage", value: "partial", active: !collectionState.missing && collectionState.coverage === "partial" },
      ],
    };
  }

  function collectionPageNumbers(page, pageCount) {
    if (pageCount <= 7) return Array.from({ length: pageCount }, (_, i) => i + 1);
    let from = Math.max(2, page - 1);
    let to = Math.min(pageCount - 1, page + 1);
    if (page <= 3) { from = 2; to = 3; }
    else if (page >= pageCount - 2) { from = pageCount - 2; to = pageCount - 1; }
    const out = [1];
    if (from > 2) out.push("gap");
    for (let i = from; i <= to; i += 1) out.push(i);
    if (to < pageCount - 1) out.push("gap");
    out.push(pageCount);
    return out;
  }

  function renderCollectionPager(data = {}) {
    const footer = $("#profile-collection-footer");
    if (!footer) return;
    const total = Number(data.total || 0);
    const pageSize = Number(data.page_size || collectionState.pageSize) || collectionState.pageSize;
    const pageCount = total ? Math.ceil(total / pageSize) : 1;
    const page = Math.min(Math.max(1, Number(data.page || collectionState.page) || 1), pageCount);
    collectionState.page = page;
    collectionState.pageCount = pageCount;
    footer.hidden = !total;
    const start = total ? (page - 1) * pageSize : 0;
    const end = total ? Math.min(start + pageSize, total) : 0;
    const label = $("#profile-collection-page-label");
    if (label) label.textContent = total ? T("profile.records.showingRange", { start: start + 1, end, total }) : "";
    const pages = $("#profile-collection-pages");
    if (pages) {
      const step = (target, icon, title, disabled) => `<button type="button" data-collection-page="${target}" title="${title}" aria-label="${title}"${disabled ? " disabled" : ""}><span class="material-symbols-rounded" aria-hidden="true">${icon}</span></button>`;
      const numbers = collectionPageNumbers(page, pageCount).map((entry) => {
        if (entry === "gap") return `<span class="cw-collection-gap" aria-hidden="true">…</span>`;
        const active = entry === page;
        return `<button type="button" class="${active ? "active" : ""}" data-collection-page="${entry}"${active ? ' aria-current="page" disabled' : ""}>${numberFmt.format(entry)}</button>`;
      }).join("");
      pages.innerHTML = step(page - 1, "chevron_left", T("common.paging.previous"), page <= 1) + numbers + step(page + 1, "chevron_right", T("common.paging.next"), page >= pageCount);
    }
  }

  function goToCollectionPage(page) {
    const target = Math.max(1, Number(page) || 1);
    if (collectionState.loading || target === collectionState.page) return;
    if (collectionState.pageCount && target > collectionState.pageCount) return;
    collectionState.page = target;
    void loadCollection();
    $("#profile-panel-collection")?.scrollIntoView({ block: "start", behavior: "smooth" });
  }

  async function loadCollection({ reset = false, month = "", quiet = false } = {}) {
    if (collectionState.loading) {
      if (reset) collectionState.queued = true;
      return;
    }
    const fields = ['type', 'provider', 'coverage', 'missing', 'search', 'sort', 'shelf', 'shelfFilter', 'page'];
    if (restoreMobileState('collection', collectionState, fields)) {
      reset = false;
      const search = $('#profile-collection-search');
      if (search) search.value = collectionState.search;
      const sort = $('#profile-collection-sort');
      if (sort) sort.value = collectionState.sort;
    } else if (!collectionState.loaded) {
      const sort = $('#profile-collection-sort');
      Object.assign(collectionState, rememberedFilters(collectionPrefs, ["all", "movie_show", "movie", "show", "season", "episode"], sort));
      if (sort) sort.value = collectionState.sort;
      enhanceCollectionSortSelect();
    }
    const seeded = takeHubSearch("collection").search;
    if (seeded) {
      const cleared = { type: "all", trackerStatus: "", trackerTag: "" };
      collectionState.linkHeld = holdPrefs(cleared, { type: collectionPrefs.type, trackerStatus: collectionPrefs.trackerStatus, trackerTag: collectionPrefs.trackerTag });
      Object.assign(collectionState, { ...cleared, provider: "", coverage: "all", missing: "", search: seeded });
      const search = $('#profile-collection-search');
      if (search) search.value = seeded;
      reset = true;
      quiet = false;
    }
    const linkedProvider = takeHubProvider("collection");
    if (linkedProvider) {
      Object.assign(collectionState, { provider: linkedProvider, linkProvider: linkedProvider });
      reset = true;
      quiet = false;
    }
    if (reset) collectionState.page = 1;
    rememberMobileState('collection', collectionState, fields);
    saveCollectionPrefs();
    const skeletonGrid = $("#profile-collection-grid");
    collectionState.loading = true;
    const params = new URLSearchParams({
      type: collectionState.type,
      provider: collectionState.provider,
      search: collectionState.search,
      sort: collectionState.sort,
      page: String(collectionState.page),
      page_size: String(collectionPageSize()),
    });
    setCollectionCoverageParams(params);
    if (collectionState.shelf !== "synced") params.set("shelf", collectionState.shelf);
    if (collectionState.shelf !== "synced" && collectionState.shelfFilter) params.set("shelf_filter", collectionState.shelfFilter);
    if (collectionState.trackerStatus) params.set("tracker_status", collectionState.trackerStatus);
    if (collectionState.trackerTag) params.set("tracker_tag", collectionState.trackerTag);
    if (month) params.set("month", month);
    const url = `/api/profile/collection?${params.toString()}`;
    const snapshot = listSnapshot(`${url}&layout=${collectionState.view}`, data => {
      noteTracker(data);
      syncCollectionTrackerFilters();
      collectionState.items = Array.isArray(data.items) ? data.items : [];
      collectionState.loaded = true;
      renderCollection(data);
      collectionState.months = Array.isArray(data.months) ? data.months : [];
      renderCollectionTimeline();
    }, skeletonGrid);
    if (skeletonGrid && !quiet && !snapshot.restored) {
      skeletonGrid.dataset.view = collectionState.view === "list" ? "list" : "grid";
      skeletonGrid.innerHTML = collectionState.view === "list" ? skeleton("collectionRow", 6) : skeleton("collection", 7);
    }
    if (!snapshot.restored) lockCollectionPager();
    try {
      const data = await api(url);
      if (Number(params.get("page_size")) !== collectionPageSize() || !snapshot.current()) return;
      snapshot.update(data);
      if (month) {
        const grid = $("#profile-collection-grid");
        (grid?.querySelector(`[data-timeline-month="${month}"]`) || grid)?.scrollIntoView({ block: "start", behavior: "auto" });
      }
    } catch (e) {
      if (e?.name === "AbortError") return;
      const grid = $("#profile-collection-grid");
      if (grid && !snapshot.restored && snapshot.current()) grid.innerHTML = empty(T("profile.collection.loadFailed"), "error");
      renderCollectionPager({ total: collectionState.total, page: collectionState.page, page_size: collectionState.pageSize });
      toast(e.message || T("profile.collection.loadFailedToast"), true);
    } finally {
      collectionState.loading = false;
      const queued = collectionState.queued;
      collectionState.queued = false;
      if (Number(params.get("page_size")) !== collectionPageSize()) {
        collectionState.loaded = false;
        if ($("#profile-panel-collection")?.classList.contains("active")) void loadCollection({reset:true});
      } else if (queued && $("#profile-panel-collection")?.classList.contains("active")) void loadCollection({reset:true});
    }
  }

  let collectionMonthBar = null;
  const collectionBar = () => collectionMonthBar || (collectionMonthBar = createMonthBar({
    host: () => $("#profile-collection-timeline"),
    noun: (value) => T("profile.nouns.title", { count: Number(value) || 0 }),
    zoom: collectionState.zoom,
    onZoom: (level) => {
      collectionState.zoom = level;
      saveCollectionPrefs();
    },
    onJump: (month) => void loadCollection({ month }),
  }));

  function renderCollectionTimeline() {
    const dated = String(collectionState.sort || "").startsWith("collected_at");
    collectionBar().render(collectionState.timeline && dated ? collectionState.months : [], {
      visible: new Set(collectionState.items.map((item) => timelineMonthKey(epochOf(item?.last_collected_at || item?.collected_at || item?.first_collected_at)))),
      key: "collection",
    });
  }

  function wireCollection() {
    let searchTimer = null;
    recordTools.set("collection", clearCollectionFilters);
    hubSide()?.register("collection", {
      feature: () => "collection",
      item: (key) => collectionState.items.find((row) => String(row?.key || "") === key),
      model: collectionSideModel,
      filter: (kind, value) => {
        if (kind === "missing") Object.assign(collectionState, { missing: value, coverage: "all" });
        else if (kind === "coverage") Object.assign(collectionState, { coverage: value || "all", missing: "" });
        else if (kind === "provider") {
          collectionState.provider = value;
          const select = $("#profile-collection-provider");
          if (select) select.value = value;
          enhanceCollectionProviderSelect(select);
        } else return;
        void loadCollection({ reset: true });
      },
      canCopy: () => collectionSelectable() && collectionState.shelf === "synced",
      copyMissing: async (value) => {
        if (!collectionSelectable() || collectionState.shelf !== "synced" || !value) return;
        if (collectionState.missing !== value) {
          Object.assign(collectionState, { missing: value, coverage: "all" });
          void loadCollection({ reset: true });
        }
        collectionState.selected.clear();
        await selectCollection("all");
        copyCollectionSelection();
      },
      reload: () => loadCollection({ quiet: true }),
    });
    collectionBar().wire();
    const collectionPanel = $("#profile-panel-collection");
    collectionPanel?.addEventListener("click", (event) => {
      const action = event.target?.closest?.("[data-collection-actions]");
      if (action) {
        event.preventDefault();
        event.stopPropagation();
        const item = collectionState.items.find((entry) => String(entry.key) === action.dataset.collectionActions);
        if (!item) return;
        const card = action.closest("[data-collection-key]");
        const reload = () => {
          invalidateLists();
          hubSide()?.refresh();
          return loadCollection({ quiet: true });
        };
        const manage = collectionSelectable() && !item.shelf_only && window.CW?.ItemActions ? () => window.CW.ItemActions.openMenu({ anchor: action, feature: "collection", item: { ...collectionSelectionEntry(item), tmdb: item.tmdb }, refs: { present: timelineEndpoints(collectionSelectionEntry(item).present), missing: [] }, fillMissing: true, scope: () => [card], onChanged: reload }) : null;
        openCardActions(action, hubCardEntries("collection", item, card, { reload, manage, anchor: action }), {title:item.title});
        return;
      }
      const pick = event.target?.closest?.("[data-collection-select]");
      if (pick) {
        void selectCollection(pick.dataset.collectionSelect);
        return;
      }
      const displayBtn = event.target?.closest?.("[data-collection-display]");
      if (displayBtn) {
        const before = { size: collectionPageSize(), shelf: collectionState.shelf };
        if (shelfViewOn()) {
          collectionState.display = "poster";
          if (collectionState.shelf === "shelf") collectionState.shelf = "synced";
        } else {
          collectionState.display = "shelf";
          collectionState.view = "grid";
          if (collectionState.shelf === "synced") collectionState.shelf = "shelf";
        }
        if (collectionState.shelf !== before.shelf) {
          collectionState.shelfFilter = "";
          collectionState.selected.clear();
        }
        saveCollectionPrefs();
        syncCollectionViewButtons();
        if (collectionPageSize() !== before.size || collectionState.shelf !== before.shelf) void loadCollection({ reset: true });
        else paintCollectionItems();
        return;
      }
      if (event.target?.closest?.("[data-collection-timeline]")) {
        collectionState.timeline = !collectionState.timeline;
        saveCollectionPrefs();
        syncCollectionViewButtons();
        paintCollectionItems();
        renderCollectionTimeline();
        return;
      }
      const collectionRefresh = event.target?.closest?.("[data-collection-refresh]");
      if (collectionRefresh) {
        if (collectionRefresh.disabled) return;
        collectionRefresh.disabled = true;
        collectionRefresh.classList.add("is-spinning");
        void Promise.all([loadCollection({ reset: true }), new Promise((done) => setTimeout(done, 450))]).finally(() => {
          collectionRefresh.disabled = false;
          collectionRefresh.classList.remove("is-spinning");
        });
        return;
      }
      if (event.target?.closest?.("[data-collection-remove]")) removeCollectionSelection();
      if (event.target?.closest?.("[data-collection-copy]")) copyCollectionSelection();
    });
    collectionPanel?.addEventListener("change", (event) => {
      const box = event.target?.closest?.("[data-collection-select-item]");
      if (!box) return;
      const key = box.dataset.collectionSelectItem;
      const item = collectionState.items.find((entry) => String(entry?.key || "") === key);
      if (box.checked && item) collectionState.selected.set(key, collectionSelectionEntry(item));
      else collectionState.selected.delete(key);
      syncCollectionSelection();
    });
    document.addEventListener("click", (event) => {
      const btn = event.target?.closest?.("[data-collection-view]");
      if (!btn) return;
      setCollectionView(btn.dataset.collectionView);
    });
    syncCollectionViewButtons();
    document.addEventListener("pointerdown", (event) => {
      const handle = event.target?.closest?.("[data-collection-resize]");
      if (!handle) return;
      startCollectionResize(event, handle.dataset.collectionResize);
    });
    document.addEventListener("dblclick", (event) => {
      const handle = event.target?.closest?.("[data-collection-resize]");
      if (!handle) return;
      event.preventDefault();
      delete collectionState.cols[handle.dataset.collectionResize];
      applyCollectionColumns();
      saveCollectionPrefs();
    });
    enhanceCollectionProviderSelect();
    enhanceCollectionSortSelect();
    const shelfSelect = $("#profile-collection-shelf");
    if (shelfSelect) {
      shelfSelect.value = collectionState.shelf;
      enhanceCollectionShelfSelect(shelfSelect);
      shelfSelect.addEventListener("change", (event) => {
        collectionState.shelf = COLLECTION_SHELF_MODES.includes(event.target?.value) ? event.target.value : "synced";
        collectionState.shelfFilter = "";
        collectionState.selected.clear();
        saveCollectionPrefs();
        syncCollectionViewButtons();
        void loadCollection({ reset: true });
      });
    }
    $("#profile-collection-shelf-filter")?.addEventListener("change", (event) => {
      collectionState.shelfFilter = String(event.target?.value || "");
      void loadCollection({ reset: true });
    });
    renderShelfFilter();
    window.addEventListener("cw:shelf-cases", () => {
      if (shelfViewOn()) paintCollectionItems();
    });
    window.addEventListener("cw:shelf-changed", (event) => {
      if (event.detail?.loaded) return;
      invalidateLists();
      if (!collectionState.loaded) return;
      collectionState.loaded = false;
      if ($("#profile-panel-collection")?.classList.contains("active")) void loadCollection({ quiet: true });
    });
    $("#profile-collection-types")?.addEventListener("click", (event) => {
      const btn = event.target?.closest?.("[data-collection-type]");
      if (!btn) return;
      collectionState.type = btn.dataset.collectionType || "all";
      void loadCollection({ reset: true });
    });
    $("#profile-collection-provider")?.addEventListener("change", (event) => {
      collectionState.provider = event.target?.value || "";
      void loadCollection({ reset: true });
    });
    $("#profile-collection-coverage")?.addEventListener("change", (event) => {
      const value = event.target?.value || "all";
      Object.assign(collectionState, value.startsWith("missing:") ? { coverage: "all", missing: value.slice(8) } : { coverage: value, missing: "" });
      void loadCollection({ reset: true });
    });
    $("#profile-collection-sort")?.addEventListener("change", (event) => {
      collectionState.sort = event.target?.value || "collected_at";
      void loadCollection({ reset: true });
    });
    $("#profile-collection-search")?.addEventListener("input", (event) => {
      collectionState.search = event.target?.value || "";
      clearTimeout(searchTimer);
      searchTimer = setTimeout(() => loadCollection({ reset: true }), 220);
    });
    document.addEventListener("keydown", (event) => {
      if (!(event.ctrlKey || event.metaKey) || String(event.key || "").toLowerCase() !== "k") return;
      if (!$("#profile-panel-collection")?.classList?.contains("active")) return;
      const input = $("#profile-collection-search");
      if (!input) return;
      event.preventDefault();
      input.focus();
      input.select?.();
    });
    $("#profile-collection-pages")?.addEventListener("click", (event) => {
      const btn = event.target?.closest?.("[data-collection-page]");
      if (!btn || btn.disabled) return;
      goToCollectionPage(Number(btn.dataset.collectionPage));
    });
    wireResponsivePaging($("#profile-collection-page-size"), collectionState, COLLECTION_PAGE_SIZES, saveCollectionPrefs, () => void loadCollection({reset:true}));
    syncCollectionViewButtons();
  }

  const TIMELINE_ZOOM_STEPS = accountPage ? [] : window.CW.MonthBar.ZOOM_STEPS;
  const TIMELINE_PAGE_SIZES = [24, 48, 96];
  const TIMELINE_COVERAGE = ["partial", "full", "mismatch", "acknowledged"];

  const timelineFormatter = (options) => {
    return (epoch) => (epoch ? profileDateTime.format(new Date(epoch * 1000), options) : "");
  };
  const timelineHtml = (options) => (epoch) => (epoch ? profileDateTime.html(new Date(epoch * 1000), options) : "");

  const rewatchFmt = timelineHtml({ day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit" });
  const REWATCH_TIP_MAX = 10;
  const rewatchTip = { node: null, anchor: null, pinned: false };

  function rewatchStamp(item) {
    const epochs = [...new Set((Array.isArray(item?.watch_epochs) ? item.watch_epochs : []).map(epochOf).filter(Boolean))].sort((a, b) => b - a);
    if (epochs.length < 2) return "";
    const label = `${T("profile.page.watchedTimes", { count: epochs.length })}: ${epochs.map(rewatchFmt).join("; ")}`;
    return `<span class="cw-rewatch-stamp" role="img" data-rewatch-epochs="${epochs.join(",")}" data-rewatch-current="${epochOf(item?.sort_epoch) || ""}" aria-label="${esc(label)}"><span class="material-symbols-rounded" aria-hidden="true">replay</span></span>`;
  }

  function rewatchTipMarkup(anchor) {
    const epochs = String(anchor.dataset.rewatchEpochs || "").split(",").map(Number).filter(Boolean);
    const current = Number(anchor.dataset.rewatchCurrent) || 0;
    const rows = epochs.slice(0, REWATCH_TIP_MAX).map((epoch, index) => {
      const here = current > 0 && Math.abs(epoch - current) < 60;
      return `<li${here ? ' class="is-current"' : ""}><b>${esc(numberFmt.format(epochs.length - index))}</b><span>${rewatchFmt(epoch)}</span><small>${esc(here ? T("profile.page.rewatchThisPlay") : relTime(epoch))}</small></li>`;
    }).join("");
    const more = epochs.length > REWATCH_TIP_MAX ? `<p>${esc(T("profile.page.rewatchEarlier", { count: epochs.length - REWATCH_TIP_MAX }))}</p>` : "";
    return `<div class="cw-rewatch-tip-head"><span class="material-symbols-rounded" aria-hidden="true">replay</span><strong>${esc(T("profile.page.watchedTimes", { count: epochs.length }))}</strong></div><ol>${rows}</ol>${more}`;
  }

  function showRewatchTip(anchor, pinned = false) {
    let tip = rewatchTip.node;
    if (!tip) {
      tip = document.createElement("div");
      tip.className = "cw-rewatch-tip";
      tip.setAttribute("role", "tooltip");
      tip.hidden = true;
      document.body.append(tip);
      rewatchTip.node = tip;
    }
    rewatchTip.pinned = pinned;
    if (rewatchTip.anchor !== anchor || tip.hidden) {
      rewatchTip.anchor = anchor;
      tip.innerHTML = rewatchTipMarkup(anchor);
      tip.hidden = false;
      tip.classList.remove("is-in");
      void tip.offsetWidth;
      tip.classList.add("is-in");
    }
    const box = anchor.getBoundingClientRect();
    const left = Math.min(Math.max(8, box.left + box.width / 2 - tip.offsetWidth / 2), window.innerWidth - tip.offsetWidth - 8);
    const below = box.top - tip.offsetHeight - 10 < 8;
    tip.classList.toggle("is-below", below);
    tip.style.left = `${Math.round(left)}px`;
    tip.style.top = `${Math.round(below ? box.bottom + 10 : box.top - tip.offsetHeight - 10)}px`;
  }

  function hideRewatchTip() {
    if (rewatchTip.node) rewatchTip.node.hidden = true;
    rewatchTip.anchor = null;
    rewatchTip.pinned = false;
  }

  document.addEventListener("pointerover", (event) => {
    if (event.pointerType !== "mouse" || rewatchTip.pinned) return;
    const anchor = event.target.closest?.("[data-rewatch-epochs]");
    if (anchor) showRewatchTip(anchor);
  });
  document.addEventListener("pointerout", (event) => {
    if (event.pointerType !== "mouse" || rewatchTip.pinned) return;
    const anchor = event.target.closest?.("[data-rewatch-epochs]");
    if (anchor && !anchor.contains(event.relatedTarget)) hideRewatchTip();
  });
  document.addEventListener("click", (event) => {
    const anchor = event.target.closest?.("[data-rewatch-epochs]");
    if (!anchor) {
      if (rewatchTip.pinned && !rewatchTip.node?.contains(event.target)) hideRewatchTip();
      return;
    }
    event.preventDefault();
    event.stopPropagation();
    if (rewatchTip.pinned && rewatchTip.anchor === anchor) return hideRewatchTip();
    showRewatchTip(anchor, true);
  }, true);
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape") hideRewatchTip();
  });
  window.addEventListener("scroll", () => rewatchTip.anchor && hideRewatchTip(), { passive: true, capture: true });
  window.addEventListener("resize", () => rewatchTip.anchor && hideRewatchTip());

  const timelinePad = (value) => String(value).padStart(2, "0");

  const timelineDayKey = profileDateTime.dayKey;

  const timelineMonthKey = profileDateTime.monthKey;

  function timelineEndpoints(rows) {
    const out = [];
    const seen = new Set();
    for (const row of Array.isArray(rows) ? rows : []) {
      const provider = String(row?.provider || "").trim().toUpperCase();
      const instance = String(row?.instance || "default").trim() || "default";
      const key = `${provider}:${instance}`;
      if (!provider || seen.has(key)) continue;
      seen.add(key);
      const rating = Number(row?.rating);
      out.push({ provider, instance, rating: row?.rating != null && Number.isFinite(rating) ? rating : null });
    }
    return out;
  }

  function timelineChipTitle(ref, role, rating = null) {
    const name = visibleProviderLabel(ref.provider) || ref.provider;
    const label = String(ref.instance || "default").toLowerCase() === "default" ? name : `${name} · ${window.CW?.ProviderMeta?.instanceLabel?.(ref.provider, ref.instance) || ref.instance}`;
    const verbs = { present: "profile.chips.on", missing: "profile.chips.notOn", acknowledged: "profile.chips.reviewed", source: "profile.chips.playedOn", sink: "profile.chips.sentTo" };
    return `${verbs[role] ? T(verbs[role], { name: label }) : label}${rating != null ? ` · ${rating}/10` : ""}`.trim();
  }

  function cardActionsButton(attrs, label = T("profile.cards.actions")) {
    return `<button type="button" class="cw-card-actions" ${attrs} title="${esc(label)}" aria-label="${esc(label)}" aria-haspopup="menu" aria-expanded="false"><span class="material-symbols-rounded" aria-hidden="true">more_horiz</span></button>`;
  }

  function openCardActions(anchor, entries, options) {
    window.CW.CardActions.open(anchor, entries, options);
  }

  function providerChipStrip(entries, moreClass) {
    return `<span class="cw-provider-strip">${entries.map((entry) => entry.html).join("")}<button type="button" class="${esc(moreClass)} cw-provider-more" data-provider-overflow hidden aria-haspopup="menu" aria-expanded="false"></button></span>`;
  }

  const providerStripNodes = new Set();
  let providerStripObserver = null;

  function fitProviderStrip(strip) {
    const more = strip.querySelector("[data-provider-overflow]");
    const chips = [...strip.children].filter((node) => node !== more);
    if (!more) return;
    chips.forEach((chip) => { chip.hidden = false; });
    more.hidden = true;
    const style = getComputedStyle(strip);
    const gap = parseFloat(style.columnGap) || 6;
    const width = strip.getBoundingClientRect().width - (parseFloat(style.paddingLeft) || 0) - (parseFloat(style.paddingRight) || 0);
    if (!(width > 0)) return;
    const widths = chips.map((chip) => chip.getBoundingClientRect().width);
    if (widths.reduce((sum, width) => sum + width, 0) + gap * Math.max(0, chips.length - 1) <= width + 0.5) return;
    more.textContent = `+${chips.length}`;
    more.hidden = false;
    let available = width - more.getBoundingClientRect().width;
    let shown = 0;
    while (shown < chips.length && available >= widths[shown] + gap) available -= widths[shown++] + gap;
    chips.forEach((chip, index) => { chip.hidden = index >= shown; });
    more.textContent = `+${chips.length - shown}`;
    const hidden = chips.slice(shown);
    const labelOf = (chip) => chip.title || chip.getAttribute("aria-label") || T("common.labels.provider");
    if (!hidden.some((chip) => chip.matches("button"))) {
      more.removeAttribute("title");
      more.removeAttribute("aria-haspopup");
      more.setAttribute("aria-label", hidden.map(labelOf).join(", "));
      more.onpointerenter = (event) => { if (event.pointerType === "mouse") providerPop.show(more, hidden); };
      more.onpointerleave = (event) => { if (event.pointerType === "mouse") providerPop.hide(more); };
      more.onfocus = () => providerPop.show(more, hidden);
      more.onblur = () => providerPop.hide(more);
      more.onclick = (event) => {
        event.preventDefault();
        event.stopPropagation();
        if (event.pointerType === "touch" || event.pointerType === "pen") providerPop.toggle(more, hidden);
        else providerPop.show(more, hidden);
      };
      return;
    }
    more.onpointerenter = more.onpointerleave = more.onfocus = more.onblur = null;
    more.setAttribute("aria-haspopup", "menu");
    more.setAttribute("aria-label", `${hidden.length} more providers`);
    more.title = hidden.map(labelOf).join("\n");
    more.onclick = (event) => {
      event.preventDefault();
      event.stopPropagation();
      openCardActions(more, hidden.map((chip) => ({ label: labelOf(chip), icon: "account_circle", run: () => { if (chip.matches("button")) chip.click(); } })));
    };
  }

  const providerPop = (() => {
    let node = null;
    let owner = null;
    const close = () => {
      if (!node || !owner) return;
      node.classList.remove("is-open");
      owner.setAttribute("aria-expanded", "false");
      owner = null;
    };
    const ensure = () => {
      if (node) return node;
      node = document.createElement("div");
      node.id = "cw-provider-pop";
      node.className = "cw-provider-pop";
      node.setAttribute("role", "tooltip");
      document.body.append(node);
      window.addEventListener("scroll", close, { passive: true, capture: true });
      window.addEventListener("resize", close);
      document.addEventListener("pointerdown", (event) => { if (owner && !owner.contains(event.target)) close(); }, true);
      document.addEventListener("keydown", (event) => { if (event.key === "Escape") close(); });
      return node;
    };
    function show(anchor, chips) {
      const pop = ensure();
      pop.replaceChildren(...chips.map((chip) => {
        const item = document.createElement("span");
        item.className = "cw-provider-pop-item";
        const mark = chip.cloneNode(true);
        mark.hidden = false;
        mark.removeAttribute("title");
        mark.setAttribute("aria-hidden", "true");
        item.append(mark);
        if (chip.dataset.chipInstance) {
          const text = document.createElement("span");
          text.textContent = chip.dataset.chipInstance;
          item.append(text);
        }
        return item;
      }));
      owner = anchor;
      anchor.setAttribute("aria-expanded", "true");
      anchor.setAttribute("aria-describedby", pop.id);
      pop.style.left = "0px";
      pop.style.top = "0px";
      pop.classList.add("is-open");
      const at = anchor.getBoundingClientRect();
      const box = pop.getBoundingClientRect();
      pop.style.top = `${at.top - box.height - 8 >= 8 ? at.top - box.height - 8 : at.bottom + 8}px`;
      pop.style.left = `${Math.max(8, Math.min(at.left + at.width / 2 - box.width / 2, window.innerWidth - box.width - 8))}px`;
    }
    return { show, hide: (anchor) => { if (owner === anchor) close(); }, toggle: (anchor, chips) => (owner === anchor ? close() : show(anchor, chips)) };
  })();

  function refreshProviderStrips(host) {
    providerStripObserver ||= new ResizeObserver((entries) => entries.forEach(({ target }) => fitProviderStrip(target)));
    for (const node of providerStripNodes) {
      if (node.isConnected) continue;
      providerStripObserver.unobserve(node);
      providerStripNodes.delete(node);
    }
    host?.querySelectorAll(".cw-provider-strip").forEach((node) => {
      providerStripNodes.add(node);
      providerStripObserver.observe(node);
      fitProviderStrip(node);
    });
  }

  function timelineChipEntry(ref, role, options = {}) {
    return { html: timelineProviderChip(ref, role, options), title: timelineChipTitle(ref, role, options.rating ?? null), missing: role === "missing" || role === "acknowledged" };
  }

  function timelineProviderChip(ref, role, options = {}) {
    const name = visibleProviderLabel(ref.provider) || ref.provider;
    const rating = options.rating ?? null;
    const title = options.title || timelineChipTitle(ref, role, rating);
    const logo = providerLogo(ref.provider);
    const mark = logo ? `<img src="${esc(logo)}" alt="" loading="lazy">` : `<span>${esc(name.slice(0, 2))}</span>`;
    const value = rating != null ? `<b>${esc(rating)}</b>` : "";
    const instance = String(ref.instance || "default");
    const instanceAttr = instance.toLowerCase() === "default" ? "" : ` data-chip-instance="${esc(window.CW?.ProviderMeta?.instanceLabel?.(ref.provider, instance) || instance)}"`;
    const cls = ["cw-hist-provider", `is-${role}`, value ? "has-value" : "", options.differs ? "is-differs" : ""].filter(Boolean).join(" ");
    if (options.action) {
      const play = options.play != null ? ` data-ia-play="${esc(options.play)}"` : "";
      return `<button type="button" class="${esc(cls)}" data-ia-chip data-ia-ref="${esc(`${ref.provider}:${ref.instance}`)}"${play}${instanceAttr} title="${esc(title)}" aria-label="${esc(title)}" aria-haspopup="dialog">${mark}${value}</button>`;
    }
    return `<span class="${esc(cls)}"${instanceAttr} title="${esc(title)}" aria-label="${esc(title)}">${mark}${value}</span>`;
  }

  function timelineCoverage(item, withRatings = false, action = false) {
    const present = timelineEndpoints(item?.present);
    const missing = timelineEndpoints(item?.missing);
    const reviewed = timelineEndpoints(item?.acknowledged);
    const total = present.length + missing.length + reviewed.length;
    const comparable = item?.coverage_comparable !== false;
    const actionable = action && comparable;
    const full = comparable && total > 0 && !missing.length && !reviewed.length;
    const conflict = withRatings && item?.agree === false;
    const adjusted = withRatings && !conflict && item?.rating_adjusted === true;
    const chips = providerChipStrip(present
      .map((ref) => timelineChipEntry(ref, "present", { action: actionable, ...(withRatings ? { rating: ref.rating } : {}) }))
      .concat(missing.map((ref) => timelineChipEntry(ref, "missing", { action: actionable })))
      .concat(reviewed.map((ref) => timelineChipEntry(ref, "acknowledged", { action: actionable }))), "cw-hist-provider");
    const coverage = full
      ? (total === 1 ? T("profile.coverage.onOne") : T("profile.coverage.onEvery"))
      : T("profile.coverage.onOf", { count: present.length, total });
    const label = !comparable
      ? T("profile.coverage.showLevel")
      : conflict
      ? `${coverage} · Scores differ`
      : coverage;
    const state = conflict ? " is-conflict" : full ? " is-full" : "";
    const hint = conflict ? T("profile.coverage.scoresDiffer")
      : adjusted ? T("profile.coverage.scoresEquivalent") : T("profile.coverage.addRemove");
    const labelHtml = cardActionsButton("data-hub-details", `${label}. ${hint}`);
    return `<span class="cw-hist-coverage${state}"><span class="cw-hist-providers">${chips}</span>${labelHtml}</span>`;
  }

  function timelineMethod(item) {
    const method = String(item?.method || "").toLowerCase();
    const event = String(item?.event || "").toLowerCase();
    if (method === "webhook") return ["webhook", T("profile.scrobble.webhook")];
    if (event.includes("history")) return ["sync_alt", T("dashboard.widgets.activity.historySync")];
    if (method === "watcher") return ["radar", T("profile.scrobble.watcher")];
    return ["sensors", T("profile.scrobble.scrobble")];
  }

  function timelineRoute(item) {
    const source = timelineEndpoints([item?.source])[0] || null;
    const sourceKey = source ? `${source.provider}:${source.instance}` : "";
    const sinks = timelineEndpoints(item?.targets).filter((ref) => `${ref.provider}:${ref.instance}` !== sourceKey);
    const from = source ? timelineProviderChip(source, "source") : "";
    const to = sinks.length
      ? `<span class="cw-route-arrow cw-hist-route-arrow" aria-hidden="true"></span><span class="cw-hist-providers">${providerChipStrip(sinks.map((ref) => timelineChipEntry(ref, "sink")), "cw-hist-provider")}</span>`
      : "";
    const label = sinks.length ? T("profile.scrobble.sentTo", { count: sinks.length }) : T("profile.scrobble.notSent");
    return `<span class="cw-hist-route${sinks.length ? "" : " is-unsent"}">${from}${to}${cardActionsButton("data-hub-route-actions", `${label}. Scrobble actions`)}</span>`;
  }

  const RECORD_PHASE_WORKING = { remove: "profile.phase.removing", remove_progress: "profile.phase.removing", mark_watched: "profile.phase.markingWatched", update_progress: "profile.phase.updating" };
  const RECORD_PHASE_DONE = { remove: ["delete", "profile.phase.removed"], remove_progress: ["delete", "profile.phase.removed"], mark_watched: ["check_circle", "profile.phase.watched"] };

  function setRecordPhase(node, phase = "", action = "remove") {
    if (!node) return;
    const label = phase === "working" ? ["progress_activity", T(RECORD_PHASE_WORKING[action] || "profile.phase.working")]
      : phase === "leaving" ? RECORD_PHASE_DONE[action]
      : phase === "failed" ? ["error", T("common.status.failed")] : null;
    const current = label ? phase : "";
    node.dataset.recordPhase = current;
    node.dataset.recordPhaseAction = current ? action : "";
    node.setAttribute("aria-busy", String(current === "working"));
    const host = node.matches(".cw-hist-card, .cw-collection-card, .cw-tape") ? node.querySelector(".cw-hist-art, .cw-collection-poster, .cw-tape-art") : null;
    let overlay = host?.querySelector(":scope > .cw-record-pending");
    if (!current) {
      overlay?.remove();
      return;
    }
    if (!host) return;
    if (!overlay) {
      overlay = document.createElement("span");
      overlay.className = "cw-record-pending";
      overlay.setAttribute("aria-hidden", "true");
      overlay.innerHTML = `<span class="material-symbols-rounded"></span><strong></strong>`;
      host.appendChild(overlay);
    }
    overlay.querySelector(".material-symbols-rounded").textContent = label[0];
    overlay.querySelector("strong").textContent = label[1];
  }

  function timelineArt(item) {
    const cover = poster(item, "w342");
    const art = watchlistPreviewArt(item, "w300") || cover;
    const fallback = art === cover ? "" : cover;
    return `<img data-src="${esc(art)}" data-fallback="${esc(fallback)}" alt="" decoding="async" onerror="const f=this.dataset.fallback;this.dataset.fallback='';if(f){this.src=f}else{this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'}">`;
  }

  const coverArt = (item) => `<img data-src="${esc(poster(item, "w342"))}" alt="" decoding="async" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'">`;

  function mediaRowPoster(item) {
    return coverArt(item);
  }

  function mediaRowBackdrop(item) {
    const src = watchlistPreviewArt(item, "w300");
    return src ? `<img class="cw-mrow-backdrop" data-src="${esc(src)}" alt="" decoding="async" aria-hidden="true" onerror="this.remove()">` : "";
  }

  const mediaRowLabel = (text) => `<span class="cw-mrow-label">${esc(text)}</span>`;

  function mediaRowRating(score) {
    return `<span class="cw-mrow-rating" title="${esc(T("tracker.detail.ratedOutOf", { value: String(score) }))}"><span class="material-symbols-rounded" aria-hidden="true">star</span><strong>${esc(score)}</strong><small>/10</small></span>`;
  }

  const shortGenres = (text) => String(text || "").split(", ").filter(Boolean).slice(0, 2).join(", ");

  function mediaRowGenres(item) {
    const meta = window.CW?.Meta?.peek?.(item);
    return shortGenres(meta ? collectionGenreText(item, meta) : recallCollectionMeta(item)?.g || "");
  }

  function mediaRowMeta(item, extra = "") {
    const type = mediaValue(item);
    const base = [timelineKind({ type: type === "anime_episode" ? "episode" : type })[1], yearOf(item), extra].filter(Boolean).join(" · ");
    const key = collectionMetaKey(item);
    const text = [base, mediaRowGenres(item)].filter(Boolean).join(" · ");
    return `<span class="cw-mrow-meta" data-mrow-base="${esc(base)}"${key ? ` data-mrow-meta="${esc(key)}"` : ""}>${esc(text)}</span>`;
  }

  function showGroupNote(item) {
    const count = Number(item?.episodes_watched);
    if (!(count > 0)) return "";
    const season = item?.last_season;
    const episode = item?.last_episode;
    const last = season != null && episode != null ? `S${String(season).padStart(2, "0")}E${String(episode).padStart(2, "0")}` : "";
    return last ? T("profile.rows.showProgress", { count, episode: last }) : T("profile.rows.episodesWatched", { count });
  }

  let cwTracker = null;
  const noteTracker = (data) => {
    if (data && typeof data === "object" && "cw_tracker" in data) cwTracker = data.cw_tracker && data.cw_tracker.instance ? data.cw_tracker : null;
    syncTrackerTools();
    if (cwTracker && hubLinkAction?.tool) {
      const { tool, q = "" } = hubLinkAction;
      hubLinkAction = hubLinkAction.month || hubLinkAction.year ? { ...hubLinkAction, tool: "", q: "" } : null;
      if (["changes", "import", "cleanup", "duplicates", "automation"].includes(tool) && canWriteRecords()) void trackerTool(tool, q);
    }
  };

  function syncTrackerTools() {
    const show = !!cwTracker && canWriteRecords();
    document.querySelectorAll("[data-hub-bulk-status]").forEach((bulk) => { bulk.hidden = !show; });
    document.querySelectorAll(".cw-hub-records [data-hub-accounts]").forEach((gear) => { gear.hidden = gear.dataset.hubAccounts === "compare" ? viewingAs() : !canWriteRecords(); });
    const fixTool = document.getElementById("tab-fix_match");
    if (fixTool) fixTool.hidden = !canWriteRecords();
    const tools = show || !!(cwTracker && (cwTracker.month_review || cwTracker.wrapped));
    const choices = cwTracker?.instances || [];
    const end = document.querySelector("[data-hub-tabbar-end]");
    if (!end) return;
    const control = (key, wanted, cls) => {
      let node = end.querySelector(`[data-hub-tracker-${key}]`);
      if (!node && wanted) {
        node = document.createElement("button");
        node.type = "button";
        node.className = cls;
        node.setAttribute(`data-hub-tracker-${key}`, "");
        node.setAttribute("aria-haspopup", "menu");
        end.append(node);
      }
      if (node) node.hidden = !wanted;
      return node;
    };
    const button = control("tools", tools, "cw-hub-cw-btn is-icon");
    if (button) {
      button.title = T("tracker.tools.label");
      button.dataset.label = T("navigation.tabs.tools");
      button.setAttribute("aria-label", button.title);
      if (!button.firstChild) button.innerHTML = cwMark();
    }
    const pick = control("pick", choices.length > 1, "cw-hub-cw-btn");
    if (!pick) return;
    end.append(pick);
    const label = choices.find((row) => row.id === cwTracker?.instance)?.label || cwTracker?.instance || "";
    pick.title = `${T("tracker.instance.choose")}: ${label}`;
    pick.dataset.label = label;
    pick.setAttribute("aria-label", pick.title);
    const html = `<span class="material-symbols-rounded" aria-hidden="true">inventory_2</span><span class="cw-hub-cw-name">${esc(label)}</span><span class="material-symbols-rounded cw-hub-cw-caret" aria-hidden="true">expand_more</span>`;
    if (pick.innerHTML !== html) pick.innerHTML = html;
  }

  const HUB_ACCOUNT_TABS = { history: "profile.history.title", ratings: "profile.ratings.title", watchlist: "common.media.watchlist", collection: "profile.tabs.collection" };
  let accountsFeature = "";
  let accountsCounts = null;
  const accountKey = (row) => `${row.provider}:${row.instance}`;

  function accountsMarkup(rows, attr = "account", checked = (row) => row.included !== false, preset = () => true) {
    const groups = new Map();
    rows.forEach((row) => {
      const key = String(row.provider || "").toLowerCase();
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(row);
    });
    return [...groups.entries()].sort((a, b) => (visibleProviderLabel(a[0]) || a[0]).localeCompare(visibleProviderLabel(b[0]) || b[0])).map(([provider, list]) => {
      const logo = providerLogLogo(provider);
      const options = list.map((row) => `<label class="pf-option"><input type="checkbox" data-${attr}="${esc(`${row.provider}:${row.instance}`)}" data-default="${preset(row) ? "1" : "0"}"${checked(row) ? " checked" : ""}><span>${esc(row.instance === "default" ? T("common.labels.default") : row.label || row.instance)}</span></label>`).join("");
      return `<section class="pf-provider"><div class="pf-provider-head"><h4>${logo ? `<img src="${esc(logo)}" alt="" onerror="this.remove()">` : ""}${esc(visibleProviderLabel(provider) || provider.toUpperCase())}</h4></div><span class="pf-options">${options}</span></section>`;
    }).join("") || `<div class="cw-tl-dialog-note">${TH("profile.accounts.none")}</div>`;
  }

  function readAccountCounts() {
    if (!accountsCounts) return;
    document.querySelectorAll("#profile-accounts-missing input[data-count-missing]").forEach((input) => accountsCounts.values.set(input.dataset.countMissing, input.checked));
  }

  function renderAccountCounts() {
    const dialog = $("#profile-accounts-dialog");
    const section = $("#profile-accounts-missing-section");
    const list = $("#profile-accounts-missing");
    if (!dialog || !section || !list) return;
    readAccountCounts();
    const shown = new Set([...dialog.querySelectorAll("input[data-account]")].filter((input) => input.checked).map((input) => input.dataset.account));
    const rows = accountsCounts ? accountsCounts.rows.filter((row) => shown.has(accountKey(row))) : [];
    section.hidden = rows.length < 2;
    list.innerHTML = rows.length < 2 ? "" : accountsMarkup(rows, "count-missing", (row) => accountsCounts.values.get(accountKey(row)), (row) => !!row.count_missing_default);
  }

  async function openAccounts(feature) {
    const dialog = $("#profile-accounts-dialog");
    const list = $("#profile-accounts-list");
    if (!dialog || !list || !HUB_ACCOUNT_TABS[feature]) return;
    accountsFeature = feature;
    const tab = T(HUB_ACCOUNT_TABS[feature]);
    $("#profile-accounts-intro").textContent = T("profile.accounts.intro", { tab });
    $("#profile-accounts-error").textContent = "";
    const submit = dialog.querySelector('[type="submit"]');
    const missingSection = $("#profile-accounts-missing-section");
    const missingList = $("#profile-accounts-missing");
    submit.disabled = true;
    list.innerHTML = `<div class="cw-tl-dialog-note">${TH("common.status.loading")}</div>`;
    accountsCounts = null;
    if (missingSection && missingList) {
      missingSection.hidden = true;
      missingList.innerHTML = "";
    }
    if (!dialog.open && !window.CW?.MobileUI?.openDialog(dialog)) dialog.showModal();
    $("#profile-accounts-title")?.focus({ preventScroll: true });
    try {
      const data = await api(`/api/profile/hub-accounts?${new URLSearchParams({ feature })}`);
      if (!dialog.open || accountsFeature !== feature) return;
      const rows = Array.isArray(data.accounts) ? data.accounts : [];
      list.innerHTML = accountsMarkup(rows);
      const counted = rows.filter((row) => typeof row.count_missing === "boolean");
      accountsCounts = counted.length ? { rows: counted, values: new Map(counted.map((row) => [accountKey(row), row.count_missing])) } : null;
      renderAccountCounts();
      submit.disabled = !rows.length || data.can_edit === false;
    } catch (error) {
      list.innerHTML = `<div class="cw-tl-dialog-note">${esc(error?.message || T("common.status.failed"))}</div>`;
    }
  }

  async function saveAccounts(event) {
    event.preventDefault();
    const dialog = $("#profile-accounts-dialog");
    const feature = accountsFeature;
    const excluded = [...dialog.querySelectorAll("input[data-account]")].filter((input) => !input.checked).map((input) => input.dataset.account);
    const body = { feature, excluded };
    if (accountsCounts) {
      readAccountCounts();
      body.count_missing = [...accountsCounts.values].filter(([, on]) => on).map(([key]) => key);
    }
    try {
      await post(scopeUrl("/api/profile/hub-accounts"), body);
      dialog.close();
      toast(T("profile.accounts.saved", { tab: T(HUB_ACCOUNT_TABS[feature]) }));
      invalidateLists();
      await refreshActiveHub();
    } catch (error) {
      $("#profile-accounts-error").textContent = error?.message || T("common.status.failed");
    }
  }

  function wireAccounts() {
    const dialog = $("#profile-accounts-dialog");
    if (!dialog) return;
    dialog.querySelector("form")?.addEventListener("submit", (event) => void saveAccounts(event));
    dialog.addEventListener("click", (event) => {
      if (event.target?.closest?.("[data-accounts-cancel]")) dialog.close();
      if (!event.target?.closest?.("[data-accounts-reset]")) return;
      dialog.querySelectorAll("input[data-account]").forEach((input) => { input.checked = input.dataset.default !== "0"; });
      accountsCounts?.rows.forEach((row) => accountsCounts.values.set(accountKey(row), !!row.count_missing_default));
      $("#profile-accounts-missing").innerHTML = "";
      renderAccountCounts();
    });
    dialog.addEventListener("change", (event) => {
      if (event.target?.matches?.("input[data-account]")) renderAccountCounts();
    });
    document.addEventListener("click", (event) => {
      const button = event.target?.closest?.("[data-hub-accounts]");
      if (!button) return;
      if (button.dataset.hubAccounts === "progress") return void document.getElementById("profile-playback-settings")?.click();
      if (button.dataset.hubAccounts === "compare") return void comparePanel?.openSettings();
      void openAccounts(button.dataset.hubAccounts);
    });
  }

  function applyHubTabs() {
    const active = activeHubTab();
    document.querySelectorAll(".cw-profile-tabs [data-profile-tab]").forEach((tab) => {
      tab.hidden = tabHidden(tab.dataset.profileTab) && tab.dataset.profileTab !== active;
    });
  }

  const hubBlocks = () => [...document.querySelectorAll(".cw-hub-blocks > [data-lay]")];
  const blockShown = (node) => !node.hidden && !node.classList.contains("hidden") && !node.hasAttribute("data-empty") && blockOn(node.dataset.lay);

  function saveBlocks(device, value) {
    return pageLayout().save({ [device]: { hub_overview: value } }).catch(() => toast(T("profile.customize.saveFailed"), true));
  }

  function moveBlock(key, step) {
    const layout = pageLayout();
    const device = layout.device();
    const shown = hubBlocks().filter(blockShown).map((node) => node.dataset.lay);
    const target = shown[shown.indexOf(key) + step];
    if (!target) return;
    const order = layout.order("hub_overview").filter((item) => item !== key);
    order.splice(order.indexOf(target) + (step > 0 ? 1 : 0), 0, key);
    void saveBlocks(device, { order });
    const node = hubBlocks().find((item) => item.dataset.lay === key);
    node?.scrollIntoView({ block: "nearest", behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth" });
    [...node?.querySelectorAll("[data-hub-block-menu]") || []].find((button) => button.checkVisibility() && !button.closest("[inert]"))?.focus({ preventScroll: true });
  }

  function hideBlock(key, name) {
    const layout = pageLayout();
    const device = layout.device();
    const hidden = layout.get(device, "hub_overview").hidden;
    void saveBlocks(device, { hidden: [...hidden, key] });
    toast(T("profile.customize.hidden", { name }), false, { action: { label: T("common.actions.undo"), run: () => {
      const now = layout.get(device, "hub_overview").hidden;
      void saveBlocks(device, { hidden: now.filter((item) => item !== key) });
    } } });
  }

  function openBlockMenu(button) {
    const key = button.closest("[data-lay]").dataset.lay;
    const name = button.dataset.blockName;
    const shown = hubBlocks().filter(blockShown).map((node) => node.dataset.lay);
    const at = shown.indexOf(key);
    const layout = pageLayout();
    const style = layout.device() === "desktop" ? layout.get("desktop", "hub_overview")?.style?.[key] : "";
    openCardActions(button, [
      ...(style ? [{ section: T("profile.customize.style.title") }, ...[["compact", "view_list"], ["default", "grid_view"], ["artwork", "image"]].map(([value, symbol]) => ({ label: T(`profile.customize.style.${value}`), icon: value === style ? "check" : symbol, attrs: value === style ? ' aria-current="true"' : "", run: () => void saveBlocks("desktop", { style: { [key]: value } }) })), { section: T("profile.customize.layout") }] : []),
      ...(at > 0 ? [{ label: T("profile.customize.moveUp"), icon: "arrow_upward", run: () => moveBlock(key, -1) }] : []),
      ...(at < shown.length - 1 ? [{ label: T("profile.customize.moveDown"), icon: "arrow_downward", run: () => moveBlock(key, 1) }] : []),
      { label: T("common.actions.hide"), icon: "visibility_off", run: () => hideBlock(key, name) },
      { label: T("profile.customize.title"), icon: "dashboard_customize", run: () => { window.location.href = "/profile?returnTo=%2Fhub#customize-overview"; } },
    ], { title: name });
  }

  function wireHubLayout() {
    const host = document.querySelector(".cw-hub-blocks");
    const none = $("#profile-blocks-none");
    if (!host || !none) return;
    let loaded = new Set(hubBlocks().map((node) => node.dataset.lay).filter((key) => blockOn(key)));
    const looks = () => JSON.stringify(["continue", "upnext", "airing", "watchlist"].map(cardStyle));
    let painted = looks();
    const syncNone = () => { none.hidden = hubBlocks().some(blockShown); };
    const watch = new MutationObserver(syncNone);
    hubBlocks().forEach((node) => watch.observe(node, { attributes: true, attributeFilter: ["hidden", "class", "data-empty", "data-off"] }));
    host.addEventListener("click", (event) => {
      const button = event.target.closest?.("[data-hub-block-menu]");
      if (button) openBlockMenu(button);
    });
    window.addEventListener("cw:layout-changed", (event) => {
      applyHubTabs();
      syncNone();
      const restyled = painted !== looks();
      painted = looks();
      if (restyled && airingShown) renderAiring(...airingShown);
      if (event.detail.source === "device") return;
      const now = hubBlocks().map((node) => node.dataset.lay).filter((key) => blockOn(key));
      const added = now.filter((key) => !loaded.has(key));
      loaded = new Set([...loaded, ...now]);
      if (hubProgressItems) renderProgressItems(hubProgressItems);
      if (overviewPayload) renderOverview(overviewPayload);
      if (!added.length && !restyled) return;
      if (activeHubTab() !== "overview") {
        overviewPagingDirty = true;
        overviewStartedAt = 0;
        return;
      }
      void loadOverview().catch(() => {});
      if (added.includes("activity")) void loadProfileActivity().catch(() => {});
    });
    syncNone();
  }

  async function bulkTrackerStatus(source, status) {
    const items = source.entries();
    if (!items.length || !cwTracker) return;
    try {
      const result = await post("/api/profile/tracker-status", { instance: cwTracker.instance, status, items });
      toast(T("tracker.toast.updatedTitles", { titles: T("tracker.count.title", { count: Number(result.count) || 0 }) }));
      invalidateLists();
      await source.reload(status, items);
    } catch (error) {
      toast(error?.message || T("common.status.failed"), true);
    }
  }

  document.addEventListener("click", (event) => {
    const button = event.target?.closest?.("[data-hub-bulk-status]");
    const source = button && bulkSelections.get(button.closest(".cw-selection-bar")?.id || "");
    if (!source || !cwTracker) return;
    openCardActions(button, [
      ...TRACKER_STATUSES.map(([id, icon, key]) => ({ label: T(key), icon, run: () => void bulkTrackerStatus(source, id) })),
      { label: T("tracker.filters.noStatus"), icon: "block", run: () => void bulkTrackerStatus(source, "") },
    ], { title: T("tracker.selection.setStatusFor") });
  });

  async function refreshActiveHub() {
    invalidateLists();
    hubSide()?.refresh();
    const tab = activeHubTab();
    if (tab === "collection") return loadCollection({ quiet: true });
    if (tab === "overview") return loadOverview({ force: true });
    if (tab === "upnext") return upNextPanel?.refresh(true);
    return tab === "playback" ? playbackPanel?.refresh() : ({ history: historyPanel, ratings: ratingsPanel, watchlist: watchlistPanel, compare: comparePanel })[tab]?.refresh();
  }

  async function trackerTool(name, query = "") {
    if (!cwTracker) return;
    if (name === "import") {
      const returnTo = `${location.pathname}${location.search}${location.hash}`;
      location.href = `/?main=1#import_export?${new URLSearchParams({ provider: "1", target: cwTracker.instance, returnTo })}`;
      return;
    }
    const version = encodeURIComponent(hubAssetVersion || window.APP_VERSION || "1");
    try {
      const tools = await import(`/assets/js/hub-tracker-tools.js?v=${version}`);
      if (name === "changes") tools.openTrackerChanges({ instance: cwTracker.instance, onChanged: refreshActiveHub, toast, query });
      if (name === "duplicates") tools.openTrackerDuplicates({ instance: cwTracker.instance, onChanged: refreshActiveHub, toast });
      if (name === "automation") tools.openTrackerAutomation({ instance: cwTracker.instance, onChanged: refreshActiveHub });
      if (name === "cleanup") {
        const ref = { provider: "CROSSWATCH", instance: cwTracker.instance };
        const fixMatch = canWriteRecords() ? (feature, record, reload) => openFixMatch(feature, record, [ref], async () => { await refreshActiveHub(); await reload(); }) : null;
        tools.openTrackerCleanup({ instance: cwTracker.instance, onChanged: refreshActiveHub, toast, fixMatch });
      }
    } catch (error) {
      toast(error?.message || T("common.status.failed"), true);
    }
  }

  document.addEventListener("click", (event) => {
    const button = event.target?.closest?.("[data-hub-tracker-tools]");
    if (!button || !cwTracker) return;
    const write = canWriteRecords();
    openCardActions(button, [
      ...(write ? [
        { label: T("tracker.secondary.changes"), icon: "manage_history", run: () => void trackerTool("changes") },
        { label: T("tracker.secondary.import"), icon: "download", run: () => void trackerTool("import") },
        { label: T("tracker.health.title"), icon: "health_and_safety", run: () => void trackerTool("cleanup") },
        { label: T("tracker.tools.duplicates"), icon: "content_copy", run: () => void trackerTool("duplicates") },
        ...(cwTracker.automatic_status ? [{ label: T("tracker.automation.title"), icon: "autorenew", run: () => void trackerTool("automation") }] : []),
      ] : []),
      ...trackerReviewEntries(button),
    ], { title: T("tracker.tools.label") });
  });

  document.addEventListener("click", (event) => {
    const button = event.target?.closest?.("[data-hub-tracker-pick]");
    if (!button || !cwTracker) return;
    openCardActions(button, (cwTracker.instances || []).map((row) => ({
      label: row.label || row.id,
      icon: row.id === cwTracker.instance ? "check" : "inventory_2",
      run: () => {
        if (row.id === cwTracker.instance) return;
        try { window.localStorage?.setItem(TRACKER_PICK_KEY, row.id); } catch {}
        invalidateLists();
        window.location.reload();
      },
    })), { title: T("tracker.instance.choose") });
  });
  const TRACKER_STATUSES = [["watching", "play_circle", "tracker.statuses.watching"], ["planned", "schedule", "tracker.statuses.planned"], ["completed", "task_alt", "tracker.statuses.completed"], ["on_hold", "pause_circle", "tracker.statuses.onHold"], ["dropped", "do_not_disturb_on", "tracker.statuses.dropped"]];
  const trackerStatus = (id) => TRACKER_STATUSES.find(([key]) => key === id) || null;

  const CW_LOGO = "/assets/img/CROSSWATCH.svg";
  const cwMark = () => `<img class="cw-cw-mark" src="${CW_LOGO}" alt="" aria-hidden="true">`;

  function trackerBadges(item) {
    const note = cwTracker ? item?.cw_note : null;
    if (!note) return "";
    const status = trackerStatus(note.status);
    const data = `data-note-key="${esc(note.key)}" data-note-title="${esc(note.title || titleOf(item))}" data-note-year="${esc(note.year || "")}" data-note-status="${esc(note.status || "")}"`;
    const icon = (kind, symbol, label, extra = "") => `<span class="cw-trk-icon material-symbols-rounded" data-trk-badge="${kind}" ${data}${extra} role="img" title="${esc(label)}" aria-label="${esc(label)}">${symbol}</span>`;
    const badge = status ? icon("status", status[1], `${T("tracker.tools.brand")} · ${T(status[2])}`, ` data-status="${esc(status[0])}"`) : "";
    const notes = note.notes ? icon("notes", "sticky_note_2", `${T("tracker.tools.brand")} · ${T("tracker.actions.myNotes")}`) : "";
    return badge || notes ? `<span class="cw-trk-badges">${badge}${notes}</span>` : "";
  }

  function trackerMetaLine(metaHtml, item) {
    const badges = trackerBadges(item);
    return badges ? `<span class="cw-trk-line">${metaHtml}${badges}</span>` : metaHtml;
  }

  document.addEventListener("click", (event) => {
    const badge = event.target?.closest?.("[data-trk-badge]");
    if (!badge || !cwTracker) return;
    event.preventDefault();
    event.stopPropagation();
    const { noteKey, noteTitle, noteYear, noteStatus } = badge.dataset;
    const item = { title: noteTitle, cw_note: { key: noteKey, title: noteTitle, year: Number(noteYear) || null, status: noteStatus || "" } };
    if (badge.dataset.trkBadge === "notes") return void openTrackerNotes(item, refreshActiveHub);
    if (!canWriteRecords()) return;
    openCardActions(badge, [
      ...TRACKER_STATUSES.map(([id, icon, key]) => ({ label: T(key), icon: noteStatus === id ? "check" : icon, run: () => void setTrackerStatus(item, id, refreshActiveHub) })),
      ...(noteStatus ? [{ label: T("tracker.filters.noStatus"), icon: "block", run: () => void setTrackerStatus(item, "", refreshActiveHub) }] : []),
    ], { title: noteTitle, subtitle: T("tracker.selection.setStatus") });
  }, true);

  async function setTrackerStatus(item, status, reload) {
    const note = item?.cw_note;
    if (!cwTracker || !note) return;
    const name = note.title || titleOf(item);
    try {
      await post("/api/tracker/notes/bulk", { provider_instance: cwTracker.instance, keys: [note.key], action: "status", status, defaults: { [note.key]: { title: note.title, year: note.year } } });
      note.status = status;
      toast(status ? T("tracker.toast.markedStatus", { name, status: T(trackerStatus(status)[2]) }) : T("tracker.toast.clearedStatus", { name }));
      invalidateLists();
      await reload?.();
    } catch (error) {
      toast(error?.message || T("common.status.failed"), true);
    }
  }

  function trackerEntries(item, anchor, reload) {
    const note = cwTracker ? item?.cw_note : null;
    if (!note || !canWriteRecords()) return [];
    const statusMenu = () => window.setTimeout(() => openCardActions(anchor, [
      ...TRACKER_STATUSES.map(([id, icon, key]) => ({ label: T(key), icon: note.status === id ? "check" : icon, run: () => void setTrackerStatus(item, id, reload) })),
      ...(note.status ? [{ label: T("tracker.filters.noStatus"), icon: "block", run: () => void setTrackerStatus(item, "", reload) }] : []),
    ], { title: note.title || titleOf(item), subtitle: T("tracker.selection.setStatus") }), 0);
    return [
      { section: T("tracker.tools.brand"), image: CW_LOGO },
      { label: T("tracker.selection.setStatus"), icon: "flag", run: statusMenu },
      { label: T("tracker.actions.myNotes"), icon: "sticky_note_2", run: () => void openTrackerNotes(item, reload) },
    ];
  }

  const withTrackerEntries = (entries, item, anchor, reload) => {
    const extra = trackerEntries(item, anchor, reload);
    if (!extra.length) return entries;
    const at = entries.findIndex((entry) => entry.danger);
    entries.splice(at < 0 ? entries.length : at, 0, ...extra);
    return entries;
  };

  let noteDialogState = null;

  function noteFieldControl(field, value) {
    const id = `profile-note-field-${field.id}`;
    const attrs = `id="${esc(id)}" data-note-field="${esc(field.id)}"`;
    if (field.type === "bool") return `<label class="cw-note-check is-wide"><input type="checkbox" ${attrs}${value ? " checked" : ""}><span>${esc(field.name)}</span></label>`;
    const current = value ?? "";
    const control = field.type === "choice"
      ? `<select ${attrs}><option value=""></option>${(field.choices || []).map((choice) => `<option value="${esc(choice)}"${choice === current ? " selected" : ""}>${esc(choice)}</option>`).join("")}</select>`
      : `<input ${attrs} type="${field.type === "number" ? "number" : field.type === "date" ? "date" : "text"}"${field.type === "number" ? ' step="any"' : field.type === "date" ? "" : ' maxlength="500"'} value="${esc(current)}">`;
    return `<label for="${esc(id)}"><span>${esc(field.name)}</span>${control}</label>`;
  }

  function noteDraft() {
    const dialog = $("#profile-note-dialog");
    const value = (name) => dialog?.querySelector(`[data-note-input="${name}"]`)?.value || "";
    const fields = {};
    dialog?.querySelectorAll("[data-note-field]").forEach((input) => { fields[input.dataset.noteField] = input.type === "checkbox" ? input.checked : input.value; });
    return { status: value("status"), started: value("started"), finished: value("finished"), notes: value("notes"), tags: value("tags").split(",").map((tag) => tag.trim()).filter(Boolean), fields };
  }

  async function openTrackerNotes(item, reload, draft = null) {
    const dialog = $("#profile-note-dialog");
    const body = $("#profile-note-body");
    const note = cwTracker ? item?.cw_note : null;
    if (!dialog || !body || !note) return;
    const instance = cwTracker.instance;
    $("#profile-note-error").textContent = "";
    $("#profile-note-title").textContent = note.title || titleOf(item);
    body.textContent = T("common.status.loading");
    noteDialogState = null;
    resetNoteDelete(true);
    if (!dialog.open && !window.CW?.MobileUI?.openDialog(dialog)) dialog.showModal();
    $("#profile-note-title")?.focus({ preventScroll: true });
    try {
      const data = await api(`/api/tracker/note?${new URLSearchParams({ key: note.key, provider_instance: instance })}`);
      const current = draft || data.note || {};
      const fields = Array.isArray(data.fields) ? data.fields : [];
      noteDialogState = { item, note, instance, reload, expected: data.note || null, fields };
      resetNoteDelete(!data.note);
      const statusOptions = [["", T("tracker.filters.noStatus")], ...TRACKER_STATUSES.map(([id, , key]) => [id, T(key)])]
        .map(([id, label]) => `<option value="${esc(id)}"${(current.status || "") === id ? " selected" : ""}>${esc(label)}</option>`).join("");
      body.innerHTML = `<label for="profile-note-status" class="is-wide"><span>${TH("tracker.ui.status")}</span><select id="profile-note-status" data-note-input="status">${statusOptions}</select></label>
        <label for="profile-note-started"><span>${TH("tracker.notes.started")}</span><input id="profile-note-started" type="date" data-note-input="started" value="${esc(current.started || "")}"></label>
        <label for="profile-note-finished"><span>${TH("tracker.notes.finished")}</span><input id="profile-note-finished" type="date" data-note-input="finished" value="${esc(current.finished || "")}"></label>
        <label for="profile-note-text" class="is-wide"><span>${TH("tracker.notes.notes")}</span><textarea id="profile-note-text" data-note-input="notes" maxlength="10000" rows="5">${esc(current.notes || "")}</textarea></label>
        <label for="profile-note-tags" class="is-wide"><span>${TH("tracker.notes.tags")}</span><input id="profile-note-tags" type="text" data-note-input="tags" maxlength="800" value="${esc((current.tags || []).join(", "))}"></label>
        ${fields.map((field) => noteFieldControl(field, (current.fields || {})[field.id])).join("")}
        <button type="button" class="cw-note-fields-link is-wide" data-note-fields><span class="material-symbols-rounded" aria-hidden="true">tune</span><span>${TH(fields.length ? "tracker.fields.manage" : "tracker.fields.addOwn")}</span></button>`;
    } catch (error) {
      body.textContent = error?.message || T("common.status.failed");
    }
  }

  async function saveTrackerNotes(event) {
    event.preventDefault();
    const dialog = $("#profile-note-dialog");
    const ctx = noteDialogState;
    if (!dialog || !ctx) return;
    const value = (name) => dialog.querySelector(`[data-note-input="${name}"]`)?.value || "";
    const fields = {};
    for (const field of ctx.fields) {
      const input = dialog.querySelector(`[data-note-field="${CSS.escape(field.id)}"]`);
      if (!input) continue;
      fields[field.id] = field.type === "bool" ? input.checked : input.value;
    }
    const save = dialog.querySelector("[data-note-save]");
    save.disabled = true;
    try {
      const status = value("status");
      await post("/api/tracker/note", {
        key: ctx.note.key,
        provider_instance: ctx.instance,
        title: ctx.note.title,
        year: ctx.note.year,
        status,
        started: value("started"),
        finished: value("finished"),
        notes: value("notes"),
        tags: value("tags").split(",").map((tag) => tag.trim()).filter(Boolean),
        fields,
        expected: ctx.expected,
      });
      ctx.note.status = status;
      dialog.close();
      toast(T("tracker.notes.saved", { title: ctx.note.title || titleOf(ctx.item) }));
      invalidateLists();
      await ctx.reload?.();
    } catch (error) {
      $("#profile-note-error").textContent = error?.message === "changed_since" ? T("tracker.notes.changedElsewhere") : error?.message || T("common.status.failed");
    } finally {
      save.disabled = false;
    }
  }

  let noteDeleteTimer = 0;
  function resetNoteDelete(hide) {
    const button = $("#profile-note-dialog [data-note-delete]");
    if (!button) return;
    window.clearTimeout(noteDeleteTimer);
    button.classList.remove("is-confirming");
    button.lastElementChild.textContent = T("common.actions.delete");
    if (hide !== undefined) button.hidden = !!hide;
  }

  async function deleteTrackerNotes() {
    const dialog = $("#profile-note-dialog");
    const ctx = noteDialogState;
    const button = dialog?.querySelector("[data-note-delete]");
    if (!ctx || !button) return;
    if (!button.classList.contains("is-confirming")) {
      button.classList.add("is-confirming");
      button.lastElementChild.textContent = T("tracker.notes.confirmDelete");
      noteDeleteTimer = window.setTimeout(() => resetNoteDelete(), 4000);
      return;
    }
    resetNoteDelete();
    button.disabled = true;
    try {
      await post("/api/tracker/note", { key: ctx.note.key, provider_instance: ctx.instance, title: ctx.note.title, year: ctx.note.year, status: "", started: "", finished: "", notes: "", tags: [], fields: {}, expected: ctx.expected });
      ctx.note.status = "";
      dialog.close();
      toast(T("tracker.notes.deleted", { title: ctx.note.title || titleOf(ctx.item) }));
      invalidateLists();
      await ctx.reload?.();
    } catch (error) {
      $("#profile-note-error").textContent = error?.message === "changed_since" ? T("tracker.notes.changedElsewhere") : error?.message || T("common.status.failed");
    } finally {
      button.disabled = false;
    }
  }

  let hubReviews = null;
  let hubReviewPage = null;
  const reviewDismissKey = (yearly, instance) => {
    const auth = window.CW?.AuthState?.read?.();
    const view = window.CW?.OverviewProfile;
    return `cw-${yearly ? "wrapped" : "month"}-dismissed:${JSON.stringify([auth?.user?.id || auth?.user?.username || auth?.role || "local", auth?.profileId || "", auth?.isAdmin ? view?.id || "" : "", instance])}`;
  };
  const dismissedReview = (yearly, instance) => {
    try { return window.localStorage?.getItem(reviewDismissKey(yearly, instance)) || ""; } catch { return ""; }
  };
  const reviewMonthName = (key) => {
    const [year, month] = String(key).split("-").map(Number);
    return year && month ? timelineFormatter({ month: "long", year: "numeric", timeZone: "UTC" })(Date.UTC(year, month - 1, 1) / 1000) : key;
  };
  const reviewIcon = (name, cls = "") => `<span class="material-symbols-rounded${cls ? ` ${cls}` : ""}" aria-hidden="true">${esc(name)}</span>`;
  const reviewCovers = (rows) => [...new Set((Array.isArray(rows) ? rows : []).map((row) => {
    const id = /^\d+$/.test(String(row?.tmdb || "")) ? String(row.tmdb) : "";
    const kind = row?.type === "movie" ? "movie" : "tv";
    const cached = /^https:\/\/image\.tmdb\.org\/t\/p\//.test(row?.poster || "") ? row.poster.replace(/\/t\/p\/[^/]+\//, "/t/p/w342/") : "";
    const chosen = id && new URLSearchParams((window.CW?.ArtChoice?.param?.(kind, id) || "").slice(1)).get("ov");
    return cached && !chosen ? cached : id ? poster({ type: row.type, ids: { tmdb: id }, title: row.title, year: row.year }, "w342") : "";
  }).filter(Boolean))].slice(0, 3);

  async function loadHubReviews() {
    if (!$("#profile-review")) return;
    try {
      hubReviews = await api("/api/profile/tracker-reviews", { viewCache: false });
    } catch {
      hubReviews = null;
    }
    renderHubReviews();
    if (hubReviews?.instance && (hubLinkAction?.month || hubLinkAction?.year)) {
      const { month, year } = hubLinkAction;
      hubLinkAction = null;
      if (year && /^\d{4}$/.test(year)) void openHubReview(true, year);
      else if (/^\d{4}-\d{2}$/.test(month)) void openHubReview(false, month);
    }
  }

  function renderHubReviews() {
    const host = $("#profile-review");
    if (!host) return;
    const data = hubReviews || {};
    const instance = String(data.instance || "");
    const month = instance && /^\d{4}-\d{2}$/.test(data.review_month || "") && data.review_month > dismissedReview(false, instance) ? data.review_month : "";
    const year = instance && /^\d{4}$/.test(data.wrapped?.year || "") && data.wrapped.year > dismissedReview(true, instance) ? data.wrapped.year : "";
    let html = "";
    if (year) {
      const posters = reviewCovers(data.wrapped.titles);
      html = `<div class="trk-wrapped-banner"><button type="button" class="trk-wrapped-entry" data-hub-wrapped="${esc(year)}"><span class="trk-wrapped-art" aria-hidden="true">${posters.map((url) => `<img src="${esc(url)}" alt="" loading="lazy" decoding="async">`).join("")}</span><span class="trk-wrapped-copy"><small>${TH("tracker.ui.presents")}</small><strong>${TH("tracker.ui.yourYear", { year })} <em>${TH("tracker.ui.wrapped")}</em></strong><span>${TH("tracker.ui.unwrapYear")} ${reviewIcon("arrow_forward")}</span></span>${reviewIcon("celebration", "trk-wrapped-spark")}</button><button type="button" class="trk-month-dismiss" data-hub-wrapped-dismiss="${esc(year)}" title="${TH("tracker.ui.dismissWrapped")}" aria-label="${TH("tracker.ui.dismissWrapped")}">${reviewIcon("close")}</button></div>`;
    } else if (month) {
      const reviewed = reviewCovers(data.month_titles);
      const recent = [...new Set(reviewed.length ? reviewed : (overviewPayload?.widgets?.recent_history?.items || []).map((item) => poster(item, "w342")).filter((src) => src && !src.includes("placeholder")))].slice(0, 3);
      html = `<div class="trk-month-banner"><button type="button" class="trk-month-entry" data-hub-month="${esc(month)}"><span class="trk-month-decoration" aria-hidden="true"></span><span class="trk-month-entry-art" aria-hidden="true">${recent.map((src) => `<img src="${esc(src)}" alt="" loading="lazy" decoding="async">`).join("")}</span><span class="trk-month-entry-copy"><small>${cwMark()}${TH("tracker.ui.monthInReview")}</small><strong>${esc(reviewMonthName(month))}</strong><span>${TH("tracker.ui.exploreMonth")}${reviewIcon("arrow_forward")}</span></span>${reviewIcon("auto_awesome", "trk-month-entry-spark")}</button><button type="button" class="trk-month-dismiss" data-hub-month-dismiss="${esc(month)}" title="${TH("tracker.ui.dismissMonth")}" aria-label="${TH("tracker.ui.dismissMonth")}">${reviewIcon("close")}</button></div>`;
    }
    host.hidden = !html;
    if (host.innerHTML !== html) host.innerHTML = html;
    const banner = host.querySelector(".trk-month-banner");
    if (banner) import("/assets/js/tracker-month-themes.js").then((module) => { if (banner.isConnected) module.paintTheme(banner, month, instance, true); }).catch(() => {});
  }

  function trackerReviewEntries(anchor) {
    const month = { label: T("tracker.month.open"), icon: "calendar_month", run: () => void openHubReview(false, "") };
    const year = { label: T("tracker.wrapped.open"), icon: "celebration", run: () => void openHubReview(true, "") };
    const choices = [cwTracker?.month_review ? month : null, cwTracker?.wrapped ? year : null].filter(Boolean);
    if (choices.length < 2) return choices;
    return [{ label: T("tracker.tools.reviews"), icon: "auto_awesome", run: () => window.setTimeout(() => openCardActions(anchor, choices, { title: T("tracker.tools.reviews") }), 0) }];
  }

  async function openHubReview(yearly, value, button) {
    const root = $(".cw-profile-shell");
    const instance = String(hubReviews?.instance || cwTracker?.instance || "");
    if (!root || !instance) return;
    if (button) button.disabled = true;
    try {
      await providerInstanceLabels.load();
      const label = providerInstanceLabels.get("CROSSWATCH", instance);
      const version = encodeURIComponent(hubAssetVersion || window.APP_VERSION || "1");
      const openMedia = (row) => openMediaItem({ type: row?.type === "movie" ? "movie" : "show", tmdb: String(row?.ids?.tmdb || ""), title: row?.title || "", year: row?.year || "" });
      const onClose = () => { hubReviewPage = null; };
      hubReviewPage?.close(false);
      if (yearly) {
        const { openWrapped } = await import(`/assets/js/tracker-wrapped.js?v=${version}`);
        hubReviewPage = openWrapped({ root, instance, label, year: value, openMedia, onClose });
      } else {
        const { openMonthReview } = await import(`/assets/js/tracker-month.js?v=${version}`);
        hubReviewPage = openMonthReview({ root, instance, label, month: value, returnLabel: T("profile.tabs.overview"), openMedia, onClose });
      }
    } catch {
      toast(T(yearly ? "tracker.wrapped.openFailed" : "tracker.month.openFailed"), true);
    } finally {
      if (button) button.disabled = false;
    }
  }

  function wireHubReviews() {
    const host = $("#profile-review");
    if (!host) return;
    host.addEventListener("click", (event) => {
      const dismiss = event.target?.closest?.("[data-hub-month-dismiss],[data-hub-wrapped-dismiss]");
      if (dismiss) {
        const yearly = dismiss.hasAttribute("data-hub-wrapped-dismiss");
        try { window.localStorage?.setItem(reviewDismissKey(yearly, hubReviews?.instance || ""), yearly ? dismiss.dataset.hubWrappedDismiss : dismiss.dataset.hubMonthDismiss); } catch {}
        renderHubReviews();
        return;
      }
      const entry = event.target?.closest?.("[data-hub-month],[data-hub-wrapped]");
      if (entry) void openHubReview(entry.hasAttribute("data-hub-wrapped"), entry.dataset.hubWrapped || entry.dataset.hubMonth || "", entry);
    });
    window.addEventListener("storage", (event) => {
      if (event.key === null || String(event.key || "").startsWith("cw-month-dismissed:") || String(event.key || "").startsWith("cw-wrapped-dismissed:")) renderHubReviews();
    });
    void loadHubReviews();
  }

  function ensureTrackerFilters(panelEl, key, values, onChange) {
    if (!panelEl) return;
    let status = panelEl.querySelector(`#profile-${key}-tracker-status`);
    let tag = panelEl.querySelector(`#profile-${key}-tracker-tag`);
    if (!status || !tag) {
      const rows = panelEl.querySelector(".cw-play-filterpanel");
      const controls = rows || panelEl.querySelector(".cw-hub-records-controls");
      if (!controls) return;
      const field = (name, label, aria) => {
        const wrap = document.createElement("label");
        wrap.className = rows ? "cw-play-filterrow" : "cw-hub-field";
        wrap.dataset.trackerField = name;
        wrap.hidden = true;
        wrap.innerHTML = `<span>${cwMark()}${TH(label)}</span><select id="profile-${esc(key)}-tracker-${name}" aria-label="${TH(aria)}"></select>`;
        wrap.querySelector("select").addEventListener("change", (event) => onChange(name, event.target.value));
        return wrap;
      };
      const statusField = field("status", "tracker.filters.status", "tracker.filters.byStatus");
      const tagField = field("tag", "tracker.filters.tag", "tracker.filters.byTag");
      const foot = rows?.querySelector(".cw-play-filterfoot");
      const last = rows ? null : [...controls.querySelectorAll(":scope > .cw-hub-field")].at(-1);
      if (foot) foot.before(statusField, tagField);
      else if (last) last.after(statusField, tagField);
      else controls.prepend(statusField, tagField);
      status = statusField.querySelector("select");
      tag = tagField.querySelector("select");
    }
    const tags = [...(cwTracker?.tags || [])];
    if (values.tag && !tags.includes(values.tag)) tags.push(values.tag);
    const statusHtml = [["", T("tracker.filters.allStatuses")], ...TRACKER_STATUSES.map(([id, , label]) => [id, T(label)]), ["none", T("tracker.filters.noStatus")]]
      .map(([id, label]) => `<option value="${esc(id)}">${esc(label)}</option>`).join("");
    const tagHtml = [`<option value="">${TH("tracker.filters.everyTag")}</option>`, ...tags.map((name) => `<option value="${esc(name)}">${esc(name)}</option>`)].join("");
    if (status.dataset.signature !== statusHtml) { status.innerHTML = statusHtml; status.dataset.signature = statusHtml; }
    if (tag.dataset.signature !== tagHtml) { tag.innerHTML = tagHtml; tag.dataset.signature = tagHtml; }
    status.value = values.status || "";
    tag.value = values.tag || "";
    status.closest("label").hidden = !cwTracker;
    tag.closest("label").hidden = !cwTracker || (!tags.length && !values.tag);
  }

  function wireTrackerNotes() {
    const dialog = $("#profile-note-dialog");
    if (!dialog) return;
    dialog.querySelector("form")?.addEventListener("submit", (event) => void saveTrackerNotes(event));
    dialog.querySelectorAll("[data-note-cancel]").forEach((button) => button.addEventListener("click", () => dialog.close()));
    dialog.querySelector("[data-note-delete]")?.addEventListener("click", () => void deleteTrackerNotes());
    dialog.addEventListener("close", () => { noteDialogState = null; resetNoteDelete(); });
    dialog.addEventListener("click", async (event) => {
      const ctx = noteDialogState;
      if (!event.target?.closest?.("[data-note-fields]") || !ctx) return;
      const version = encodeURIComponent(hubAssetVersion || window.APP_VERSION || "1");
      try {
        const tools = await import(`/assets/js/hub-tracker-tools.js?v=${version}`);
        tools.openTrackerFields({ instance: ctx.instance, fields: ctx.fields, toast, onSaved: () => openTrackerNotes(ctx.item, ctx.reload, noteDraft()) });
      } catch (error) {
        toast(error?.message || T("common.status.failed"), true);
      }
    });
  }

  async function hydrateRowMeta(host, items) {
    const meta = window.CW?.Meta;
    if (!host || typeof meta?.batch !== "function" || !items?.length || host.dataset.view !== "list") return;
    const token = (host.__cwRowMeta = (host.__cwRowMeta || 0) + 1);
    try {
      await meta.batch(items, "row");
    } catch {
      return;
    }
    if (token !== host.__cwRowMeta) return;
    const byKey = new Map(items.map((item) => [collectionMetaKey(item), item]).filter(([key]) => key));
    host.querySelectorAll(".cw-mrow-meta[data-mrow-meta]").forEach((node) => {
      const item = byKey.get(node.dataset.mrowMeta);
      const found = item ? meta.peek(item) : null;
      if (!found) return;
      const genres = collectionGenreText(item, found);
      rememberCollectionMeta(item, collectionIsoFmt(collectionReleaseIso(item, found)), genres);
      const text = [node.dataset.mrowBase, shortGenres(genres)].filter(Boolean).join(" · ");
      if (node.textContent !== text) node.textContent = text;
    });
    saveCollectionMetaCache();
  }

  const timelineImages = accountPage ? null : (() => {
    const MAX_ACTIVE = 6;
    const queue = new Set();
    const inflight = new Map();
    let scheduled = 0;

    const distance = (img) => {
      const rect = img.getBoundingClientRect();
      return Math.abs(rect.top + rect.height / 2 - window.innerHeight / 2);
    };

    function schedule() {
      if (!scheduled) scheduled = requestAnimationFrame(pump);
    }

    function finish(img) {
      if (!inflight.has(img)) return;
      clearTimeout(inflight.get(img));
      inflight.delete(img);
      schedule();
    }

    function start(img) {
      const src = img.dataset.src;
      delete img.dataset.src;
      if (!src) return;
      img.addEventListener("load", () => img.classList.add("is-loaded"));
      img.addEventListener("load", () => finish(img), { once: true });
      img.addEventListener("error", () => finish(img), { once: true });
      inflight.set(img, setTimeout(() => finish(img), 15000));
      img.src = src;
    }

    const observer = typeof IntersectionObserver === "function"
      ? new IntersectionObserver((entries) => {
        for (const entry of entries) {
          if (entry.isIntersecting) queue.add(entry.target);
          else queue.delete(entry.target);
        }
        schedule();
      }, { rootMargin: "240px 0px" })
      : null;

    function pump() {
      scheduled = 0;
      if (!queue.size || inflight.size >= MAX_ACTIVE) return;
      const ordered = [...queue].sort((a, b) => distance(a) - distance(b));
      for (const img of ordered) {
        if (inflight.size >= MAX_ACTIVE) break;
        queue.delete(img);
        observer?.unobserve(img);
        start(img);
      }
    }

    return {
      observe(root) {
        root?.querySelectorAll?.("img[data-src]").forEach((img) => {
          if (observer) observer.observe(img);
          else start(img);
        });
      },
      release(root) {
        if (!root) return;
        root.querySelectorAll("img").forEach((img) => {
          observer?.unobserve(img);
          queue.delete(img);
          if (inflight.has(img)) {
            clearTimeout(inflight.get(img));
            inflight.delete(img);
          }
        });
        schedule();
      },
    };
  })();

  function timelineKind(item) {
    const type = String(item?.type || "").toLowerCase();
    if (type === "episode") return ["play_circle", T("common.media.episode")];
    if (type === "season") return ["stacks", T("common.media.season")];
    if (type === "show" || type === "tv") return ["tv", T("common.media.show")];
    if (type === "anime") return ["animation", T("common.media.anime")];
    return ["movie", T("common.media.movie")];
  }

  function timelineCode(item) {
    const type = String(item?.type || "").toLowerCase();
    if (type === "episode") return episodeOf(item);
    if (type === "season" && item?.season != null) return `S${timelinePad(item.season)}`;
    return "";
  }

  function timelineSubtitle(item) {
    const type = String(item?.type || "").toLowerCase();
    const season = item?.season;
    const episode = item?.episode;
    if (type === "episode") return season != null && episode != null ? `${T("common.media.seasonN", { n: String(season) })} · ${T("common.media.episodeN", { n: String(episode) })}` : T("common.media.episode");
    if (type === "season") return season != null ? T("common.media.seasonN", { n: String(season) }) : T("common.media.season");
    if (type === "show" || type === "tv") return [yearOf(item), T("common.media.show")].filter(Boolean).join(" · ");
    if (type === "anime") return [yearOf(item), T("common.media.anime")].filter(Boolean).join(" · ");
    return [yearOf(item), T("common.media.movie")].filter(Boolean).join(" · ");
  }

  const providerInstanceLabels = (() => {
    let labels = null;
    let pending = null;
    const load = () => {
      if (!pending) {
        pending = fetch("/api/provider-instances", { credentials: "same-origin", cache: "no-store" })
          .then((res) => (res.ok ? res.json() : {}))
          .catch(() => ({}))
          .then((data) => {
            labels = new Map();
            for (const [provider, rows] of Object.entries(data && typeof data === "object" ? data : {})) {
              for (const row of Array.isArray(rows) ? rows : []) {
                if (row?.id) labels.set(`${String(provider).toUpperCase()}:${row.id}`, String(row.display_label || row.friendly_label || row.label || row.id));
              }
            }
            return labels;
          });
      }
      return pending;
    };
    const get = (provider, instance) => labels?.get(`${String(provider).toUpperCase()}:${instance}`) || (String(instance) === "default" ? T("common.labels.default") : window.CW?.ProviderMeta?.instanceLabel?.(provider, instance) || String(instance));
    return { load, get };
  })();

  function removalItem(entry) {
    const out = { key: entry.key };
    for (const field of ["type", "title", "year", "season", "episode"]) {
      if (entry[field] != null && entry[field] !== "") out[field] = entry[field];
    }
    const raw = entry.ids && typeof entry.ids === "object" ? entry.ids : {};
    const nested = raw.show_ids && typeof raw.show_ids === "object" ? raw.show_ids : {};
    const extra = entry.show_ids && typeof entry.show_ids === "object" ? entry.show_ids : {};
    const ids = Object.fromEntries(Object.entries(raw).filter(([, value]) => value != null && value !== "" && typeof value !== "object"));
    if (!Object.keys(ids).length && entry.type !== "episode" && entry.type !== "season") {
      for (const token of [entry.key, ...(Array.isArray(entry.aliases) ? entry.aliases : [])]) {
        const match = /^(tmdb|imdb|tvdb|trakt|simkl|mal|anilist|kitsu|anidb):([^\s#@|:]+)(?:#show)?$/i.exec(String(token || "").trim());
        if (match && !ids[match[1].toLowerCase()]) ids[match[1].toLowerCase()] = match[2];
      }
    }
    const showIds = { ...nested, ...extra };
    if (Object.keys(ids).length) out.ids = ids;
    if (Object.keys(showIds).length) out.show_ids = showIds;
    return out;
  }

  function removableEntry(entry) {
    const item = removalItem(entry);
    const hasIds = [item.ids, item.show_ids].some((ids) => ids && Object.values(ids).some((value) => value != null && value !== ""));
    if (!hasIds) return false;
    const type = String(entry.type || "").toLowerCase();
    if (type !== "episode" && type !== "season") return true;
    const season = Number(entry.season);
    if (!Number.isInteger(season) || season < 0) return false;
    const episode = Number(entry.episode);
    return type === "season" || (Number.isInteger(episode) && episode >= 1);
  }

  async function removalFetch(url, options = {}) {
    const res = await fetch(url, { cache: "no-store", credentials: "same-origin", ...options });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      const error = new Error((typeof data?.detail === "string" && data.detail) || data?.error || `HTTP ${res.status}`);
      error.status = res.status;
      throw error;
    }
    return data;
  }

  function removeInQuickAdd({ kind, entries, liveCheck = false, clearSelection, reload }) {
    const items = entries.filter(removableEntry);
    if (!items.length) return void toast(T("profile.remove.empty.nothingText"), true);
    if (typeof window.openManualWatchedModal !== "function") return;
    const accounts = new Map();
    if (liveCheck) {
      for (const ref of items.flatMap((entry) => timelineEndpoints(entry.present))) accounts.set(`${ref.provider}:${ref.instance}`, { provider: ref.provider, instance: ref.instance });
    }
    void window.openManualWatchedModal({ mode: "rows", rowsCtx: {
      state: { kind },
      source: "hub",
      operation: "remove",
      wholeTitles: true,
      sendScope: adminSendScope(),
      selectedRowsForSend: (operation = "add") => (operation === "remove" ? items : []),
      rowToSendItem: removalItem,
      fetchJSON: removalFetch,
      liveCheck: () => [...accounts.values()],
      clearSelection,
      loadState: reload,
    } });
  }

  function copyItemFor(kind) {
    return (entry) => {
      const { key, ...item } = removalItem(entry);
      if (["episode", "season"].includes(String(item.type || "").toLowerCase())) {
        for (const field of ["series_title", "series_year"]) if (entry[field] != null && entry[field] !== "") item[field] = entry[field];
        const show = String(entry.title || "").trim();
        if (kind !== "collection" && !item.series_title && show && !/^S\d+(E\d+)?$/i.test(show)) item.series_title = show;
      }
      const epoch = Number(entry.sort_epoch) || 0;
      if (kind === "history" && epoch > 0) item.watched_at = new Date(epoch * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
      if (kind === "ratings" && entry.rating != null && entry.rating !== "") item.rating = Number(entry.rating);
      return item;
    };
  }

  const fixableEntry = (kind, item) => !!ORIGIN_FEATURES[kind] && kind !== "playback" && item?.episodes_watched == null && !String(item?.key || "").startsWith("scrobble:");
  const fixTitles = (...rows) => [...new Set(rows.map((row) => String(row?.series_title || row?.show_title || row?.title || "").trim()).filter(Boolean))];

  function refreshPicked(selected, rows, fixed = [], before = null) {
    const fresh = new Map(rows.filter((entry) => entry?.key).map((entry) => [String(entry.key), entry]));
    const fixedKeys = fixed.map((entry) => String(entry?.key || "")).filter((key) => selected.has(key));
    const touched = [...selected.keys()].filter((key) => (before ? before.has(key) : fixedKeys.includes(key)));
    const slot = (entry) => `${entry?.season ?? ""}:${entry?.episode ?? ""}`;
    const open = new Set(touched.filter((key) => !fresh.has(key)).map((key) => slot(selected.get(key))));
    touched.forEach((key) => (fresh.has(key) ? selected.set(key, fresh.get(key)) : selected.delete(key)));
    if (before) for (const [key, entry] of fresh) if (!before.has(key) && !selected.has(key) && open.has(slot(entry))) { selected.set(key, entry); open.delete(slot(entry)); }
    return { entries: [...selected.values()], lost: open.size > 0 };
  }

  function copyInQuickAdd({ kind, entries, missing = "", straight = false, knows = () => false, clearSelection, reload, refresh = null, lookup = null, selected = null, sync = null }) {
    let items = entries.filter(removableEntry);
    if (!items.length) return void toast(T("profile.remove.empty.nothingText"), true);
    if (typeof window.openManualWatchedModal !== "function") return;
    const held = (entry, row) => (entry.present || []).some((ref) => String(ref.provider || "").toUpperCase() === String(row.provider || "").toUpperCase() && String(ref.instance || "default") === String(row.instance || "default"));
    let fix = null;
    const search = async (titles) => (await Promise.all(titles.map((title) => lookup(title)))).flat();
    const refreshRows = refresh ? async (fixed) => (items = (await refresh(fixed)).filter(removableEntry))
      : lookup && selected ? async (fixed) => {
        const current = fix;
        fix = null;
        const { entries: rows, lost } = refreshPicked(selected, await search(fixTitles(fixed[0], current?.corrected)), fixed, current?.before || null);
        sync?.();
        if (lost) toast(T("profile.fixMatch.leftCopy"), true);
        return (items = rows.filter(removableEntry));
      } : null;
    const sendItem = copyItemFor(kind);
    const picks = new Map();
    void window.openManualWatchedModal({ mode: "rows", rowsCtx: {
      state: { kind },
      operation: "add",
      source: "hub",
      sendScope: adminSendScope(),
      onlyMissing: true,
      dates: kind === "history",
      preselect: missing ? [missing] : null,
      skipWhere: straight && !!missing,
      missingCount: (row) => (knows(row) ? items.filter((entry) => !held(entry, row)).length : null),
      selectedRowsForSend: (operation = "add") => (operation === "add" ? items : []),
      rowToSendItem: (entry, target = null) => {
        const sent = sendItem(entry);
        const fixed = target?.provider ? picks.get(`${target.provider}:${target.instance || "default"}|${String(entry?.key || "")}`) : null;
        if (!fixed || !sent) return sent;
        const out = { ...sent };
        for (const field of ["type", "title", "year", "series_title", "show_title", "season", "episode", "ids", "show_ids"]) if (fixed[field] != null) out[field] = fixed[field];
        if (["episode", "season"].includes(String(out.type || "").toLowerCase())) {
          const showIds = fixed.show_ids && typeof fixed.show_ids === "object" ? fixed.show_ids : {};
          const own = Object.fromEntries(Object.entries(fixed.ids && typeof fixed.ids === "object" ? fixed.ids : {})
            .filter(([source, value]) => value != null && value !== "" && String(showIds[source] ?? "") !== String(value)));
          if (Object.keys(own).length) out.ids = own; else delete out.ids;
          const named = fixed.series_title || fixed.show_title || sent.series_title;
          if (named) out.series_title = named;
        }
        return out;
      },
      fetchJSON: removalFetch,
      clearSelection,
      fixMissing: ORIGIN_FEATURES[kind] && canWriteRecords() ? (entry, target, done, siblings = []) => {
        void openTargetFix(kind, entry, target, async () => { await reload?.(); await done?.(); }, (fixes) => fixes.forEach(([row, picked]) => picks.set(`${target.provider}:${target.instance || "default"}|${String(row?.key || "")}`, picked)), siblings);
      } : null,
      fixMatch: ORIGIN_FEATURES[kind] && canWriteRecords() && refreshRows ? (entry, refs, done) => {
        fix = null;
        void openFixMatch(kind, entry, refs, async () => { await reload?.(); await done?.(); }, async (corrected) => {
          fix = { corrected, before: null };
          if (!lookup) return;
          try {
            fix.before = new Set((await search(fixTitles(entry, corrected))).map((row) => String(row?.key || "")));
          } catch {}
        });
      } : null,
      canFixMatch: (entry) => fixableEntry(kind, entry),
      refreshRows,
      loadState: async () => {
        invalidateLists();
        hubSide()?.refresh();
        await reload?.();
      },
    } });
  }

  function createMonthBar(options) {
    const monthFmt = timelineFormatter({ month: "long", year: "numeric", timeZone: "UTC" });
    return window.CW.MonthBar.create({ ...options, monthLabel: (year, month) => monthFmt(Date.UTC(year, month - 1, 1) / 1000) });
  }

  const recordTools = new Map();
  const accountName = (ref) => {
    const name = visibleProviderLabel(ref.provider) || String(ref.provider || "");
    const instance = String(ref.instance || "default");
    return instance === "default" ? name : `${name} · ${providerInstanceLabels.get(ref.provider, instance)}`;
  };

  function sideRowHtml(tab, raw) {
    if (String(raw.key || "").startsWith("scrobble:")) {
      const source = timelineEndpoints([raw.source])[0] || null;
      const sinks = timelineEndpoints(raw.targets).filter((ref) => !source || `${ref.provider}:${ref.instance}` !== `${source.provider}:${source.instance}`);
      const arrow = `<span class="cw-route-arrow cw-hist-route-arrow" aria-hidden="true"></span>`;
      const to = sinks.length ? `${arrow}${providerChipStrip(sinks.map((ref) => timelineChipEntry(ref, "sink")), "cw-hist-provider")}` : `<span>${TH("profile.scrobble.notSent")}</span>`;
      return { route: true, html: `${source ? timelineProviderChip(source, "source") : ""}${to}` };
    }
    if (!["history", "ratings", "watchlist"].includes(tab)) return null;
    const action = canWriteRecords() && raw.coverage_comparable !== false && !!window.CW?.ItemActions;
    const chips = [
      ...timelineEndpoints(raw.present).map((ref) => timelineChipEntry(ref, "present", { action, rating: tab === "ratings" ? ref.rating : null })),
      ...timelineEndpoints(raw.missing).map((ref) => timelineChipEntry(ref, "missing", { action })),
      ...timelineEndpoints(raw.acknowledged).map((ref) => timelineChipEntry(ref, "acknowledged", { action })),
    ];
    return chips.length ? { html: providerChipStrip(chips, "cw-hist-provider") } : null;
  }

  const ORIGIN_FEATURES = { history: "history", ratings: "ratings", watchlist: "watchlist", collection: "collection", playback: "progress" };
  let originAccounts = null;

  async function loadOriginAccounts() {
    if (!canWriteRecords()) return;
    const key = profileCacheKey("origins");
    originAccounts = readCache(key);
    if (!originAccounts) {
      const data = await api("/api/editor/origin/accounts");
      originAccounts = data.accounts || {};
      writeCache(key, originAccounts);
    }
    hubSide()?.render();
  }

  function itemAccounts(tab, item) {
    if (String(item.key || "").startsWith("scrobble:") || tab === "scrobble") return timelineEndpoints([item.source, ...(Array.isArray(item.targets) ? item.targets : [])]);
    if (tab === "playback") return timelineEndpoints((Array.isArray(item.records) && item.records.length ? item.records : [item]).map((row) => ({ provider: row.provider, instance: row.instance_id || "default" })));
    return timelineEndpoints(tab === "collection" ? collectionSelectionEntry(item).present : item.present);
  }

  function originRefs(tab, item) {
    const fed = originAccounts?.[ORIGIN_FEATURES[tab]];
    if (!item || !Array.isArray(fed) || !canWriteRecords()) return [];
    const allowed = new Set(fed.map((ref) => `${ref.provider}:${ref.instance}`));
    return itemAccounts(tab, item).filter((ref) => allowed.has(`${ref.provider}:${ref.instance}`));
  }

  function originItem(item) {
    const raw = objectOf(item.ids);
    const scalar = (ids) => Object.fromEntries(Object.entries(objectOf(ids)).filter(([, value]) => value != null && value !== "" && typeof value !== "object"));
    const out = { type: String(item.type || item.media_type || ""), title: titleOf(item), ids: scalar(raw) };
    const showIds = { ...scalar(raw.show_ids), ...scalar(item.show_ids) };
    if (out.type === "anime_episode") out.type = "episode";
    if (Object.keys(showIds).length) out.show_ids = showIds;
    for (const field of ["year", "season", "episode", "series_title"]) if (item[field] != null && item[field] !== "") out[field] = item[field];
    return out;
  }

  let originSeq = 0;
  async function showOrigin(tab, item, ref) {
    const dialog = $("#profile-origin-dialog"), body = $("#profile-origin-body");
    if (!dialog || !body) return;
    const seq = ++originSeq;
    $("#profile-origin-sub").textContent = accountName(ref);
    body.textContent = T("editor.origin.looking");
    if (!dialog.open && !window.CW?.MobileUI?.openDialog(dialog)) dialog.showModal();
    $("#profile-origin-title")?.focus({ preventScroll: true });
    try {
      const [{ renderItemOrigin }, res] = await Promise.all([
        import(`/assets/js/editor/origin.js${hubAssetVersion ? `?v=${encodeURIComponent(hubAssetVersion)}` : ""}`),
        fetch("/api/editor/origin", { method: "POST", credentials: "same-origin", cache: "no-store", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ provider: ref.provider, instance: ref.instance, feature: ORIGIN_FEATURES[tab], original: originItem(item) }) }),
      ]);
      const data = await res.json().catch(() => null);
      if (seq !== originSeq) return;
      if (!res.ok || !data) throw new Error(typeof data?.detail === "string" ? data.detail : "");
      renderItemOrigin(body, data, { snapshot: ref.provider, instance: ref.instance });
    } catch (error) {
      if (seq === originSeq) body.textContent = error?.message || T("editor.origin.failed");
    }
  }

  function openOrigin(tab, item, anchor) {
    const refs = originRefs(tab, item);
    if (refs.length < 2) {
      if (refs.length) void showOrigin(tab, item, refs[0]);
      return;
    }
    window.setTimeout(() => openCardActions(anchor, refs.map((ref) => ({ label: accountName(ref), icon: "account_circle", run: () => void showOrigin(tab, item, ref) })), { title: T("editor.table.origin") }), 0);
  }

  const fixMatchError = (errors) => {
    const other = errors.find((error) => error?.message !== "not_found");
    toast(other ? other.message || T("common.status.failed") : T("profile.fixMatch.notFound"), true);
  };

  async function openFixMatch(kind, item, refs, reload, beforeSave = null) {
    const errors = [];
    for (const ref of refs) {
      try {
        return (await prepareFixMatch(kind, item, refs, reload, ref, beforeSave))();
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length) fixMatchError(errors);
  }

  async function openTargetFix(kind, item, target, reload, picked, siblings = []) {
    try {
      return (await prepareFixMatch(kind, item, [target], reload, target, null, picked, siblings))();
    } catch (error) {
      fixMatchError([error]);
    }
  }

  async function prepareFixMatch(kind, item, refs, reload, ref, beforeSave = null, picked = null, siblings = []) {
    const feature = ORIGIN_FEATURES[kind];
    const refKey = (row) => `${row.provider}:${row.instance || "default"}`;
    const original = originItem(item);
    const base = { provider: ref.provider, instance: ref.instance, feature, original };
    const found = picked ? { key: String(item?.key || "hub").slice(0, 1024), item: original, pairs: [] } : await post("/api/profile/fix-match", { ...base, action: "locate" });
    const reference = { provider: ref.provider, instance: ref.instance, pair_id: "", feature, key: found.key, original: found.item };
    const request = (action, extra = {}, options = {}) => api("/api/editor/mapping", { ...options, method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ ...reference, action, ...extra }) });
    const version = encodeURIComponent(hubAssetVersion || window.APP_VERSION || "1");
    if (!document.querySelector('link[href*="/assets/css/interactive-sync.css"]')) {
      const style = document.createElement("link");
      style.rel = "stylesheet";
      style.href = `/assets/css/interactive-sync.css?v=${version}`;
      document.head.append(style);
    }
    const { openMappingWorkspace } = await import(`/assets/js/interactive-sync-mapping.js?v=${version}`);
    const context = await request("catalogs");
    const pairs = Array.isArray(found.pairs) ? found.pairs : [];
    const pairName = (id) => {
      const pair = pairs.find((row) => row.id === id);
      return pair ? pair.name || `${accountName(pair.source)} → ${accountName(pair.target)}` : "";
    };
    const scopes = picked ? [{ id: "shared", label: T("profile.fixMatch.targetScope", { name: accountName(ref) }) }] : [{ id: "shared", label: T("editor.mapping.everySync") }, ...pairs.map((pair) => ({ id: pair.id, label: T("profile.fixMatch.onlyPair", { pair: pairName(pair.id) }) }))];
    return () => openMappingWorkspace({
      rows: [context.row], total: 1, standalone: true, staged: true, direct: true, onSaved() {}, onClose() {},
      accounts: {
        active: refKey(ref),
        items: refs.map((row) => ({ id: refKey(row), label: accountName(row), logo: providerLogo(row.provider) })),
        pick: async (id) => {
          const next = refs.find((row) => refKey(row) === id);
          if (!next) return null;
          try {
            return await prepareFixMatch(kind, item, refs, reload, next, beforeSave);
          } catch (error) {
            fixMatchError([error]);
            return null;
          }
        },
      },
      scope: "shared", scopes,
      scopeNote: (value) => (picked ? [T("profile.fixMatch.noteTarget", { name: accountName(ref) }), siblings.length ? T("profile.fixMatch.alsoEpisodes", { count: siblings.length }) : ""].filter(Boolean).join(" ") : value === "shared" ? T("profile.fixMatch.noteShared", { name: accountName(ref) }) : T("profile.fixMatch.notePair", { pair: pairName(value) })),
      mappingApi: {
        catalogs: async () => context,
        search: (_row, q, catalog, options) => request("search", { q, catalog }, options),
        episodes: (edits, options) => request("episodes", { item: edits[0].item }, options),
        parts: (_row, simklId, options) => request("parts", { simkl_id: simklId }, options),
        save: async (edits, scope) => {
          const prepared = await request("prepare", { item: edits[0].item });
          if (picked) {
            const edit = edits[0].item;
            const shift = (field) => Number(edit[field]) - Number(original[field]);
            const grouped = edit.type === "episode" && original.type === "episode" && edit.show_ids && Object.keys(edit.show_ids).length && shift("season") === 0 && Number.isFinite(shift("episode"));
            const showLevel = Object.fromEntries(Object.entries(edit).filter(([field]) => field !== "ids"));
            const more = grouped ? siblings.filter((row) => !shift("episode") || Number(row.season) === Number(original.season))
              .map((row) => ({ row, original: originItem(row), item: { ...showLevel, ids: {}, season: Number(row.season), episode: Number(row.episode) + shift("episode") } }))
              .filter(({ item: next }) => Number.isInteger(next.season) && next.season >= 0 && Number.isInteger(next.episode) && next.episode >= 1) : [];
            const result = await post("/api/profile/fix-match", { ...base, action: "save_target", item: prepared.item, more: more.map(({ original: from, item: to }) => ({ original: from, item: to })) });
            const saved = Array.isArray(result.pairs) ? result.pairs : [];
            picked([[item, prepared.item], ...more.map(({ row, item: to }) => [row, to])]);
            toast(saved.length ? T("profile.fixMatch.savedTarget", { pairs: saved.join(", ") }) : T("profile.fixMatch.savedCopyOnly", { name: accountName(ref) }));
            await reload?.();
            return prepared;
          }
          await beforeSave?.(prepared.item);
          const result = await post("/api/profile/fix-match", { ...base, action: "save", item: prepared.item, pair_id: scope && scope !== "shared" ? scope : "" });
          toast(T("profile.fixMatch.saved", { count: Number(result.count) || 1 }));
          invalidateLists();
          hubSide()?.refresh();
          await reload?.();
          return prepared;
        },
      },
    });
  }

  function fixMatchEntry(kind, item, reload) {
    if (!fixableEntry(kind, item) || !canWriteRecords()) return [];
    const refs = itemAccounts(kind, item);
    if (!refs.length) return [];
    return [{ label: T("profile.media.fixMatch"), icon: "compare_arrows", run: () => void openFixMatch(kind, item, refs, reload) }];
  }

  const FIX_PICK_KINDS = [["history", "history", "profile.history.title", "/api/profile/history"], ["watchlist", "bookmark", "common.media.watchlist", "/api/profile/watchlist"], ["ratings", "star", "profile.ratings.title", "/api/profile/ratings"]];
  const fixPick = { kind: "history", query: "", rows: [], status: "idle", seq: 0, timer: 0 };

  function fixPickRows() {
    if (fixPick.status === "loading") return `<p class="cw-tool-meta">${TH("profile.fixMatch.searching")}</p>`;
    if (fixPick.status === "failed") return `<p class="cw-tool-error">${TH("common.status.failed")}</p>`;
    if (fixPick.query.trim().length < 2) return `<p class="cw-tool-meta">${TH("profile.fixMatch.typeToSearch")}</p>`;
    if (!fixPick.rows.length) return `<p class="cw-tool-meta">${TH("profile.fixMatch.noResults")}</p>`;
    return `<ul class="cw-tool-rows is-boxed">${fixPick.rows.map((row, at) => {
      const type = String(row.type || row.media_type || "").toLowerCase();
      const sub = [type === "episode" ? episodeOf(row) : yearOf(row), itemAccounts(fixPick.kind, row).map(accountName).join(", ")].filter(Boolean).join(" · ");
      return `<li><button type="button" class="cw-tool-row cw-fix-pick" data-fix-pick="${at}"><span class="cw-tool-row-icon"><span class="material-symbols-rounded" aria-hidden="true">${type === "movie" ? "movie" : "tv"}</span></span><span class="cw-tool-row-copy"><b class="cw-tool-row-title">${esc(titleOf(row))}</b>${sub ? `<small>${esc(sub)}</small>` : ""}</span></button></li>`;
    }).join("")}</ul>`;
  }

  function renderFixPick(dialog) {
    const chips = FIX_PICK_KINDS.map(([kind, iconName, label]) => `<button type="button" class="cw-tool-chip${fixPick.kind === kind ? " active" : ""}" data-fix-kind="${kind}" aria-pressed="${fixPick.kind === kind}"><span class="material-symbols-rounded" aria-hidden="true">${iconName}</span>${TH(label)}</button>`).join("");
    const results = dialog.querySelector("[data-fix-results]");
    if (results) {
      dialog.querySelectorAll("[data-fix-kind]").forEach((chip) => {
        const on = chip.dataset.fixKind === fixPick.kind;
        chip.classList.toggle("active", on);
        chip.setAttribute("aria-pressed", String(on));
      });
      results.innerHTML = fixPickRows();
      return;
    }
    dialog.innerHTML = `<div class="cw-tool"><header class="cw-tool-head"><span class="cw-tool-icon"><span class="material-symbols-rounded" aria-hidden="true">link</span></span><span class="cw-tool-titles"><h2 id="profile-fix-pick-title" tabindex="-1">${TH("navigation.pages.fixMatch")}</h2><p>${TH("profile.fixMatch.pickIntro")}</p></span><button type="button" class="cw-tool-close" data-fix-close aria-label="${TH("common.actions.close")}" title="${TH("common.actions.close")}"><span class="material-symbols-rounded" aria-hidden="true">close</span></button></header><div class="cw-tool-body"><div class="cw-tool-chips">${chips}</div><label class="cw-tool-search"><span class="material-symbols-rounded" aria-hidden="true">search</span><input type="search" data-fix-query value="${esc(fixPick.query)}" placeholder="${TH("profile.fixMatch.search")}" aria-label="${TH("profile.fixMatch.search")}" autocomplete="off"></label><div data-fix-results aria-live="polite">${fixPickRows()}</div></div></div>`;
  }

  async function searchFixPick(dialog) {
    const seq = ++fixPick.seq;
    const query = fixPick.query.trim();
    if (query.length < 2) {
      Object.assign(fixPick, { rows: [], status: "idle" });
      return renderFixPick(dialog);
    }
    fixPick.status = "loading";
    renderFixPick(dialog);
    const endpoint = FIX_PICK_KINDS.find(([kind]) => kind === fixPick.kind)?.[3];
    try {
      const params = new URLSearchParams({ search: query, page: "1", page_size: "30" });
      const data = await api(`${endpoint}?${params.toString()}`);
      if (seq !== fixPick.seq) return;
      const rows = Array.isArray(data.items) ? data.items : [];
      Object.assign(fixPick, { status: "done", rows: rows.filter((row) => fixableEntry(fixPick.kind, row) && itemAccounts(fixPick.kind, row).length) });
    } catch {
      if (seq !== fixPick.seq) return;
      Object.assign(fixPick, { status: "failed", rows: [] });
    }
    renderFixPick(dialog);
  }

  function openFixMatchPicker() {
    if (accountPage || !canWriteRecords()) return;
    let dialog = document.getElementById("profile-fix-pick");
    if (!dialog) {
      dialog = document.createElement("dialog");
      dialog.id = "profile-fix-pick";
      dialog.className = "cw-hub-tool-dialog cw-fix-pick-dialog";
      dialog.setAttribute("aria-labelledby", "profile-fix-pick-title");
      document.body.append(dialog);
      dialog.addEventListener("click", (event) => {
        const target = event.target;
        if (target === dialog || target.closest("[data-fix-close]")) return void dialog.close();
        const chip = target.closest("[data-fix-kind]");
        if (chip && chip.dataset.fixKind !== fixPick.kind) {
          fixPick.kind = chip.dataset.fixKind;
          return void searchFixPick(dialog);
        }
        const pick = target.closest("[data-fix-pick]");
        const row = pick ? fixPick.rows[Number(pick.dataset.fixPick)] : null;
        if (!row) return;
        dialog.close();
        void openFixMatch(fixPick.kind, row, itemAccounts(fixPick.kind, row), () => refreshActiveHub());
      });
      dialog.addEventListener("input", (event) => {
        if (!event.target.matches("[data-fix-query]")) return;
        fixPick.query = event.target.value || "";
        clearTimeout(fixPick.timer);
        fixPick.timer = window.setTimeout(() => void searchFixPick(dialog), 250);
      });
    }
    renderFixPick(dialog);
    if (!dialog.open && !window.CW?.MobileUI?.openDialog?.(dialog)) dialog.showModal();
    dialog.querySelector("[data-fix-query]")?.focus();
  }

  if (!accountPage) {
    window.cwOpenFixMatchPicker = openFixMatchPicker;
    const params = new URLSearchParams(window.location.search);
    if (params.has("fix-match")) {
      params.delete("fix-match");
      window.history.replaceState(null, "", `${window.location.pathname}${params.size ? `?${params}` : ""}${window.location.hash}`);
      window.setTimeout(openFixMatchPicker, 0);
    }
  }

  const originEntry = (tab, item, anchor) => (originRefs(tab, item).length ? [{ label: T("editor.table.origin"), icon: "alt_route", run: () => openOrigin(tab, item, anchor) }] : []);

  let shelfEditorLoad = null;
  const hubAssetVersion = String(window.APP_VERSION || "") || (() => { try { return new URL(document.currentScript?.src || location.href).searchParams.get("v") || ""; } catch { return ""; } })();

  async function openShelfEditor(media) {
    shelfEditorLoad ||= window.CW?.ShelfEditor ? Promise.resolve() : new Promise((resolve, reject) => {
      const script = document.createElement("script");
      script.src = `/assets/js/shelf-editor.js${hubAssetVersion ? `?v=${encodeURIComponent(hubAssetVersion)}` : ""}`;
      script.onload = resolve;
      script.onerror = reject;
      document.head.appendChild(script);
    }).catch(() => { shelfEditorLoad = null; });
    await shelfEditorLoad;
    window.CW?.ShelfEditor?.open({ type: media.type === "movie" ? "movie" : "tv", id: media.tmdb, title: media.title, year: media.year || "", ids: { tmdb: media.tmdb }, canEdit: canWriteRecords() });
  }

  const REVIEW_SOURCES = { history: "synced", ratings: "ratings", watchlist: "watchlist" };

  async function reviewGaps({ kind, keys, endpoint = "", undo = false, reload }) {
    try {
      const result = await post(scopeUrl("/api/profile/history/acknowledge"), { source: REVIEW_SOURCES[kind], keys, ...(endpoint ? { endpoint } : {}), ...(undo ? { undo: true } : {}) });
      toast(T(undo ? "profile.review.undone" : "profile.review.done", { count: Number(result.count) || 0 }));
      invalidateLists();
      hubSide()?.refresh();
      await reload?.();
    } catch (error) {
      toast(error?.message || T("common.status.failed"), true);
    }
  }

  function reviewEntries(kind, item, { reload, only = "" } = {}) {
    if (!REVIEW_SOURCES[kind] || !item?.key || String(item.key).startsWith("scrobble:") || item.coverage_comparable === false || !canWriteRecords()) return [];
    const missing = timelineEndpoints(item.missing).filter((ref) => !only || `${ref.provider}:${ref.instance}` === only);
    const reviewed = timelineEndpoints(item.acknowledged);
    const names = (refs) => refs.map(accountName).join(", ");
    const logos = (refs) => refs.map((ref) => ({ src: providerLogo(ref.provider), name: accountName(ref) }));
    return [
      ...(missing.length ? [{ label: T("profile.review.markShort"), ariaLabel: T("profile.review.mark", { names: names(missing) }), logos: logos(missing), icon: "notifications_off", run: () => void reviewGaps({ kind, keys: [item.key], endpoint: only, reload }) }] : []),
      ...(reviewed.length ? [{ label: T("profile.review.unmarkShort"), ariaLabel: T("profile.review.unmark", { names: names(reviewed) }), logos: logos(reviewed), icon: "notifications_active", run: () => void reviewGaps({ kind, keys: [item.key], undo: true, reload }) }] : []),
    ];
  }

  function hubCardEntries(kind, item, card, options = {}) {
    const anchor = options.anchor || card?.querySelector(".cw-card-actions");
    const entries = hubCardBaseEntries(kind, item, card, options);
    const fix = [...(anchor ? fixMatchEntry(kind, item, options.reload) : []), ...reviewEntries(kind, item, options)];
    if (fix.length) {
      const at = entries.findIndex((entry) => entry.danger);
      entries.splice(at < 0 ? entries.length : at, 0, ...fix);
    }
    return withTrackerEntries(entries, item, anchor, options.reload);
  }

  function compareEntry(card) {
    return hubSide()?.canCompare?.(card) ? [{ label: T("profile.side.compare"), icon: "compare_arrows", run: () => hubSide()?.compare(card) }] : [];
  }

  function downloadEntry(item, onChanged) {
    const actions = window.CW?.ItemActions;
    if (!actions?.canDownload?.(item.type)) return [];
    const { season, episode } = item;
    const tmdb = String(item.show_ids?.tmdb || item.tmdb || item.ids?.tmdb || "");
    const media = { type: item.type === "movie" ? "movie" : "show", title: item.title, year: item.year || "", ids: { tmdb }, tmdb };
    const openTab = () => void openMediaItem(media, null, season == null ? {} : { season, ...(episode == null ? {} : { episode }) });
    const update = actions.downloadHeld?.(media).then((held) => held && { label: held.label, icon: held.icon, ...(held.state === "available" ? { run: openTab } : {}) });
    return [{ label: T("library.downloads.action"), icon: "download", update, run: () => void actions.openHistory({ item, action: "download", direct: true, onChanged }) }];
  }

  function hubCardBaseEntries(kind, item, card, { reload, manage = null, anchor = null } = {}) {
    const media = posterItems.get(card?.querySelector("[data-profile-poster-key]")?.dataset.profilePosterKey || "");
    const entries = [{ label: T("profile.cards.viewDetails"), icon: "info", run: () => openCardDetails(card) }, ...compareEntry(card)];
    const actions = canWriteRecords() && window.CW?.ItemActions?.canWrite?.() ? window.CW.ItemActions : null;
    if (!actions?.openHistory || !item || !media) return entries;
    if (!media.tmdb) {
      if (manage) entries.push({ label: T("profile.cards.manageProviders"), icon: "edit", run: manage });
      return entries;
    }
    const title = { type: media.type, title: media.title, year: media.year || "", ids: { tmdb: media.tmdb }, tmdb: media.tmdb };
    const season = media.type === "show" && item.season != null ? Number(item.season) : null;
    const episode = season != null && item.episode != null ? Number(item.episode) : null;
    const part = season == null ? title : { ...title, type: episode == null ? "season" : "episode", season, ...(episode == null ? {} : { episode }), show_ids: { tmdb: media.tmdb } };
    const quick = (options, target = part) => () => void actions.openHistory({ item: target, itemAccounts: itemAccounts(kind, item), onChanged: reload, ...options });
    const rating = kind === "ratings" ? item.rating : item.user_rating ?? null;
    const missing = item.coverage_comparable === false ? [] : timelineEndpoints(item.missing);
    const dated = part.type === "movie" || part.type === "episode" ? epochOf(item.sort_epoch) : 0;
    const watch = { label: T(kind === "history" || kind === "scrobble" ? "tracker.actions.logRewatch" : "profile.cards.addWatch"), icon: kind === "history" || kind === "scrobble" ? "replay" : "add_circle", run: quick({ action: "history", direct: true }) };
    const rate = { label: T(rating != null ? "tracker.actions.editRating" : "tracker.actions.rate"), icon: rating != null ? "edit" : "star", run: quick({ mode: "rate", rating }) };
    const list = { label: T("profile.side.addWatchlist"), icon: "bookmark_add", run: quick({ action: "watchlist", direct: true }, title) };
    const fill = (options) => (missing.length ? [{ label: T("profile.cards.addMissing"), icon: "library_add", run: quick({ direct: true, accounts: missing, ...options }) }] : []);
    const origin = anchor ? originEntry(kind, item, anchor) : [];
    const remove = (removeKind, label, target = part) => ({ label: T(label), icon: "delete", danger: true, run: quick({ mode: "remove", removeKind }, target) });
    if ((kind === "history" || kind === "scrobble") && item.episodes_watched != null) entries.push(list, { label: T("profile.media.manageWatches"), icon: "history", run: quick({ action: "history", start: "details" }, title) });
    else if (kind === "history") entries.push(watch, rate, list, ...fill({ action: "history", sameEpoch: dated }), ...(media.type === "show" ? [{ label: T("profile.media.manageWatches"), icon: "history", run: quick({ action: "history", start: "details" }, title) }] : []), ...origin, remove("history", "profile.cards.removeWatches"));
    else if (kind === "ratings") entries.push(rate, watch, list, ...fill({ mode: "rate", rating }), ...origin, remove("rating", "profile.cards.removeRating"));
    else if (kind === "watchlist") entries.push(watch, rate, ...fill({ action: "watchlist" }), ...origin, remove("watchlist", "profile.cards.removeWatchlist", title));
    else if (kind === "collection") {
      const shelf = window.CW?.Shelf?.peek?.(media.type === "movie" ? "movie" : "tv", media.tmdb);
      entries.push(watch, rate, list, { label: T(shelf ? "tracker.actions.editShelf" : "tracker.actions.addShelf"), icon: "shelves", run: () => void openShelfEditor(media) });
      if (!item.shelf_only) entries.push({ label: T("profile.cards.addOther"), icon: "library_add", run: quick({ action: "collection", direct: true, itemAccounts: [], pickAccounts: true }, title) }, ...origin, remove("collection", "profile.cards.removeCollection", title));
    } else if (kind === "scrobble") entries.push(watch, rate);
    const last = entries.findIndex((entry) => entry.danger);
    entries.splice(last < 0 ? entries.length : last, 0, ...downloadEntry(part, reload));
    return entries;
  }

  function createTimelinePanel(cfg) {
    const sourceKeys = Object.keys(cfg.sources);
    const panel = () => $(`#profile-panel-${cfg.key}`);
    const q = (suffix) => $(`#profile-${cfg.key}-${suffix}`);
    const prefs = (() => {
      try {
        const raw = JSON.parse(window.localStorage?.getItem(cfg.prefsKey) || "{}");
        return raw && typeof raw === "object" ? raw : {};
      } catch {
        return {};
      }
    })();
    const state = {
      loaded: false,
      seq: 0,
      source: sourceKeys.includes(prefs.source) ? prefs.source : sourceKeys[0],
      type: "all",
      provider: "",
      coverage: "all",
      missing: "",
      download: "",
      sort: "recent",
      rating: "",
      search: "",
      trackerStatus: "",
      trackerTag: "",
      endpoints: [],
      stats: {},
      counts: {},
      page: 1,
      pageSize: TIMELINE_PAGE_SIZES.includes(Number(prefs.pageSize)) ? Number(prefs.pageSize) : 48,
      pageCount: 1,
      view: prefs.view === "list" ? "list" : "grid",
      zoom: Number.isInteger(prefs.zoom) && prefs.zoom >= 0 && prefs.zoom < TIMELINE_ZOOM_STEPS.length ? prefs.zoom : 0,
      timeline: prefs.timeline === true,
      showScores: prefs.showScores === true,
      months: [],
      items: [],
      total: 0,
      selected: new Map(),
      removingLog: false,
    };
    setupResponsivePaging(state, prefs);
    const STATE_FIELDS = ["source", "type", "provider", "coverage", "missing", "download", "sort", "rating", "search", "trackerStatus", "trackerTag", "page"];
    let scoresSignature = "";
    const downloads = { kinds: [], servers: [], known: false, run: 0, timer: 0 };
    const downloadApps = () => window.CW.ItemActions.notOnText(downloads.kinds);
    const downloadsUnread = () => downloads.servers.filter((row) => row.error).map((row) => row.label).join(", ");

    const downloadLabel = (item) => window.CW?.ItemActions?.downloadLabel?.(item) || "";

    async function readDownloads(force = false, wait = 600) {
      if (!cfg.downloads) return;
      const run = ++downloads.run;
      clearTimeout(downloads.timer);
      const kinds = await window.CW?.ItemActions?.downloadTypes?.() || [];
      if (run !== downloads.run) return;
      downloads.kinds = kinds;
      downloads.known = true;
      if (!kinds.length) downloads.servers = [];
      if (!kinds.length && state.download) return setCoverage("all");
      renderCoverage();
      syncSelection();
      if (!kinds.length) return;
      const data = await (force ? post("/api/requests/library/refresh") : api("/api/requests/library")).catch(() => null);
      if (run !== downloads.run || !data) return;
      const before = new Map(downloads.servers.map((row) => [row.server, row]));
      downloads.servers = Array.isArray(data.servers) ? data.servers : [];
      const fresh = downloads.servers.some((row) => before.has(row.server) && before.get(row.server).checked_at !== row.checked_at);
      if (downloads.servers.some((row) => row.refreshing)) {
        downloads.timer = setTimeout(() => { if (panel()?.classList.contains("active")) void readDownloads(false, 2000); }, wait);
      }
      if (fresh) {
        invalidateLists();
        await load({ quiet: true });
      } else {
        hubSide()?.listChanged(cfg.key, "", state.source);
        if (state.download && !state.items.length && state.loaded) paintItems();
      }
    }

    function emptyList() {
      if (!state.download) return empty(meta().empty, EMPTY_ICONS[state.source] || EMPTY_ICONS[cfg.key] || "inbox");
      const unread = downloadsUnread();
      if (unread) return empty(T("library.downloads.unread", { name: unread }), "cloud_off");
      if (!downloads.known || downloads.servers.some((row) => row.refreshing && !row.checked_at)) return empty(T("library.downloads.reading"), "hourglass_empty");
      return empty(T(downloads.kinds.length > 1 ? "library.downloads.allOnBoth" : "library.downloads.allOn", { name: downloads.kinds[0] === "movie" ? "Radarr" : "Sonarr" }), "download_done");
    }

    async function downloadSelected() {
      if (!selectable() || !downloads.kinds.length || !state.selected.size) return;
      try {
        const tools = await import(`/assets/js/bulk-download.js?v=${encodeURIComponent(hubAssetVersion || window.APP_VERSION || "1")}`);
        tools.openBulkDownload({
          entries: [...state.selected.values()],
          onDone: () => {
            state.selected.clear();
            syncSelection();
            invalidateLists();
            hubSide()?.refresh();
            return load({ quiet: true });
          },
        });
      } catch (error) {
        toast(error?.message || T("common.status.failed"), true);
      }
    }

    const meta = () => cfg.sources[state.source];
    const count = (value) => numberFmt.format(Number(value) || 0);
    const noun = (value) => T(`profile.nouns.${meta().noun}`, { count: Number(value) || 0 });
    const dated = () => state.sort === "recent" || state.sort === "oldest";
    const showGroups = () => cfg.key === "history" && ["show", "movie_show"].includes(state.type);
    const editable = (item) => !!cfg.selectable && canWriteRecords() && (!showGroups() || item?.type === "movie");
    const selectable = () => editable();
    const selectionKey = (item) => String(item?.key || "");
    const selectionEntry = selectionFields;
    bulkSelections.set(`profile-${cfg.key}-bulk`, { entries: () => [...state.selected.values()], reload: () => load({ quiet: true }) });
    const copyable = () => selectable() && !!meta().coverage && !!meta().removeKind;
    let picked = "";
    const pickSig = () => {
      const params = baseParams();
      params.delete("page");
      params.delete("page_size");
      return `${params}|${state.selected.size}`;
    };
    recordSelectAll.set(cfg.key, { total: () => state.total, selected: () => state.selected.size, all: () => picked === pickSig(), ready: () => copyable() && state.total > 0, searching: () => !!state.search.trim(), run: () => selectResults("all"), clear: () => selectResults("none") });

    function savePrefs() {
      try {
        window.localStorage?.setItem(cfg.prefsKey, JSON.stringify(heldPrefs({ source: state.source, type: state.type, sort: state.sort, trackerStatus: state.trackerStatus, trackerTag: state.trackerTag, view: state.view, pageSize: state.desktopPageSize, mobilePageSize: state.mobilePageSize, zoom: state.zoom, showScores: state.showScores, timeline: state.timeline }, state.linkHeld)));
      } catch {}
    }

    const itemActions = (item) => (editable(item) && !!meta().removeKind && meta().mode !== "route" && window.CW?.ItemActions ? window.CW.ItemActions : null);

    function detail(item) {
      const mode = meta().mode;
      return mode === "route" ? timelineRoute(item) : timelineCoverage(item, mode === "ratings", !!itemActions(item));
    }

    function openItemActions(node, card = node.closest("[data-timeline-key]")) {
      const item = card ? state.items.find((row) => selectionKey(row) === card.dataset.timelineKey) : null;
      const actions = itemActions(item);
      if (!actions || !item) return;
      const feature = meta().removeKind;
      const [provider, ...instance] = String(node.dataset.iaRef || "").split(":");
      const entry = { ...selectionEntry(item), tmdb: item.tmdb };
      const tmdb = String(item.ids?.tmdb || item.tmdb || "");
      const reload = () => {
        invalidateLists();
        hubSide()?.refresh();
        return load({ quiet: true });
      };
      const movie = String(item.type || "").toLowerCase() === "movie";
      void actions.openMenu({
        anchor: node.hidden ? node.closest(".cw-provider-strip")?.querySelector("[data-provider-overflow]") || node : node,
        feature,
        item: entry,
        refs: { present: timelineEndpoints(item.present), missing: timelineEndpoints([...(item.missing || []), ...(item.acknowledged || [])]) },
        focus: node.dataset.iaRef ? { provider, instance: instance.join(":") || "default" } : null,
        rating: item.rating,
        epoch: feature === "history" ? epochOf(item.sort_epoch) : 0,
        scope: () => [card],
        onChanged: reload,
        openHistory: feature === "history" && movie && tmdb
          ? () => actions.openHistory({ item: entry, start: "details", itemAccounts: timelineEndpoints(item.present), poster: `/art/tmdb/movie/${encodeURIComponent(tmdb)}?fallback=2&size=w342${window.CW?.ArtChoice?.param?.("movie", tmdb) || ""}`, onChanged: reload })
          : null,
        openDetails: card.querySelector("[data-profile-poster-key]") ? () => openCardDetails(card) : null,
      });
    }

    function badge(item) {
      const mode = meta().mode;
      if (mode === "route") {
        const [icon, label] = timelineMethod(item);
        return `<span class="cw-hist-badge"><span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span>${esc(label)}</span>`;
      }
      const score = mode === "ratings" ? item?.rating : item?.user_rating;
      if (score != null) {
        return `<span class="cw-media-card-score" title="${esc(T("tracker.detail.ratedOutOf", { value: String(score) }))}"><span>${esc(score)}</span></span>`;
      }
      return "";
    }

    function selectBox(key) {
      const checked = state.selected.has(key) ? " checked" : "";
      return `<label class="cw-tl-select" title="${TH("common.selection.select")}"><input type="checkbox" data-timeline-select-item="${esc(key)}"${checked} aria-label="${TH("common.selection.select")}"><span class="material-symbols-rounded" aria-hidden="true">check</span></label>`;
    }

    const showProgress = new Map();
    let progressQueue = [];
    let progressActive = 0;
    const showTmdb = (item) => (showGroups() && cwTracker && item?.type === "show" ? String(item.tmdb || item.ids?.tmdb || "") : "");
    const progressKey = (tmdb) => `${cwTracker?.instance || ""}|${tmdb}`;
    const progressOf = (item) => {
      const tmdb = showTmdb(item);
      const data = tmdb ? showProgress.get(progressKey(tmdb)) : null;
      return data?.available && Number(data.total) > 0 ? data : null;
    };
    const progressCode = (pair) => `S${String(pair.season).padStart(2, "0")}E${String(pair.episode).padStart(2, "0")}`;

    function progressNext(data) {
      if (data.next) return `${T("tracker.ui.nextUp")} ${progressCode(data.next)}`;
      if (data.completed) return T("tracker.statuses.completed");
      if (data.next_air?.date) return T("tracker.ui.airs", { date: timelineFormatter({ day: "numeric", month: "short" })(Date.parse(data.next_air.date) / 1000) });
      return T("tracker.list.upToDate");
    }

    function progressCell(data) {
      const pct = Math.min(100, Math.round((Number(data.watched) / Number(data.total)) * 100));
      return `${mediaRowLabel(T("tracker.ui.progress"))}<strong>${esc(numberFmt.format(Number(data.watched) || 0))}/${esc(numberFmt.format(Number(data.total) || 0))}</strong><span class="cw-play-meter" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${pct}" aria-label="${TH("tracker.list.episodesWatched")}"><i style="width:${pct}%"></i></span>`;
    }

    function patchShowProgress(tmdb) {
      const data = showProgress.get(progressKey(tmdb));
      if (!data?.available || !(Number(data.total) > 0)) return;
      const pct = Math.min(100, Math.round((Number(data.watched) / Number(data.total)) * 100));
      q("list")?.querySelectorAll(`[data-show-tmdb="${CSS.escape(tmdb)}"]`).forEach((node) => {
        const next = node.querySelector("[data-show-next]");
        if (next) next.textContent = node.matches(".cw-hist-card") ? `${numberFmt.format(Number(data.watched) || 0)}/${numberFmt.format(Number(data.total) || 0)} · ${progressNext(data)}` : progressNext(data);
        const cell = node.querySelector(":scope > .cw-hist-cell--type");
        if (!cell) return;
        cell.classList.add("cw-play-cell--progress");
        cell.innerHTML = progressCell(data);
        node.classList.add("has-progress");
        node.style.setProperty("--cw-mrow-progress", `${pct}%`);
      });
    }

    async function pumpShowProgress() {
      const tmdb = progressQueue.shift();
      if (!tmdb || !cwTracker) return;
      progressActive += 1;
      const key = progressKey(tmdb);
      try {
        showProgress.set(key, await api(`/api/tracker/show-progress?${new URLSearchParams({ provider_instance: cwTracker.instance, tmdb })}`, { viewCache: false }));
      } catch {
        showProgress.set(key, { available: false });
      } finally {
        progressActive -= 1;
        patchShowProgress(tmdb);
        if (progressQueue.length) void pumpShowProgress();
      }
    }

    function queueShowProgress() {
      const wanted = [...new Set(state.items.map(showTmdb).filter((tmdb) => tmdb && !showProgress.has(progressKey(tmdb))))];
      progressQueue = wanted.concat(progressQueue.filter((tmdb) => !wanted.includes(tmdb)));
      while (progressActive < 3 && progressQueue.length) void pumpShowProgress();
    }

    function card(item, timeFmt) {
      const posterKey = storePosterItem(item);
      const epoch = epochOf(item?.sort_epoch);
      const title = titleOf(item);
      const code = timelineCode(item);
      const art = `${coversPerRow() > 2 ? coverArt(item) : timelineArt(item)}
          ${badge(item)}
          ${epoch ? `<span class="cw-hist-time">${rewatchStamp(item)}${timeFmt(epoch)}</span>` : ""}
          ${code ? `<span class="cw-hist-episode">${esc(code)}</span>` : ""}`;
      const tmdb = showTmdb(item);
      const progress = progressOf(item);
      const metaText = `<span class="cw-hist-meta">${esc([timelineSubtitle(item), showGroupNote(item)].filter(Boolean).join(" · "))}</span>`;
      const info = `<strong class="cw-hist-name">${esc(title)}</strong>
          ${downloadLabel(item) ? `<span class="cw-trk-line">${metaText}${trackerBadges(item)}${downloadLabel(item)}</span>` : trackerMetaLine(metaText, item)}
          ${tmdb ? `<span class="cw-hist-meta cw-show-next" data-show-next>${progress ? esc(`${numberFmt.format(Number(progress.watched) || 0)}/${numberFmt.format(Number(progress.total) || 0)} · ${progressNext(progress)}`) : ""}</span>` : ""}
          ${detail(item)}`;
      const key = selectionKey(item);
      if (key) {
        return `<article class="cw-hist-card cw-tl-card${state.selected.has(key) ? " is-selected" : ""}" data-timeline-key="${esc(key)}"${tmdb ? ` data-show-tmdb="${esc(tmdb)}"` : ""}>
          <button class="cw-hist-art cw-tl-open" type="button" data-profile-poster-key="${esc(posterKey)}" aria-label="Show details for ${esc(title)}">${art}</button>
          ${selectable() ? selectBox(key) : ""}
          <span class="cw-hist-info">${info}</span>
        </article>`;
      }
      return `<button class="cw-hist-card" type="button" data-profile-poster-key="${esc(posterKey)}" aria-label="Show details for ${esc(title)}">
        <span class="cw-hist-art">${art}</span>
        <span class="cw-hist-info">${info}</span>
      </button>`;
    }

    function whenLabel() {
      const mode = meta().mode;
      return T(mode === "ratings" ? "profile.rows.rated" : mode === "route" ? "profile.rows.scrobbled" : "profile.rows.watched");
    }

    function row(item, timeFmt) {
      const posterKey = storePosterItem(item);
      const epoch = epochOf(item?.sort_epoch);
      const title = titleOf(item);
      const code = timelineCode(item);
      const key = selectionKey(item);
      const mode = meta().mode;
      const score = mode === "ratings" ? item?.rating : item?.user_rating;
      const note = showGroupNote(item);
      const tmdb = showTmdb(item);
      const progress = progressOf(item);
      const pct = progress ? Math.min(100, Math.round((Number(progress.watched) / Number(progress.total)) * 100)) : 0;
      const titleCell = `${key && selectable() ? selectBox(key) : ""}<span class="cw-tl-title-stack"><span class="cw-tl-title-line"><strong>${esc(title)}</strong>${code ? `<span class="cw-collection-pill">${esc(code)}</span>` : ""}${trackerBadges(item)}${downloadLabel(item)}</span>${mediaRowMeta(item, mode === "route" ? timelineMethod(item)[1] : "")}${note ? `<span class="cw-mrow-note">${esc(note)}</span>` : ""}${tmdb ? `<span class="cw-mrow-note cw-show-next" data-show-next>${progress ? esc(progressNext(progress)) : ""}</span>` : ""}</span>`;
      const cells = `<span class="cw-hist-cell cw-hist-cell--when">${epoch ? `${mediaRowLabel(whenLabel())}<strong>${rewatchStamp(item)}${timeFmt(epoch)}</strong><small>${esc(relTime(epoch))}</small>` : ""}</span>
        <span class="cw-hist-cell cw-hist-cell--type${progress ? " cw-play-cell--progress" : ""}">${progress ? progressCell(progress) : score != null ? `${mediaRowLabel(T("profile.rows.rating"))}${mediaRowRating(score)}` : ""}</span>
        <span class="cw-hist-cell cw-hist-cell--where">${mediaRowLabel(T("profile.rows.on"))}${detail(item)}</span>`;
      const tag = key ? "article" : "button";
      const attrs = key
        ? `class="cw-hist-row cw-tl-row cw-mrow${progress ? " has-progress" : ""}${state.selected.has(key) ? " is-selected" : ""}" data-timeline-key="${esc(key)}"${tmdb ? ` data-show-tmdb="${esc(tmdb)}"` : ""}${progress ? ` style="--cw-mrow-progress:${pct}%"` : ""}`
        : `class="cw-hist-row cw-mrow" type="button" data-profile-poster-key="${esc(posterKey)}" aria-label="Show details for ${esc(title)}"`;
      const art = key
        ? `<button class="cw-hist-cell cw-hist-cell--art cw-tl-open" type="button" data-profile-poster-key="${esc(posterKey)}" aria-label="Show details for ${esc(title)}">${mediaRowPoster(item)}</button>`
        : `<span class="cw-hist-cell cw-hist-cell--art">${mediaRowPoster(item)}</span>`;
      return `<${tag} ${attrs}>
          ${mediaRowBackdrop(item)}
          ${art}
          <span class="cw-hist-cell cw-hist-cell--title">${titleCell}</span>
          ${cells}
        </${tag}>`;
    }

    function syncSelection() {
      if (!cfg.selectable) return;
      const list = q("list");
      list?.querySelectorAll("article[data-timeline-key]").forEach((node) => {
        const on = state.selected.has(node.dataset.timelineKey);
        node.classList.toggle("is-selected", on);
        const box = node.querySelector("[data-timeline-select-item]");
        if (box) box.checked = on;
      });
      list?.classList.toggle("has-selection", state.selected.size > 0);
      panel()?.dispatchEvent(new CustomEvent("cw:records-selection"));
      const bar = q("bulk");
      if (!bar) return;
      const remove = bar.querySelector("[data-timeline-remove]");
      if (remove) remove.disabled = state.removingLog;
      const copy = bar.querySelector("[data-timeline-copy]");
      if (copy) copy.hidden = !copyable();
      const download = bar.querySelector("[data-timeline-download]");
      if (download) download.hidden = !downloads.kinds.length || !selectable();
      const review = bar.querySelector("[data-timeline-review]");
      if (review) {
        const undo = state.coverage === "acknowledged";
        review.hidden = !copyable() || !(undo || state.missing);
        review.querySelector(".material-symbols-rounded").textContent = undo ? "notifications_active" : "notifications_off";
        review.querySelector("[data-review-label]").textContent = T(undo ? "profile.selection.undoReview" : "profile.selection.markReviewed");
      }
      if (!selectable()) {
        state.selected.clear();
        bar.hidden = true;
        window.CW?.SelectionBar?.update(bar, 0);
        return;
      }
      bar.hidden = state.selected.size === 0;
      const label = bar.querySelector("[data-timeline-count]");
      if (label && state.selected.size) label.textContent = count(state.selected.size);
      window.CW?.SelectionBar?.update(bar, state.selected.size);
    }

    async function selectResults(mode) {
      if (!selectable()) return;
      if (mode === "none") state.selected.clear();
      if (mode === "visible") {
        state.items.forEach((item) => {
          const key = selectionKey(item);
          if (key) state.selected.set(key, selectionEntry(item));
        });
      }
      if (mode === "all") {
        const params = baseParams();
        params.set("page", "1");
        params.set("page_size", "1");
        params.set("include_keys", "true");
        try {
          const data = await api(`${cfg.endpoint}?${params.toString()}`);
          (Array.isArray(data.selection) ? data.selection : []).forEach((entry) => {
            if (entry?.key) state.selected.set(String(entry.key), selectionEntry(entry));
          });
          picked = pickSig();
          if (data.selection_truncated) toast(T("profile.selection.firstResults", { count: RECORD_SELECTION_MAX }));
        } catch (e) {
          toast(e.message || T("profile.selection.selectAllFailed"), true);
        }
      }
      syncSelection();
    }

    async function removeScrobbleLog(entries) {
      if (!entries.every(editable) || state.removingLog || state.source !== "scrobble") return;
      const ids = [...new Set(entries.map(entry => entry.id).filter(Boolean))];
      if (!ids.length) return;
      const title = T("profile.scrobble.deleteTitle", { count: ids.length });
      const message = T("profile.scrobble.deleteMessage");
      const confirmed = window.CW?.MobileUI?.mobile()
        ? await window.CW.MobileUI.confirm({title, message, confirmLabel:T("common.actions.delete")})
        : window.confirm(`${title}\n\n${message}`);
      if (!confirmed) return;
      state.removingLog = true;
      syncSelection();
      try {
        const result = await post("/api/profile/history/scrobbles/remove", {ids});
        for (const [key, entry] of state.selected) if (ids.includes(entry.id)) state.selected.delete(key);
        await load({quiet:true});
        toast(result.removed ? T("profile.scrobble.deleted", { count: result.removed }) : T("profile.scrobble.alreadyRemoved"));
      } catch (error) {
        toast(error.message || T("profile.scrobble.deleteFailed"), true);
      } finally {
        state.removingLog = false;
        syncSelection();
      }
    }

    function reviewSelected() {
      if (!copyable() || !state.selected.size || !(state.missing || state.coverage === "acknowledged")) return;
      void reviewGaps({
        kind: cfg.key,
        keys: [...state.selected.keys()],
        endpoint: state.missing,
        undo: state.coverage === "acknowledged",
        reload: () => {
          state.selected.clear();
          syncSelection();
          return load({ quiet: true });
        },
      });
    }

    async function fetchSelection(search = state.search) {
      const params = baseParams();
      params.set("search", search);
      params.set("page", "1");
      params.set("page_size", "1");
      params.set("include_keys", "true");
      const data = await api(`${cfg.endpoint}?${params.toString()}`);
      return (Array.isArray(data.selection) ? data.selection : []).map(selectionEntry);
    }

    function copySelected(refresh = null, straight = false) {
      if (!copyable() || !state.selected.size) return;
      copyInQuickAdd({
        refresh,
        lookup: refresh ? null : fetchSelection,
        selected: state.selected,
        sync: syncSelection,
        kind: meta().removeKind,
        entries: [...state.selected.values()],
        missing: state.missing,
        straight,
        knows: (row) => state.endpoints.some((ref) => String(ref.provider).toUpperCase() === String(row.provider || "").toUpperCase() && String(ref.instance || "default") === String(row.instance || "default")),
        clearSelection: () => {
          state.selected.clear();
          syncSelection();
        },
        reload: () => load({ quiet: true }),
      });
    }

    async function copyMissing(value) {
      if (!copyable() || !value) return;
      if (state.missing !== value) setCoverage(`missing:${value}`);
      state.selected.clear();
      await selectResults("all");
      copySelected(async () => {
        const entries = await fetchSelection();
        state.selected.clear();
        entries.forEach((entry) => { if (entry?.key) state.selected.set(String(entry.key), entry); });
        syncSelection();
        return [...state.selected.values()];
      }, true);
    }

    function removeSelected() {
      if (!selectable() || !state.selected.size) return;
      if (state.source === "scrobble") return void removeScrobbleLog([...state.selected.values()]);
      removeInQuickAdd({
        kind: meta().removeKind,
        entries: [...state.selected.values()],
        liveCheck: cfg.removeMode === "watchlist",
        clearSelection: () => {
          state.selected.clear();
          syncSelection();
        },
        reload: () => load({ quiet: true }),
      });
    }

    function baseParams() {
      const params = new URLSearchParams({
        source: state.source,
        type: state.type,
        provider: state.provider,
        coverage: meta().coverage ? state.coverage : "all",
        search: state.search,
        page: String(state.page),
        page_size: String(state.pageSize),
      });
      if (meta().scores && state.rating) params.set("rating", state.rating);
      if (meta().coverage && state.missing) params.set("missing", state.missing);
      if (state.download) params.set("download", state.download);
      if (state.trackerStatus) params.set("tracker_status", state.trackerStatus);
      if (state.trackerTag) params.set("tracker_tag", state.trackerTag);
      if (state.sort !== "recent") params.set("sort", state.sort);
      return params;
    }

    let itemsPaint = null;
    function paintItems() {
      const host = q("list");
      if (!host) return;
      const signature = JSON.stringify([state.items, state.view, coversPerRow() > 2, state.timeline, dated(), state.source, meta().mode, selectable(), whenLabel(), profileDateTime.timeZone(), profile?.preferences?.time_format, profile?.preferences?.date_format]);
      if (state.items.length && itemsPaint?.signature === signature && itemsPaint.node === host.firstChild) {
        refreshProviderStrips(host);
        syncSelection();
        queueShowProgress();
        return;
      }
      itemsPaint = null;
      timelineImages.release(host);
      const list = state.view === "list";
      host.dataset.view = list ? "list" : "grid";
      if (!state.items.length) {
        host.innerHTML = emptyList();
        syncSelection();
        return;
      }
      const groups = [];
      if (state.timeline && dated()) {
        for (const item of state.items) {
          const epoch = epochOf(item?.sort_epoch);
          const key = timelineDayKey(epoch);
          const last = groups[groups.length - 1];
          if (last && last.key === key) last.items.push(item);
          else groups.push({ key, epoch, items: [item] });
        }
      }
      const grouped = groups.some((group) => group.epoch);
      const timeFmt = timelineHtml({ day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit" });
      const render = (item) => (list ? row(item, timeFmt) : card(item, timeFmt));
      if (!grouped) {
        host.innerHTML = `<section class="cw-hist-day"><div class="cw-hist-day-body">${state.items.map(render).join("")}</div></section>`;
      } else {
        const dayFmt = timelineFormatter({ weekday: "long", day: "numeric", month: "long", year: "numeric" });
        host.innerHTML = groups.map((group) => `<section class="cw-hist-day" data-timeline-month="${esc(timelineMonthKey(group.epoch))}">
          <div class="cw-hist-day-head">
            <span class="material-symbols-rounded" aria-hidden="true">schedule</span>
            <h3>${esc(group.epoch ? dayFmt(group.epoch) : T("profile.records.noDate"))}</h3>
            <span class="cw-hist-day-count">${esc(noun(group.items.length))}</span>
          </div>
          <div class="cw-hist-day-body">${group.items.map(render).join("")}</div>
        </section>`).join("");
      }
      itemsPaint = {signature, node:host.firstChild};
      timelineImages.observe(host);
      refreshProviderStrips(host);
      syncSelection();
      if (list) void hydrateRowMeta(host, state.items);
      queueShowProgress();
    }

    window.addEventListener("cw:layout-changed", () => { if (itemsPaint) paintItems(); });

    const monthBar = createMonthBar({
      host: () => q("timeline"),
      noun,
      zoom: state.zoom,
      onZoom: (level) => {
        state.zoom = level;
        savePrefs();
      },
      onJump: (month) => void load({ month }),
    });

    function renderTimeline(months = []) {
      monthBar.render(state.timeline ? months : [], {
        visible: new Set(state.items.map((item) => timelineMonthKey(epochOf(item?.sort_epoch)))),
        key: state.source,
      });
    }

    function tile(label, note, value, coverage = "") {
      const tag = coverage ? "button" : "span";
      const active = !!coverage && state.coverage === coverage;
      const attrs = coverage ? ` type="button" data-timeline-coverage-set="${esc(coverage)}" aria-pressed="${active}" title="${TH("profile.records.filterOn", { label: label.toLowerCase() })}"` : "";
      return `<${tag} class="cw-hub-records-stat${active ? " active" : ""}"${attrs}${coverage ? "" : ` title="${esc(note)}"`}><strong>${esc(value)}</strong><span>${esc(label)}</span></${tag}>`;
    }

    function renderMetrics(data = {}) {
      const host = q("metrics");
      if (host) host.innerHTML = meta().tiles(data.stats || {}, tile, count).join("");
    }

    function renderTypeChips(counts = {}) {
      const host = q("types");
      if (!host) return;
      const shown = meta().types.filter(([key], index) => !index || typeShown(counts, key) || state.type === key);
      host.parentElement.hidden = shown.length < 2;
      host.innerHTML = shown.map(([key, icon, label]) => `<button class="${state.type === key ? "active" : ""}" type="button" data-timeline-type="${esc(key)}" aria-pressed="${state.type === key}">
          <span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span>
          <span>${esc(label)}</span>
          <strong>${esc(count(typeCount(counts, key)))}</strong>
        </button>`).join("");
    }

    function renderScores(counts = {}) {
      const host = q("scores");
      if (!host) return;
      if (!meta().scores) {
        host.innerHTML = "";
        scoresSignature = "";
        return;
      }
      const histogram = counts?.ratings || {};
      const values = Array.from({ length: 20 }, (_, i) => 10 - i / 2);
      const max = Math.max(1, ...values.map((value) => Number(histogram[value]) || 0));
      const signature = JSON.stringify([counts?.all || 0, histogram]);
      if (signature !== scoresSignature) {
        scoresSignature = signature;
        const all = `<button type="button" data-timeline-rating="" title="${TH("profile.ratings.allScores", { count: noun(counts?.all) })}"><span class="cw-hist-score-value">${TH("profile.types.all")}</span><small>${esc(count(counts?.all))}</small></button>`;
        host.innerHTML = all + values.map((value) => {
          const amount = Number(histogram[value]) || 0;
          const height = amount ? Math.max(8, Math.round((amount / max) * 100)) : 0;
          return `<button type="button" data-timeline-rating="${value}" title="${esc(`${value}/10 · ${noun(amount)}`)}"${amount ? "" : " disabled"}>
            <span class="cw-hist-score-bar" style="height:${height}%"></span>
            <span class="cw-hist-score-value"><span class="material-symbols-rounded" aria-hidden="true">star</span>${value}</span>
            <small>${esc(count(amount))}</small>
          </button>`;
        }).join("");
      }
      host.querySelectorAll("[data-timeline-rating]").forEach((btn) => {
        const active = btn.dataset.timelineRating === state.rating;
        btn.classList.toggle("active", active);
        btn.setAttribute("aria-pressed", String(active));
      });
    }

    const endpointRef = (ref) => `${ref.provider}:${ref.instance}`;
    const endpointValue = (ref) => (state.endpoints.filter((row) => row.provider === ref.provider).length > 1 ? `${ref.provider.toLowerCase()}:${ref.instance}` : ref.provider.toLowerCase());

    function renderProviders(providers = []) {
      const select = q("provider");
      if (!select) return;
      const rows = state.endpoints.length
        ? state.endpoints.map((ref) => ({ value: endpointValue(ref), provider: ref.provider.toLowerCase(), label: accountName(ref), count: ref.count }))
        : (Array.isArray(providers) ? providers : []).map((entry) => {
          const key = String(entry?.provider || "").toLowerCase();
          return { value: key, provider: key, label: visibleProviderLabel(key) || key.toUpperCase(), count: entry?.count };
        });
      if (state.linkProvider) {
        const value = linkedProviderValue(state.linkProvider, rows);
        state.linkProvider = "";
        if (value !== state.provider) {
          state.provider = value;
          void load({ reset: true });
        }
      }
      if (state.provider && !rows.some((row) => row.value === state.provider)) state.provider = "";
      select.innerHTML = [`<option value="">${TH("profile.records.allProviders")}</option>`].concat(rows.map((row) => (
        `<option value="${esc(row.value)}" data-provider="${esc(row.provider)}" data-label="${esc(row.label)}">${esc(row.label)} (${esc(count(row.count))})</option>`
      ))).join("");
      select.value = state.provider;
      enhanceCollectionProviderSelect(select);
    }

    const coverageValue = () => (state.download ? `download:${state.download}` : state.missing ? `missing:${state.missing}` : state.coverage);
    let coverageOptions = null;

    function renderCoverage() {
      const select = q("coverage");
      if (!select) return;
      coverageOptions ??= select.innerHTML;
      const rows = state.endpoints.length > 1 ? state.endpoints.filter((ref) => ref.missing != null && (Number(ref.missing) > 0 || endpointRef(ref) === state.missing)) : [];
      if (state.missing && !rows.some((ref) => endpointRef(ref) === state.missing)) state.missing = "";
      const html = coverageOptions + (downloads.kinds.length || state.download ? `<option value="download:missing">${esc(downloadApps())}</option>` : "") + rows.map((ref) => `<option value="${esc(`missing:${endpointRef(ref)}`)}" data-provider="${esc(ref.provider)}">${esc(T("profile.side.missingOn", { name: accountName(ref) }))} (${esc(count(ref.missing))})</option>`).join("");
      if (select.dataset.signature !== html) {
        select.dataset.signature = html;
        select.innerHTML = html;
      }
      select.value = coverageValue();
      enhanceCoverageSelect(select);
    }

    function enhanceCoverageSelect(select = q("coverage")) {
      if (!select || typeof window.CW?.IconSelect?.enhance !== "function") return;
      const icons = { all: "filter_list", partial: "sync_problem", full: "done_all", mismatch: "compare_arrows", "download:missing": "file_download_off" };
      window.CW.IconSelect.enhance(select, {
        className: "cw-profile-collection-select",
        menuClassName: "cw-profile-collection-menu",
        menuMinWidth: 230,
        getOptionData: (value, option) => {
          const logo = option?.dataset?.provider ? providerLogLogo(option.dataset.provider) : "";
          return {
            label: option?.textContent?.trim() || T("profile.coverage.label"),
            icons: [logo ? { src: logo, alt: "" } : { symbol: icons[value] || "filter_list" }],
          };
        },
      });
    }

    function enhanceSortSelect(select = q("sort")) {
      if (!select || typeof window.CW?.IconSelect?.enhance !== "function") return;
      const icons = { recent: "schedule", oldest: "history", title: "sort_by_alpha", rating_high: "star", rating_low: "star_outline" };
      window.CW.IconSelect.enhance(select, {
        className: "cw-profile-collection-select",
        menuClassName: "cw-profile-collection-menu",
        menuMinWidth: 200,
        getOptionData: (value, option) => ({ label: option?.textContent?.trim() || T("common.labels.sort"), icons: [{ symbol: icons[value] || "sort" }] }),
      });
    }

    function syncSelects() {
      for (const [suffix, value] of [["provider", state.provider], ["coverage", coverageValue()], ["sort", state.sort]]) {
        const select = q(suffix);
        if (select) select.value = value;
      }
      enhanceCollectionProviderSelect(q("provider"));
      enhanceCoverageSelect();
      enhanceSortSelect();
    }

    function syncTrackerFilters() {
      ensureTrackerFilters(panel(), cfg.key, { status: state.trackerStatus, tag: state.trackerTag }, (name, value) => {
        if (name === "status") state.trackerStatus = value;
        else state.trackerTag = value;
        void load({ reset: true });
      });
    }

    function clearFilters() {
      Object.assign(state, { type: "all", provider: "", coverage: "all", missing: "", download: "", sort: "recent", rating: "", trackerStatus: "", trackerTag: "" });
      syncTrackerFilters();
      syncSelects();
      syncSourceUi();
      void load({ reset: true });
    }

    function sideModel() {
      const errors = activeHubSources().flatMap((entry) => entry.errors);
      return {
        accounts: state.endpoints.filter((ref) => ref.count != null).map((ref) => ({
          provider: ref.provider,
          label: accountName(ref),
          count: ref.count,
          missing: ref.missing,
          value: endpointValue(ref),
          active: state.provider === endpointValue(ref),
          missingValue: endpointRef(ref),
          missingActive: state.missing === endpointRef(ref),
        })),
        attention: [
          { icon: "compare_arrows", label: T("profile.records.coverageMismatch"), count: state.stats.mismatch, filter: "coverage", value: "mismatch", active: state.coverage === "mismatch" },
          ...(state.endpoints.length > 1 ? [{ icon: "sync_problem", label: T("profile.records.coveragePartial"), count: state.stats.partial, filter: "coverage", value: "partial", active: state.coverage === "partial" }] : []),
          ...(downloadsUnread() ? [{ icon: "cloud_off", label: T("library.downloads.unreadShort", { name: downloadsUnread() }) }] : []),
          ...(errors.length ? [{ icon: "warning", label: errors[0].message || T("profile.refresh.savedData") }] : []),
        ],
      };
    }

    function sideFilter(kind, value) {
      if (kind === "missing") setCoverage(value ? `missing:${value}` : "all");
      else if (kind === "coverage") setCoverage(value || "all");
      else if (kind === "provider") {
        state.provider = value;
        syncSelects();
        void load({ reset: true });
      }
    }

    function renderPager(data = {}) {
      const footer = q("footer");
      if (!footer) return;
      const total = Number(data.total || 0);
      const pageSize = Number(data.page_size || state.pageSize) || state.pageSize;
      const pageCount = total ? Math.ceil(total / pageSize) : 1;
      const page = Math.min(Math.max(1, Number(data.page || state.page) || 1), pageCount);
      state.page = page;
      state.pageCount = pageCount;
      footer.hidden = !total;
      const start = total ? (page - 1) * pageSize : 0;
      const end = total ? Math.min(start + pageSize, total) : 0;
      const label = q("page-label");
      if (label) label.textContent = total ? T("profile.records.showingRange", { start: start + 1, end, total }) : "";
      const pages = q("pages");
      if (!pages) return;
      const step = (target, icon, title, disabled) => `<button type="button" data-timeline-page="${target}" title="${title}" aria-label="${title}"${disabled ? " disabled" : ""}><span class="material-symbols-rounded" aria-hidden="true">${icon}</span></button>`;
      const numbers = collectionPageNumbers(page, pageCount).map((entry) => {
        if (entry === "gap") return `<span class="cw-collection-gap" aria-hidden="true">…</span>`;
        const active = entry === page;
        return `<button type="button" class="${active ? "active" : ""}" data-timeline-page="${entry}"${active ? ' aria-current="page" disabled' : ""}>${numberFmt.format(entry)}</button>`;
      }).join("");
      pages.innerHTML = step(page - 1, "chevron_left", T("common.paging.previous"), page <= 1) + numbers + step(page + 1, "chevron_right", T("common.paging.next"), page >= pageCount);
    }

    function syncSourceUi() {
      const source = meta();
      const host = panel();
      const remove = q("bulk")?.querySelector("[data-timeline-remove]");
      if (remove) {
        remove.lastChild.textContent = state.source === "scrobble" ? T("profile.scrobble.deleteLog") : T("common.actions.remove");
        remove.setAttribute("aria-label", state.source === "scrobble" ? T("profile.scrobble.deleteSelected") : T("profile.remove.removeSelected"));
      }
      if (host) {
        host.dataset.source = state.source;
        host.dataset.coverage = source.coverage ? "on" : "off";
      }
      const setText = (suffix, text) => {
        const node = q(suffix);
        if (node) node.textContent = text;
      };
      setText("title", cfg.title || source.title);
      const search = q("search");
      if (search) search.placeholder = source.search;
      host?.querySelectorAll("[data-timeline-source]").forEach((btn) => {
        const active = btn.dataset.timelineSource === state.source;
        btn.classList.toggle("active", active);
        btn.setAttribute("aria-selected", String(active));
      });
      host?.querySelectorAll("[data-timeline-view]").forEach((btn) => {
        const active = btn.dataset.timelineView === state.view;
        btn.classList.toggle("active", active);
        btn.setAttribute("aria-pressed", String(active));
      });
      host?.querySelectorAll("[data-timeline-toggle]").forEach((btn) => {
        btn.classList.toggle("active", state.timeline);
        btn.setAttribute("aria-pressed", String(state.timeline));
        btn.title = state.timeline ? T("profile.records.hideTimeline") : T("profile.records.showTimeline");
        btn.setAttribute("aria-label", btn.title);
      });
      host?.toggleAttribute("data-scores", state.showScores);
      host?.querySelectorAll("[data-timeline-scores]").forEach((btn) => {
        btn.classList.toggle("active", state.showScores);
        btn.setAttribute("aria-pressed", String(state.showScores));
        btn.title = T(state.showScores ? "profile.records.hideScores" : "profile.records.showScores");
        btn.setAttribute("aria-label", btn.title);
      });
      const filters = host?.querySelector("[data-timeline-filters-toggle]");
      if (filters) {
        filters.hidden = !source.coverage;
        filters.textContent = coverageValue() === "all" ? T("common.labels.filters") : `${T("common.labels.filters")} · 1`;
        filters.classList.toggle("active", coverageValue() !== "all");
        if (!source.coverage) {
          q("filters").hidden = true;
          filters.setAttribute("aria-expanded", "false");
        }
      }
    }

    function writeHash() {
      if (!panel()?.classList.contains("active")) return;
      const current = String(window.location.hash || "");
      if (current && !new RegExp(`^#/?${cfg.key}(?:[/?]|$)`, "i").test(current)) return;
      const next = sourceKeys.length > 1 ? `#${cfg.key}/${state.source}` : `#${cfg.key}`;
      if (current === next) return;
      try {
        window.history.replaceState(null, "", `${window.location.pathname}${window.location.search}${next}`);
      } catch {}
    }

    async function load({ reset = false, month = "", scroll = false, quiet = false } = {}) {
      if (reset) state.page = 1;
      rememberMobileState(cfg.key, state, STATE_FIELDS);
      savePrefs();
      const seq = ++state.seq;
      const host = q("list");
      const params = baseParams();
      if (month) params.set("month", month);
      const url = `${cfg.endpoint}?${params.toString()}`;
      const snapshot = listSnapshot(`${url}&layout=${state.view}&timeline=${state.timeline}`, data => {
        noteTracker(data);
        syncTrackerFilters();
        state.items = Array.isArray(data.items) ? data.items : [];
        state.total = Number(data.total || 0);
        state.endpoints = (Array.isArray(data.endpoints) ? data.endpoints : []).filter((ref) => ref?.provider && ref.count != null);
        state.stats = data.stats || {};
        state.counts = data.counts || {};
        state.loaded = true;
        renderMetrics(data);
        renderTypeChips(data.counts || {});
        renderScores(data.counts || {});
        renderProviders(data.providers || []);
        renderCoverage();
        renderPager(data);
        paintItems();
        state.months = Array.isArray(data.months) ? data.months : [];
        renderTimeline(state.months);
        hubSide()?.listChanged(cfg.key, String(data.version || ""), state.source);
        if (state.search) pickHubSearch(cfg.key, panel());
        panel()?.dispatchEvent(new CustomEvent("cw:records-loaded"));
      }, host);
      if (host && !quiet && !snapshot.restored) {
        timelineImages.release(host);
        host.dataset.view = state.view;
        host.innerHTML = `<div class="cw-hist-day-body">${state.view === "list" ? skeleton("collectionRow", 6) : skeleton("historyCard", 8)}</div>`;
      }
      if (!snapshot.restored) q("pages")?.querySelectorAll("button").forEach((btn) => { btn.disabled = true; });
      try {
        const data = await api(url);
        if (seq !== state.seq || !snapshot.current()) return;
        snapshot.update(data);
        if (month) {
          const target = q("list")?.querySelector(`[data-timeline-month="${month}"]`) || q("list");
          target?.scrollIntoView({ block: "start", behavior: "auto" });
        } else if (scroll) {
          panel()?.scrollIntoView({ block: "start", behavior: "smooth" });
        }
      } catch (e) {
        if (e?.name === "AbortError") return;
        if (seq !== state.seq || !snapshot.current()) return;
        if (host && !snapshot.restored) host.innerHTML = empty(`${meta().title} could not be loaded.`, "error");
        renderPager({ total: state.total, page: state.page, page_size: state.pageSize });
        toast(e.message || `${meta().title} could not be loaded`, true);
      }
    }

    function setSource(source) {
      if (!sourceKeys.includes(source)) return;
      if (source === state.source && state.loaded) return;
      state.source = source;
      state.selected.clear();
      Object.assign(state, { provider: "", coverage: "all", missing: "", download: "", sort: "recent", rating: "", endpoints: [], stats: {}, counts: {} });
      syncSelects();
      savePrefs();
      syncSourceUi();
      writeHash();
      void load({ reset: true });
    }

    function setCoverage(value, syncSelect = true) {
      state.missing = String(value).startsWith("missing:") ? value.slice("missing:".length) : "";
      state.download = value === "download:missing" ? "missing" : "";
      state.coverage = TIMELINE_COVERAGE.includes(value) ? value : "all";
      if (syncSelect) syncSelects();
      syncSourceUi();
      void load({ reset: true });
    }

    function sourceFromHash() {
      const parts = String(window.location?.hash || "").replace(/^#\/?/, "").split("?")[0].split("/");
      if (profileRouteSegment(parts[0]) !== cfg.key) return "";
      return cfg.aliases?.[profileRouteSegment(parts[1] || "")] || "";
    }

    function open({ fromHash = false } = {}) {
      if (cfg.selectable) void providerInstanceLabels.load();
      void readDownloads();
      const restored = restoreMobileState(cfg.key, state, STATE_FIELDS);
      if (!sourceKeys.includes(state.source)) state.source = sourceKeys[0];
      if (restored) {
        if (q('search')) q('search').value = state.search;
        syncSelects();
      } else if (!state.loaded) {
        Object.assign(state, rememberedFilters(prefs, (meta().types || []).map(([key]) => key), q("sort")));
        syncSelects();
      }
      const wanted = fromHash ? sourceFromHash() : "";
      const link = takeHubSearch(cfg.key, (cfg.sources[wanted || state.source]?.types || []).map(([key]) => key));
      const seeded = link.search;
      if (seeded) {
        const cleared = { source: wanted || state.source, type: link.type || "all", trackerStatus: "", trackerTag: "" };
        state.linkHeld = holdPrefs(cleared, { source: prefs.source, type: prefs.type, trackerStatus: prefs.trackerStatus, trackerTag: prefs.trackerTag });
        Object.assign(state, { type: cleared.type, provider: "", coverage: "all", missing: "", download: "", rating: "", trackerStatus: "", trackerTag: "", search: seeded, page: 1 });
        if (q("search")) q("search").value = seeded;
        syncSelects();
      }
      const linkedProvider = takeHubProvider(cfg.key);
      if (linkedProvider) Object.assign(state, { provider: linkedProvider, linkProvider: linkedProvider, page: 1 });
      if (wanted && wanted !== state.source) {
        setSource(wanted);
      } else {
        syncSourceUi();
        writeHash();
        if (!state.loaded || seeded || linkedProvider) void load({ reset: !restored || !!seeded || !!linkedProvider });
        else void load({quiet:true});
      }
    }

    function wire() {
      const host = panel();
      if (!host) return;
      let searchTimer = null;
      monthBar.wire();
      syncSourceUi();
      syncSelects();
      hubSide()?.register(cfg.key, {
        feature: () => (state.source === "synced" ? "history" : state.source),
        item: (key) => state.items.find((row) => selectionKey(row) === key),
        model: sideModel,
        filter: sideFilter,
        canCopy: copyable,
        copyMissing: (value) => void copyMissing(value),
        reload: () => load({ quiet: true }),
        rowAction: (node, key) => openItemActions(node, [...(q("list")?.querySelectorAll("article[data-timeline-key]") || [])].find((card) => card.dataset.timelineKey === key)),
      });
      recordTools.set(cfg.key, clearFilters);
      host.addEventListener("click", (event) => {
        const target = event.target;
        const routeActions = target?.closest?.("[data-hub-route-actions],[data-hub-details]");
        if (routeActions) {
          event.preventDefault();
          event.stopPropagation();
          const card = routeActions.closest("[data-timeline-key]");
          const item = state.items.find(row => selectionKey(row) === card?.dataset.timelineKey);
          const reload = () => {
            invalidateLists();
            hubSide()?.refresh();
            return load({ quiet: true });
          };
          openCardActions(routeActions, [
            ...hubCardEntries(state.source === "scrobble" ? "scrobble" : cfg.key, item, card, { reload, anchor: routeActions, only: state.missing, manage: itemActions(item) ? () => openItemActions(routeActions, card) : null }),
            ...(routeActions.hasAttribute("data-hub-route-actions") ? [{ label: T("profile.cards.openHistory"), icon: "history", run: () => setSource("synced") }] : []),
            ...(state.source === "scrobble" && editable(item) && item?.id ? [{ label: T("profile.cards.deleteLog"), icon: "delete", danger: true, disabled:state.removingLog, run: () => void removeScrobbleLog([item]) }] : []),
          ], { title: titleOf(item), subtitle: timelineCode(item) });
          return;
        }
        const actionNode = target?.closest?.("[data-ia-chip]");
        if (actionNode) {
          event.preventDefault();
          openItemActions(actionNode);
          return;
        }
        const selectPick = target?.closest?.("[data-timeline-select]");
        if (selectPick) {
          void selectResults(selectPick.dataset.timelineSelect);
          return;
        }
        if (target?.closest?.("[data-timeline-remove]")) {
          removeSelected();
          return;
        }
        if (target?.closest?.("[data-timeline-copy]")) {
          copySelected();
          return;
        }
        if (target?.closest?.("[data-timeline-download]")) {
          void downloadSelected();
          return;
        }
        if (target?.closest?.("[data-timeline-review]")) {
          reviewSelected();
          return;
        }
        const sourceBtn = target?.closest?.("[data-timeline-source]");
        if (sourceBtn) {
          setSource(sourceBtn.dataset.timelineSource);
          return;
        }
        const filtersBtn = target?.closest?.("[data-timeline-filters-toggle]");
        if (filtersBtn) {
          const filters = q("filters");
          filters.hidden = !filters.hidden;
          filtersBtn.setAttribute("aria-expanded", String(!filters.hidden));
          return;
        }
        if (target?.closest?.("[data-timeline-toggle]")) {
          state.timeline = !state.timeline;
          savePrefs();
          syncSourceUi();
          paintItems();
          renderTimeline(state.months);
          return;
        }
        if (target?.closest?.("[data-timeline-scores]")) {
          state.showScores = !state.showScores;
          savePrefs();
          syncSourceUi();
          return;
        }
        const refreshBtn = target?.closest?.("[data-timeline-refresh]");
        if (refreshBtn) {
          if (refreshBtn.disabled) return;
          showProgress.clear();
          refreshBtn.disabled = true;
          refreshBtn.classList.add("is-spinning");
          void readDownloads(selectable());
          void Promise.all([load({ reset: true }), new Promise((done) => setTimeout(done, 450))]).finally(() => {
            refreshBtn.disabled = false;
            refreshBtn.classList.remove("is-spinning");
          });
          return;
        }
        const viewBtn = target?.closest?.("[data-timeline-view]");
        if (viewBtn) {
          const next = viewBtn.dataset.timelineView === "list" ? "list" : "grid";
          if (next === state.view) return;
          state.view = next;
          savePrefs();
          syncSourceUi();
          paintItems();
          return;
        }
        const typeBtn = target?.closest?.("[data-timeline-type]");
        if (typeBtn) {
          state.type = typeBtn.dataset.timelineType || "all";
          if (showGroups()) state.selected.clear();
          void load({ reset: true });
          return;
        }
        const ratingBtn = target?.closest?.("[data-timeline-rating]");
        if (ratingBtn) {
          if (ratingBtn.disabled) return;
          const value = ratingBtn.dataset.timelineRating || "";
          state.rating = state.rating === value ? "" : value;
          void load({ reset: true });
          return;
        }
        const coverageBtn = target?.closest?.("[data-timeline-coverage-set]");
        if (coverageBtn) {
          const value = coverageBtn.dataset.timelineCoverageSet;
          setCoverage(state.coverage === value ? "all" : value);
          return;
        }
        const pageBtn = target?.closest?.("[data-timeline-page]");
        if (!pageBtn || pageBtn.disabled) return;
        const page = Math.max(1, Number(pageBtn.dataset.timelinePage) || 1);
        if (page === state.page || page > state.pageCount) return;
        state.page = page;
        void load({ scroll: true });
      });
      host.addEventListener("change", (event) => {
        const box = event.target?.closest?.("[data-timeline-select-item]");
        if (box) {
          const item = state.items.find((entry) => selectionKey(entry) === box.dataset.timelineSelectItem);
          if (item) {
            if (box.checked) state.selected.set(selectionKey(item), selectionEntry(item));
            else state.selected.delete(selectionKey(item));
          }
          syncSelection();
        }
      });
      q("provider")?.addEventListener("change", (event) => {
        state.provider = event.target?.value || "";
        void load({ reset: true });
      });
      q("coverage")?.addEventListener("change", (event) => {
        setCoverage(event.target?.value || "all", false);
      });
      q("sort")?.addEventListener("change", (event) => {
        state.sort = event.target?.value || "recent";
        void load({ reset: true });
      });
      q("search")?.addEventListener("input", (event) => {
        state.search = event.target?.value || "";
        clearTimeout(searchTimer);
        searchTimer = setTimeout(() => load({ reset: true }), 220);
      });
      if (cfg.downloads) {
        window.addEventListener("cw:downloads-changed", () => {
          if (!state.loaded) return;
          invalidateLists();
          if (host.classList.contains("active")) void load({ quiet: true });
        });
      }
      wireResponsivePaging(q("page-size"), state, TIMELINE_PAGE_SIZES, savePrefs, () => void load({reset:true}));
    }

    return { open, wire, refresh: (force = false) => { if (force) void readDownloads(selectable()); return load({quiet:true}); }, invalidate: () => { state.loaded = false; } };
  }

  const coverageTiles = (stats, tile, count) => {
    const endpoints = Number(stats.endpoints) || 0;
    return [
      tile(T("profile.tiles.everywhere"), endpoints === 1 ? T("profile.tiles.onYourProvider") : T("profile.tiles.onAll", { count: endpoints }), count(stats.full), "full"),
      tile(T("profile.tiles.missing"), T("profile.tiles.onSome"), count(stats.partial), "partial"),
    ];
  };

  const historyPanel = accountPage ? null : createTimelinePanel({
    key: "history",
    title: T("profile.history.title"),
    endpoint: "/api/profile/history",
    prefsKey: "cw.profile.history",
    aliases: { synced: "synced", sync: "synced", scrobble: "scrobble", scrobbles: "scrobble" },
    selectable: true,
    sources: {
      synced: {
        mode: "coverage",
        removeKind: "history",
        coverage: true,
        scores: false,
        title: T("profile.history.sourceSynced"),
        noun: "play",
        search: T("profile.history.search"),
        empty: T("profile.history.empty"),
        types: [["all", "apps", T("profile.types.all")], ["movie_show", "video_library", T("profile.types.moviesShows")], ["movie", "movie", T("common.media.movies")], ["show", "tv", T("common.media.shows")], ["episode", "play_circle", T("common.media.episodes")]],
        tiles: (stats, tile, count) => [
          tile(T("profile.tiles.plays"), T("profile.nouns.title", { count: Number(stats.plays) || 0 }), count(stats.watches ?? stats.plays)),
          ...coverageTiles(stats, tile, count),
          tile(T("settings.sync.providers"), T("profile.tiles.holdingHistory"), count(stats.endpoints)),
        ],
      },
      scrobble: {
        mode: "route",
        removeKind: "history",
        coverage: false,
        scores: false,
        title: T("profile.history.sourceScrobbles"),
        noun: "scrobble",
        search: T("profile.scrobble.search"),
        empty: T("profile.scrobble.empty"),
        types: [["all", "apps", T("profile.types.all")], ["movie_show", "video_library", T("profile.types.moviesShows")], ["movie", "movie", T("common.media.movies")], ["show", "tv", T("common.media.shows")], ["episode", "play_circle", T("common.media.episodes")]],
        tiles: (stats, tile, count) => [
          tile(T("profile.history.sourceScrobbles"), T("profile.tiles.recordedLive"), count(stats.plays)),
          tile(T("common.media.movies"), T("dashboard.activity.scrobbled"), count(stats.movies)),
          tile(T("common.media.episodes"), T("dashboard.activity.scrobbled"), count(stats.episodes)),
          tile(T("profile.tiles.hours"), T("common.media.watched"), numberFmt.format(Math.round((Number(stats.hours) || 0) * 10) / 10)),
        ],
      },
    },
  });

  const ratingsPanel = accountPage ? null : createTimelinePanel({
    key: "ratings",
    endpoint: "/api/profile/ratings",
    prefsKey: "cw.profile.ratings",
    aliases: {},
    selectable: true,
    sources: {
      ratings: {
        mode: "ratings",
        removeKind: "ratings",
        coverage: true,
        scores: true,
        title: T("profile.ratings.title"),
        noun: "rating",
        search: T("profile.ratings.search"),
        empty: T("profile.ratings.empty"),
        types: [["all", "apps", T("profile.types.all")], ["movie_show", "video_library", T("profile.types.moviesShows")], ["movie", "movie", T("common.media.movies")], ["show", "tv", T("common.media.shows")], ["season", "stacks", T("common.media.seasons")], ["episode", "play_circle", T("common.media.episodes")]],
        tiles: (stats, tile, count) => {
          const average = Number(stats.average) || 0;
          return [
            tile(T("profile.ratings.title"), average ? T("profile.tiles.average", { value: average }) : T("profile.tiles.syncedRatings"), count(stats.plays)),
            ...coverageTiles(stats, tile, count),
            tile(T("profile.tiles.conflicts"), T("profile.records.coverageMismatch"), count(stats.mismatch), "mismatch"),
          ];
        },
      },
    },
  });

  const watchlistPanel = accountPage ? null : createTimelinePanel({
    key: "watchlist",
    endpoint: "/api/profile/watchlist",
    removeMode: "watchlist",
    downloads: true,
    prefsKey: "cw.profile.watchlist",
    aliases: {},
    selectable: true,
    sources: {
      watchlist: {
        mode: "coverage",
        removeKind: "watchlist",
        coverage: true,
        scores: false,
        title: T("common.media.watchlist"),
        noun: "title",
        search: T("profile.watchlist.search"),
        empty: T("profile.watchlist.empty"),
        types: [["all", "apps", T("profile.types.all")], ["movie", "movie", T("common.media.movies")], ["show", "tv", T("common.media.shows")], ["anime", "animation", T("common.media.anime")]],
        tiles: (stats, tile, count) => [
          tile(T("profile.tiles.titles"), T("profile.tiles.onWatchlists"), count(stats.plays)),
          ...coverageTiles(stats, tile, count),
          tile(T("settings.sync.providers"), T("profile.tiles.holdingWatchlists"), count(stats.endpoints)),
        ],
      },
    },
  });

  const PLAYBACK_PROVIDER_KEYS = ["crosswatch", "trakt", "simkl", "mdblist", "publicmetadb", "wetrakr", "movieparadise", "bingebase", "punchplay", "flicklist", "plex", "emby", "jellyfin", "nuvio", "kodi", "stremio", "floppy", "silo", "tofa"];

  const playbackPanel = accountPage ? null : (() => {
    const PAGE_SIZES = [24, 48, 96];
    const doc = document.documentElement;
    const isManaged = () => doc?.dataset?.cwRole === "user";
    const canAct = () => !viewingAs() && (!isManaged() || doc?.dataset?.cwPermWrite === "on");
    const canConfigure = () => !isManaged();
    const q = (suffix) => $(`#profile-playback-${suffix}`);
    const panel = () => $("#profile-panel-playback");
    const prefs = (() => {
      try {
        const raw = JSON.parse(window.localStorage?.getItem("cw.profile.playback") || "{}");
        return raw && typeof raw === "object" ? raw : {};
      } catch {
        return {};
      }
    })();
    const state = {
      loaded: false,
      busy: false,
      pendingAction: null,
      revision: 0,
      loadedRevision: 0,
      actionFeedback: null,
      actionFeedbackTimer: 0,
      seq: 0,
      clock: 0,
      page: 1,
      pageCount: 1,
      pageSize: PAGE_SIZES.includes(Number(prefs.pageSize)) ? Number(prefs.pageSize) : 48,
      view: prefs.viewV === 2 && ["list", "grid", "shelf"].includes(prefs.view) ? prefs.view : "shelf",
      timeline: prefs.timeline === true,
      zoom: Number.isInteger(prefs.zoom) ? prefs.zoom : 0,
      months: [],
      total: 0,
      items: [],
      providers: [],
      errors: [],
      loading: [],
      loadingTimer: 0,
      summary: {},
      accounts: [],
      selected: new Map(),
      filters: { provider: "", type: "", progress: "", age: "", sort: "last_updated", search: "", trackerStatus: "", trackerTag: "" },
      syncedAt: 0,
      failed: false,
    };
    setupResponsivePaging(state, prefs);
    const count = (value) => numberFmt.format(Number(value) || 0);
    bulkSelections.set("profile-playback-bulk", { entries: () => [...state.selected.values()], reload: () => load({ background: true }) });
    const selects = () => ({ provider: q("provider"), progress: q("progress"), age: q("age"), sort: q("sort"), trackerStatus: q("tracker-status"), trackerTag: q("tracker-tag") });

    function savePrefs() {
      try {
        window.localStorage?.setItem("cw.profile.playback", JSON.stringify(heldPrefs({ type: state.filters.type, sort: state.filters.sort, trackerStatus: state.filters.trackerStatus, trackerTag: state.filters.trackerTag, view: state.view, viewV: 2, pageSize: state.desktopPageSize, mobilePageSize: state.mobilePageSize, timeline: state.timeline, zoom: state.zoom }, state.linkHeld)));
      } catch {}
    }

    async function request(url, options = {}) {
      const entry = !options.method || options.method === "GET" ? hubRequest(scopeUrl(url)) : null;
      try {
        const method = String(options.method || "GET").toUpperCase();
        const res = await fetch(method === "GET" ? scopeUrl(url) : url, { credentials: "same-origin", cache: "no-store", ...options });
        const data = await res.json().catch(() => ({}));
        const payload = data && typeof data === "object" ? data : {};
        if (!res.ok) payload.ok = false;
        finishHubRequest(entry, payload, payload.ok === false);
        if (method !== "GET" && res.ok && payload.ok !== false) invalidateLists();
        return payload;
      } catch (error) {
        finishHubRequest(entry, null, true);
        return { ok: false, message: String(error?.message || error || T("profile.playback.requestFailed")) };
      }
    }

    const postJson = (url, body) => request(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });

    const recordsOf = (item) => (Array.isArray(item?.records) && item.records.length ? item.records : [item]);
    const endpointKey = (item) => `${item?.provider}:${item?.instance_id}`;
    const keyOf = (item) => (item?.is_combined
      ? `combined:${item.remote_id || item.canonical_key || recordsOf(item).map((record) => `${endpointKey(record)}:${record.remote_id}`).join("|")}`
      : `${endpointKey(item)}:${item?.remote_id}`);
    const CAPABILITY = { mark_watched: "can_mark_watched", update_progress: "can_update_progress", remove_progress: "can_remove_progress" };
    const actionPayloads = (items, action) => items.flatMap((item) => recordsOf(item)
      .filter((record) => record[CAPABILITY[action]])
      .map((record) => ({ provider: record.provider, instance_id: record.instance_id, remote_id: record.remote_id, canonical_key: record.canonical_key, record })));
    const editableMax = (records) => {
      const values = records.map((record) => Number(record.editable_progress_max_exclusive || 100)).filter((value) => Number.isFinite(value) && value > 2);
      return values.length ? Math.min(...values, 100) : 100;
    };
    const sliderMax = (maxExclusive) => Math.max(2, Math.ceil(Math.min(Number(maxExclusive) || 100, 100)) - 1);
    const averageProgress = (records, maxExclusive) => {
      const values = records.map((record) => Number(record.progress_percent)).filter(Number.isFinite);
      const top = sliderMax(maxExclusive);
      if (!values.length) return Math.min(25, top);
      return Math.max(2, Math.min(top, Math.round(values.reduce((sum, value) => sum + value, 0) / values.length)));
    };
    const actionTitle = (action) => (action === "mark_watched" ? T("profile.playback.markWatchedTitle") : action === "update_progress" ? T("profile.playback.edit") : T("profile.playback.removeTitle"));

    const titleFor = (item) => (item?.media_type === "movie" ? (item?.title || T("common.media.untitled")) : (item?.series_title || item?.title || T("common.media.untitled")));
    const codeFor = (item) => (item?.media_type !== "movie" && item?.season != null && item?.episode != null ? `S${timelinePad(item.season)}E${timelinePad(item.episode)}` : "");
    const subtitleFor = (item) => {
      if (item?.media_type === "movie") return [item?.year, T("common.media.movie")].filter(Boolean).join(" · ");
      return [item?.episode_title, item?.media_type === "anime_episode" ? T("common.media.anime") : T("common.media.episode")].filter(Boolean).join(" · ");
    };
    const formatRating = (value) => {
      const rating = Number(value);
      return Number.isInteger(rating) ? String(rating) : rating.toFixed(1).replace(/\.0$/, "");
    };
    const profileLabel = (p) => {
      const provider = String(p?.provider || "");
      const providerName = String(p?.provider_label || provider);
      let label = String(p?.instance_label || p?.instance_id || "").trim();
      for (const prefix of [providerName, provider]) {
        if (prefix && label.toLowerCase().startsWith(prefix.toLowerCase())) {
          label = label.slice(prefix.length).replace(/^[\s_-]+/, "").trim();
        }
      }
      return label || String(p?.instance_id || "").trim() || T("common.labels.default");
    };
    const settingsLabel = (p) => profileLabel(p);
    const providerOrder = (provider) => {
      const key = String(provider || "").toLowerCase();
      const index = PLAYBACK_PROVIDER_KEYS.indexOf(key);
      return index >= 0 ? index : PLAYBACK_PROVIDER_KEYS.length + key.charCodeAt(0);
    };
    const progressRowsOf = (item) => recordsOf(item).map((record, index) => {
      const provider = String(record?.provider || "").toUpperCase();
      const account = String(record?.instance_id || "default").toLowerCase() === "default" ? T("common.labels.default") : profileLabel(record);
      const name = `${visibleProviderLabel(provider) || provider} · ${account}`;
      return { rid: String(index), provider, instance: String(record?.instance_id || "default"), provider_label: name, label: codeFor(item) ? `${codeFor(item)} on ${name}` : name, record };
    });
    const providerChips = (item) => {
      const rows = progressRowsOf(item);
      const present = new Set(rows.map((row) => `${row.provider}:${row.instance}`));
      const entries = rows.map((row) => timelineChipEntry(
        { provider: row.provider, instance: row.instance },
        "present",
        { action: canAct() && !!window.CW?.ItemActions, play: row.rid, title: `${row.provider_label}: resume point` },
      ));
      for (const ref of liveRouteProviders(item)) {
        if (!present.has(`${ref.provider}:${ref.instance}`)) entries.push(timelineChipEntry(ref, "sink", { title: ref.title }));
      }
      return providerChipStrip(entries, "cw-hist-provider");
    };
    const errorName = (error) => {
      const provider = String(error?.provider || "").trim();
      const label = String(error?.provider_label || visibleProviderLabel(provider) || provider || T("common.labels.provider")).trim();
      const instance = String(error?.instance_label || error?.instance_id || "").trim();
      return !instance || /^default$/i.test(instance) || instance.toLowerCase() === label.toLowerCase() ? label : `${label} · ${instance}`;
    };
    const errorTitle = (error) => {
      const code = String(error?.error_code || "").toLowerCase();
      if (code === "provider_unavailable") return T("common.status.unavailable");
      if (code === "not_configured") return T("profile.activity.status.attention");
      if (code.startsWith("http:")) return T("profile.playback.returned", { code: code.slice(5) });
      return error?.retryable ? T("profile.refresh.failed") : T("profile.playback.notice");
    };

    function selectBox(key) {
      if (!canAct()) return "";
      const checked = state.selected.has(key) ? " checked" : "";
      return `<label class="cw-tl-select" title="${TH("common.selection.select")}"><input type="checkbox" data-playback-select="${esc(key)}"${checked} aria-label="${TH("common.selection.select")}"><span class="material-symbols-rounded" aria-hidden="true">check</span></label>`;
    }

    function actions(item, key) {
      return cardActionsButton(`data-playback-menu="${esc(key)}"`, T("profile.cards.actionsFor", { title: titleFor(item) }));
    }

    function card(item) {
      const key = keyOf(item);
      const title = titleFor(item);
      const pct = progressOf(item);
      const code = codeFor(item);
      const remaining = remainingOf(item);
      const live = liveState(item);
      const liveBadge = live === "playing" || live === "buffering"
        ? `<span class="cw-hist-badge cw-play-live"><span class="cw-play-live-dot" aria-hidden="true"></span>${live === "playing" ? T("profile.playback.playingNow") : T("profile.playback.buffering")}</span>`
        : "";
      const rating = Number(item?.rating) > 0
        ? `<span class="cw-play-rating" title="Rating ${esc(formatRating(item.rating))}"><span class="material-symbols-rounded" aria-hidden="true">star</span>${esc(formatRating(item.rating))}</span>`
        : "";
      return `<article class="cw-hist-card cw-play-card${state.selected.has(key) ? " is-selected" : ""}" data-playback-key="${esc(key)}">
        <button class="cw-hist-art cw-play-open" type="button" data-profile-poster-key="${esc(storePosterItem(item))}" aria-label="Show details for ${esc(title)}">
          ${timelineArt(item)}
          ${liveBadge}
          ${remaining ? `<span class="cw-hist-time">${esc(remaining)}</span>` : ""}
          ${code ? `<span class="cw-hist-episode">${esc(code)}</span>` : ""}
          <span class="cw-play-track" aria-hidden="true"><i style="width:${pct ?? 0}%"></i></span>
        </button>
        ${selectBox(key)}
        <span class="cw-hist-info">
          <strong class="cw-hist-name">${esc(title)}</strong>
          <span class="cw-play-meta"><span class="cw-hist-meta">${esc(subtitleFor(item))}</span>${rating}${trackerBadges(item)}</span>
          <span class="cw-play-progress"><strong>${pct == null ? TH("profile.playback.unknownWatched") : TH("profile.playback.percentWatched", { percent: `${Math.round(pct)}%` })}</strong><span>${esc(pausedLabel(item))}</span></span>
          <span class="cw-play-foot"><span class="cw-hist-providers">${providerChips(item)}</span>${actions(item, key)}</span>
        </span>
      </article>`;
    }

    function row(item) {
      const key = keyOf(item);
      const title = titleFor(item);
      const pct = progressOf(item);
      const code = codeFor(item);
      const width = Math.round(pct ?? 0);
      return `<article class="cw-hist-row cw-play-row cw-mrow${pct != null ? " has-progress" : ""}${state.selected.has(key) ? " is-selected" : ""}" data-playback-key="${esc(key)}" style="--cw-mrow-progress:${width}%">
        ${mediaRowBackdrop(item)}
        <button class="cw-hist-cell cw-hist-cell--art cw-play-open" type="button" data-profile-poster-key="${esc(storePosterItem(item))}" aria-label="Show details for ${esc(title)}">${mediaRowPoster(item)}</button>
        <span class="cw-hist-cell cw-hist-cell--title">${selectBox(key)}<span class="cw-tl-title-stack"><span class="cw-tl-title-line"><strong>${esc(title)}</strong>${code ? `<span class="cw-collection-pill">${esc(code)}</span>` : ""}${trackerBadges(item)}</span>${mediaRowMeta(item)}</span></span>
        <span class="cw-hist-cell cw-hist-cell--when">${mediaRowLabel(T("profile.rows.timeLeft"))}<strong>${esc(remainingOf(item) || "—")}</strong><small>${esc(pausedLabel(item))}</small></span>
        <span class="cw-hist-cell cw-hist-cell--type cw-play-cell--progress">${mediaRowLabel(T("profile.rows.progress"))}<strong>${pct == null ? TH("common.status.unknown") : `${width}%`}</strong><span class="cw-play-meter" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${width}" aria-label="${TH("profile.rows.progress")}"><i style="width:${width}%"></i></span></span>
        <span class="cw-hist-cell cw-hist-cell--where">${mediaRowLabel(T("profile.rows.on"))}<span class="cw-play-foot"><span class="cw-hist-providers">${providerChips(item)}</span>${actions(item, key)}</span></span>
      </article>`;
    }

    const clockOf = (seconds) => {
      const total = Math.max(0, Math.round(Number(seconds) || 0));
      const hours = Math.floor(total / 3600);
      const minutes = Math.floor((total % 3600) / 60);
      return hours ? `${hours}:${timelinePad(minutes)}:${timelinePad(total % 60)}` : `${minutes}:${timelinePad(total % 60)}`;
    };
    const recordEpoch = (record) => epochOf(record?.updated_at || record?.progress_at);

    function positions(item) {
      return recordsOf(item).map((record) => {
        const pct = Number(record?.progress_percent);
        if (record?.progress_percent == null || !Number.isFinite(pct)) return null;
        const length = Number(record?.duration_seconds || item?.duration_seconds);
        const at = Math.max(0, Math.min(100, pct));
        return { record, ref: { provider: String(record.provider || "").toUpperCase(), instance: String(record.instance_id || "default") }, pct: at, seconds: Number.isFinite(length) && length > 0 ? (length * at) / 100 : null };
      }).filter(Boolean);
    }

    const stampOf = (entry) => (entry ? (entry.seconds != null ? clockOf(entry.seconds) : `${Math.round(entry.pct)}%`) : "");

    function conflictOf(item) {
      const live = liveState(item);
      if (live === "playing" || live === "buffering") return null;
      const list = positions(item);
      if (list.length < 2) return null;
      const latest = list.reduce((best, entry) => (recordEpoch(entry.record) > recordEpoch(best.record) ? entry : best), list[0]);
      let minutes = 0;
      let percent = 0;
      for (const entry of list) {
        if (entry === latest) continue;
        if (entry.seconds != null && latest.seconds != null) minutes = Math.max(minutes, Math.abs(entry.seconds - latest.seconds) / 60);
        else percent = Math.max(percent, Math.abs(entry.pct - latest.pct));
      }
      if (minutes < 2 && percent < 3) return null;
      const targets = list.filter((entry) => entry !== latest && entry.record?.can_update_progress && latest.pct >= 2 && latest.pct < Number(entry.record.editable_progress_max_exclusive || 100) && Math.abs(entry.pct - latest.pct) >= 0.5);
      const gap = minutes >= 2 ? T("profile.upNext.minutes", { count: Math.round(minutes) }) : `${Math.round(percent)}%`;
      return { latest, targets, gap };
    }

    function tapeArt(item) {
      const show = isEpisodeItem(item) ? showTmdbId(item) : "";
      const cover = poster(item, "w342");
      const art = show && item?.season != null && item?.episode != null
        ? `/art/tmdb/tv/${encodeURIComponent(show)}?fallback=2&av=${encodeURIComponent(document.documentElement.dataset.cwArt || "t")}&size=w780&kind=still&season=${encodeURIComponent(item.season)}&episode=${encodeURIComponent(item.episode)}`
        : watchlistPreviewArt(item, "w780") || cover;
      const fallback = art === cover ? "" : cover;
      return `<img data-src="${esc(art)}" data-fallback="${esc(fallback)}" alt="" decoding="async" onerror="const f=this.dataset.fallback;this.dataset.fallback='';if(f){this.src=f}else{this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'}">`;
    }

    function shelfGroup(item) {
      const live = liveState(item);
      if (live === "playing" || live === "buffering") return "live";
      const pct = progressOf(item);
      const left = Number(item?.remaining_seconds);
      if ((Number.isFinite(left) && left > 0 && left <= 600) || (pct != null && pct >= 90)) return "almost";
      const epoch = pausedEpoch(item);
      if (epoch && Date.now() / 1000 - epoch > 30 * 86400) return "forgotten";
      return "progress";
    }

    function tape(item, index) {
      const key = keyOf(item);
      const title = titleFor(item);
      const code = codeFor(item);
      const list = positions(item);
      const pct = progressOf(item);
      const top = list.length ? Math.max(...list.map((entry) => entry.pct)) : pct ?? 0;
      const lead = list.reduce((best, entry) => (!best || recordEpoch(entry.record) > recordEpoch(best.record) ? entry : best), null);
      const live = liveState(item);
      const conflict = conflictOf(item);
      const remaining = remainingOf(item);
      const sub = [code, item?.media_type === "movie" ? item?.year : item?.episode_title, pausedLabel(item)].map((part) => String(part ?? "").trim()).filter((part, at, parts) => part && parts.indexOf(part) === at).join(" · ");
      const clusters = [];
      for (const entry of [...list].sort((a, b) => a.pct - b.pct)) {
        const last = clusters[clusters.length - 1];
        if (last && entry.pct - last[last.length - 1].pct < 5) last.push(entry);
        else clusters.push([entry]);
      }
      const pins = clusters.map((group, order) => {
        const head = group.reduce((best, entry) => (recordEpoch(entry.record) > recordEpoch(best.record) ? entry : best), group[0]);
        const logo = providerLogo(head.ref.provider);
        const label = group.map((entry) => T("profile.playback.resumeAt", { name: accountName(entry.ref), position: stampOf(entry) })).join(", ");
        const mark = group.length > 1 ? `<b>${esc(numberFmt.format(group.length))}</b>` : logo ? `<img src="${esc(logo)}" alt="" loading="lazy">` : `<b>${esc(head.ref.provider.slice(0, 2))}</b>`;
        return `<span class="cw-tape-pin${group.length > 1 ? " is-group" : ""}" style="--at:${head.pct}%;--o:${order}" title="${esc(label)}" role="img" aria-label="${esc(label)}">${mark}</span>`;
      }).join("");
      const rail = `<span class="cw-tape-rail"><i style="width:${top}%"></i></span>${pins}`;
      const track = canAct() && item.can_update_progress
        ? `<button type="button" class="cw-tape-track" data-playback-seek="${esc(key)}" title="${TH("profile.playback.seekHint")}" aria-label="${esc(`${T("profile.playback.edit")}: ${title}`)}">${rail}</button>`
        : `<span class="cw-tape-track" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${Math.round(top)}" aria-label="${TH("profile.rows.progress")}">${rail}</span>`;
      const liveBadge = live === "playing" || live === "buffering"
        ? `<span class="cw-hist-badge cw-play-live"><span class="cw-play-live-dot" aria-hidden="true"></span>${live === "playing" ? TH("profile.playback.playingNow") : TH("profile.playback.buffering")}</span>`
        : "";
      const buttons = [
        conflict && conflict.targets.length && canAct() ? `<button type="button" class="cw-btn cw-tape-align" data-playback-align="${esc(key)}"><span class="material-symbols-rounded" aria-hidden="true">sync</span><span>${TH("profile.playback.alignLatest")}</span></button>` : "",
        canAct() && item.can_mark_watched ? `<button type="button" class="cw-btn cw-tape-done" data-playback-quick="${esc(key)}" aria-label="${esc(`${T("profile.playback.markWatchedTitle")}: ${title}`)}"><span class="material-symbols-rounded" aria-hidden="true">check_circle</span><span>${TH("profile.playback.markWatchedTitle")}</span></button>` : "",
        actions(item, key),
      ].join("");
      return `<article class="cw-tape${state.selected.has(key) ? " is-selected" : ""}" data-playback-key="${esc(key)}" style="--i:${index}">
        <button class="cw-tape-art cw-play-open" type="button" data-profile-poster-key="${esc(storePosterItem(item))}" aria-label="${esc(T("profile.cards.showDetailsFor", { title }))}">
          ${tapeArt(item)}
          ${liveBadge}
          ${lead ? `<span class="cw-tape-stamp">${esc(stampOf(lead))}</span>` : ""}
        </button>
        ${selectBox(key)}
        <div class="cw-tape-body">
          <div class="cw-tape-head">
            <span class="cw-tape-titles"><strong class="cw-tape-title">${esc(title)}</strong><span class="cw-tape-sub">${esc(sub)}${trackerBadges(item)}</span></span>
            ${remaining ? `<span class="cw-tape-left">${esc(remaining)}</span>` : ""}
          </div>
          ${track}
          <div class="cw-tape-foot">
            <span class="cw-hist-providers">${providerChips(item)}</span>
            ${conflict ? `<span class="cw-tape-conflict"><span class="material-symbols-rounded" aria-hidden="true">call_split</span>${esc(T("profile.playback.positionsDiffer", { gap: conflict.gap }))}</span>` : ""}
            <span class="cw-tape-actions">${buttons}</span>
          </div>
        </div>
      </article>`;
    }

    function shelf() {
      const groups = { live: [], almost: [], progress: [], forgotten: [] };
      state.items.forEach((item) => groups[shelfGroup(item)].push(item));
      const icons = { live: "play_circle", almost: "flag", progress: "pause_circle", forgotten: "hourglass_bottom" };
      let index = 0;
      return sectionsOrder("hub_playback", Object.keys(groups)).filter((group) => groups[group].length).map((group) => {
        const items = groups[group];
        const bulk = group === "forgotten" && canAct()
          ? `<span class="cw-tape-group-actions">${items.some((item) => item.can_mark_watched) ? `<button type="button" class="cw-btn" data-playback-group="${group}" data-playback-group-action="mark_watched"><span class="material-symbols-rounded" aria-hidden="true">done_all</span><span>${TH("profile.playback.markAll")}</span></button>` : ""}${items.some((item) => item.can_remove_progress) ? `<button type="button" class="cw-btn" data-playback-group="${group}" data-playback-group-action="remove_progress"><span class="material-symbols-rounded" aria-hidden="true">delete_sweep</span><span>${TH("profile.playback.clearAll")}</span></button>` : ""}</span>`
          : "";
        return `<section class="cw-tape-group" data-shelf-group="${group}">
          <div class="cw-tape-group-head"><span class="cw-tape-group-title"><span class="material-symbols-rounded" aria-hidden="true">${icons[group]}</span><h3>${TH(`profile.playback.groups.${group}`)}</h3><span class="cw-un-count">${esc(count(items.length))}</span></span><span class="cw-tape-group-hint">${TH(`profile.playback.groups.${group}Hint`)}</span>${bulk}</div>
          <div class="cw-tape-list">${items.map((item) => tape(item, index++)).join("")}</div>
        </section>`;
      }).join("");
    }

    async function alignLatest(item) {
      const conflict = conflictOf(item);
      if (!conflict?.targets.length || state.pendingAction) return;
      const title = T("profile.playback.alignConfirm", { count: conflict.targets.length, name: accountName(conflict.latest.ref), position: stampOf(conflict.latest) });
      const confirmed = window.CW?.MobileUI?.mobile()
        ? await window.CW.MobileUI.confirm({ title, message: "", confirmLabel: T("profile.playback.alignLatest") })
        : window.confirm(title);
      if (!confirmed) return;
      await runAction("update_progress", [item], { percent: Math.round(conflict.latest.pct * 100) / 100, only: conflict.targets.map((entry) => entry.record) });
    }

    function emptyMessage() {
      const configured = state.providers.filter((p) => p.configured && p.read);
      if (!configured.length) return T("profile.playback.emptyConnect");
      if (!configured.some((p) => p.included !== false)) return T("profile.playback.emptyEnable");
      if (state.loading.length) return T("profile.playback.emptyWaiting");
      return state.errors.length ? T("profile.playback.emptyFailed") : T("profile.playback.emptyNothing");
    }

    let playbackPaint = null;
    function paint() {
      const host = q("list");
      if (!host) return;
      const signature = JSON.stringify([state.items, state.view, sectionsOrder("hub_playback", ["live", "almost", "progress", "forgotten"]), sectionsOff("hub_playback"), state.timeline, state.filters.sort, profileDateTime.timeZone(), profile?.preferences?.time_format, profile?.preferences?.date_format, state.items.length ? "" : emptyMessage()]);
      if (playbackPaint?.signature === signature && playbackPaint.node === host.firstChild) { syncSelection(); return; }
      timelineImages.release(host);
      const list = state.view === "list";
      const first = !playbackPaint;
      host.dataset.view = state.view;
      if (!state.items.length) {
        host.innerHTML = emptySections("playback", emptyMessage(), "play_circle");
        playbackPaint = {signature, node:host.firstChild};
        syncSelection();
        return;
      }
      const render = (item) => (list ? row(item) : card(item));
      if (state.view === "shelf") {
        host.innerHTML = shelf();
        if (first) {
          host.classList.add("is-entering");
          window.setTimeout(() => host.classList.remove("is-entering"), 1400);
        }
      } else if (!state.timeline || state.filters.sort !== "last_updated") {
        host.innerHTML = `<section class="cw-hist-day"><div class="cw-hist-day-body">${state.items.map(render).join("")}</div></section>`;
      } else {
        const dayFmt = timelineFormatter({ weekday: "long", day: "numeric", month: "long", year: "numeric" });
        const groups = [];
        for (const item of state.items) {
          const epoch = pausedEpoch(item);
          const key = timelineDayKey(epoch);
          const last = groups[groups.length - 1];
          if (last && last.key === key) last.items.push(item);
          else groups.push({ key, epoch, items: [item] });
        }
        host.innerHTML = groups.map((group) => `<section class="cw-hist-day" data-timeline-month="${esc(timelineMonthKey(group.epoch))}">
          <div class="cw-hist-day-head">
            <span class="material-symbols-rounded" aria-hidden="true">pause_circle</span>
            <h3>${esc(group.epoch ? dayFmt(group.epoch) : T("profile.records.unknownDate"))}</h3>
            <span class="cw-hist-day-count">${esc(`${count(group.items.length)} unfinished`)}</span>
          </div>
          <div class="cw-hist-day-body">${group.items.map(render).join("")}</div>
        </section>`).join("");
      }
      playbackPaint = {signature, node:host.firstChild};
      timelineImages.observe(host);
      refreshProviderStrips(host);
      syncSelection();
      if (list) void hydrateRowMeta(host, state.items);
    }

    function syncActionUI() {
      const pending = state.pendingAction;
      const feedback = state.actionFeedback;
      const icons = { update_progress: "edit", mark_watched: "check_circle", remove_progress: "delete" };
      panel()?.querySelectorAll("[data-playback-menu]").forEach((button) => { button.disabled = !!pending; });
      panel()?.querySelectorAll("[data-playback-bulk]").forEach((button) => {
        const action = button.dataset.playbackAction || button.dataset.playbackBulk;
        const active = !!pending && pending.action === action && (button.dataset.playbackBulk ? pending.bulk : pending.keys.has(button.dataset.playbackKey));
        const result = feedback?.action === action ? (button.dataset.playbackBulk ? (feedback.bulk ? feedback.outcome : "") : feedback.results.get(button.dataset.playbackKey)) : "";
        button.disabled = !!pending;
        button.setAttribute("aria-busy", String(active && !result));
        button.dataset.actionResult = result || "";
        const label = result ? `${actionTitle(action)}: ${T(result === "success" ? "profile.page.completed" : "profile.page.failed")}` : active ? pending.message : actionTitle(action);
        button.title = label;
        button.setAttribute("aria-label", label);
        const icon = button.querySelector(".material-symbols-rounded");
        if (icon) icon.textContent = result ? (result === "success" ? "check" : "close") : active ? "progress_activity" : icons[action];
      });
      panel()?.querySelectorAll("[data-playback-bulk-select], [data-playback-select]").forEach((control) => {
        control.disabled = !!pending;
      });
      q("list")?.querySelectorAll("article[data-playback-key]").forEach((node) => {
        const key = node.dataset.playbackKey;
        const result = feedback?.results.get(key) || "";
        if (result) setRecordPhase(node, result === "success" ? "leaving" : "failed", feedback.action);
        else setRecordPhase(node, pending?.sent && pending.keys.has(key) ? "working" : "", pending?.action);
      });
      renderSync();
    }

    function showActionResult(action, items, payloads, results, bulk) {
      const successful = (result) => !!result?.ok && result.playback_cleanup_result?.ok !== false;
      state.actionFeedback = {
        action,
        bulk,
        outcome: results.length === payloads.length && results.every(successful) ? "success" : "failure",
        results: new Map(items.map((item) => {
          const records = recordsOf(item);
          const matches = payloads.flatMap((payload, index) => records.includes(payload.record) ? [results[index]] : []);
          return [keyOf(item), matches.length && matches.every(successful) ? "success" : "failure"];
        })),
      };
      syncActionUI();
    }

    function syncSelection() {
      syncActionUI();
      const host = q("list");
      host?.querySelectorAll("article[data-playback-key]").forEach((node) => {
        const selected = state.selected.has(node.dataset.playbackKey);
        node.classList.toggle("is-selected", selected);
        const box = node.querySelector("[data-playback-select]");
        if (box) box.checked = selected;
      });
      host?.classList.toggle("has-selection", state.selected.size > 0);
      const bar = q("bulk");
      if (!bar) return;
      if (!canAct()) {
        state.selected.clear();
        bar.hidden = true;
        window.CW?.SelectionBar?.update(bar, 0);
        return;
      }
      bar.hidden = state.selected.size === 0;
      const label = bar.querySelector("[data-playback-count]");
      if (label && state.selected.size) label.textContent = count(state.selected.size);
      window.CW?.SelectionBar?.update(bar, state.selected.size);
    }

    function tile(label, note, value, filter = null) {
      const active = !!filter && state.filters[filter.key] === filter.value;
      const tag = filter ? "button" : "span";
      const attrs = filter ? ` type="button" data-playback-filter="${esc(filter.key)}" data-playback-value="${esc(filter.value)}" aria-pressed="${active}"` : "";
      return `<${tag} class="cw-hub-records-stat${active ? " active" : ""}" title="${esc(note)}"${attrs}><strong>${esc(value)}</strong><span>${esc(label)}</span></${tag}>`;
    }

    const offered = (section, filter, value) => state.filters[filter] === value || !sectionsOff("hub_playback").includes(section);

    function renderMetrics() {
      const host = q("metrics");
      if (!host) return;
      const summary = state.summary || {};
      const readable = state.providers.filter((p) => p.read && p.configured && p.included !== false).length;
      const failing = new Set(state.errors.map((error) => `${error.provider}:${error.instance_id}`)).size;
      const pending = state.loading.filter(entry => !entry.cached).length;
      host.innerHTML = [
        tile(T("profile.tiles.unfinished"), T("profile.tiles.acrossPlayers"), count(summary.total ?? state.total)),
        offered("almost", "progress", "90:100") ? tile(T("profile.playback.almostDone"), T("profile.tiles.ninetyWatched"), count(summary.almost_done), { key: "progress", value: "90:100" }) : "",
        offered("forgotten", "age", "older_30d") ? tile(T("profile.tiles.paused30"), T("profile.tiles.pausedOver30"), count(summary.stale), { key: "age", value: "older_30d" }) : "",
        tile(T("settings.sync.providers"), failing ? T("profile.tiles.needAttention", { count: failing }) : pending ? T("profile.tiles.stillLoading", { count: pending }) : T("profile.tiles.allResponding"), `${count(Math.max(0, readable - failing - pending))}/${count(readable)}`),
      ].join("");
    }

    function renderTypes() {
      const host = q("types");
      if (!host) return;
      const summary = state.summary || {};
      const rows = [["", "apps", T("profile.types.all"), summary.total], ["movie", "movie", T("common.media.movies"), summary.movies], ["episode", "play_circle", T("common.media.episodes"), summary.episodes]];
      if (Number(summary.anime) > 0 || state.filters.type === "anime_episode") rows.push(["anime_episode", "animation", T("common.media.anime"), summary.anime]);
      const shown = rows.filter(([value, , , amount]) => !value || Number(amount) > 0 || state.filters.type === value);
      host.parentElement.hidden = shown.length < 2;
      host.innerHTML = shown.map(([value, icon, label, amount]) => `<button class="${state.filters.type === value ? "active" : ""}" type="button" data-playback-type="${esc(value)}" aria-pressed="${state.filters.type === value}">
          <span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span>
          <span>${esc(label)}</span>
          <strong>${esc(count(amount))}</strong>
        </button>`).join("");
    }

    function renderProviders() {
      const select = q("provider");
      if (!select) return;
      const readable = state.providers.filter((p) => p.read && p.configured && p.included !== false);
      if (state.linkProvider) {
        const value = linkedProviderValue(state.linkProvider, readable.map((p) => ({ provider: p.provider, value: `${p.provider}:${p.instance_id || "default"}` })));
        state.linkProvider = "";
        if (value !== state.filters.provider) {
          state.filters.provider = value;
          void load();
        }
      }
      const options = [`<option value="">${TH("profile.records.allProviders")}</option>`].concat(readable.map((p) => {
        const provider = String(p.provider || "");
        const instance = String(p.instance_id || "default");
        const label = String(p.instance_label || "").trim() || visibleProviderLabel(provider) || provider.toUpperCase();
        return `<option value="${esc(provider)}:${esc(instance)}" data-provider="${esc(provider)}" data-label="${esc(label)}">${esc(label)}</option>`;
      })).join("");
      if (select.dataset.signature !== options) {
        select.innerHTML = options;
        select.dataset.signature = options;
      }
      if (![...select.options].some((option) => option.value === state.filters.provider)) state.filters.provider = "";
      select.value = state.filters.provider;
      enhanceCollectionProviderSelect(select);
      syncFilterChrome();
    }

    function enhanceSelects() {
      if (typeof window.CW?.IconSelect?.enhance !== "function") return;
      const enhance = (select, icons, fallback) => {
        if (!select) return;
        window.CW.IconSelect.enhance(select, {
          className: "cw-profile-collection-select",
          menuClassName: "cw-profile-collection-menu",
          menuMinWidth: 220,
          getOptionData: (value, option) => ({ label: option?.textContent?.trim() || fallback, icons: [{ symbol: icons[value] || icons[""] }] }),
        });
      };
      enhance(q("progress"), { "": "donut_large", "90:100": "flag" }, T("profile.playback.title"));
      enhance(q("age"), { "": "schedule", older_30d: "hourglass_bottom" }, T("profile.playback.paused"));
      enhance(q("sort"), { "": "sort", last_updated: "schedule", progress_high: "trending_up", progress_low: "trending_down", remaining_time: "timer", rating_high: "star", title: "sort_by_alpha", provider: "hub" }, T("common.labels.sort"));
    }

    function renderErrors() {
      const host = q("errors");
      const status = q("status");
      if (!host) return;
      if (!state.errors.length) {
        host.hidden = true;
        host.innerHTML = "";
        if (status) delete status.dataset.issues;
        return;
      }
      const partial = state.items.length > 0;
      const chips = state.errors.slice(0, 6).map((error) => {
        const provider = String(error?.provider || "").trim();
        const logo = provider ? providerLogLogo(provider) : "";
        const status = error?.remote_status ? `HTTP ${error.remote_status}` : String(error?.error_code || "").replace(/_/g, " ");
        return `<span class="cw-play-error" title="${esc(error?.message || "")}">
          ${logo ? `<img src="${esc(logo)}" alt="" onerror="this.remove()">` : `<span class="material-symbols-rounded" aria-hidden="true">warning</span>`}
          <strong>${esc(errorName(error))}</strong><span>${esc(errorTitle(error))}${status ? ` · ${esc(status)}` : ""}</span>
        </span>`;
      }).join("");
      const more = state.errors.length > 6 ? `<span class="cw-play-error-more">+${count(state.errors.length - 6)} more</span>` : "";
      host.innerHTML = `${chips}${more}`;
      host.hidden = false;
      if (status) status.dataset.issues = partial ? "partial" : "failed";
    }

    function syncLabel() {
      if (!state.syncedAt) return "not yet";
      const minutes = Math.floor(Math.max(0, Date.now() - state.syncedAt) / 60000);
      if (minutes < 1) return "just now";
      if (minutes < 60) return `${minutes} min ago`;
      const hours = Math.floor(minutes / 60);
      if (hours < 24) return `${hours}h ago`;
      const days = Math.floor(hours / 24);
      return `${days} day${days === 1 ? "" : "s"} ago`;
    }

    function renderSync() {
      const host = q("sync");
      if (host) {
        host.dataset.state = state.busy || state.loading.length ? "refreshing" : state.failed ? "failed" : "ready";
        const label = host.querySelector("strong");
        if (label) label.textContent = state.syncedAt ? syncLabel() : state.busy || state.loading.length ? "loading" : syncLabel();
      }
      const refresh = q("refresh");
      if (refresh) {
        refresh.disabled = state.busy || !!state.pendingAction;
        refresh.classList.toggle("is-spinning", state.busy || !!state.loading.length);
      }
    }

    function renderPager() {
      const footer = q("footer");
      if (!footer) return;
      const total = state.total;
      const pageCount = total ? Math.ceil(total / state.pageSize) : 1;
      state.page = Math.min(Math.max(1, state.page), pageCount);
      state.pageCount = pageCount;
      footer.hidden = !total;
      const start = total ? (state.page - 1) * state.pageSize : 0;
      const end = total ? Math.min(start + state.pageSize, total) : 0;
      const label = q("page-label");
      if (label) label.textContent = total ? T("profile.records.showingRange", { start: start + 1, end, total }) : "";
      const pages = q("pages");
      if (!pages) return;
      const step = (target, icon, title, disabled) => `<button type="button" data-playback-page="${target}" title="${title}" aria-label="${title}"${disabled ? " disabled" : ""}><span class="material-symbols-rounded" aria-hidden="true">${icon}</span></button>`;
      const numbers = collectionPageNumbers(state.page, pageCount).map((entry) => {
        if (entry === "gap") return `<span class="cw-collection-gap" aria-hidden="true">…</span>`;
        const active = entry === state.page;
        return `<button type="button" class="${active ? "active" : ""}" data-playback-page="${entry}"${active ? ' aria-current="page" disabled' : ""}>${numberFmt.format(entry)}</button>`;
      }).join("");
      pages.innerHTML = step(state.page - 1, "chevron_left", T("common.paging.previous"), state.page <= 1) + numbers + step(state.page + 1, "chevron_right", T("common.paging.next"), state.page >= pageCount);
    }

    let monthBar = null;
    const bar = () => monthBar || (monthBar = createMonthBar({
      host: () => q("timeline"),
      noun: (value) => T("profile.nouns.unfinished", { count: Number(value) || 0 }),
      zoom: state.zoom,
      onZoom: (level) => {
        state.zoom = level;
        savePrefs();
      },
      onJump: (month) => void load({ month }),
    }));

    function renderTimeline() {
      const dated = (state.filters.sort || "last_updated") === "last_updated";
      bar().render(state.timeline && dated ? state.months : [], {
        visible: new Set(state.items.map((item) => timelineMonthKey(pausedEpoch(item)))),
        key: "playback",
      });
    }

    function syncViewButtons() {
      panel()?.querySelectorAll("[data-playback-view]").forEach((btn) => {
        const active = btn.dataset.playbackView === state.view;
        btn.classList.toggle("active", active);
        btn.setAttribute("aria-pressed", String(active));
      });
      panel()?.querySelectorAll("[data-playback-timeline]").forEach((btn) => {
        btn.classList.toggle("active", state.timeline);
        btn.setAttribute("aria-pressed", String(state.timeline));
        btn.title = state.timeline ? T("profile.records.hideTimeline") : T("profile.records.showTimeline");
        btn.setAttribute("aria-label", btn.title);
      });
    }

    function query({ force = false, all = false, month = "" } = {}) {
      const params = new URLSearchParams();
      const [provider, instance] = String(state.filters.provider || "").split(":");
      if (provider) params.set("provider", provider);
      if (instance) params.set("instance_id", instance);
      if (state.filters.type) params.set("media_type", state.filters.type);
      if (state.filters.age) params.set("age", state.filters.age);
      if (state.filters.search) params.set("search", state.filters.search);
      if (state.filters.trackerStatus) params.set("tracker_status", state.filters.trackerStatus);
      if (state.filters.trackerTag) params.set("tracker_tag", state.filters.trackerTag);
      params.set("sort", state.filters.sort || "last_updated");
      if (state.filters.progress) {
        const [min, max] = state.filters.progress.split(":");
        if (min) params.set("progress_min", min);
        if (max) params.set("progress_max", max);
      }
      const hide = sectionsOff("hub_playback");
      if (hide.length) params.set("hide", hide.join(","));
      params.set("page", all ? "1" : String(state.page));
      params.set("page_size", all ? "250" : String(state.pageSize));
      if (force) params.set("force_refresh", "true");
      if (month && !all) params.set("month", month);
      return params.toString();
    }

    async function load({ force = false, scroll = false, month = "", background = false } = {}) {
      rememberMobileState('playback', state.filters, Object.keys(state.filters));
      rememberMobileState('playback-page', state, ['page']);
      savePrefs();
      const revision = state.revision;
      clearTimeout(state.loadingTimer);
      const seq = ++state.seq;
      state.busy = !background;
      renderSync();
      const host = q("list");
      const snapshot = listSnapshot(`/api/playback_progress/items?${query({month})}&layout=${state.view}&timeline=${state.timeline}`, data => {
        noteTracker(data);
        ensureTrackerFilters(panel(), "playback", { status: state.filters.trackerStatus, tag: state.filters.trackerTag }, (name, value) => {
          state.filters[name === "status" ? "trackerStatus" : "trackerTag"] = value;
          syncFilterChrome();
          state.page = 1;
          void load();
        });
        state.items = Array.isArray(data.items) ? data.items : [];
        if (Array.isArray(data.providers)) state.providers = data.providers;
        state.errors = Array.isArray(data.errors) ? data.errors : [];
        state.loading = Array.isArray(data.loading) ? data.loading : [];
        if (!state.loading.length && data.refreshed_at) state.syncedAt = Date.parse(data.refreshed_at) || state.syncedAt;
        if (data.ok === false && !state.errors.length) {
          state.errors = [{ provider: "", provider_label: T("profile.playback.label"), message: data.message || data.error || T("profile.playback.requestFailedDot"), retryable: true }];
        }
        state.failed = data.ok === false;
        if (data.summary && typeof data.summary === "object") state.summary = data.summary;
        updateAccounts(data);
        state.total = Number(data.total || 0);
        state.page = Number(data.page || state.page) || 1;
        state.loaded = true;
        renderMetrics();
        renderTypes();
        renderProviders();
        renderErrors();
        renderPager();
        paint();
        state.months = Array.isArray(data.months) ? data.months : [];
        renderTimeline();
        renderSync();
        hubSide()?.listChanged("playback");
        if (state.filters.search && !state.loading.length) pickHubSearch("playback", host);
      }, host);
      if (host && !state.loaded && !snapshot.restored) {
        timelineImages.release(host);
        host.dataset.view = state.view;
        host.innerHTML = `<div class="cw-hist-day-body">${state.view === "grid" ? skeleton("historyCard", 8) : skeleton("collectionRow", 6)}</div>`;
      }
      if (!background) host?.setAttribute("aria-busy", "true");
      const checks = state.selected.size > 0 && sectionsOff("hub_playback").length > 0;
      const data = await request(`/api/playback_progress/items?${query({ force, month })}${checks ? "&hidden_records=true" : ""}`);
      if (seq !== state.seq || !snapshot.current()) return;
      const gone = new Set(data.hidden_records || []);
      delete data.hidden_records;
      state.busy = false;
      host?.removeAttribute("aria-busy");
      if (data.ok === false) state.loading = [];
      if (data.ok === false && snapshot.restored) {
        state.failed = true;
        renderSync();
        return;
      }
      if (data.ok === false) {
        state.errors = [{provider:"", provider_label:T("profile.playback.label"), message:data.message || data.error || T("profile.playback.requestFailedDot"), retryable:true}];
        state.failed = true;
        if (host) host.innerHTML = empty(T("profile.playback.loadFailed"), "error");
        renderErrors();
      } else {
        for (const [key, item] of [...state.selected]) if (recordsOf(item).some((record) => gone.has(`${endpointKey(record)}:${record.remote_id}`))) state.selected.delete(key);
        snapshot.update(data);
        syncSelection();
        state.loaded = true;
        state.loadedRevision = revision;
        if (!data.loading?.length) state.syncedAt = Date.now();
        state.failed = false;
      }
      renderSync();
      if (data.loading?.length) state.loadingTimer = setTimeout(() => {
        if (!document.hidden && panel()?.classList.contains("active")) void load({background:true});
      }, 1500);
      else if (!checks && data.ok !== false && state.selected.size && sectionsOff("hub_playback").length) void load({background:true});
      if (month) {
        (q("list")?.querySelector(`[data-timeline-month="${month}"]`) || q("list"))?.scrollIntoView({ block: "start", behavior: "auto" });
      } else if (scroll) {
        panel()?.scrollIntoView({ block: "start", behavior: "smooth" });
      }
    }

    const FILTER_DEFAULTS = { provider: "", progress: "", age: "", sort: "last_updated", trackerStatus: "", trackerTag: "" };

    function activeFilterCount() {
      return Object.entries(FILTER_DEFAULTS).filter(([key, fallback]) => (cwTracker || !key.startsWith("tracker")) && (state.filters[key] || "") !== fallback).length;
    }

    function syncFilterChrome() {
      const badge = q("filters-count");
      if (!badge) return;
      const total = activeFilterCount();
      badge.textContent = String(total);
      badge.hidden = !total;
    }

    function toggleFilters(force) {
      const panel = q("filters-panel");
      const btn = q("filters-btn");
      if (!panel || !btn) return;
      if (panel.closest(".cw-hub-mobile-sheet,.cw-hub-filterpop")) return;
      const open = typeof force === "boolean" ? force : panel.hidden;
      panel.hidden = !open;
      btn.setAttribute("aria-expanded", String(open));
    }

    function clearFilters() {
      Object.entries(FILTER_DEFAULTS).forEach(([key, fallback]) => {
        state.filters[key] = fallback;
        const select = selects()[key];
        if (select) select.value = fallback;
      });
      enhanceSelects();
      syncFilterChrome();
      state.page = 1;
      void load();
    }

    function setFilter(key, value) {
      state.filters[key] = value;
      const select = selects()[key];
      if (select && select.value !== value) {
        select.value = value;
        enhanceSelects();
      }
      syncFilterChrome();
      state.page = 1;
      void load();
    }

    function askProgress(defaultValue, recordCount, maxExclusive = 100) {
      const dialog = q("edit");
      const range = q("edit-range");
      const value = q("edit-value");
      const sub = q("edit-sub");
      const error = q("edit-error");
      const form = dialog?.querySelector("form");
      if (!dialog?.showModal || !range || !value || !form) return Promise.resolve(null);
      const upper = Math.max(3, Math.min(Number(maxExclusive) || 100, 100));
      const top = sliderMax(upper);
      const initial = Math.max(2, Math.min(top, Math.round(Number(defaultValue) || 25)));
      range.max = String(top);
      value.max = String(Math.round((upper - 0.01) * 100) / 100);
      range.value = String(initial);
      value.value = String(initial);
      if (sub) sub.textContent = `${recordCount || 1} provider record${recordCount === 1 ? "" : "s"}`;
      if (error) error.textContent = "";
      return new Promise((resolve) => {
        let result = null;
        const parent = dialog.parentNode;
        const next = dialog.nextSibling;
        const relocate = activeHubTab() === "overview";
        if (relocate) $(".cw-profile-shell").append(dialog);
        const onCancel = (event) => {
          if (event.target?.closest?.("[data-playback-dialog-cancel]")) dialog.close();
        };
        const fromRange = () => {
          value.value = range.value;
          if (error) error.textContent = "";
        };
        const fromValue = () => {
          range.value = String(Math.max(2, Math.min(top, Math.round(Number(value.value) || initial))));
          if (error) error.textContent = "";
        };
        const onSubmit = (event) => {
          event.preventDefault();
          const percent = Number(value.value);
          if (!Number.isFinite(percent) || percent < 2 || percent >= upper) {
            if (error) error.textContent = T("profile.playback.rangeError", { upper: `${Math.round(upper * 100) / 100}%` });
            return;
          }
          result = Math.round(percent * 100) / 100;
          dialog.close();
        };
        const onClose = () => {
          range.removeEventListener("input", fromRange);
          value.removeEventListener("input", fromValue);
          form.removeEventListener("submit", onSubmit);
          dialog.removeEventListener("close", onClose);
          dialog.removeEventListener("click", onCancel);
          if (relocate) parent.insertBefore(dialog, next);
          resolve(result);
        };
        range.addEventListener("input", fromRange);
        value.addEventListener("input", fromValue);
        form.addEventListener("submit", onSubmit);
        dialog.addEventListener("close", onClose);
        dialog.addEventListener("click", onCancel);
        if (!window.CW?.MobileUI?.openDialog(dialog)) dialog.showModal();
        value.focus();
        value.select?.();
      });
    }

    async function runAction(action, items, { confirmFirst = false, initial = null, percent = null, only = null } = {}) {
      if (!canAct() || !items.length || state.pendingAction) return;
      const payloads = actionPayloads(items, action).filter((payload) => !only || only.includes(payload.record));
      if (!payloads.length) {
        toast(`${actionTitle(action)} is not supported for ${items.length === 1 ? "this record" : "the selected records"}.`, true);
        return;
      }
      clearTimeout(state.actionFeedbackTimer);
      state.actionFeedback = null;
      state.pendingAction = {
        action,
        keys: new Set(items.map(keyOf)),
        bulk: confirmFirst,
        message: action === "mark_watched" ? T("profile.playback.markingWatched") : action === "remove_progress" ? T("profile.playback.removingProgress") : T("profile.playback.updatingProgress"),
      };
      syncActionUI();
      try {
        let progressPercent = null;
        if (action === "update_progress" && percent != null) {
          progressPercent = percent;
        } else if (action === "update_progress") {
          const records = payloads.map((payload) => payload.record);
          const max = editableMax(records);
          progressPercent = await askProgress(initial ?? averageProgress(records, max), payloads.length, max);
          if (progressPercent == null) return;
        } else if (confirmFirst) {
          const skipped = items.flatMap(recordsOf).length - payloads.length;
          const note = skipped ? ` ${skipped} unsupported record${skipped === 1 ? "" : "s"} will be skipped.` : "";
          const title = `${actionTitle(action)} for ${payloads.length} provider record${payloads.length === 1 ? "" : "s"}?`;
          const confirmed = window.CW?.MobileUI?.mobile()
            ? await window.CW.MobileUI.confirm({title, message:note.trim(), confirmLabel:actionTitle(action), danger:action === 'remove_progress'})
            : window.confirm(`${title}${note}`);
          if (!confirmed) return;
        }
        state.pendingAction.sent = true;
        syncActionUI();
        let succeeded = false;
        if (payloads.length === 1 && items.length === 1 && !items[0].is_combined) {
          const urls = {
            mark_watched: "/api/playback_progress/actions/mark_watched",
            update_progress: "/api/playback_progress/actions/update_progress",
            remove_progress: "/api/playback_progress/actions/remove",
          };
          const res = await postJson(urls[action], { ...payloads[0], progress_percent: progressPercent });
          succeeded = !!res.ok;
          showActionResult(action, items, payloads, [res], confirmFirst);
          toast(res.message || (res.ok ? T("common.status.done") : T("profile.playback.actionFailed")), !res.ok);
        } else {
          const res = await postJson("/api/playback_progress/actions/bulk", { action, progress_percent: progressPercent, items: payloads });
          if (res.ok === false && !Array.isArray(res.results)) {
            showActionResult(action, items, payloads, [], confirmFirst);
            toast(res.message || T("profile.playback.actionFailed"), true);
            return;
          }
          const done = Number(res.successful) || 0;
          succeeded = done > 0;
          showActionResult(action, items, payloads, Array.isArray(res.results) ? res.results : payloads.map(() => ({ ok: done === payloads.length })), confirmFirst);
          const results = Array.isArray(res.results) ? res.results : [];
          const problems = payloads.flatMap((payload, index) => results[index] && !results[index].ok ? [`${accountName({ provider: payload.provider, instance: payload.instance_id || "default" })}: ${results[index].message || T("profile.playback.actionFailed")}`] : []);
          const title = T({ update_progress: "profile.playback.result.updated", mark_watched: "profile.playback.result.marked", remove_progress: "profile.playback.result.removed" }[action]);
          if (!succeeded) toast(T("profile.playback.actionFailed"), true, { detail: problems.slice(0, 3).join(" · ") });
          else if (done < payloads.length) toast(title, false, { tone: "warn", detail: [T("profile.playback.result.partial", { done, total: payloads.length }), ...problems.slice(0, 3)].join(" · ") });
          else toast(title, false, { detail: T("profile.playback.result.providers", { count: done }) });
        }
        if (!succeeded) return;
        await new Promise((resolve) => setTimeout(resolve, 750));
        items.forEach((item) => state.selected.delete(keyOf(item)));
        await load({ background: true });
        if (activeHubTab() === "overview") await loadOverview({force:true});
      } catch (error) {
        if (!state.actionFeedback) showActionResult(action, items, payloads, [], confirmFirst);
        toast(error?.message || T("profile.playback.actionUnknown"), true);
      } finally {
        state.pendingAction = null;
        syncActionUI();
        if (state.actionFeedback) {
          const feedback = state.actionFeedback;
          state.actionFeedbackTimer = setTimeout(() => {
            if (state.actionFeedback !== feedback) return;
            state.actionFeedback = null;
            syncActionUI();
          }, 2000);
        }
      }
    }

    function setSelectAllBusy(busy) {
      const button = panel()?.querySelector('[data-playback-bulk-select="all"]');
      if (!button) return;
      button.setAttribute("aria-busy", String(busy));
      const icon = button.querySelector(".material-symbols-rounded");
      if (icon) icon.textContent = busy ? "progress_activity" : "checklist";
      if (busy) button.title = T("profile.filters.providersLoading");
      else button.removeAttribute("title");
    }

    async function selectAllResults() {
      if (state.pendingAction || state.selectingAll) return;
      state.selectingAll = true;
      setSelectAllBusy(true);
      try {
        const epoch = state.selectionEpoch || 0;
        const url = `/api/playback_progress/items?${query({ all: true })}`;
        const current = () => epoch === (state.selectionEpoch || 0) && url === `/api/playback_progress/items?${query({ all: true })}`;
        let data = await request(url);
        while (data?.loading?.length && !state.pendingAction && panel()?.classList.contains("active") && current()) {
          await new Promise(resolve => setTimeout(resolve, 1500));
          if (!document.hidden) data = await request(url);
        }
        if (state.pendingAction || data?.loading?.length || !current()) return;
        (Array.isArray(data.items) ? data.items : []).forEach((item) => state.selected.set(keyOf(item), item));
        syncSelection();
      } finally {
        state.selectingAll = false;
        setSelectAllBusy(false);
      }
    }

    let settingsProfiles = [];

    function settingsMarkup(data) {
      const profiles = Array.isArray(data?.profiles) ? data.profiles : [];
      const groups = new Map();
      profiles.filter((p) => p.configured && p.read).forEach((p) => {
        const key = String(p.provider || "").toLowerCase();
        if (!key) return;
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(p);
      });
      const sections = [...groups.entries()]
        .sort((a, b) => providerOrder(a[0]) - providerOrder(b[0]) || a[0].localeCompare(b[0]))
        .map(([provider, rows]) => {
          const label = visibleProviderLabel(provider) || provider.toUpperCase();
          const logo = providerLogLogo(provider);
          const pills = rows.map((p) => `<label class="pf-option"><input type="checkbox" data-provider="${esc(p.provider || provider)}" data-instance="${esc(p.instance_id || "default")}"${p.included !== false ? " checked" : ""}><span>${esc(settingsLabel(p))}</span></label>`).join("");
          return `<section class="pf-provider"><div class="pf-provider-head"><h4>${logo ? `<img src="${esc(logo)}" alt="" onerror="this.remove()">` : ""}${esc(label)}</h4></div><span class="pf-options">${pills}</span></section>`;
        })
        .join("");
      return sections || `<div class="cw-tl-dialog-note">${TH("profile.playback.noProviders")}</div>`;
    }

    async function openSettings() {
      if (!canConfigure()) return;
      const dialog = q("providers");
      const list = q("provider-list");
      const error = q("providers-error");
      if (!dialog?.showModal || !list) return;
      if (error) error.textContent = "";
      const submit = dialog.querySelector('[type="submit"]');
      submit.disabled = true;
      settingsProfiles = [];
      list.innerHTML = `<div class="cw-tl-dialog-note">${TH("profile.playback.loadingProfiles")}</div>`;
      if (!window.CW?.MobileUI?.openDialog(dialog)) dialog.showModal();
      document.getElementById("profile-playback-providers-title")?.focus({ preventScroll: true });
      const data = await request("/api/playback_progress/settings");
      if (!dialog.open) return;
      if (data.ok === false) {
        list.innerHTML = empty(T("profile.playback.settingsLoadFailed"), "error", true);
        return;
      }
      settingsProfiles = Array.isArray(data.profiles) ? data.profiles : [];
      q("grouping").value = data.grouping === "separate" ? "separate" : "automatic";
      q("grouping").dispatchEvent(new Event("change", {bubbles:true}));
      list.innerHTML = settingsMarkup(data);
      submit.disabled = false;
    }

    function resetSettings() {
      q("grouping").value = "automatic";
      q("grouping").dispatchEvent(new Event("change", {bubbles:true}));
      q("provider-list")?.querySelectorAll("input[type=checkbox][data-provider]").forEach((input) => {
        input.checked = !input.disabled;
        if (input.disabled) input.dataset.included = "false";
      });
    }

    async function saveSettings() {
      const dialog = q("providers");
      const error = q("providers-error");
      const profiles = settingsProfiles.filter(p => !(p.configured && p.read)).map(p => ({provider:p.provider, instance_id:p.instance_id, included:p.included !== false})).concat([...(q("provider-list")?.querySelectorAll("input[type=checkbox][data-provider]") || [])].map((input) => ({
        provider: input.dataset.provider,
        instance_id: input.dataset.instance,
        included: input.disabled ? input.dataset.included !== "false" : input.checked,
      })));
      const res = await postJson(scopeUrl("/api/playback_progress/settings"), { profiles, grouping:q("grouping")?.value || "automatic" });
      if (!res.ok) {
        if (error) error.textContent = res.message || res.error || T("profile.playback.settingsSaveFailed");
        return;
      }
      dialog?.close();
      toast(T("profile.playback.settingsSaved"));
      state.selected.clear();
      if ($("#profile-panel-overview")) void loadOverview().catch(() => {});
      await load({ force: true });
    }


    function updateAccounts(data) {
      const rows = Array.isArray(data.accounts) ? data.accounts : [];
      if (!state.filters.provider) state.accounts = rows;
      else for (const row of rows) {
        const known = state.accounts.find((entry) => endpointKey(entry) === endpointKey(row));
        if (known) known.count = row.count;
        else state.accounts = [...state.accounts, row];
      }
    }

    function sideModel() {
      return {
        accounts: state.accounts.map((row) => {
          const value = `${row.provider}:${row.instance_id || "default"}`;
          return { provider: String(row.provider || ""), label: accountName({ provider: row.provider, instance: row.instance_id }), count: Number(row.count) || 0, value, active: state.filters.provider === value };
        }),
        attention: [
          { icon: "flag", label: T("profile.playback.almostDone"), count: state.summary.almost_done, filter: "progress", value: "90:100", active: state.filters.progress === "90:100", section: "almost" },
          { icon: "hourglass_bottom", label: T("profile.tiles.paused30"), count: state.summary.stale, filter: "age", value: "older_30d", active: state.filters.age === "older_30d", section: "forgotten" },
        ].filter((row) => offered(row.section, row.filter, row.value)).concat(
          state.errors.slice(0, 4).map((error) => ({ icon: "warning", label: `${errorName(error)} · ${errorTitle(error)}` })),
        ),
      };
    }

    function clearAll() {
      state.filters.type = "";
      clearFilters();
    }

    function open() {
      if (restoreMobileState('playback', state.filters, Object.keys(state.filters))) {
        restoreMobileState('playback-page', state, ['page']);
        for (const [key, control] of Object.entries({...selects(), search:q('search')})) if (control) control.value = state.filters[key];
        enhanceSelects();
        syncFilterChrome();
      } else if (!state.loaded) {
        Object.assign(state.filters, rememberedFilters(prefs, ["", "movie", "episode", "anime_episode"], q("sort")));
        if (q("sort")) q("sort").value = state.filters.sort;
        enhanceSelects();
        syncFilterChrome();
      }
      const seeded = takeHubSearch("playback").search;
      if (seeded) {
        state.linkHeld = holdPrefs({ type: "", trackerStatus: "", trackerTag: "" }, { type: prefs.type, trackerStatus: prefs.trackerStatus, trackerTag: prefs.trackerTag });
        Object.assign(state.filters, { ...FILTER_DEFAULTS, type: "", sort: state.filters.sort, search: seeded });
        for (const [key, control] of Object.entries({...selects(), search:q('search')})) if (control) control.value = state.filters[key];
        enhanceSelects();
        syncFilterChrome();
        state.page = 1;
      }
      const linkedProvider = takeHubProvider("playback");
      if (linkedProvider) {
        Object.assign(state, { linkProvider: linkedProvider, page: 1 });
        state.filters.provider = linkedProvider;
      }
      renderSync();
      if (!state.busy && (seeded || linkedProvider || !state.loaded || state.loadedRevision !== state.revision || state.loading.length || Date.now() - state.syncedAt >= HUB_REFRESH_MS)) void load({background:state.loaded});
      if (!state.clock) state.clock = window.setInterval(renderSync, 30000);
    }

    function openActions(anchor, item, openDetails) {
      if (!item || state.pendingAction) return;
      const entries = [{ label: T("profile.cards.viewDetails"), icon: "info", run: openDetails }, ...compareEntry(anchor?.closest?.("article[data-playback-key]"))];
      if (canAct()) {
        for (const [action, icon, label] of [["update_progress", "edit", T("profile.playback.edit")], ["mark_watched", "check_circle", T("profile.playback.markWatchedTitle")], ["remove_progress", "delete", T("profile.playback.removeResume")]]) {
          if (item[CAPABILITY[action]]) entries.push({ label, icon, danger: action === "remove_progress", attrs: ` data-playback-action="${action}"`, run: () => runAction(action, [item]) });
        }
        const align = pageLayout()?.look?.("playback") === "compact" && conflictOf(item)?.targets.length ? [{ label: T("profile.playback.alignLatest"), icon: "sync", run: () => void alignLatest(item) }] : [];
        entries.splice(entries.at(-1).danger ? entries.length - 1 : entries.length, 0, ...align, ...originEntry("playback", item, anchor));
      }
      withTrackerEntries(entries, item, anchor, async () => {
        await load({ background: true });
        if (activeHubTab() === "overview") await loadOverview({ force: true });
      });
      openCardActions(anchor, entries, {title:titleFor(item),subtitle:item.season != null && item.episode != null ? `S${String(item.season).padStart(2,"0")} · E${String(item.episode).padStart(2,"0")}` : ""});
    }

    function wire() {
      const host = panel();
      if (!host) return;
      $("#profile-progress")?.addEventListener("click", (event) => {
        const button = event.target?.closest?.("[data-overview-progress-menu]");
        if (!button) return;
        event.preventDefault();
        event.stopPropagation();
        const card = button.closest(".cw-cw-card,.cw-ov-card");
        openActions(button, overviewCardItems.get(card), () => card.querySelector(".cw-cw-open,.cw-ov-open")?.click());
      });
      let searchTimer = null;
      hubSide()?.register("playback", { feature: () => "progress", item: (key) => state.items.find((row) => keyOf(row) === key), model: sideModel, filter: setFilter, reload: () => load({ background: true }) });
      recordTools.set("playback", clearAll);
      q("settings")?.toggleAttribute("hidden", !canConfigure());
      enhanceSelects();
      syncViewButtons();
      syncFilterChrome();
      renderSync();
      document.addEventListener("click", (event) => {
        const panel = q("filters-panel");
        if (!panel || panel.hidden) return;
        const target = event.target;
        if (panel.contains(target)) return;
        if (target?.closest?.("[data-playback-filters-toggle]")) return;
        if (target?.closest?.(".cw-icon-select-menu")) return;
        toggleFilters(false);
      });
      document.addEventListener("keydown", (event) => {
        if (event.key === "Escape") toggleFilters(false);
      });
      let seekDrag = null;
      let seekClickUntil = 0;
      const seekPercent = (drag, clientX) => Math.max(2, Math.min(drag.top, Math.round(((clientX - drag.rect.left) / drag.rect.width) * 100)));
      const seekPreview = (drag) => {
        drag.track.style.setProperty("--seek", `${drag.pct}%`);
        drag.label.textContent = `${drag.pct}%`;
      };
      const seekEnd = (apply) => {
        const drag = seekDrag;
        if (!drag) return;
        seekDrag = null;
        seekClickUntil = Date.now() + 400;
        const clear = () => {
          drag.track.classList.remove("is-seeking");
          drag.track.style.removeProperty("--seek");
          drag.handle.remove();
        };
        if (apply) void runAction("update_progress", [drag.item], { percent: drag.pct }).finally(clear);
        else clear();
      };
      host.addEventListener("pointerdown", (event) => {
        const seek = event.target?.closest?.("[data-playback-seek]");
        if (!seek || event.button !== 0 || seekDrag || state.pendingAction) return;
        const item = state.items.find((entry) => keyOf(entry) === seek.dataset.playbackSeek);
        const records = item ? actionPayloads([item], "update_progress").map((payload) => payload.record) : [];
        const rect = seek.getBoundingClientRect();
        if (!records.length || !rect.width) return;
        event.preventDefault();
        const handle = document.createElement("span");
        handle.className = "cw-tape-seek";
        handle.setAttribute("aria-hidden", "true");
        handle.append(document.createElement("b"));
        seek.append(handle);
        seekDrag = { track: seek, item, rect, top: sliderMax(editableMax(records)), handle, label: handle.firstChild, pointer: event.pointerId, pct: 0 };
        seekDrag.pct = seekPercent(seekDrag, event.clientX);
        seek.classList.add("is-seeking");
        seek.setPointerCapture?.(event.pointerId);
        seekPreview(seekDrag);
      });
      host.addEventListener("pointermove", (event) => {
        if (!seekDrag || event.pointerId !== seekDrag.pointer) return;
        seekDrag.pct = seekPercent(seekDrag, event.clientX);
        seekPreview(seekDrag);
      });
      host.addEventListener("pointerup", (event) => {
        if (seekDrag && event.pointerId === seekDrag.pointer) seekEnd(true);
      });
      host.addEventListener("pointercancel", () => seekEnd(false));
      document.addEventListener("keydown", (event) => {
        if (event.key === "Escape") seekEnd(false);
      });
      host.addEventListener("click", (event) => {
        const target = event.target;
        const find = (key) => state.items.find((entry) => keyOf(entry) === key);
        const quick = target?.closest?.("[data-playback-quick]");
        if (quick) {
          event.preventDefault();
          const item = find(quick.dataset.playbackQuick);
          if (item) void runAction("mark_watched", [item]);
          return;
        }
        const align = target?.closest?.("[data-playback-align]");
        if (align) {
          event.preventDefault();
          const item = find(align.dataset.playbackAlign);
          if (item) void alignLatest(item);
          return;
        }
        const seek = target?.closest?.("[data-playback-seek]");
        if (seek) {
          event.preventDefault();
          if (Date.now() < seekClickUntil) return;
          const item = find(seek.dataset.playbackSeek);
          const rect = seek.getBoundingClientRect();
          const initial = event.detail && rect.width ? Math.round(((event.clientX - rect.left) / rect.width) * 100) : null;
          if (item) void runAction("update_progress", [item], { initial });
          return;
        }
        const group = target?.closest?.("[data-playback-group-action]");
        if (group) {
          event.preventDefault();
          const items = state.items.filter((item) => shelfGroup(item) === group.dataset.playbackGroup);
          if (items.length) void runAction(group.dataset.playbackGroupAction, items, { confirmFirst: true });
          return;
        }
        const menuButton = target?.closest?.("[data-playback-menu]");
        if (menuButton) {
          event.preventDefault();
          const item = state.items.find((entry) => keyOf(entry) === menuButton.dataset.playbackMenu);
          openActions(menuButton, item, () => openCardDetails(menuButton.closest("[data-playback-key]")));
          return;
        }
        const chip = target?.closest?.("[data-ia-chip]");
        if (chip && window.CW?.ItemActions) {
          event.preventDefault();
          const card = chip.closest("[data-playback-key]");
          const item = state.items.find((entry) => keyOf(entry) === card?.dataset.playbackKey);
          if (item) {
            void window.CW.ItemActions.openMenu({
              anchor: chip.hidden ? chip.closest(".cw-provider-strip")?.querySelector("[data-provider-overflow]") || chip : chip,
              feature: "progress",
              item: { title: titleFor(item), type: item.media_type },
              progressRows: progressRowsOf(item),
              focusRow: chip.dataset.iaPlay ?? null,
              scope: () => [card],
              onChanged: () => {
                invalidateLists();
                hubSide()?.refresh();
                return load({ background: true });
              },
            });
          }
          return;
        }
        const bulkBtn = target?.closest?.("[data-playback-bulk]");
        if (bulkBtn) {
          void runAction(bulkBtn.dataset.playbackBulk, [...state.selected.values()], { confirmFirst: true });
          return;
        }
        const pick = target?.closest?.("[data-playback-bulk-select]");
        if (pick) {
          if (state.pendingAction) return;
          const mode = pick.dataset.playbackBulkSelect;
          if (mode === "all") {
            void selectAllResults();
            return;
          }
          state.selectionEpoch = (state.selectionEpoch || 0) + 1;
          if (mode === "visible") state.items.forEach((item) => state.selected.set(keyOf(item), item));
          if (mode === "none") state.selected.clear();
          syncSelection();
          return;
        }
        if (target?.closest?.("[data-playback-retry]")) {
          void load({ force: true });
          return;
        }
        if (target?.closest?.("[data-playback-filters-toggle]")) {
          toggleFilters();
          return;
        }
        if (target?.closest?.("[data-playback-filters-clear]")) {
          clearFilters();
          return;
        }
        if (target?.closest?.("[data-playback-open-settings]")) {
          void openSettings();
          return;
        }
        if (target?.closest?.("[data-playback-settings-reset]")) {
          resetSettings();
          return;
        }
        if (target?.closest?.("[data-playback-dialog-cancel]")) {
          target.closest("dialog")?.close();
          return;
        }
        if (target?.closest?.("[data-playback-timeline]")) {
          state.timeline = !state.timeline;
          savePrefs();
          syncViewButtons();
          paint();
          renderTimeline();
          return;
        }
        const viewBtn = target?.closest?.("[data-playback-view]");
        if (viewBtn) {
          const next = ["list", "shelf"].includes(viewBtn.dataset.playbackView) ? viewBtn.dataset.playbackView : "grid";
          if (next === state.view) return;
          state.view = next;
          savePrefs();
          syncViewButtons();
          paint();
          return;
        }
        const typeBtn = target?.closest?.("[data-playback-type]");
        if (typeBtn) {
          state.filters.type = typeBtn.dataset.playbackType || "";
          state.page = 1;
          void load();
          return;
        }
        const tileBtn = target?.closest?.("[data-playback-filter]");
        if (tileBtn) {
          const key = tileBtn.dataset.playbackFilter;
          const value = tileBtn.dataset.playbackValue || "";
          setFilter(key, state.filters[key] === value ? "" : value);
          return;
        }
        const pageBtn = target?.closest?.("[data-playback-page]");
        if (!pageBtn || pageBtn.disabled) return;
        const page = Math.max(1, Number(pageBtn.dataset.playbackPage) || 1);
        if (page === state.page || page > state.pageCount) return;
        state.page = page;
        void load({ scroll: true });
      });
      bar().wire();
      host.addEventListener("change", (event) => {
        const box = event.target?.closest?.("[data-playback-select]");
        if (!box || state.pendingAction) return;
        const item = state.items.find((entry) => keyOf(entry) === box.dataset.playbackSelect);
        if (!item) return;
        state.selectionEpoch = (state.selectionEpoch || 0) + 1;
        if (box.checked) state.selected.set(keyOf(item), item);
        else state.selected.delete(keyOf(item));
        syncSelection();
      });
      Object.entries(selects()).forEach(([key, select]) => {
        select?.addEventListener("change", (event) => setFilter(key, event.target?.value || (key === "sort" ? "last_updated" : "")));
      });
      q("search")?.addEventListener("input", (event) => {
        clearTimeout(searchTimer);
        const value = event.target?.value || "";
        searchTimer = setTimeout(() => {
          state.filters.search = value;
          state.page = 1;
          void load();
        }, 220);
      });
      wireResponsivePaging(q("page-size"), state, PAGE_SIZES, savePrefs, () => void load());
      q("providers")?.querySelector("form")?.addEventListener("submit", (event) => {
        event.preventDefault();
        void saveSettings();
      });
    }

    let hiddenSections = sectionsOff("hub_playback").join();
    window.addEventListener("cw:layout-changed", () => {
      const hidden = sectionsOff("hub_playback");
      if (hiddenSections === hidden.join()) {
        if (state.loaded) paint();
        return;
      }
      hiddenSections = hidden.join();
      for (const [key, item] of [...state.selected]) if (hidden.includes(shelfGroup(item))) state.selected.delete(key);
      state.page = 1;
      state.loaded = false;
      if (panel()?.classList.contains("active")) void load();
    });
    document.addEventListener("visibilitychange", () => { if (!document.hidden && panel()?.classList.contains("active")) open(); });
    return { open, wire, refresh: (force = false) => load({force, background:!force}), invalidate: () => { state.loaded = false; state.revision++; } };
  })();

  const comparePanel = accountPage || !window.CW?.HubCompare ? null : window.CW.HubCompare.create({
    api, scopeUrl, toast, empty, skeleton, titleOf, yearOf, storePosterItem, cardActionsButton, openCardActions, hubCardEntries, copyInQuickAdd, reviewGaps,
    viewingAs, canWrite: canWriteRecords, invalidate: invalidateLists, pageNumbers: collectionPageNumbers, images: timelineImages, narrow: mobilePaging,
    number: (value) => numberFmt.format(Number(value) || 0),
    day: timelineFormatter({ day: "numeric", month: "short", year: "numeric" }),
    stamp: () => [profileDateTime.timeZone(), profile?.preferences?.date_format],
    providerLabel: visibleProviderLabel, providerLogo, instanceLabel: (provider, instance) => providerInstanceLabels.get(provider, instance),
    rowPoster: mediaRowPoster, rowMeta: mediaRowMeta, cardArt: timelineArt, subtitle: timelineSubtitle, quality: qualityNames, kindName: (item) => timelineKind({ type: mediaValue(item) })[1],
    takeSearch: () => takeHubSearch("compare").search,
    pickSearch: () => pickHubSearch("compare", $("#profile-panel-compare")),
    paging: { setup: setupResponsivePaging, wire: wireResponsivePaging },
    onTools: ({ clear, all }) => { recordTools.set("compare", clear); recordSelectAll.set("compare", all); },
  });

  const upNextPanel = accountPage ? null : (() => {
    const DAY = 86400;
    const STALLED_DAYS = 180;
    const BUDGETS = [[45, "profile.upNext.budget.m45"], [60, "profile.upNext.budget.h1"], [120, "profile.upNext.budget.h2"], [180, "profile.upNext.budget.h3"], [480, "profile.upNext.budget.weekend"]];
    const SORTS = ["recent", "finish", "behind", "aired", "oldest", "title"];
    const AGES = ["180", "365", "730"];
    const STRIP_LIMIT = 60;
    const q = (suffix) => $(`#profile-upnext-${suffix}`);
    const panel = () => $("#profile-panel-upnext");
    const prefs = (() => {
      try {
        const raw = JSON.parse(window.localStorage?.getItem("cw.profile.upnext") || "{}");
        return raw && typeof raw === "object" ? raw : {};
      } catch {
        return {};
      }
    })();
    const state = {
      loaded: false,
      seq: 0,
      data: null,
      view: prefs.view === "runway" ? "runway" : "deck",
      sort: SORTS.includes(prefs.sort) ? prefs.sort : "recent",
      budget: BUDGETS.some(([minutes]) => minutes === prefs.budget) ? prefs.budget : 120,
      account: "",
      search: "",
      age: "",
      selected: new Set(),
      statuses: new Map(),
      shuffle: 0,
      advanced: new Map(),
      painted: false,
      lineupKeys: [],
      openedAt: 0,
    };
    const av = () => encodeURIComponent(document.documentElement.dataset.cwArt || "t");
    const code = (season, episode) => `S${timelinePad(season)}E${timelinePad(episode)}`;
    const duration = (minutes) => {
      const value = Math.max(0, Math.round(Number(minutes) || 0));
      return value >= 60 ? `${Math.floor(value / 60)}h ${timelinePad(value % 60)}m` : `${value}m`;
    };
    const dayOf = (value) => String(value || "").slice(0, 10);
    const epochAt = (value) => {
      const parsed = Date.parse(String(value || ""));
      return Number.isFinite(parsed) ? Math.floor(parsed / 1000) : 0;
    };
    const tmdbOf = (row) => String(row?.show_ids?.tmdb || row?.art?.tmdb || "");
    const refKey = (ref) => `${String(ref?.provider || "").toUpperCase()}:${String(ref?.instance || "default")}`;
    const savePrefs = () => {
      try { window.localStorage?.setItem("cw.profile.upnext", JSON.stringify({ view: state.view, sort: state.sort, budget: state.budget })); } catch {}
    };
    const stillUrl = (tmdb, season, episode, hasStill) => `/art/tmdb/tv/${encodeURIComponent(tmdb)}?fallback=2&av=${av()}&size=w780&kind=${hasStill ? `still&season=${encodeURIComponent(season)}&episode=${encodeURIComponent(episode)}` : `backdrop${window.CW?.ArtChoice?.param?.("tv", tmdb) || ""}`}`;
    const logoUrl = (tmdb) => `/art/tmdb/tv/${encodeURIComponent(tmdb)}?kind=logo&av=${av()}&size=w500${window.CW?.ArtChoice?.param?.("tv", tmdb) || ""}`;
    const posterUrl = (tmdb) => `/art/tmdb/tv/${encodeURIComponent(tmdb)}?fallback=2&kind=poster&size=w185${window.CW?.ArtChoice?.param?.("tv", tmdb) || ""}`;

    function seasonEpisodes(row, season) {
      const progress = state.data?.seasons?.[`${tmdbOf(row)}:${season}`];
      return Array.isArray(progress?.episodes) ? progress.episodes : [];
    }

    function seriesSeason(row, season) {
      return (row.series?.seasons || []).find((entry) => Number(entry.season) === Number(season)) || null;
    }

    function shownRow(raw) {
      const tmdb = tmdbOf(raw);
      const done = state.advanced.get(tmdb);
      if (!done) return raw;
      if (raw.season > done.season || (raw.season === done.season && raw.episode > done.episode)) {
        state.advanced.delete(tmdb);
        return raw;
      }
      const marked = (entry) => entry.season === done.season && entry.marks ? { ...entry, marks: entry.marks.split("").map((mark, index) => (index + 1 <= done.episode && mark !== "u" ? "w" : mark)).join(""), watched: Math.max(entry.watched, done.episode) } : entry;
      const series = raw.series ? { ...raw.series, seasons: raw.series.seasons.map(marked), watched: raw.series.watched + 1, left: Math.max(0, raw.series.left - 1) } : raw.series;
      if (series?.runtime) series.minutes_left = series.left * series.runtime;
      const following = seasonEpisodes(raw, done.season).find((entry) => entry.episode > done.episode && entry.status !== "upcoming" && entry.status !== "unknown");
      if (!following) return { ...raw, series, cw_advancing: true };
      return { ...raw, series, episode: following.episode, episode_title: following.title || "", air_date: following.air_date || raw.air_date, has_still: true, date: new Date().toISOString(), cw_advanced: true };
    }

    function keep(row) {
      const needle = state.search.trim().toLowerCase();
      const last = state.age ? epochAt(row.date) : 0;
      return !["dropped", "completed"].includes(row.cw_note?.status) && (!state.age || (last > 0 && Date.now() / 1000 - last > Number(state.age) * DAY))
        && (!needle || String(row.title || "").toLowerCase().includes(needle))
        && (!state.account || (row.accounts || []).some((ref) => refKey(ref) === state.account));
    }

    const groupOn = (group) => !sectionsOff("hub_upnext").includes(group);

    function allRows() {
      return (Array.isArray(state.data?.next) ? state.data.next.map(shownRow) : []).filter(keep);
    }

    function rows() {
      return allRows().filter((row) => groupOn(groupOf(row)));
    }

    const canSelect = (row) => !!cwTracker && canWriteRecords() && !!row.cw_note && !!tmdbOf(row);
    const selectableRows = () => rows().filter(canSelect);
    const groupKeys = (button) => [...(button.closest("[data-upnext-section]")?.querySelectorAll("[data-upnext-select-item]") || [])].map((box) => box.dataset.upnextSelectItem);
    const allSelected = (keys) => keys.length > 0 && keys.every((key) => state.selected.has(key));
    const selectionLimit = () => selectableRows().slice(0, RECORD_SELECTION_MAX).map(tmdbOf);
    const selectedRows = () => (Array.isArray(state.data?.next) ? state.data.next : []).filter((row) => state.selected.has(tmdbOf(row)));

    function selectBox(row) {
      if (!canSelect(row)) return "";
      const tmdb = tmdbOf(row);
      return `<label class="cw-tl-select" title="${TH("common.selection.select")}"><input type="checkbox" data-upnext-select-item="${esc(tmdb)}"${state.selected.has(tmdb) ? " checked" : ""} aria-label="${esc(`${T("common.selection.select")}: ${row.title || ""}`)}"><span class="material-symbols-rounded" aria-hidden="true">check</span></label>`;
    }

    function pruneSelection() {
      const known = new Set((state.data?.next || []).map(shownRow).filter((row) => canSelect(row) && groupOn(groupOf(row)) && !["dropped", "completed"].includes(row.cw_note.status)).map(tmdbOf));
      for (const key of [...state.selected]) if (!known.has(key)) state.selected.delete(key);
    }

    function syncSelection() {
      const host = q("list");
      host?.querySelectorAll("[data-upnext-select-item]").forEach((box) => {
        box.checked = state.selected.has(box.dataset.upnextSelectItem);
        box.closest("article")?.classList.toggle("is-selected", box.checked);
      });
      host?.querySelectorAll("[data-upnext-select-group]").forEach((button) => {
        button.textContent = T(allSelected(groupKeys(button)) ? "common.selection.selectNone" : "common.selection.selectAll");
      });
      host?.classList.toggle("has-selection", state.selected.size > 0);
      const bar = q("bulk");
      if (bar) {
        bar.hidden = state.selected.size === 0;
        const label = bar.querySelector("[data-upnext-count]");
        if (label && state.selected.size) label.textContent = numberFmt.format(state.selected.size);
        window.CW?.SelectionBar?.update(bar, state.selected.size);
      }
      panel()?.dispatchEvent(new CustomEvent("cw:records-selection"));
    }

    function applyStatuses(data) {
      for (const row of data?.next || []) if (row.cw_note && state.statuses.has(tmdbOf(row))) row.cw_note.status = state.statuses.get(tmdbOf(row));
    }

    function keepStatus(row) {
      if (row.cw_note) state.statuses.set(tmdbOf(row), row.cw_note.status || "");
    }

    function selectAll(on) {
      if (on) selectionLimit().forEach((key) => state.selected.add(key));
      else state.selected.clear();
      syncSelection();
    }

    bulkSelections.set("profile-upnext-bulk", {
      entries: () => selectedRows().map((row) => ({ type: "show", title: row.title || "", year: Number(row.year) || null, ids: { tmdb: tmdbOf(row) }, show_ids: { tmdb: tmdbOf(row) } })),
      reload: (status, items) => {
        for (const item of items) {
          state.statuses.set(item.ids.tmdb, status);
          state.selected.delete(item.ids.tmdb);
        }
        applyStatuses(state.data);
        paint();
        return load({ force: true });
      },
    });
    recordSelectAll.set("upnext", { total: () => selectableRows().length, selected: () => state.selected.size, all: () => allSelected(selectionLimit()), ready: () => selectableRows().length > 0, searching: () => !!state.search.trim(), run: () => selectAll(true), clear: () => selectAll(false) });

    function returningRows() {
      return groupOn("returning") && Array.isArray(state.data?.returning) ? state.data.returning.filter(keep) : [];
    }

    function runtimeOf(row) {
      const entry = seasonEpisodes(row, row.season).find((ep) => ep.episode === row.episode);
      return Number(entry?.runtime) || Number(row.series?.runtime) || 0;
    }

    function groupOf(row) {
      if (row.cw_note?.status === "on_hold") return "hold";
      const last = epochAt(row.date);
      if (last && Date.now() / 1000 - last > STALLED_DAYS * DAY) return "stalled";
      if (last && row.air_date && dayOf(row.air_date) > dayOf(row.date)) return "new";
      return "going";
    }

    function newCount(row) {
      const last = dayOf(row.date);
      if (!last) return 0;
      return seasonEpisodes(row, row.season).filter((ep) => ep.episode >= row.episode && ep.status === "unwatched" && dayOf(ep.air_date) > last).length || (groupOf(row) === "new" ? 1 : 0);
    }

    function sorted(list) {
      const out = [...list];
      const left = (row) => (Number.isFinite(Number(row.series?.left)) ? Number(row.series.left) : Number(row.aired_episodes_left) || 0);
      if (state.sort === "finish") out.sort((a, b) => (left(a) || 1e9) - (left(b) || 1e9));
      else if (state.sort === "behind") out.sort((a, b) => left(b) - left(a));
      else if (state.sort === "aired") out.sort((a, b) => String(b.air_date || "").localeCompare(String(a.air_date || "")));
      else if (state.sort === "oldest") out.sort((a, b) => (epochAt(a.date) || Infinity) - (epochAt(b.date) || Infinity) || 0);
      else if (state.sort === "title") out.sort((a, b) => String(a.title || "").localeCompare(String(b.title || "")));
      return out;
    }

    function marksOf(row, season) {
      const entry = seriesSeason(row, season);
      if (entry?.marks) return entry.marks.replace(/u+$/, "");
      const episodes = seasonEpisodes(row, season);
      if (!episodes.length) return "";
      return episodes.map((ep) => (ep.status === "watched" ? "w" : ep.status === "unwatched" ? "a" : "u")).join("").replace(/u+$/, "");
    }

    function ticks(marks, nextEpisode) {
      return marks.split("").map((mark, index) => `<i class="${index + 1 === nextEpisode && mark !== "w" ? "is-n" : `is-${mark}`}" style="--t:${index}"></i>`).join("");
    }

    function chips(row) {
      const refs = timelineEndpoints(row.accounts || []);
      if (!refs.length) return "";
      return `<span class="cw-hist-providers cw-un-providers">${refs.map((ref) => timelineProviderChip(ref, "present")).join("")}</span>`;
    }

    function lastLine(row) {
      const epoch = epochAt(row.date);
      if (!epoch) return "";
      return T("profile.overview.watchedAgo", { time: relTime(epoch) });
    }

    function leftLine(row) {
      const left = Number(row.series?.left);
      if (!Number.isFinite(left) || left <= 0) return "";
      const minutes = Number(row.series?.minutes_left);
      return minutes > 0 ? T("profile.upNext.leftTime", { count: left, time: duration(minutes) }) : T("profile.upNext.left", { count: left });
    }

    function posterKey(row) {
      const tmdb = tmdbOf(row);
      const label = code(row.season, row.episode);
      return storePosterItem({ ...row, type: "show", tmdb, ids: { tmdb }, episode_label: label, detail_view: { season: row.season, episode: row.episode } });
    }

    function badgeOf(row, group) {
      if (row.cw_advancing) return T("profile.upNext.updating");
      const fresh = group === "new" ? newCount(row) : 0;
      if (fresh) return T("profile.upNext.badgeNew", { count: fresh });
      const left = Number(row.aired_episodes_left);
      return Number.isInteger(left) && left > 0 ? T("profile.overview.airedLeft", { count: left }) : T("profile.overview.upNext");
    }

    function watchButton(row) {
      if (!canWriteRecords() || row.cw_advancing) return "";
      const label = T("profile.upNext.markWatched", { code: code(row.season, row.episode) });
      return `<button type="button" class="cw-un-check" data-upnext-watch="${esc(tmdbOf(row))}" title="${esc(label)}" aria-label="${esc(`${label}: ${row.title || ""}`)}"><span class="material-symbols-rounded" aria-hidden="true">check</span></button>`;
    }

    function card(row, group, index) {
      const tmdb = tmdbOf(row);
      const minutes = runtimeOf(row);
      const season = seriesSeason(row, row.season);
      const marks = marksOf(row, row.season);
      const strip = marks && marks.length <= STRIP_LIMIT ? `<span class="cw-un-strip" role="img" aria-label="${esc(T("profile.upNext.strip", { watched: season?.watched ?? marks.split("w").length - 1, total: marks.length }))}">${ticks(marks, row.episode)}</span>` : "";
      const seasonLine = season ? T("profile.upNext.seasonOf", { season: row.season, watched: season.watched, total: Number.isFinite(Number(season.aired)) ? season.aired : season.total }) : T("profile.upNext.season", { season: row.season });
      const title = row.title || T("common.media.untitled");
      const classes = ["cw-un-card", row.cw_advanced ? "is-advanced" : "", row.cw_advancing ? "is-advancing" : ""].filter(Boolean).join(" ");
      return `<article class="${classes}" data-upnext-key="${esc(tmdb)}" data-upnext-group="${esc(group)}" style="--i:${index}">
        ${selectBox(row)}
        <button class="cw-un-art${clearLogoLook(logoUrl(tmdb)) ? " has-logo" : ""}" type="button" data-profile-poster-key="${esc(posterKey(row))}" aria-label="${esc(T("profile.upNext.openEpisode", { title, code: code(row.season, row.episode) }))}">
          <img class="cw-un-still" data-src="${esc(stillUrl(tmdb, row.season, row.episode, row.has_still))}" alt="" decoding="async" onerror="this.onerror=null;this.remove()">
          <span class="cw-un-badge">${esc(badgeOf(row, group))}</span>
          ${minutes ? `<span class="cw-un-runtime">${esc(T("profile.upNext.minutes", { count: minutes }))}</span>` : ""}
          <span class="cw-un-copy"><span class="cw-un-logo"><img data-src="${esc(logoUrl(tmdb))}"${clearLogoAttrs(logoUrl(tmdb))} alt="" decoding="async" onload="this.closest('.cw-un-art').classList.add('has-logo')" onerror="this.closest('.cw-un-art')?.classList.remove('has-logo');this.remove()"><strong>${esc(title)}</strong></span><span class="cw-un-code">${esc(T("profile.upNext.upNextCode", { code: code(row.season, row.episode) }))}</span><span class="cw-un-episode">${esc(row.episode_title || code(row.season, row.episode))}</span></span>
        </button>
        <div class="cw-un-body">
          <div class="cw-un-meta"><span>${esc(seasonLine)}</span><span>${esc(leftLine(row))}</span></div>
          ${strip}
          <span class="cw-un-last">${esc(lastLine(row))}</span>
          <div class="cw-un-foot">
            ${chips(row)}
            <span class="cw-un-actions">${cardActionsButton(`data-upnext-menu="${esc(tmdb)}"`, T("profile.cards.actionsFor", { title }))}${watchButton(row)}</span>
          </div>
        </div>
      </article>`;
    }

    function statusButtons(row) {
      if (!cwTracker || !row.cw_note || !canWriteRecords()) return "";
      const button = (status, icon, label) => `<button type="button" class="cw-btn" data-upnext-status="${esc(status)}" data-upnext-key="${esc(tmdbOf(row))}"><span class="material-symbols-rounded" aria-hidden="true">${icon}</span><span>${TH(label)}</span></button>`;
      return row.cw_note.status === "on_hold"
        ? button("watching", "play_circle", "profile.upNext.backToWatching")
        : `${button("on_hold", "pause_circle", "profile.upNext.hold")}${button("dropped", "do_not_disturb_on", "profile.upNext.drop")}`;
    }

    function seriesRow(row, group, index) {
      const tmdb = tmdbOf(row);
      const title = row.title || T("common.media.untitled");
      const series = row.series || {};
      const aired = Number(series.aired);
      const epoch = epochAt(row.date);
      const facts = [
        aired > 0 ? T("profile.upNext.series.episodesOf", { count: aired, watched: numberFmt.format(Number(series.watched) || 0), total: numberFmt.format(aired) }) : "",
        epoch ? T("profile.overview.watchedAgo", { time: relTime(epoch) }) : "",
      ].filter(Boolean).join(" · ");
      const minutes = runtimeOf(row);
      const label = [T("profile.upNext.upNextCode", { code: code(row.season, row.episode) }), minutes ? T("profile.upNext.minutes", { count: minutes }) : ""].filter(Boolean).join(" · ");
      const key = posterKey(row);
      const open = esc(T("profile.upNext.openEpisode", { title, code: code(row.season, row.episode) }));
      const classes = ["cw-un-srow", row.cw_advanced ? "is-advanced" : "", row.cw_advancing ? "is-advancing" : ""].filter(Boolean).join(" ");
      return `<article class="${classes}" data-upnext-key="${esc(tmdb)}" data-upnext-group="${esc(group)}" style="--i:${index}">
        ${selectBox(row)}
        <button class="cw-un-srow-poster" type="button" data-profile-poster-key="${esc(key)}" aria-label="${open}"><img data-src="${esc(posterUrl(tmdb))}" alt="" decoding="async" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'"></button>
        <div class="cw-un-srow-body">
          <div class="cw-un-srow-top"><h4 class="cw-un-srow-title">${esc(title)}${row.year ? ` <span>${esc(row.year)}</span>` : ""}</h4>${chips(row)}</div>
          ${facts ? `<p class="cw-un-srow-facts">${esc(facts)}</p>` : ""}
          ${stallTrack(row, true)}
        </div>
        <div class="cw-un-srow-next">
          <button class="cw-un-srow-still" type="button" data-profile-poster-key="${esc(key)}" aria-label="${open}"><img data-src="${esc(stillUrl(tmdb, row.season, row.episode, row.has_still))}" alt="" decoding="async" onerror="this.remove()"></button>
          <span class="cw-un-srow-ep"><small>${esc(label)}</small><strong>${esc(row.episode_title || code(row.season, row.episode))}</strong></span>
          <span class="cw-un-actions">${group === "hold" ? statusButtons(row) : ""}${cardActionsButton(`data-upnext-menu="${esc(tmdb)}"`, T("profile.cards.actionsFor", { title }))}${watchButton(row)}</span>
        </div>
      </article>`;
    }

    function stallTag(row) {
      const series = row.series || {};
      const seasons = (Array.isArray(series.new_seasons) ? series.new_seasons : []).map(Number).filter(Number.isFinite);
      if (seasons.length === 1) return ["is-new", "fiber_new", T("profile.upNext.stalled.newSeason", { season: seasons[0] })];
      if (seasons.length > 1) return ["is-new", "fiber_new", T("profile.upNext.stalled.newSeasons", { count: seasons.length })];
      if (row.air_date && dayOf(row.date) && dayOf(row.air_date) > dayOf(row.date)) return ["is-new", "fiber_new", T("profile.upNext.stalled.newEpisodes", { code: code(row.season, row.episode) })];
      if (series.status === "ended") return ["is-ended", "flag", T("profile.upNext.stalled.ended")];
      if (series.status === "returning") return ["is-returning", "autorenew", T("profile.upNext.stalled.returning")];
      return null;
    }

    function stallTrack(row, inline = false) {
      const series = row.series || {};
      const aired = Number(series.aired);
      const left = Number(series.left);
      const pct = aired > 0 ? Math.max(0, Math.min(100, Math.round((Number(series.watched) / aired) * 100))) : null;
      const minutes = Number(series.minutes_left);
      const remaining = Number.isFinite(left) && left > 0
        ? (minutes > 0 ? T("profile.upNext.stalled.toFinish", { count: left, time: duration(minutes) }) : T("profile.upNext.stalled.episodesLeft", { count: left }))
        : "";
      const tag = stallTag(row);
      const chip = tag ? `<span class="cw-un-tag ${tag[0]}"><span class="material-symbols-rounded" aria-hidden="true">${tag[1]}</span>${esc(tag[2])}</span>` : "";
      const bar = pct == null ? "" : `<span class="cw-un-stall-bar" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${pct}" aria-label="${esc(T("profile.upNext.stalled.watched", { percent: pct }))}" style="--p:${pct}%"><i></i><b></b></span>`;
      return `<span class="cw-un-stall">
          <span class="cw-un-stall-head">${pct == null ? "" : `<span class="cw-un-stall-pct"><strong>${esc(numberFmt.format(pct))}%</strong> ${TH("profile.upNext.stalled.watchedShort")}</span>`}${chip}${inline && remaining ? `<span class="cw-un-stall-left">${esc(remaining)}</span>` : ""}</span>
          ${bar}
          ${remaining && !inline ? `<span class="cw-un-stall-foot">${esc(remaining)}</span>` : ""}
        </span>`;
    }

    function stalledRow(row, index) {
      const tmdb = tmdbOf(row);
      const title = row.title || T("common.media.untitled");
      const epoch = epochAt(row.date);
      const stopped = epoch ? T("profile.upNext.stalled.stoppedAt", { code: code(row.season, row.episode), time: relTime(epoch) }) : code(row.season, row.episode);
      return `<article class="cw-un-row is-compact is-stalled" data-upnext-key="${esc(tmdb)}" data-upnext-group="stalled" style="--i:${index}">
        ${selectBox(row)}
        <button class="cw-un-poster" type="button" data-profile-poster-key="${esc(posterKey(row))}" aria-label="${esc(T("profile.upNext.openEpisode", { title, code: code(row.season, row.episode) }))}"><img data-src="${esc(posterUrl(tmdb))}" alt="" decoding="async" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'"></button>
        <span class="cw-un-row-copy">
          <strong>${esc(title)}</strong>
          <span class="cw-un-row-next">${esc(stopped)}</span>
          ${row.episode_title ? `<span class="cw-un-row-last">${esc(T("profile.upNext.stalled.nextIs", { title: row.episode_title }))}</span>` : ""}
        </span>
        <span class="cw-un-row-track">${stallTrack(row)}</span>
        <span class="cw-un-actions">${statusButtons(row)}${cardActionsButton(`data-upnext-menu="${esc(tmdb)}"`, T("profile.cards.actionsFor", { title }))}${watchButton(row)}</span>
      </article>`;
    }

    function returningRow(row, index, lead) {
      const tmdb = tmdbOf(row);
      const title = row.title || T("common.media.untitled");
      const episode = Number(row.episode) > 0;
      const premiere = !episode || Number(row.episode) === 1;
      const label = episode ? code(row.season, row.episode) : T("common.media.seasonN", { n: String(row.season) });
      const named = row.episode_title && !new RegExp(`^\\p{L}+\\s*${Number(row.episode) || 0}$`, "u").test(row.episode_title.trim()) ? row.episode_title : "";
      const kind = premiere ? T("profile.upNext.returning.premiere", { season: row.season }) : T("profile.upNext.returning.episode");
      const { offset, when, shown } = airingWhen(row.air_date);
      const day = new Date(`${row.air_date}T12:00:00`);
      const locale = (window.CW?.I18n || window.__cwI18n)?.locale;
      const wait = Math.max(0.04, Math.min(1, 1 - Math.log1p(Math.max(0, offset)) / Math.log1p(365)));
      const count = offset > 0 ? `<strong>${esc(numberFmt.format(offset))}</strong><small>${esc(T("profile.upNext.returning.days", { count: offset }))}</small>` : `<strong class="is-word">${esc(T("common.time.today"))}</strong>`;
      const art = stillUrl(tmdb, row.season, row.episode, false);
      const logo = logoUrl(tmdb);
      const key = storePosterItem({ ...row, type: "show", tmdb, ids: { tmdb }, episode_label: episode ? label : "", detail_view: episode ? { season: row.season, episode: row.episode } : { season: row.season } });
      return `<article class="cw-un-back${lead ? " is-lead" : ""}" data-upnext-key="${esc(tmdb)}" data-upnext-group="returning" style="--i:${index};--wait:${wait.toFixed(3)}">
        <button class="cw-un-art cw-un-back-art${clearLogoLook(logo) ? " has-logo" : ""}" type="button" data-profile-poster-key="${esc(key)}" aria-label="${esc(`${T("profile.upNext.openEpisode", { title, code: label })}, ${shown}, ${when}`)}">
          <img class="cw-un-still" data-src="${esc(art)}" alt="" decoding="async" onerror="this.onerror=null;this.remove()">
          <span class="cw-un-back-page" aria-hidden="true"><small>${esc(day.toLocaleDateString(locale, { month: "short" }))}</small><strong>${esc(String(day.getDate()))}</strong><small>${esc(day.toLocaleDateString(locale, { weekday: "short" }))}</small></span>
          <span class="cw-un-back-ring" aria-hidden="true"><svg viewBox="0 0 64 64"><circle class="cw-un-back-track" cx="32" cy="32" r="28"/><circle class="cw-un-back-value" cx="32" cy="32" r="28"/></svg><span>${count}</span></span>
          <span class="cw-un-copy">
            ${lead ? `<span class="cw-un-back-eyebrow">${esc(T("profile.upNext.returning.first"))}</span>` : ""}
            <span class="cw-un-logo"><img data-src="${esc(logo)}"${clearLogoAttrs(logo)} alt="" decoding="async" onload="this.closest('.cw-un-art').classList.add('has-logo')" onerror="this.closest('.cw-un-art')?.classList.remove('has-logo');this.remove()"><strong>${esc(title)}</strong></span>
            <span class="cw-un-back-kind">${esc(kind)}</span>
            <span class="cw-un-episode">${esc([label, named].filter(Boolean).join(" · "))}</span>
          </span>
        </button>
        <div class="cw-un-back-foot"><span class="cw-un-back-when">${esc(shown)}</span>${chips(row)}</div>
      </article>`;
    }

    function section(group, list, body, open = true) {
      if (!list.length) return "";
      const head = `<span class="cw-un-group-title"><span class="material-symbols-rounded" aria-hidden="true">${{ new: "fiber_new", going: "play_circle", stalled: "hourglass_bottom", hold: "pause_circle", all: "queue_play_next", returning: "event_upcoming" }[group]}</span><h3>${TH(`profile.upNext.groups.${group}`)}</h3><span class="cw-un-count">${esc(numberFmt.format(list.length))}</span></span><span class="cw-un-group-hint">${TH(`profile.upNext.groups.${group}Hint`)}</span>${group !== "returning" && list.some(canSelect) ? `<span class="cw-tape-group-actions"><button type="button" class="cw-btn" data-upnext-select-group>${TH("common.selection.selectAll")}</button></span>` : ""}`;
      if (group === "hold") return `<details class="cw-un-group" data-upnext-section="${group}"${open ? " open" : ""}><summary class="cw-un-group-head">${head}</summary>${body}</details>`;
      return `<section class="cw-un-group" data-upnext-section="${group}"><div class="cw-un-group-head">${head}</div>${body}</section>`;
    }

    function queue(groups) {
      const shows = [...groups.new, ...groups.going];
      if (state.shuffle) {
        let seed = state.shuffle;
        const rand = () => ((seed = (seed * 9301 + 49297) % 233280) / 233280);
        for (let index = shows.length - 1; index > 0; index--) {
          const swap = Math.floor(rand() * (index + 1));
          [shows[index], shows[swap]] = [shows[swap], shows[index]];
        }
      }
      const lanes = shows.map((row) => {
        const fallback = Number(row.series?.runtime) || runtimeOf(row) || 0;
        const episodes = seasonEpisodes(row, row.season).filter((ep) => ep.episode >= row.episode && ep.status === "unwatched" || ep.episode === row.episode);
        const list = (episodes.length ? episodes : [{ episode: row.episode, title: row.episode_title, runtime: runtimeOf(row) }])
          .map((ep) => ({ row, season: row.season, episode: ep.episode, title: ep.episode === row.episode ? row.episode_title : ep.title, minutes: Number(ep.runtime) || fallback, still: ep.episode === row.episode ? row.has_still : true }))
          .filter((ep) => ep.minutes > 0);
        return { list, blocked: false };
      });
      const picked = [];
      let used = 0;
      for (let round = 0; round < 12; round++) {
        let added = false;
        for (const lane of lanes) {
          if (lane.blocked || !lane.list[round]) continue;
          const ep = lane.list[round];
          if (used + ep.minutes > state.budget) {
            lane.blocked = true;
            continue;
          }
          used += ep.minutes;
          picked.push(ep);
          added = true;
        }
        if (!added) break;
      }
      return { picked, used };
    }

    function renderPlanner(groups) {
      const host = q("planner");
      if (!host) return;
      const show = groupOn("planner") && state.view === "deck" && (groups.new.length + groups.going.length) > 0;
      host.hidden = !show;
      if (!show) return;
      const budgets = q("budgets");
      const buttons = BUDGETS.map(([minutes, key]) => `<button type="button" data-upnext-budget="${minutes}" aria-pressed="${minutes === state.budget}" class="${minutes === state.budget ? "active" : ""}">${TH(key)}</button>`).join("");
      if (budgets && budgets.dataset.signature !== `${state.budget}`) {
        budgets.innerHTML = buttons;
        budgets.dataset.signature = `${state.budget}`;
      }
      const { picked, used } = queue(groups);
      const lineup = q("lineup");
      if (lineup) {
        const free = Math.max(0, state.budget - used);
        const existing = new Map([...lineup.children].map((node) => [node.dataset.lineupKey, node]));
        const keep = new Set();
        picked.forEach((ep, index) => {
          const tmdb = tmdbOf(ep.row);
          const key = `${tmdb}:${ep.season}:${ep.episode}`;
          let node = existing.get(key);
          if (!node) {
            node = document.createElement("li");
            node.dataset.lineupKey = key;
            node.className = "cw-un-block is-new";
            const label = code(ep.season, ep.episode);
            const openKey = storePosterItem({ ...ep.row, type: "show", tmdb, ids: { tmdb }, episode_label: label, detail_view: { season: ep.season, episode: ep.episode } });
            node.innerHTML = `<button type="button" data-profile-poster-key="${esc(openKey)}" aria-label="${esc(T("profile.upNext.openEpisode", { title: ep.row.title || "", code: label }))}"><img src="${esc(stillUrl(tmdb, ep.season, ep.episode, ep.still))}" alt="" loading="lazy" decoding="async" onerror="this.remove()"><span class="cw-un-block-copy"><small>${esc(`${label} · ${T("profile.upNext.minutes", { count: ep.minutes })}`)}</small><strong>${esc(ep.row.title || "")}</strong><span>${esc(ep.title || "")}</span></span></button>`;
            window.setTimeout(() => node.classList.remove("is-new"), 30);
          }
          node.style.flexGrow = String(ep.minutes);
          node.style.setProperty("--i", String(index));
          node.dataset.minutes = String(ep.minutes);
          keep.add(node);
          lineup.insertBefore(node, lineup.children[index] || null);
        });
        let freeNode = lineup.querySelector(".cw-un-free");
        if (!freeNode) {
          freeNode = document.createElement("li");
          freeNode.className = "cw-un-free";
          freeNode.setAttribute("aria-hidden", "true");
        }
        freeNode.style.flexGrow = String(free || 0.0001);
        freeNode.textContent = free > 0 ? T("profile.upNext.planner.free", { time: duration(free) }) : "";
        freeNode.hidden = free <= 0;
        keep.add(freeNode);
        lineup.append(freeNode);
        for (const node of [...lineup.children]) {
          if (keep.has(node)) continue;
          if (node.classList.contains("is-leaving")) continue;
          node.classList.add("is-leaving");
          posterItems.delete(node.querySelector("[data-profile-poster-key]")?.dataset.profilePosterKey || "");
          window.setTimeout(() => node.remove(), 320);
        }
        state.lineupKeys = picked.map((ep) => lineup.querySelector(`[data-lineup-key="${CSS.escape(`${tmdbOf(ep.row)}:${ep.season}:${ep.episode}`)}"] [data-profile-poster-key]`)?.dataset.profilePosterKey || "");
      }
      const summary = q("lineup-summary");
      if (summary) summary.textContent = picked.length ? T("profile.upNext.planner.summary", { count: picked.length, used: duration(used), budget: duration(state.budget) }) : T("profile.upNext.planner.nothing", { budget: duration(state.budget) });
      panel()?.querySelectorAll("[data-upnext-first],[data-upnext-shuffle]").forEach((button) => { button.disabled = !picked.length; });
    }

    function renderMetrics(list, returning = []) {
      const host = q("metrics");
      if (!host) return;
      const episodes = list.reduce((sum, row) => sum + (Number(row.series?.left) || 0), 0);
      const minutes = list.reduce((sum, row) => sum + (Number(row.series?.minutes_left) || 0), 0);
      const fresh = list.filter((row) => groupOf(row) === "new").length;
      const tile = (value, label) => `<span class="cw-hub-records-stat"><strong>${esc(value)}</strong><span>${esc(label)}</span></span>`;
      const html = [
        tile(numberFmt.format(list.length), T("profile.upNext.metrics.shows")),
        tile(numberFmt.format(fresh), T("profile.upNext.metrics.new")),
        tile(numberFmt.format(episodes), T("profile.upNext.metrics.episodes")),
        tile(minutes ? duration(minutes) : "—", T("profile.upNext.metrics.time")),
        returning.length ? tile(numberFmt.format(returning.length), T("profile.upNext.metrics.returning")) : "",
      ].join("");
      if (host.innerHTML !== html) host.innerHTML = html;
      renderHubSummary();
    }

    function renderAccounts() {
      const select = q("account");
      if (!select) return;
      const counts = new Map();
      for (const row of [...(state.data?.next || []), ...(state.data?.returning || [])]) for (const ref of timelineEndpoints(row.accounts || [])) counts.set(refKey(ref), { ref, count: (counts.get(refKey(ref))?.count || 0) + 1 });
      const options = [`<option value="">${TH("profile.records.allProviders")}</option>`].concat([...counts.values()]
        .sort((a, b) => accountName(a.ref).localeCompare(accountName(b.ref)))
        .map(({ ref }) => `<option value="${esc(refKey(ref))}" data-provider="${esc(ref.provider)}" data-label="${esc(accountName(ref))}">${esc(accountName(ref))}</option>`)).join("");
      if (select.dataset.signature !== options) {
        select.innerHTML = options;
        select.dataset.signature = options;
      }
      if (![...select.options].some((option) => option.value === state.account)) state.account = "";
      select.value = state.account;
      enhanceCollectionProviderSelect(select);
    }

    function paint({ enter = false } = {}) {
      const host = q("list");
      if (!host) return;
      const data = state.data;
      host.dataset.view = state.view;
      const planner = q("planner");
      const focused = planner?.contains(document.activeElement) ? document.activeElement : null;
      if (planner?.parentElement === host) host.before(planner);
      const all = allRows();
      const list = rows();
      const returning = returningRows();
      renderMetrics(list.length || !groupOn("planner") ? list : all, returning);
      const groups = { new: [], going: [], stalled: [], hold: [] };
      for (const row of sorted(all)) groups[groupOf(row)].push(row);
      renderPlanner(groups);
      for (const key of Object.keys(groups)) if (!groupOn(key)) groups[key] = [];
      timelineImages.release(host);
      for (const node of host.querySelectorAll("[data-profile-poster-key]")) posterItems.delete(node.dataset.profilePosterKey);
      if (!list.length && !returning.length) {
        const message = data?.metadata_available === false ? T("profile.airing.needsTmdb") : state.search || state.account || state.age ? T("profile.upNext.noMatches") : T("profile.upNext.empty");
        host.innerHTML = planner && !planner.hidden ? "" : emptySections("upnext", message, "queue_play_next");
        pruneSelection();
        syncSelection();
        focused?.focus({ preventScroll: true });
        return;
      }
      let index = 0;
      const next = () => index++;
      const seriesGrid = (rows, group) => `<div class="cw-un-series">${rows.map((row) => seriesRow(row, group || groupOf(row), next())).join("")}</div>`;
      const comingBack = () => section("returning", returning, `<div class="cw-un-backs">${returning.map((row, position) => returningRow(row, next(), position === 0)).join("")}</div>`);
      const order = sectionsOrder("hub_upnext", ["planner", "new", "going", "returning", "hold", "stalled"]);
      const active = ["new", "going", "stalled"].filter(groupOn);
      const together = state.view === "runway" ? sectionsOrder("hub_upnext", active).flatMap((key) => groups[key]) : [];
      const first = order.find((key) => active.includes(key));
      const cards = (key) => section(key, groups[key], `<div class="cw-un-cards">${groups[key].map((row) => card(row, key, next())).join("")}</div>`);
      const draw = {
        new: () => cards("new"),
        going: () => cards("going"),
        returning: comingBack,
        hold: () => section("hold", groups.hold, seriesGrid(groups.hold, "hold"), false),
        stalled: () => section("stalled", groups.stalled, `<div class="cw-un-rows">${groups.stalled.map((row) => stalledRow(row, next())).join("")}</div>`),
      };
      if (state.view === "runway") for (const key of active) draw[key] = key === first ? () => section("all", together, seriesGrid(together)) : () => "";
      const parts = order.map((key) => [key, draw[key]?.() || ""]).filter(([key, html]) => html || key === "planner");
      const html = parts.map(([, part]) => part).join("");
      host.classList.toggle("is-entering", enter);
      host.innerHTML = html;
      const at = parts.findIndex(([key]) => key === "planner");
      if (planner && !planner.hidden && at > 0) host.children[at - 1].after(planner);
      focused?.focus({ preventScroll: true });
      pruneSelection();
      syncSelection();
      if (enter) window.setTimeout(() => host.classList.remove("is-entering"), 1400);
      timelineImages.observe(host);
      refreshProviderStrips(host);
      state.painted = true;
    }

    function syncViewButtons() {
      panel()?.querySelectorAll("[data-upnext-view]").forEach((button) => {
        const active = button.dataset.upnextView === state.view;
        button.classList.toggle("active", active);
        button.setAttribute("aria-pressed", String(active));
      });
    }

    function enhanceSelects() {
      if (typeof window.CW?.IconSelect?.enhance !== "function") return;
      const icons = { recent: "schedule", finish: "flag", behind: "trending_up", aired: "new_releases", oldest: "history", title: "sort_by_alpha" };
      for (const [select, symbol] of [[q("sort"), (value) => icons[value] || "sort"], [q("age"), (value) => (value ? "history" : "schedule")]]) {
        if (!select) continue;
        window.CW.IconSelect.enhance(select, {
          className: "cw-profile-collection-select",
          menuClassName: "cw-profile-collection-menu",
          menuMinWidth: 220,
          getOptionData: (value, option) => ({ label: option?.textContent?.trim() || "", icons: [{ symbol: symbol(value) }] }),
        });
      }
    }

    async function load({ force = false } = {}) {
      const seq = ++state.seq;
      const day = airingDay();
      const key = profileCacheKey("airing");
      const host = q("list");
      if (!state.loaded) {
        const cached = readAiringCache();
        if (cached) {
          state.data = cached;
          state.loaded = true;
          noteTracker(cached);
          renderAccounts();
          paint({ enter: true });
        } else if (host) {
          host.dataset.view = state.view;
          host.innerHTML = `<div class="cw-un-cards">${skeleton("historyCard", 6)}</div>`;
        }
      }
      if (force) window.CW?.ViewCache?.retry(`/api/profile/airing?day=${day}`);
      try {
        const data = await api(`/api/profile/airing?day=${day}`);
        if (seq !== state.seq) return;
        if (data?._view?.refreshing) applyStatuses(data);
        else state.statuses.clear();
        const first = !state.painted;
        const changed = JSON.stringify([data?.next, data?.returning, data?.seasons, data?.metadata_available]) !== JSON.stringify([state.data?.next, state.data?.returning, state.data?.seasons, state.data?.metadata_available]);
        state.data = data;
        state.loaded = true;
        noteTracker(data);
        if (data?.ok) writeCache(key, data);
        renderAccounts();
        if (changed || first) paint({ enter: first });
      } catch (error) {
        if (error?.name === "AbortError" || seq !== state.seq) return;
        if (!state.data && host) host.innerHTML = empty(T("profile.upNext.loadFailed"), "error");
      }
    }

    function rowFor(tmdb) {
      return rows().find((row) => tmdbOf(row) === tmdb) || null;
    }

    function episodePart(row) {
      const tmdb = tmdbOf(row);
      return { type: "episode", title: row.title || "", year: row.year || "", ids: { tmdb }, tmdb, season: Number(row.season), episode: Number(row.episode), show_ids: { tmdb } };
    }

    function markWatched(tmdb) {
      const row = rowFor(tmdb);
      const actions = canWriteRecords() && window.CW?.ItemActions?.canWrite?.() ? window.CW.ItemActions : null;
      if (!row || !actions?.openHistory) return;
      const watched = { season: Number(row.season), episode: Number(row.episode) };
      void actions.openHistory({
        item: episodePart(row),
        itemAccounts: timelineEndpoints(row.accounts || []),
        action: "history",
        direct: true,
        onChanged: () => {
          state.advanced.set(tmdb, watched);
          const node = q("list")?.querySelector(`[data-upnext-key="${CSS.escape(tmdb)}"]`);
          node?.classList.add("is-done");
          window.setTimeout(() => paint(), window.matchMedia("(prefers-reduced-motion: reduce)").matches ? 0 : 420);
          invalidateLists();
          window.setTimeout(() => void load({ force: true }), 1500);
        },
      });
    }

    function openMenu(anchor, tmdb) {
      const row = rowFor(tmdb);
      if (!row) return;
      const card = anchor.closest("[data-upnext-key]");
      const entries = [{ label: T("profile.cards.viewDetails"), icon: "info", run: () => openCardDetails(card) }];
      const actions = canWriteRecords() && window.CW?.ItemActions?.canWrite?.() ? window.CW.ItemActions : null;
      const reload = () => { keepStatus(row); paint(); invalidateLists(); return load({ force: true }); };
      if (actions?.openHistory) {
        if (!row.cw_advancing) entries.push({ label: T("profile.upNext.markWatched", { code: code(row.season, row.episode) }), icon: "check_circle", run: () => markWatched(tmdb) });
        const show = { type: "show", title: row.title || "", year: row.year || "", ids: { tmdb }, tmdb };
        entries.push({ label: T("profile.media.manageWatches"), icon: "history", run: () => void actions.openHistory({ item: show, itemAccounts: timelineEndpoints(row.accounts || []), action: "history", start: "details", onChanged: reload }) });
        entries.push({ label: T("profile.side.addWatchlist"), icon: "bookmark_add", run: () => void actions.openHistory({ item: show, itemAccounts: timelineEndpoints(row.accounts || []), action: "watchlist", direct: true, onChanged: reload }) });
      }
      if (actions?.openHistory) entries.push(...downloadEntry(episodePart(row), reload));
      withTrackerEntries(entries, row, anchor, reload);
      openCardActions(anchor, entries, { title: row.title || "", subtitle: code(row.season, row.episode) });
    }

    function clearAll() {
      state.search = "";
      state.account = "";
      state.age = "";
      state.sort = "recent";
      if (q("search")) q("search").value = "";
      if (q("age")) q("age").value = "";
      if (q("sort")) q("sort").value = "recent";
      if (q("account")) q("account").value = "";
      enhanceSelects();
      renderAccounts();
      savePrefs();
      paint();
    }

    function wire() {
      const host = panel();
      if (!host) return;
      recordTools.set("upnext", clearAll);
      if (q("sort")) q("sort").value = state.sort;
      enhanceSelects();
      syncViewButtons();
      let searchTimer = 0;
      q("search")?.addEventListener("input", (event) => {
        clearTimeout(searchTimer);
        const value = event.target?.value || "";
        searchTimer = window.setTimeout(() => {
          state.search = value;
          paint();
        }, 160);
      });
      q("sort")?.addEventListener("change", (event) => {
        state.sort = SORTS.includes(event.target?.value) ? event.target.value : "recent";
        savePrefs();
        paint();
      });
      q("account")?.addEventListener("change", (event) => {
        state.account = event.target?.value || "";
        paint();
      });
      q("age")?.addEventListener("change", (event) => {
        state.age = AGES.includes(event.target?.value) ? event.target.value : "";
        paint();
      });
      host.addEventListener("change", (event) => {
        const box = event.target?.closest?.("[data-upnext-select-item]");
        if (!box) return;
        if (box.checked) state.selected.add(box.dataset.upnextSelectItem);
        else state.selected.delete(box.dataset.upnextSelectItem);
        syncSelection();
      });
      host.addEventListener("click", (event) => {
        const target = event.target;
        const pick = target?.closest?.("[data-upnext-select]");
        if (pick) return void selectAll(pick.dataset.upnextSelect === "all");
        const pickGroup = target?.closest?.("[data-upnext-select-group]");
        if (pickGroup) {
          event.preventDefault();
          const keys = groupKeys(pickGroup);
          const clear = allSelected(keys);
          const fold = pickGroup.closest("details");
          if (fold && !clear) fold.open = true;
          keys.forEach((key) => (clear ? state.selected.delete(key) : state.selected.add(key)));
          syncSelection();
          return;
        }
        const view = target?.closest?.("[data-upnext-view]");
        if (view) {
          const next = view.dataset.upnextView === "runway" ? "runway" : "deck";
          if (next === state.view) return;
          state.view = next;
          savePrefs();
          syncViewButtons();
          paint({ enter: true });
          return;
        }
        const budget = target?.closest?.("[data-upnext-budget]");
        if (budget) {
          state.budget = Number(budget.dataset.upnextBudget) || 120;
          savePrefs();
          paint();
          return;
        }
        if (target?.closest?.("[data-upnext-shuffle]")) {
          state.shuffle = Math.floor(Math.random() * 233279) + 1;
          paint();
          return;
        }
        if (target?.closest?.("[data-upnext-first]")) {
          const key = state.lineupKeys.find(Boolean);
          if (key) openMediaItem(posterItems.get(key));
          return;
        }
        const watch = target?.closest?.("[data-upnext-watch]");
        if (watch) {
          event.preventDefault();
          event.stopPropagation();
          markWatched(watch.dataset.upnextWatch);
          return;
        }
        const menu = target?.closest?.("[data-upnext-menu]");
        if (menu) {
          event.preventDefault();
          event.stopPropagation();
          openMenu(menu, menu.dataset.upnextMenu);
          return;
        }
        const status = target?.closest?.("[data-upnext-status]");
        if (status) {
          event.preventDefault();
          event.stopPropagation();
          const row = rowFor(status.dataset.upnextKey);
          if (row) void setTrackerStatus(row, status.dataset.upnextStatus, () => { keepStatus(row); paint(); invalidateLists(); return load({ force: true }); });
        }
      });
    }

    function open() {
      if (!state.loaded || Date.now() - state.openedAt >= HUB_REFRESH_MS || !state.painted) {
        state.openedAt = Date.now();
        void load();
      }
    }

    window.addEventListener("cw:layout-changed", () => { if (state.data) paint(); });
    return { open, wire, refresh: (force = false) => load({ force }) };
  })();

  function connectedServices(status) {
    const providers = status?.providers;
    if (!providers || typeof providers !== "object") return 0;
    let total = 0;
    for (const entry of Object.values(providers)) {
      if (!entry || typeof entry !== "object") continue;
      const instances = entry.instances;
      if (instances && typeof instances === "object") {
        const connected = Object.values(instances).filter((row) => row && row.connected === true).length;
        if (connected) { total += connected; continue; }
      }
      if (entry.connected === true) total += 1;
    }
    return total;
  }

  async function refreshProfile() {
    const data = await api("/api/profile");
    renderProfile(data);
    return data;
  }

  const lastTabKey = () => `cw.hub.tab.${$(".cw-profile-shell")?.dataset.username || "default"}`;

  function preselectTab() {
    const keys = ["upnext", "collection", "history", "ratings", "playback", "watchlist", "compare"];
    const hash = String(window.location?.hash || "").replace(/^#\/?/, "").split("?")[0].split("/")[0];
    let key = hash ? profileRouteSegment(hash) : "";
    if (!hash) {
      try {
        const viewAs = new URLSearchParams(window.location.search).get(VIEW_AS_PARAM) ?? window.localStorage?.getItem("cw.overview.profile") ?? "";
        if (!viewAs || viewAs === ADMIN_VIEW) key = window.localStorage?.getItem(lastTabKey()) || "";
      } catch {}
    }
    if (!keys.includes(key) || (!hash && tabHidden(key))) return;
    const btn = document.querySelector(`[data-profile-tab="${key}"]`);
    const panel = document.getElementById(`profile-panel-${key}`);
    if (!btn || !panel) return;
    document.querySelectorAll("[data-profile-tab]").forEach((tab) => tab.classList.toggle("active", tab === btn));
    document.querySelectorAll(".cw-profile-panel").forEach((item) => item.classList.toggle("active", item === panel));
    document.body.dataset.profileView = key;
  }

  function wireTabs() {
    const tabs = document.querySelector('.cw-profile-tabs');
    const tabbar = document.querySelector('.cw-hub-tabbar');
    const tabbarEnd = document.querySelector('[data-hub-tabbar-end]');
    const heroBrand = document.querySelector('.cw-media-hero-brand');
    const placeTabbarEnd = () => {
      if (!tabbar || !tabbarEnd || !heroBrand) return;
      if (mobilePaging.matches) {
        if (heroBrand.nextElementSibling !== tabbarEnd) heroBrand.after(tabbarEnd);
      } else if (tabbarEnd.parentElement !== tabbar) tabbar.append(tabbarEnd);
    };
    const markMoreTabs = () => {
      if (!tabs) return;
      const room = tabs.scrollWidth - tabs.clientWidth;
      const left = Math.abs(tabs.scrollLeft);
      const before = left > 2;
      const after = left < room - 2;
      const more = before && after ? 'both' : before ? 'start' : after ? 'end' : '';
      if (more) tabs.dataset.more = more;
      else delete tabs.dataset.more;
    };
    placeTabbarEnd();
    mobilePaging.addEventListener('change', placeTabbarEnd);
    if (tabs) {
      tabs.addEventListener('scroll', markMoreTabs, {passive:true});
      const watchTabs = new ResizeObserver(markMoreTabs);
      watchTabs.observe(tabs);
      tabs.querySelectorAll('[data-profile-tab]').forEach((btn) => watchTabs.observe(btn));
    }
    const mobileUI = window.CW?.MobileUI;
    let currentTab = '';
    let restoring = false;
    const positions = mobileUI?.recall(profileCacheKey('positions')) || {};
    const rememberPosition = () => {
      if (!currentTab || restoring || !mobileUI?.mobile()) return;
      positions[currentTab] = window.scrollY;
      mobileUI.remember(profileCacheKey('positions'), positions);
    };
    window.addEventListener('pagehide', rememberPosition);
    window.addEventListener('scroll', rememberPosition, {passive:true});
    const header = document.querySelector('body > header');
    if (header) new ResizeObserver(() => document.body.style.setProperty('--cw-mobile-header-height', `${header.getBoundingClientRect().height}px`)).observe(header);
    const tabFromHash = () => {
      const raw = profileRouteSegment(String(window.location?.hash || "").replace(/^#\/?/, "").split("?")[0].split("/")[0]);
      const key = raw === "security" || raw === "preferences" ? "account" : raw;
      return ["overview", "upnext", "collection", "history", "ratings", "playback", "watchlist", "compare", "account"].includes(key) ? key : "";
    };
    const selectTab = (key, opts = {}) => {
      if (key === "account" && viewingAs()) return false;
      const btn = document.querySelector(`[data-profile-tab="${key}"]`);
      if (!btn) return false;
      const previous = document.querySelector(".cw-profile-panel.active");
      const next = document.querySelector(`#profile-panel-${key}`);
      if (key !== currentTab && mobileUI?.mobile()) {
        rememberPosition();
        currentTab = key;
        restoring = true;
        mobileUI.restoreScroll(positions[key] || 0, () => currentTab === key, () => { if (currentTab === key) restoring = false; });
      }
      if (previous && next && previous !== next) next.style.minHeight = `${Math.max(0, window.innerHeight - previous.getBoundingClientRect().top)}px`;
      document.querySelectorAll("[data-profile-tab]").forEach((tab) => tab.classList.toggle("active", tab === btn));
      document.querySelectorAll(".cw-profile-panel").forEach((panel) => panel.classList.toggle("active", panel.id === `profile-panel-${key}`));
      document.body.dataset.profileView = key;
      applyHubTabs();
      if (!viewingAs()) {
        try { window.localStorage?.setItem(lastTabKey(), key); } catch {}
      }
      renderNowPlaying(nowPlayingPayload);
      renderHubSummary();
      if (tabs) {
        const box = tabs.getBoundingClientRect();
        const spot = btn.getBoundingClientRect();
        tabs.scrollLeft = Math.max(0, tabs.scrollLeft + spot.left - box.left - (box.width - spot.width) / 2);
      }
      markMoreTabs();
      if (key === "overview") {
        $("#profile-hero > [data-view-status]")?.remove();
        if (!overviewPayload || overviewPagingDirty || Date.now() - overviewStartedAt >= HUB_REFRESH_MS) void loadProfileActivity({preserve:true}).catch(() => {});
        overviewPagingDirty = false;
        void loadOverview({reuse:true}).catch(() => {});
      }
      if (key === "overview" && overviewProgressResume) { clearTimeout(overviewLoadingTimer); overviewProgressResume(); }
      hubSide()?.show(key);
      if (key !== "overview") void loadHeroPreview().catch(() => {});
      if (key === "collection") void loadCollection({ reset: !collectionState.loaded, quiet: collectionState.loaded });
      if (key === "history") historyPanel.open(opts);
      if (key === "ratings") ratingsPanel.open(opts);
      if (key === "playback") playbackPanel.open(opts);
      if (key === "upnext") upNextPanel.open();
      if (key === "watchlist") watchlistPanel.open(opts);
      if (key === "compare") comparePanel?.open(opts);
      return true;
    };
    document.querySelectorAll("[data-profile-tab]").forEach((btn) => {
      btn.addEventListener("click", () => {
        window.location.hash = btn.dataset.profileTab;
      });
    });
    window.addEventListener("hashchange", () => {
      if (["account", "security", "preferences"].includes(location.hash.slice(1))) {
        location.href = `/profile${location.hash}`;
        return;
      }
      if (location.hash.includes("?")) hubLinkAction = readHubLink() || hubLinkAction;
      if (cwTracker && hubLinkAction?.tool) noteTracker({});
      const key = tabFromHash();
      if (key) selectTab(key, { fromHash: true });
    });
    const initial = tabFromHash();
    let saved = "";
    if (!window.location.hash && !viewingAs()) {
      try { saved = window.localStorage?.getItem(lastTabKey()) || ""; } catch {}
    }
    if (saved && saved !== "overview" && !tabHidden(saved) && document.querySelector(`[data-profile-tab="${CSS.escape(saved)}"]`)) {
      window.history.replaceState(null, "", `${window.location.pathname}${window.location.search}#${saved}`);
    } else saved = "";
    if (!selectTab(initial || saved || "overview", { fromHash: true })) selectTab("overview", { fromHash: true });
  }

  function wireAvatar() {
    const input = $("#profile-avatar-input");
    const pick = () => {
      if (!viewingAs()) input?.click();
    };
    const camera = $("#profile-avatar-replace");
    const menu = $("#profile-avatar-menu");
    const closeMenu = () => {
      if (!menu || menu.hidden) return;
      menu.hidden = true;
      camera?.setAttribute("aria-expanded", "false");
    };
    camera?.addEventListener("click", () => {
      if (viewingAs()) return;
      if (!menu || $("#profile-avatar-remove")?.hidden) {
        pick();
        return;
      }
      const open = menu.hidden;
      menu.hidden = !open;
      camera.setAttribute("aria-expanded", String(open));
      if (open) menu.querySelector("button")?.focus();
    });
    $("#profile-avatar-upload")?.addEventListener("click", () => {
      closeMenu();
      pick();
    });
    document.addEventListener("click", (event) => {
      if (!event.target?.closest?.(".cw-account-picture")) closeMenu();
    });
    document.addEventListener("keydown", (event) => {
      if (event.key !== "Escape" || !menu || menu.hidden) return;
      closeMenu();
      camera?.focus();
    });
    $("#profile-avatar-remove")?.addEventListener("click", async (event) => {
      if (!armConfirm(event.currentTarget, T("profile.avatar.confirmRemove"))) return;
      closeMenu();
      try {
        const data = await del("/api/profile/avatar");
        renderProfile(data);
        toast(T("profile.avatar.removed"));
      } catch (e) {
        toast(e.message || T("profile.avatar.removeFailed"), true);
      }
    });
    input?.addEventListener("change", () => {
      const file = input.files?.[0];
      if (!file) return;
      if (file.size > 5 * 1024 * 1024) {
        toast(T("profile.avatar.tooLarge"), true);
        input.value = "";
        return;
      }
      const allowed = ["image/png", "image/jpeg", "image/webp"];
      if (!allowed.includes(file.type)) {
        toast(T("profile.avatar.types"), true);
        input.value = "";
        return;
      }
      setAvatarUploadState({ visible: true, label: T("profile.avatar.reading"), percent: 3 });
      let previewUrl = "";
      (async () => {
        try {
          const prepared = await prepareAvatarUpload(file);
          previewUrl = prepared.previewUrl;
          setAvatar(previewUrl);
          setAvatarUploadState({ visible: true, label: T("profile.account.uploadingPicture"), percent: 50 });
          const data = await uploadAvatar(prepared.dataUrl, prepared.contentType, (percent) => {
            setAvatarUploadState({ visible: true, label: T("profile.account.uploadingPicture"), percent: Math.max(50, percent) });
          });
          if (data?.user?.avatar_url) data.user.avatar_url = bustUrl(data.user.avatar_url);
          setAvatarUploadState({ visible: true, label: T("profile.avatar.saving"), percent: 100 });
          renderProfile(data);
          toast(T("profile.avatar.updated"));
        } catch (e) {
          setAvatar(profile?.avatar_url || "");
          toast(e.message || T("profile.avatar.uploadFailedToast"), true);
        } finally {
          if (previewUrl) setTimeout(() => URL.revokeObjectURL(previewUrl), 1000);
          setTimeout(() => setAvatarUploadState({ visible: false }), 500);
          input.value = "";
        }
      })();
    });
  }

  function wireForms() {
    $("#profile-name-form")?.addEventListener("submit", async (event) => {
      event.preventDefault();
      try {
        const data = await post("/api/profile", { display_name: $("#profile-display-input")?.value || "" });
        renderProfile(data);
        toast(T("profile.account.saved"));
      } catch (e) {
        toast(e.message || T("profile.account.saveFailed"), true);
      }
    });
    const passwordForm = $("#profile-password-form");
    const passwordToggle = $("#profile-password-toggle");
    const showPasswordForm = (open) => {
      if (passwordForm) passwordForm.hidden = !open;
      if (passwordToggle) {
        passwordToggle.hidden = open;
        passwordToggle.setAttribute("aria-expanded", String(open));
      }
      if (open) $("#profile-current-password")?.focus();
      else passwordForm?.reset();
    };
    passwordToggle?.addEventListener("click", () => showPasswordForm(true));
    $("#profile-password-cancel")?.addEventListener("click", () => showPasswordForm(false));
    passwordForm?.addEventListener("submit", async (event) => {
      event.preventDefault();
      try {
        const data = await post("/api/profile/password", {
          current_password: $("#profile-current-password")?.value || "",
          new_password: $("#profile-new-password")?.value || "",
        });
        renderProfile(data);
        showPasswordForm(false);
        toast(T("profile.security.passwordChanged"));
      } catch (e) {
        toast(e.message || T("profile.security.passwordFailed"), true);
      }
    });
  }

  function recoveryCodesList(codes) {
    const wrap = document.createElement("div");
    wrap.className = "cw-profile-codes";
    const title = document.createElement("strong");
    title.textContent = T("profile.security.backupCodes");
    wrap.appendChild(title);
    for (const value of codes) {
      const code = document.createElement("code");
      code.textContent = value;
      wrap.appendChild(code);
    }
    return wrap;
  }

  function showRecoveryCodes(codes) {
    const host = $("#profile-2fa-setup");
    if (!host) return;
    const values = (Array.isArray(codes) ? codes : []).map((code) => String(code || "").trim()).filter(Boolean);
    host.replaceChildren();
    const wrap = document.createElement("div");
    wrap.className = "cw-profile-codes cw-profile-codes--locked";
    const title = document.createElement("strong");
    title.textContent = values.length ? T("profile.security.codesReady") : T("profile.security.noCodes");
    const copy = document.createElement("span");
    copy.textContent = values.length
      ? T("profile.security.codesHint")
      : T("profile.security.noNewCodes");
    wrap.append(title, copy);
    if (values.length) {
      const reveal = document.createElement("button");
      reveal.className = "btn";
      reveal.type = "button";
      reveal.textContent = T("profile.security.showCodes");
      reveal.addEventListener("click", () => {
        host.replaceChildren(recoveryCodesList(values));
      }, { once: true });
      wrap.appendChild(reveal);
    }
    host.appendChild(wrap);
  }

  function renderPlexStatus(status) {
    const state = $("#profile-plex-state");
    const summary = $("#profile-plex-summary");
    const link = $("#profile-plex-link");
    const unlink = $("#profile-plex-unlink");
    const linked = !!status?.linked;
    renderAccountSummary({ plex: linked });
    if (state) {
      state.textContent = linked ? T("settings.security.linked") : T("common.status.off");
      state.classList.toggle("is-enabled", linked);
    }
    if (summary) summary.textContent = linked ? linkedAccountLabel(status, T("profile.linked.plexAccount")) : T("settings.security.plex.notLinked");
    if (link) link.textContent = linked ? T("profile.linked.replace") : T("common.actions.link");
    if (unlink) unlink.hidden = !linked;
    const logo = $("#profile-plex-logo");
    const path = providerLogo("PLEX");
    if (logo && path && !logo.getAttribute("src")) {
      logo.onerror = () => {
        logo.hidden = true;
        if (logo.nextElementSibling) logo.nextElementSibling.hidden = false;
      };
      logo.src = path;
      logo.hidden = false;
      if (logo.nextElementSibling) logo.nextElementSibling.hidden = true;
    }
  }

  function linkedAccountLabel(status, fallback) {
    const name = String(status?.linked_username || status?.linked_email || "").trim();
    const email = String(status?.linked_email || "").trim();
    return [name || fallback, email && email !== name ? email : ""].filter(Boolean).join(" · ");
  }

  async function refreshPlexStatus() {
    try {
      renderPlexStatus(await api("/api/app-auth/plex/status"));
    } catch {
      renderPlexStatus({ linked: false });
    }
  }

  async function pollPlexLink(state) {
    for (let i = 0; i < 90; i += 1) {
      const data = await post("/api/app-auth/plex/link/check", { state });
      if (!data.pending) return data;
      await new Promise((resolve) => setTimeout(resolve, 1800));
    }
    throw new Error(T("profile.linked.plexTimeout"));
  }

  function wirePlexSso() {
    $("#profile-plex-link")?.addEventListener("click", async () => {
      try {
        const data = await post("/api/app-auth/plex/link/start", {});
        if (data.auth_url) window.open(data.auth_url, "cwPlexLink", "popup,width=720,height=760");
        toast(T("profile.linked.plexFinish"));
        const done = await pollPlexLink(data.state);
        renderPlexStatus(done);
        toast(T("profile.linked.plexLinked"));
      } catch (e) {
        toast(e.message || T("profile.linked.plexLinkFailed"), true);
      }
    });
    $("#profile-plex-unlink")?.addEventListener("click", async (event) => {
      if (!armConfirm(event.currentTarget, T("profile.linked.confirmUnlink"))) return;
      try {
        renderPlexStatus(await post("/api/app-auth/plex/unlink", {}));
        toast(T("profile.linked.plexUnlinked"));
      } catch (e) {
        toast(e.message || T("profile.linked.plexUnlinkFailed"), true);
      }
    });
  }

  function renderOidcStatus(status) {
    const state = $("#profile-oidc-state");
    const summary = $("#profile-oidc-summary");
    const link = $("#profile-oidc-link");
    const unlink = $("#profile-oidc-unlink");
    const configured = !!status?.configured;
    const linked = !!status?.linked;
    renderAccountSummary({ oidc: linked });
    if (state) {
      state.textContent = linked ? T("settings.security.linked") : (configured ? T("common.status.off") : T("common.status.unavailable"));
      state.classList.toggle("is-enabled", linked);
    }
    if (summary) {
      summary.textContent = !configured
        ? T("profile.linked.notOnServer")
        : linked
          ? linkedAccountLabel(status, "OIDC account")
          : T("settings.security.plex.notLinked");
    }
    if (link) {
      link.textContent = linked ? T("profile.linked.replace") : T("common.actions.link");
      link.disabled = !configured;
    }
    if (unlink) unlink.hidden = !linked;
  }

  async function refreshOidcStatus() {
    try {
      renderOidcStatus(await api("/api/app-auth/oidc/status"));
    } catch {
      renderOidcStatus({ configured: false, linked: false });
    }
  }

  async function pollOidcLink(state) {
    for (let i = 0; i < 90; i += 1) {
      const data = await post("/api/app-auth/oidc/link/check", { state });
      if (!data.pending) return data;
      await new Promise((resolve) => setTimeout(resolve, 1800));
    }
    throw new Error(T("profile.linked.oidcTimeout"));
  }

  function wireOidcSso() {
    $("#profile-oidc-link")?.addEventListener("click", async () => {
      try {
        const data = await post("/api/app-auth/oidc/link/start", {});
        if (data.auth_url) window.open(data.auth_url, "cwOidcLink", "popup,width=720,height=760");
        toast(T("profile.linked.oidcFinish"));
        const done = await pollOidcLink(data.state);
        renderOidcStatus(done);
        toast(T("profile.linked.oidcLinked"));
      } catch (e) {
        toast(e.message || T("profile.linked.oidcLinkFailed"), true);
      }
    });
    $("#profile-oidc-unlink")?.addEventListener("click", async (event) => {
      if (!armConfirm(event.currentTarget, T("profile.linked.confirmUnlink"))) return;
      try {
        renderOidcStatus(await post("/api/app-auth/oidc/unlink", {}));
        toast(T("profile.linked.oidcUnlinked"));
      } catch (e) {
        toast(e.message || T("profile.linked.oidcUnlinkFailed"), true);
      }
    });
  }

  function wireSecurity() {
    $("#profile-sessions")?.addEventListener("click", async (event) => {
      const btn = event.target?.closest?.("[data-session-kill]");
      if (!btn || !armConfirm(btn, T("common.actions.confirm"))) return;
      btn.disabled = true;
      try {
        const data = await del(`/api/profile/sessions/${encodeURIComponent(btn.dataset.sessionKill || "")}`);
        renderProfile(data);
        toast(T("profile.devices.signedOut"));
      } catch (e) {
        btn.disabled = false;
        toast(e.message || T("profile.devices.signOutFailed"), true);
      }
    });
    const confirmBox = $("#profile-2fa-confirm");
    const confirmInput = $("#profile-2fa-confirm-password");
    const confirmGo = $("#profile-2fa-confirm-go");
    let confirmAction = "";
    const closeConfirm = () => {
      confirmAction = "";
      if (confirmBox) confirmBox.hidden = true;
      if (confirmInput) confirmInput.value = "";
    };
    const askPassword = (action, label, go) => {
      confirmAction = action;
      const text = $("#profile-2fa-confirm-label");
      if (text) text.textContent = label;
      if (confirmGo) confirmGo.textContent = go;
      if (confirmBox) confirmBox.hidden = false;
      confirmInput?.focus();
    };
    const runConfirm = async () => {
      const current = confirmInput?.value || "";
      if (!current || !confirmAction) {
        confirmInput?.focus();
        return;
      }
      const action = confirmAction;
      if (confirmGo) confirmGo.disabled = true;
      try {
        if (action === "disable") {
          const data = await post("/api/profile/totp/disable", { current_password: current });
          renderProfile(data);
          const host = $("#profile-2fa-setup");
          if (host) host.innerHTML = "";
          closeConfirm();
          toast(T("profile.security.twoStepOff"));
        } else {
          const data = await post("/api/profile/recovery-codes", { current_password: current });
          renderProfile(data);
          closeConfirm();
          showRecoveryCodes(data.recovery_codes || []);
          toast(T("profile.security.codesCreated"));
        }
      } catch (e) {
        toast(e.message || (action === "disable" ? T("profile.security.disableFailed") : T("profile.security.codesFailed")), true);
      } finally {
        if (confirmGo) confirmGo.disabled = false;
      }
    };
    confirmGo?.addEventListener("click", () => void runConfirm());
    $("#profile-2fa-confirm-cancel")?.addEventListener("click", closeConfirm);
    confirmInput?.addEventListener("keydown", (event) => {
      if (event.key === "Enter") {
        event.preventDefault();
        void runConfirm();
      } else if (event.key === "Escape") {
        closeConfirm();
      }
    });
    $("#profile-2fa-setup-btn")?.addEventListener("click", async () => {
      closeConfirm();
      try {
        const data = await post("/api/profile/totp/setup", {});
        $("#profile-2fa-setup").innerHTML = `<div class="cw-profile-qr"><div class="cw-profile-qr-code">${data.qr_svg || '<span class="material-symbols-rounded" aria-hidden="true">qr_code_2</span>'}</div><div class="cw-profile-qr-copy"><strong>${TH("profile.security.scan")}</strong><span>${TH("profile.security.manualKey")}</span><code>${esc(data.secret || "")}</code><div class="cw-profile-qr-verify"><input id="profile-2fa-code" placeholder="123456" inputmode="numeric" autocomplete="one-time-code"><button id="profile-2fa-verify-now" class="btn primary" type="button">${TH("auth.login.verify")}</button></div></div></div>`;
        $("#profile-2fa-verify-now")?.addEventListener("click", async () => {
          try {
            const done = await post("/api/profile/totp/verify", { code: $("#profile-2fa-code")?.value || "" });
            renderProfile(done);
            if (Array.isArray(done.recovery_codes)) showRecoveryCodes(done.recovery_codes);
            toast(T("profile.security.twoStepOn2"));
          } catch (e) {
            toast(e.message || T("auth.errors.invalid_verification_code"), true);
          }
        });
      } catch (e) {
        toast(e.message || T("profile.security.setupFailed"), true);
      }
    });
    $("#profile-2fa-disable-btn")?.addEventListener("click", () => askPassword("disable", T("profile.security.passwordToDisable"), T("settings.ai.assistant.turnOff")));
    $("#profile-recovery-btn")?.addEventListener("click", () => askPassword("recovery", T("profile.security.passwordToCodes"), T("profile.security.createCodes")));
    $("#profile-revoke-sessions")?.addEventListener("click", async (event) => {
      if (!armConfirm(event.currentTarget, T("profile.devices.confirmSignOut"))) return;
      try {
        const data = await post("/api/profile/sessions/revoke-others", {});
        renderProfile(data);
        toast(T("profile.devices.othersSignedOut"));
      } catch (e) {
        toast(e.message || T("profile.devices.othersFailed"), true);
      }
    });
  }

  function mediaTracker() {
    return cwTracker ? {
      instance: cwTracker.instance,
      canWrite: canWriteRecords(),
      setStatus: (note, status) => setTrackerStatus({ cw_note: note, title: note.title }, status, refreshActiveHub),
      editNotes: (note, done) => openTrackerNotes({ cw_note: note, title: note.title }, async () => { await refreshActiveHub(); await done(); }),
    } : null;
  }

  function openMediaItem(item, view = item?.detail_view, downloads = null) {
    const modal = window.CW?.ProfileMediaModal;
    if (item && modal?.canOpen?.(item)) {
      void modal.open(item, { view, cw: mediaTracker(), ...(downloads ? { downloads } : {}) });
      return true;
    }
    const open = window.CW?.WatchlistPreview?.openPreviewDrawer || window.openPreviewDrawer;
    if (!item || !open) return false;
    void open(item);
    return true;
  }

  const openCardDetails = (card) => openMediaItem(posterItems.get(card?.querySelector("[data-profile-poster-key]")?.dataset.profilePosterKey || ""));

  function wirePosterOverlay() {
    const openFromTarget = (target, event) => {
      if (target?.closest?.(".cw-card-actions,[data-collection-resize],[data-provider-overflow],[data-collection-actions]")) return false;
      const row = target?.closest?.(".cw-mrow");
      const btn = target?.closest?.("[data-profile-poster-key]") || (row && !target.closest("button,a,input,label,select") ? row.querySelector("[data-profile-poster-key]") : null);
      if (!btn) return false;
      if (!hubSide()?.pick(btn) && !(btn.closest("[data-compare-key]") && hubSide()?.compare(btn)) && !openMediaItem(posterItems.get(btn.dataset.profilePosterKey || ""))) return false;
      event?.preventDefault?.();
      return true;
    };
    const shell = $(".cw-profile-shell");
    shell?.addEventListener("click", (event) => {
      openFromTarget(event.target, event);
    });
    shell?.addEventListener("keydown", (event) => {
      if (event.key !== "Enter" && event.key !== " " || event.target?.closest?.(".cw-card-actions")) return;
      const btn = event.target?.closest?.("[data-profile-poster-key]");
      if (!btn) return;
      openFromTarget(btn, event);
    });
  }

  const accountSummary = { devices: 0, plex: false, oidc: false, twoStep: false };

  function renderAccountSummary(changes = {}) {
    Object.assign(accountSummary, changes);
    const host = $("#profile-account-metrics");
    if (!host) return;
    const tiles = [
      [numberFmt.format(Number(accountSummary.plex) + Number(accountSummary.oidc)), T("profile.account.sections.linked")],
      [numberFmt.format(accountSummary.devices), T("profile.account.sections.devices")],
      [accountSummary.twoStep ? T("common.status.on") : T("common.status.off"), T("profile.account.twoStepTile")],
    ];
    host.innerHTML = tiles.map(([value, label]) => `<span class="cw-hub-records-stat"><strong>${esc(value)}</strong><span>${esc(label)}</span></span>`).join("");
  }

  async function loadAccountBackdrop() {
    try {
      const widgets = await api("/api/dashboard/widgets?include=history,scrobble&history_limit=1&scrobble_limit=1&view=hero");
      const item = newestItem([...(widgets.recent_scrobble?.items || []), ...(widgets.recent_history?.items || [])]);
      paintHeroArt(item);
      $("#profile-account-hero")?.classList.toggle("has-last", !!item);
    } catch {}
  }

  function wireSettingsNav() {
    const nav = $("[data-account-tabs]");
    if (!nav) return;
    const buttons = [...nav.querySelectorAll("[data-settings-nav]")];
    const select = () => {
      const hash = location.hash.slice(1);
      const key = hash.startsWith("customize") ? "interface" : ({account:"profile", preferences:"interface", devices:"sessions"})[hash] || hash || "profile";
      const section = buttons.some(btn => btn.dataset.settingsNav === key) ? key : "profile";
      buttons.forEach(btn => {
        const active = btn.dataset.settingsNav === section;
        btn.classList.toggle("active", active);
        if (active) btn.setAttribute("aria-current", "page");
        else btn.removeAttribute("aria-current");
      });
      document.querySelectorAll("[data-settings-section]").forEach(node => { node.hidden = node.dataset.settingsSection !== section; });
      const active = buttons.find(btn => btn.dataset.settingsNav === section);
      if (active && nav.scrollWidth > nav.clientWidth) nav.scrollLeft = Math.max(0, active.offsetLeft - nav.offsetLeft - 12);
      const part = hash.startsWith("customize") ? document.getElementById(hash) || document.getElementById("settings-customize") : null;
      if (part) part.scrollIntoView({block:"start"});
      else window.scrollTo({top:0});
    };
    nav.addEventListener("click", event => {
      const btn = event.target?.closest?.("[data-settings-nav]");
      if (btn) location.hash = btn.dataset.settingsNav === "profile" ? "account" : btn.dataset.settingsNav;
    });
    window.addEventListener("hashchange", select);
    select();
  }

  function refreshTimeDisplays() {
    if (accountPage) return;
    [historyPanel, ratingsPanel, watchlistPanel, playbackPanel].forEach((panel) => panel.invalidate());
    collectionState.loaded = false;
    const active = document.querySelector("[data-profile-tab].active")?.dataset.profileTab;
    const panels = { history: historyPanel, ratings: ratingsPanel, watchlist: watchlistPanel, playback: playbackPanel };
    if (active === "collection") void loadCollection({ reset: true });
    else panels[active]?.open();
    void loadOverview().catch(() => {});
    void loadProfileActivity({ preserve: true }).catch(() => {});
    void refreshNowPlaying();
  }

  function wirePreferences() {
    $("#profile-timezone-search")?.addEventListener("input", () => renderTimezoneOptions());
    const inputs = [$("#profile-pref-playing-card"), $("#profile-pref-quick-add"), $("#profile-pref-timezone"), $("#profile-pref-time-format"), $("#profile-pref-date-format"), $("#profile-pref-week-start"), $("#profile-media-card"), $("#profile-pref-theme"), $("#profile-pref-start-page"), ...WIDGET_DISPLAY_PREFS.map(([id]) => $(`#${id}`))].filter(Boolean);
    for (const input of inputs) {
      const isTimezone = input.id === "profile-pref-timezone";
      input.addEventListener(isTimezone ? "blur" : "change", async () => {
        if (input.disabled || (isTimezone && input.value === (profile?.preferences?.timezone || "auto"))) return;
        inputs.forEach((node) => { node.disabled = true; });
        const search = $("#profile-timezone-search");
        if (search) search.disabled = true;
        try {
          const data = await api("/api/profile", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              preferences: {
                playing_card: $("#profile-pref-playing-card")?.checked ?? profile?.preferences?.playing_card ?? true,
                quick_add: $("#profile-pref-quick-add")?.checked ?? profile?.preferences?.quick_add ?? true,
                timezone: $("#profile-pref-timezone")?.value || "auto",
                time_format: $("#profile-pref-time-format")?.value || "auto",
                date_format: $("#profile-pref-date-format")?.value || profile?.preferences?.date_format || "auto",
                week_start: $("#profile-pref-week-start")?.value || profile?.preferences?.week_start || "auto",
                media_card: $("#profile-media-card")?.value || "full",
                ...($("#profile-pref-start-page") ? { start_page: $("#profile-pref-start-page").value } : {}),
                theme: $("#profile-pref-theme") ? $("#profile-pref-theme").value : (profile?.preferences?.theme || ""),
                ...Object.fromEntries(WIDGET_DISPLAY_PREFS.map(([id, key]) => [key, $(`#${id}`)?.value || profile?.preferences?.[key] || "auto"])),
              },
            }),
          });
          renderProfile(data);
          toast(T("profile.settings.saved"));
          if (["profile-pref-timezone", "profile-pref-time-format", "profile-pref-date-format"].includes(input.id)) refreshTimeDisplays();
          if (input.id === "profile-pref-theme") {
            if (input.value) {
              document.documentElement.dataset.cwUserTheme = input.value;
              window.CWTheme?.apply?.(input.value, { persist: true });
            } else {
              delete document.documentElement.dataset.cwUserTheme;
              void window.CWTheme?.sync?.({ force: true });
            }
          }
        } catch (e) {
          renderPreferences(profile);
          toast(e.message || T("profile.settings.saveFailed"), true);
        } finally {
          inputs.forEach((node) => { node.disabled = false; });
          if (search) search.disabled = false;
        }
      });
    }
  }

  let nowTimer = null;

  async function openUpgradeNotice() {
    if (document.documentElement?.dataset?.cwRole !== "admin") return;
    try {
      const meta = await api("/api/config/meta");
      if (!meta?.needs_upgrade) return;
      for (let i = 0; i < 100 && typeof window.openUpgradeWarning !== "function"; i += 1) {
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      if (typeof window.openUpgradeWarning === "function") await window.openUpgradeWarning(meta);
    } catch {}
  }

  function syncViewAsUrl() {
    try {
      const url = new URL(window.location.href);
      if (viewAsState.id) url.searchParams.set(VIEW_AS_PARAM, viewAsState.id);
      else url.searchParams.delete(VIEW_AS_PARAM);
      window.history.replaceState(window.history.state, "", `${url.pathname}${url.search}${url.hash}`);
    } catch {}
  }

  function renderViewAs() {
    const on = viewingAs();
    document.documentElement.dataset.profileViewAs = on ? "on" : "off";
    const banner = $("#profile-view-as-banner");
    if (banner) banner.hidden = !on;
    const name = $("#profile-view-as-name");
    if (name) name.textContent = viewAsState.label || viewAsState.id;
    const settingsTab = $("#profile-tab-account");
    if (settingsTab) settingsTab.hidden = on;
  }

  async function resolveViewAs() {
    try { await window.__cwAuthBootstrapPromise; } catch {}
    const overview = window.CW?.OverviewProfile;
    const ready = overview?.ready;
    if (ready && typeof ready.then === "function") {
      await ready.catch(() => {});
    }
    if (document.documentElement?.dataset?.cwRole !== "admin" || !overview) return;
    const wanted = new URLSearchParams(window.location.search).get(VIEW_AS_PARAM);
    if (wanted !== null) overview.setActive(wanted);
    viewAsState.id = String(overview.id || "");
    viewAsState.label = String(overview.label || "");
    syncViewAsUrl();
    renderViewAs();
    $("#profile-view-as-exit")?.addEventListener("click", () => overview.setActive(""));
    window.addEventListener("cw:overview-profile-changed", (event) => {
      const next = String(event?.detail?.id || "");
      if (next === viewAsState.id) return;
      viewAsState.id = next;
      syncViewAsUrl();
      window.location.reload();
    });
  }

  function wireMobileRecordTools() {
    const narrow = window.matchMedia("(max-width:760px)");
    const tabCountFmt = new Intl.NumberFormat((window.CW?.I18n || window.__cwI18n)?.locale || "en", { notation: "compact", maximumFractionDigits: 1 });
    const typeSelector = "[data-timeline-type],[data-playback-type],[data-collection-type],[data-compare-type]";
    document.querySelectorAll(".cw-hub-records.cw-profile-panel").forEach((panel) => {
      const toolbar = panel.querySelector(".cw-hub-records-toolbar");
      if (!toolbar) return;
      const key = panel.id.replace("profile-panel-", "");
      const metrics = panel.querySelector(".cw-hub-records-tiles");
      const sources = [...panel.querySelectorAll("[data-timeline-source]")];
      const line = document.createElement("div");
      line.className = "cw-hub-mobile-summary";
      const source = document.createElement("select");
      source.setAttribute("aria-label", T(key === "compare" ? "profile.compare.source" : "profile.filters.historySource"));
      source.dataset.cwNativeSelect = "true";
      sources.forEach((button) => source.add(new Option(button.getAttribute("aria-label") || button.textContent.trim(), button.dataset.timelineSource)));
      const picker = document.createElement("span");
      picker.className = "cw-set-select cw-hub-mobile-source";
      picker.append(source);
      if (sources.length) line.append(picker);
      const total = document.createElement("span");
      toolbar.before(line);
      panel.addEventListener("click", (event) => {
        if (!panel.querySelector(".has-selection")) return;
        const item = event.target?.closest?.(".cw-hist-row,.cw-hist-card,.cw-collection-row,.cw-collection-card,.cw-tape,article[data-upnext-key]");
        if (!item || event.target.closest("input,label,.cw-card-actions,[data-ia-chip],[data-provider-overflow],a,.cw-btn,.cw-un-check,[data-playback-seek]")) return;
        const box = item.querySelector(".cw-tl-select input");
        if (!box) return;
        event.preventDefault();
        event.stopPropagation();
        box.click();
      }, true);
      const tools = panel.querySelector(".cw-hub-tools") || panel;
      const chips = document.createElement("div");
      chips.className = "cw-hub-mobile-active";
      chips.setAttribute("aria-label", T("profile.filters.active"));
      toolbar.after(chips);
      const trigger = document.createElement("button");
      trigger.type = "button";
      trigger.className = "cw-hub-mobile-filter";
      trigger.setAttribute("aria-label", T("profile.filters.trigger"));
      trigger.dataset.label = T("profile.customize.short.filter");
      trigger.setAttribute("aria-haspopup", "dialog");
      trigger.innerHTML = '<span class="material-symbols-rounded" aria-hidden="true">filter_list</span><span hidden></span>';
      toolbar.append(trigger);
      const pop = document.createElement("div");
      pop.className = "cw-hub-filterpop";
      pop.id = `profile-${key}-filterpop`;
      pop.hidden = true;
      pop.setAttribute("role", "group");
      pop.setAttribute("aria-label", T("common.labels.filters"));
      toolbar.after(pop);
      const tail = document.createElement("div");
      tail.className = "cw-hub-records-tail";
      panel.querySelectorAll(".cw-hub-records-controls > .cw-hub-records-views, .cw-hub-records-controls > [data-timeline-refresh], .cw-hub-records-controls > [data-collection-refresh], .cw-hub-records-controls > [data-playback-open-settings], .cw-hub-records-controls > [data-hub-accounts], .cw-hub-records-controls > [data-playback-retry]").forEach((node) => tail.append(node));
      const end = toolbar.querySelector(".cw-hub-records-end");
      if (end) end.before(tail);
      else toolbar.append(tail);
      const foot = document.createElement("div");
      foot.className = "cw-hub-filterfoot";
      const clearAll = document.createElement("button");
      clearAll.type = "button";
      clearAll.className = "cw-btn";
      clearAll.textContent = T("tracker.filters.clear");
      clearAll.disabled = true;
      clearAll.addEventListener("click", () => recordTools.get(key)?.());
      foot.append(chips);
      const popActions = document.createElement("div");
      popActions.className = "cw-hub-filteractions";
      const selectAll = document.createElement("button");
      selectAll.type = "button";
      selectAll.className = "cw-btn cw-hub-select-all";
      selectAll.hidden = true;
      selectAll.addEventListener("click", () => {
        const picker = recordSelectAll.get(key);
        if (picker && pickedAll(picker)) void picker.clear();
        else void picker?.run();
      });
      popActions.append(selectAll, clearAll);
      const layout = () => {
        if (pop.hidden || mode !== "desktop") return;
        pop.classList.remove("is-split");
        pop.classList.toggle("is-split", pop.scrollWidth > pop.clientWidth + 1 || [...pop.querySelectorAll(".cw-hub-field-type,.cw-hub-filteractions,.cw-icon-select-label")].some((node) => node.scrollWidth > node.clientWidth + 1));
      };
      new ResizeObserver(layout).observe(tools);
      const dialog = document.createElement("dialog");
      dialog.className = "cw-hub-mobile-sheet";
      dialog.id = `profile-${key}-mobile-tools`;
      dialog.setAttribute("aria-labelledby", `${dialog.id}-title`);
      trigger.setAttribute("aria-controls", dialog.id);
      dialog.innerHTML = `<header><span class="cw-hub-sheet-icon" aria-hidden="true"><span class="material-symbols-rounded">filter_list</span></span><h2 id="${dialog.id}-title">${TH("common.labels.filters")}</h2><button type="button" aria-label="${TH("profile.filters.close")}"><span class="material-symbols-rounded" aria-hidden="true">close</span></button></header><div class="cw-hub-mobile-sheet-body"></div><footer><button type="button" class="cw-btn" data-sheet-clear>${TH("tracker.filters.clear")}</button><button type="button" class="cw-btn primary" data-sheet-done>${TH("common.status.done")}</button></footer>`;
      panel.append(dialog);
      const body = dialog.querySelector(".cw-hub-mobile-sheet-body");
      const moved = [];
      let enabled = false;
      let mode = "";
      let signature = "";
      const holder = () => (mode === "desktop" ? pop : body);
      const defaults = { coverage: "all", sort: { collection: "collected_at", playback: "last_updated", compare: "difference" }[key] || "recent", shelf: "synced" };
      const hiddenIn = (node, root) => {
        for (let current = node; current && current !== root; current = current.parentElement) if (current.hidden) return true;
        return false;
      };
      const selectedFilters = () => {
        const entries = [];
        const root = holder();
        root.querySelectorAll("select").forEach((select) => {
          if (hiddenIn(select, root)) return;
          const field = select.id.replace(`profile-${key}-`, "");
          const fallback = defaults[field] || "";
          if (!select.value || select.value === fallback) return;
          entries.push({ label: select.selectedOptions[0]?.textContent.trim() || select.value, clear: () => {
            select.value = fallback;
            select.dispatchEvent(new Event("change", { bubbles: true }));
          } });
        });
        const types = [...holder().querySelectorAll(typeSelector)];
        const active = types.find((button) => button.getAttribute("aria-pressed") === "true");
        if (active && active !== types[0]) entries.push({ label: active.querySelector("span:not(.material-symbols-rounded)")?.textContent || active.textContent, clear: () => types[0]?.click() });
        const rating = panel.querySelector('[data-timeline-rating]:not([data-timeline-rating=""])[aria-pressed="true"]');
        if (rating) entries.push({ label: `${rating.dataset.timelineRating}/10`, clear: () => rating.click() });
        return entries;
      };
      const sync = () => {
        if (!mode) return;
        panel.querySelectorAll(".cw-hub-field:not([hidden],[data-tracker-field]):has(> select[hidden])").forEach((field) => { field.hidden = true; });
        panel.querySelectorAll(".cw-hub-field[hidden]:not([data-tracker-field]):has(> select:not([hidden]))").forEach((field) => { field.hidden = false; });
        if (dialog.open && !panel.classList.contains("active")) dialog.close();
        const stats = [...metrics?.querySelectorAll(".cw-hub-records-stat") || []];
        const stat = key === "collection" ? stats.at(-1) : stats[0];
        const text = stat ? `${stat.querySelector("strong")?.textContent || "0"} ${stat.querySelector("span")?.textContent.toLowerCase() || "items"}` : "";
        if (total.textContent !== text) total.textContent = text;
        const tab = document.querySelector(`[data-profile-tab="${key}"]`);
        const amount = Number(String(stat?.querySelector("strong")?.textContent || "").replace(/[^\d]/g, "")) || 0;
        let tabCount = tab?.querySelector(".cw-tab-count");
        if (tab && amount && !tabCount) {
          tabCount = document.createElement("span");
          tabCount.className = "cw-tab-count";
          tab.append(tabCount);
        }
        if (tabCount) {
          const value = amount ? tabCountFmt.format(amount) : "";
          if (tabCount.textContent !== value) tabCount.textContent = value;
          tabCount.hidden = !value;
        }
        source.value = panel.dataset.source || sources[0]?.dataset.timelineSource || "";
        const coverage = holder().querySelector(".cw-hub-records-filters");
        if (coverage && coverage.hidden !== (panel.dataset.coverage !== "on")) coverage.hidden = panel.dataset.coverage !== "on";
        const entries = selectedFilters();
        const status = panel.querySelector(".cw-play-status");
        const warning = status?.dataset.issues;
        const next = JSON.stringify([entries.map((entry) => entry.label), warning]);
        if (signature !== next) {
          signature = next;
          chips.replaceChildren();
          entries.forEach((entry) => {
            const button = document.createElement("button");
            button.type = "button";
            button.textContent = entry.label;
            button.setAttribute("aria-label", T("profile.filters.removeNamed", { name: entry.label }));
            const icon = document.createElement("span");
            icon.className = "material-symbols-rounded";
            icon.setAttribute("aria-hidden", "true");
            icon.textContent = "close";
            button.append(icon);
            button.addEventListener("click", () => { entry.clear(); sync(); });
            chips.append(button);
          });
          if (warning) {
            const button = document.createElement("button");
            button.type = "button";
            button.textContent = warning === "loading" ? T("profile.filters.providersLoading") : T("profile.filters.providerAttention");
            button.addEventListener("click", () => trigger.click());
            chips.append(button);
          }
          chips.hidden = !chips.childElementCount;
          clearAll.disabled = !entries.length;
          dialog.querySelector("[data-sheet-clear]").disabled = !entries.length;
          const badge = trigger.lastElementChild;
          badge.textContent = String(entries.length);
          badge.hidden = !entries.length;
        }
        const picker = recordSelectAll.get(key);
        const pickable = !!picker?.ready() && (entries.length > 0 || picker.searching());
        if (pickable) {
          const label = pickedAll(picker) ? T("profile.selection.unselectAll") : picker.total() > RECORD_SELECTION_MAX ? T("profile.selection.selectFirst", { count: numberFmt.format(RECORD_SELECTION_MAX) }) : T("profile.selection.selectAllResults", { count: numberFmt.format(picker.total()) });
          if (selectAll.textContent !== label) selectAll.textContent = label;
        }
        selectAll.hidden = !pickable;
        if (mode === "mobile" && pickable && selectAll.parentElement !== chips) chips.append(selectAll);
        else if (mode !== "mobile" && selectAll.parentElement !== popActions) popActions.prepend(selectAll);
        if (pickable) chips.hidden = false;
        foot.hidden = chips.hidden;
        layout();
      };
      const relocateMenus = (destination) => {
        panel.querySelectorAll(".cw-icon-select").forEach((wrap) => {
          if (wrap.__cwMenu && (destination !== dialog || dialog.contains(wrap))) destination.append(wrap.__cwMenu);
        });
      };
      const close = () => { if (dialog.open) dialog.close(); };
      trigger.addEventListener("click", () => {
        window.CW?.IconSelect?.closeAll?.();
        if (mode === "desktop") {
          pop.hidden = !pop.hidden;
          trigger.setAttribute("aria-expanded", String(!pop.hidden));
          sync();
          layout();
          return;
        }
        relocateMenus(dialog);
        sync();
        if (!window.CW?.MobileUI?.openDialog(dialog)) dialog.showModal();
        document.documentElement.classList.add("cw-hub-sheet-open");
      });
      dialog.querySelector("header button").addEventListener("click", close);
      dialog.querySelector("[data-sheet-done]").addEventListener("click", close);
      dialog.querySelector("[data-sheet-clear]").addEventListener("click", () => { recordTools.get(key)?.(); sync(); });
      dialog.addEventListener("close", () => {
        window.CW?.IconSelect?.closeAll?.();
        document.documentElement.classList.remove("cw-hub-sheet-open");
      });
      dialog.addEventListener("click", (event) => {
        if (event.target === dialog) {
          const rect = dialog.getBoundingClientRect();
          if (event.clientX < rect.left || event.clientX > rect.right || event.clientY < rect.top || event.clientY > rect.bottom) close();
        }
        if (event.target.closest("[data-timeline-toggle],[data-playback-timeline],[data-collection-timeline],[data-timeline-view],[data-playback-view],[data-collection-view],[data-compare-view],[data-playback-open-settings],[data-hub-accounts]")) close();
      });
      source.addEventListener("change", () => sources.find((button) => button.dataset.timelineSource === source.value)?.click());
      panel.addEventListener("change", sync);
      panel.addEventListener("cw:records-loaded", sync);
      panel.addEventListener("cw:records-selection", sync);
      const observer = new MutationObserver(sync);
      observer.observe(body, { childList: true, subtree: true, attributes: true, attributeFilter: ["aria-pressed", "data-issues", "hidden"] });
      observer.observe(pop, { childList: true, subtree: true, attributes: true, attributeFilter: ["aria-pressed", "hidden"] });
      const scores = panel.querySelector(".cw-hist-scores");
      if (scores) observer.observe(scores, { childList: true, subtree: true, attributes: true, attributeFilter: ["aria-pressed"] });
      pop.addEventListener("keydown", (event) => {
        if (event.key !== "Escape" || mode !== "desktop") return;
        pop.hidden = true;
        trigger.setAttribute("aria-expanded", "false");
        trigger.focus();
      });
      observer.observe(panel, { attributes: true, attributeFilter: ["data-source", "data-coverage", "class"] });
      const moveInto = (selectors, destination) => selectors.forEach((selector) => {
        const node = panel.querySelector(selector);
        if (!node || destination.contains(node)) return;
        const marker = document.createTextNode("");
        node.before(marker);
        moved.push({ node, marker });
        destination.append(node);
      });
      const adapt = () => {
        const next = narrow.matches ? "mobile" : "desktop";
        if (mode === next) return;
        close();
        relocateMenus(document.body);
        moved.splice(0).forEach(({ node, marker }) => marker.replaceWith(node));
        pop.hidden = true;
        panel.querySelectorAll(".cw-hub-records-filters,.cw-play-filterpanel").forEach((node) => { node.hidden = true; });
        panel.querySelectorAll("[data-timeline-filters-toggle],[data-playback-filters-toggle]").forEach((button) => button.setAttribute("aria-expanded", "false"));
        mode = next;
        enabled = mode === "mobile";
        panel.classList.toggle("has-mobile-tools", enabled);
        panel.classList.toggle("has-desktop-tools", !enabled);
        if (enabled) {
          trigger.firstElementChild.textContent = "filter_list";
          trigger.setAttribute("aria-label", T("profile.filters.trigger"));
          trigger.setAttribute("aria-haspopup", "dialog");
          trigger.setAttribute("aria-controls", dialog.id);
          trigger.removeAttribute("aria-expanded");
          const searchBox = panel.querySelector(".cw-hub-records-search");
          if (searchBox && document.documentElement.dataset.cwLabels === "both") searchBox.after(trigger);
          else (searchBox || toolbar).append(trigger);
          tools.after(chips);
          foot.remove();
          popActions.remove();
          moveInto([".cw-hub-field-type", ".cw-hist-scores", ".cw-hub-records-controls", ".cw-hub-records-tail", ".cw-hub-records-filters", ".cw-hub-records-tiles", ".cw-hub-progress-summary", ".cw-play-status"], body);
        } else {
          trigger.firstElementChild.textContent = "filter_list";
          trigger.setAttribute("aria-label", T("common.labels.filters"));
          trigger.removeAttribute("aria-haspopup");
          trigger.setAttribute("aria-controls", pop.id);
          trigger.setAttribute("aria-expanded", "false");
          (panel.querySelector(".cw-hub-records-search") || toolbar).append(trigger);
          moveInto([".cw-hub-field-type", ".cw-hub-records-controls", ".cw-hub-records-filters"], pop);
          if (scores) {
            const marker = document.createTextNode("");
            scores.before(marker);
            moved.push({ node: scores, marker });
            tools.after(scores);
          }
          foot.prepend(chips);
          foot.append(popActions);
          tools.append(foot);
        }
        const filters = holder().querySelector(".cw-play-filterpanel");
        if (filters) filters.hidden = false;
        sync();
      };
      narrow.addEventListener("change", adapt);
      adapt();
    });
  }

  function wireHubQuickAdd() {
    const buttons = [...document.querySelectorAll("[data-hub-quick-add]")];
    const sync = async () => {
      const config = canWriteRecords() ? await window.CW?.API?.j?.("/api/config/meta").catch(() => null) : null;
      buttons.forEach((button) => { button.hidden = config?.tmdb_configured !== true; });
    };
    buttons.forEach((button) => button.addEventListener("click", () => {
      const tab = activeHubTab();
      const action = { ratings: "rating", watchlist: "watchlist", collection: "collection" }[tab] || "history";
      void window.openManualWatchedModal?.({
        action,
        onSaved: () => {
          invalidateLists();
          hubSide()?.refresh();
          if (tab === "collection") return loadCollection({ quiet: true });
          return tab === "playback" ? playbackPanel.refresh() : ({ history: historyPanel, ratings: ratingsPanel, watchlist: watchlistPanel, compare: comparePanel })[tab]?.refresh();
        },
      });
    }));
    void sync();
  }

  function createHistoryPage() {
    const feed = $("#my-history-feed");
    const rail = $("#my-history-rail");
    const sentinel = $("#my-history-more");
    const newest = $("#my-history-newest");
    const updating = $("#my-history-updating");
    const journalRoot = $("#my-history .cw-journal");
    const state = { type: "all", search: "", jumped: false, busy: 0, busyTimer: 0, page: 0, pageCount: 1, items: new Map(), months: {}, seq: 0, loading: false, period: "week", anchor: "", journal: null, journalSeq: 0, journalCache: new Map(), peekKey: null, periodTouch: false, lastDay: "", lastMonth: "", lastGroup: null, groups: new WeakMap(), dayItems: new Map(), milestones: new Map(), view: storedValue(HISTORY_VIEW_KEY) === "posters" ? "posters" : "list", tiles: new Map() };
    const timeFmt = timelineHtml({ day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit" });
    const clockFmt = timelineFormatter({ hour: "2-digit", minute: "2-digit" });
    const calendarDate = (day) => new Date(`${day}T12:00:00Z`);
    const dayLabel = (day, options) => profileDateTime.format(calendarDate(day), { timeZone: "UTC", ...options });
    const plays = (value) => T("profile.nouns.play", { count: Number(value) || 0 });
    const days = (value) => T("profile.journal.days", { count: Number(value) || 0 });
    const reduced = () => window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches;
    const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
    const rowItem = (node) => state.items.get(node?.closest?.("[data-timeline-key]")?.dataset.timelineKey || "");
    const refKey = (ref) => `${String(ref.provider || "").toUpperCase()}:${ref.instance || "default"}`;
    const today = () => profileDateTime.dayKey(Math.floor(Date.now() / 1000));
    const ratedText = (score) => score == null ? "" : T("tracker.detail.ratedOutOf", { value: String(score) });
    const scoreBadge = (score) => score == null ? "" : `<span class="cw-journal-score" title="${esc(ratedText(score))}" aria-hidden="true">${esc(score)}</span>`;

    function row(item, index, nested = false) {
      const posterKey = storePosterItem(item);
      const epoch = epochOf(item?.sort_epoch);
      const title = titleOf(item);
      const code = timelineCode(item);
      const key = String(item?.key || "");
      const score = item?.user_rating;
      const note = showGroupNote(item);
      const actionable = canWriteRecords() && !!window.CW?.ItemActions && String(item?.type || "") !== "show";
      return `<article class="cw-hist-row cw-tl-row cw-mrow${!nested && index >= 8 ? " is-deferred" : ""}" data-timeline-key="${esc(key)}" style="--cw-journal-i:${Math.min(index, 8)}">
          ${mediaRowBackdrop(item)}
          <button class="cw-hist-cell cw-hist-cell--art cw-tl-open" type="button" data-profile-poster-key="${esc(posterKey)}" aria-label="${esc([`Show details for ${title}`, ratedText(score)].filter(Boolean).join(" · "))}">${mediaRowPoster(item)}${scoreBadge(score)}</button>
          <span class="cw-hist-cell cw-hist-cell--title"><span class="cw-tl-title-stack"><span class="cw-tl-title-line"><strong>${esc(title)}</strong>${code ? `<span class="cw-collection-pill">${esc(code)}</span>` : ""}${trackerBadges(item)}</span>${mediaRowMeta(item)}${note ? `<span class="cw-mrow-note">${esc(note)}</span>` : ""}</span></span>
          <span class="cw-hist-cell cw-hist-cell--when">${epoch ? `${mediaRowLabel(T("profile.rows.watched"))}<strong>${rewatchStamp(item)}${timeFmt(epoch)}</strong><small>${esc(relTime(epoch))}</small>` : ""}</span>
          <span class="cw-hist-cell cw-hist-cell--type"></span>
          <span class="cw-hist-cell cw-hist-cell--where">${mediaRowLabel(T("profile.rows.on"))}${timelineCoverage(item, false, actionable)}</span>
        </article>`;
    }

    function episodeRange(items) {
      const ordered = [...items].sort((a, b) => (Number(a.season) - Number(b.season)) || (Number(a.episode) - Number(b.episode)));
      const first = ordered[0];
      const last = ordered[ordered.length - 1];
      const from = timelineCode(first);
      const to = timelineCode(last);
      if (!from || !to) return "";
      return Number(first.season) === Number(last.season) ? `${from}–E${timelinePad(last.episode)}` : `${from}–${to}`;
    }

    function bingeCoverage(items) {
      const sets = items.filter((item) => item.coverage_comparable !== false).map((item) => new Set(timelineEndpoints(item.present).map(refKey)));
      const refs = new Map();
      items.forEach((item) => [...timelineEndpoints(item.present), ...timelineEndpoints(item.missing)].forEach((ref) => refs.set(refKey(ref), ref)));
      const entries = [...refs.entries()].map(([key, ref]) => timelineChipEntry(ref, sets.length && sets.every((set) => set.has(key)) ? "present" : "missing"));
      return providerChipStrip(entries, "cw-hist-provider");
    }

    function binge(group) {
      const items = group.items;
      const lead = items[0];
      const title = titleOf(lead);
      const posterKey = storePosterItem(lead);
      const epochs = items.map((item) => epochOf(item.sort_epoch)).filter(Boolean);
      const latest = Math.max(...epochs);
      const earliest = Math.min(...epochs);
      const range = episodeRange(items);
      const span = earliest && latest && earliest !== latest ? `${clockFmt(earliest)}–${clockFmt(latest)}` : "";
      const toggle = T(group.open ? "profile.journal.hideEpisodes" : "profile.journal.showEpisodes");
      return `<article class="cw-hist-row cw-mrow cw-journal-binge${group.index >= 8 ? " is-deferred" : ""}" data-binge style="--cw-journal-i:${Math.min(group.index, 8)}">
          ${mediaRowBackdrop(lead)}
          <button class="cw-hist-cell cw-hist-cell--art cw-tl-open cw-journal-stack" type="button" data-profile-poster-key="${esc(posterKey)}" aria-label="Show details for ${esc(title)}">${mediaRowPoster(lead)}</button>
          <span class="cw-hist-cell cw-hist-cell--title"><span class="cw-tl-title-stack"><span class="cw-tl-title-line"><strong>${esc(title)}</strong>${range ? `<span class="cw-collection-pill">${esc(range)}</span>` : ""}</span><span class="cw-mrow-meta">${esc([T("profile.journal.bingeCount", { count: items.length }), span].filter(Boolean).join(" · "))}</span></span></span>
          <span class="cw-hist-cell cw-hist-cell--when">${mediaRowLabel(T("profile.rows.watched"))}<strong>${timeFmt(latest)}</strong><small>${esc(relTime(latest))}</small></span>
          <span class="cw-hist-cell cw-hist-cell--type"></span>
          <span class="cw-hist-cell cw-hist-cell--where">${mediaRowLabel(T("profile.rows.on"))}<span class="cw-hist-coverage"><span class="cw-hist-providers">${bingeCoverage(items)}</span><button type="button" class="cw-card-actions cw-journal-binge-toggle" data-binge-toggle aria-expanded="${group.open}" aria-label="${esc(toggle)}" title="${esc(toggle)}">${icon("expand_more")}</button></span></span>
        </article>
        <div class="cw-journal-binge-items"${group.open ? "" : " hidden"}>${items.map((item, index) => row(item, index, true)).join("")}</div>`;
    }

    function paintGroup(group) {
      timelineImages.release(group.node);
      group.node.classList.toggle("is-binge", group.items.length > 1);
      group.node.classList.toggle("is-open", !!group.open);
      group.node.innerHTML = group.items.length > 1 ? binge(group) : row(group.items[0], group.index);
    }

    function monthNode(month) {
      const node = document.createElement("section");
      node.className = "cw-journal-month";
      node.dataset.journalSection = month;
      const total = state.months[month];
      node.innerHTML = `<div class="cw-journal-month-head"><h2>${esc(month ? dayLabel(`${month}-01`, { month: "long", year: "numeric" }) : T("profile.records.noDate"))}</h2>${total ? `<span>${esc(plays(total))}</span>` : ""}</div>`;
      return node;
    }

    function dayNode(day) {
      const node = document.createElement("div");
      node.className = "cw-journal-day";
      node.dataset.journalDay = day;
      node.innerHTML = `<div class="cw-journal-date">${day ? `<small>${esc(dayLabel(day, { weekday: "short" }))}</small><strong>${esc(dayLabel(day, { day: "numeric" }))}</strong>` : icon("event_busy")}<span data-journal-day-count></span></div><div class="cw-journal-items"></div>`;
      placeMilestones(node);
      return node;
    }

    function milestoneText(entry) {
      if (entry.kind === "first") return ["flag", T("profile.journal.milestoneFirst")];
      if (entry.kind === "first_anime") return ["animation", T("profile.journal.milestoneFirstAnime")];
      if (entry.kind === "streak") return ["local_fire_department", T("profile.journal.milestoneStreak", { days: days(entry.count) })];
      return ["celebration", T("profile.journal.milestonePlays", { count: numberFmt.format(Number(entry.count) || 0) })];
    }

    function placeMilestones(node) {
      const list = node.querySelector(".cw-journal-items");
      if (!list) return;
      list.querySelectorAll(":scope > .cw-journal-milestone").forEach((marker) => marker.remove());
      const entries = state.milestones.get(node.dataset.journalDay) || [];
      list.insertAdjacentHTML("afterbegin", entries.map((entry) => {
        const [mark, text] = milestoneText(entry);
        return `<div class="cw-journal-milestone" data-kind="${esc(entry.kind)}">${icon(mark)}<span>${esc(text)}</span></div>`;
      }).join(""));
    }

    function tileKey(item) {
      const type = String(item?.type || "");
      if (type === "episode" || type === "season") return `show:${showTmdbId(item) || item.series_title || titleOf(item)}`;
      return `${type}:${item?.tmdb || `${titleOf(item)}|${yearOf(item) || ""}`}`;
    }

    function tileTarget(lead) {
      const type = String(lead?.type || "");
      const tmdb = showTmdbId(lead);
      if ((type !== "episode" && type !== "season") || !tmdb) return lead;
      const ids = { ...objectOf(objectOf(lead.ids).show_ids), ...objectOf(lead.show_ids), tmdb };
      return { ...lead, type: "show", title: titleOf(lead), tmdb, ids, season: undefined, episode: undefined, episode_label: "", detail_view: null };
    }

    function paintTile(entry) {
      const lead = entry.items[0];
      const title = titleOf(lead);
      const count = entry.items.length;
      const score = entry.items.find((item) => item?.user_rating != null)?.user_rating;
      const label = count > 1 ? `${title} · ${plays(count)}` : title;
      timelineImages.release(entry.node);
      entry.node.dataset.profilePosterKey = storePosterItem(tileTarget(lead));
      entry.node.setAttribute("aria-label", [label, ratedText(score)].filter(Boolean).join(" · "));
      entry.node.title = label;
      entry.node.innerHTML = `${mediaRowPoster(lead)}${scoreBadge(score)}${count > 1 ? `<span class="cw-journal-poster-count">${esc(numberFmt.format(count))}×</span>` : ""}`;
    }

    function appendPosters(items) {
      const touched = new Set();
      items.forEach((item) => {
        const key = String(item?.key || "");
        if (!key || state.items.has(key)) return;
        state.items.set(key, item);
        const epoch = epochOf(item?.sort_epoch);
        const day = epoch ? timelineDayKey(epoch) : "";
        const month = day.slice(0, 7);
        if (!feed.lastElementChild || state.lastMonth !== month) {
          const section = monthNode(month);
          section.insertAdjacentHTML("beforeend", `<div class="cw-journal-posters"></div>`);
          feed.append(section);
          state.lastMonth = month;
        }
        state.lastDay = day;
        const id = `${month}|${tileKey(item)}`;
        let entry = state.tiles.get(id);
        if (!entry) {
          const node = document.createElement("button");
          node.type = "button";
          node.className = "cw-journal-poster";
          feed.lastElementChild.querySelector(".cw-journal-posters").append(node);
          entry = { node, items: [] };
          state.tiles.set(id, entry);
        }
        entry.items.push(item);
        touched.add(entry);
      });
      touched.forEach(paintTile);
      timelineImages.observe(feed);
    }

    function setView(view) {
      document.querySelectorAll("[data-my-history-view]").forEach((node) => {
        const on = node.dataset.myHistoryView === view;
        node.classList.toggle("active", on);
        node.setAttribute("aria-pressed", String(on));
      });
      feed.dataset.view = view;
      if (view === state.view) return;
      state.view = view;
      storeValue(HISTORY_VIEW_KEY, view);
      const items = [...state.items.values()];
      if (!items.length) return;
      clearFeed();
      append(items);
    }

    function append(items) {
      if (state.view === "posters") return appendPosters(items);
      const groups = new Set();
      const touched = new Set();
      items.forEach((item) => {
        const key = String(item?.key || "");
        if (!key || state.items.has(key)) return;
        const index = state.items.size;
        state.items.set(key, item);
        const epoch = epochOf(item?.sort_epoch);
        const day = epoch ? timelineDayKey(epoch) : "";
        const month = day.slice(0, 7);
        if (!feed.lastElementChild || state.lastMonth !== month) {
          feed.append(monthNode(month));
          state.lastMonth = month;
          state.lastDay = null;
        }
        const section = feed.lastElementChild;
        if (state.lastDay !== day) {
          section.append(dayNode(day));
          state.lastDay = day;
          state.lastGroup = null;
        }
        const target = section.lastElementChild;
        if (!state.dayItems.has(day)) state.dayItems.set(day, []);
        state.dayItems.get(day).push(item);
        const show = String(item?.type || "") === "episode" ? String(showTmdbId(item) || item.series_title || titleOf(item)) : "";
        let group = state.lastGroup;
        if (!show || !group || group.show !== show) {
          const node = document.createElement("div");
          node.className = "cw-journal-group";
          target.querySelector(".cw-journal-items").append(node);
          group = { show, items: [], node, index, open: false };
          state.groups.set(node, group);
          state.lastGroup = group;
        }
        group.items.push(item);
        groups.add(group);
        touched.add(target);
      });
      groups.forEach(paintGroup);
      touched.forEach((node) => {
        node.querySelector("[data-journal-day-count]").textContent = plays((state.dayItems.get(node.dataset.journalDay) || []).length);
      });
      timelineImages.observe(feed);
      refreshProviderStrips(feed);
      void hydrateRowMeta(feed, items);
    }

    function filterParams() {
      const params = new URLSearchParams({ source: "synced", type: state.type, search: state.search });
      const tracker = pickedTracker();
      if (tracker) params.set("tracker_instance", tracker);
      return params;
    }

    async function loadPage({ month = "" } = {}) {
      if (state.loading || state.page >= state.pageCount) return false;
      state.loading = true;
      const seq = state.seq;
      const params = filterParams();
      params.set("page", String(state.page + 1));
      params.set("page_size", "48");
      if (month) params.set("month", month);
      const url = `/api/profile/history?${params}`;
      const first = !state.items.size;
      const snapshot = first && !month ? listSnapshot(url, (data) => applyPage(data, true), feed) : null;
      if (first && !snapshot?.restored) feed.innerHTML = `<div class="cw-journal-items">${skeleton("collectionRow", 5)}</div>`;
      try {
        const data = await busy(api(url, { viewCache: false }));
        if (seq !== state.seq || (snapshot && !snapshot.current())) return false;
        if (snapshot) snapshot.update(data);
        else applyPage(data, first);
        return true;
      } catch (error) {
        if (seq !== state.seq) return false;
        if (snapshot?.restored) return false;
        if (!state.items.size) feed.innerHTML = empty(error.message || T("profile.history.empty"), "error");
        else toast(error.message || T("common.status.failed"), true);
        state.pageCount = state.page;
        return false;
      } finally {
        if (seq === state.seq) {
          state.loading = false;
          sentinel.hidden = state.page >= state.pageCount;
        }
      }
    }

    function applyPage(data, first) {
      noteTracker(data);
      if (first) {
        clearFeed();
        renderTypeCounts(data.counts || {});
        state.months = Object.fromEntries((Array.isArray(data.months) ? data.months : []).map((entry) => [entry.month, Number(entry.count) || 0]));
      }
      state.page = Number(data.page) || state.page + 1;
      state.pageCount = Number(data.page_count) || 1;
      const items = Array.isArray(data.items) ? data.items : [];
      if (!state.items.size && !items.length) feed.innerHTML = empty(T("profile.history.empty"), "history");
      else append(items);
      sentinel.hidden = state.page >= state.pageCount;
    }

    function renderTypeCounts(counts) {
      document.querySelectorAll("[data-my-history-type]").forEach((button) => {
        const type = button.dataset.myHistoryType;
        const value = Number(counts[type]);
        const label = button.querySelector("[data-my-history-count]");
        if (counts[type] != null && label) label.textContent = numberFmt.format(value || 0);
        button.hidden = type !== "all" && type !== state.type && counts[type] != null && !value;
      });
    }

    function resetFeed() {
      state.seq += 1;
      state.loading = false;
      state.page = 0;
      state.pageCount = 1;
      clearFeed();
    }

    function clearFeed() {
      state.items.clear();
      state.dayItems.clear();
      state.tiles.clear();
      state.lastDay = "";
      state.lastMonth = "";
      state.lastGroup = null;
      timelineImages.release(feed);
      feed.replaceChildren();
    }

    function busy(promise) {
      state.busy += 1;
      if (state.busy === 1) state.busyTimer = setTimeout(() => { if (updating) updating.hidden = false; }, 400);
      return promise.finally(() => {
        state.busy -= 1;
        if (state.busy) return;
        clearTimeout(state.busyTimer);
        if (updating) updating.hidden = true;
      });
    }

    function updateTop() {
      const show = state.jumped || window.scrollY > window.innerHeight * 1.5;
      const label = newest.querySelector("[data-my-history-top-label]");
      if (label) label.textContent = T(state.jumped ? "profile.journal.backToNewest" : "profile.journal.backToTop");
      if (newest.hidden === !show) return;
      newest.hidden = !show;
    }

    async function reload({ month = "" } = {}) {
      resetFeed();
      state.jumped = !!month;
      updateTop();
      journalRoot?.classList.remove("is-still");
      await loadPage({ month });
      fillViewport();
    }

    function fillViewport() {
      requestAnimationFrame(() => {
        if (sentinel.hidden || state.loading) return;
        if (sentinel.getBoundingClientRect().top < window.innerHeight + 600) void loadPage().then((ok) => ok && fillViewport());
      });
    }

    function flash(node) {
      node.scrollIntoView({ block: "start", behavior: reduced() ? "auto" : "smooth" });
      node.classList.remove("is-flash");
      void node.offsetWidth;
      node.classList.add("is-flash");
      setTimeout(() => node.classList.remove("is-flash"), 1400);
    }

    async function jumpTo(day) {
      const find = () => feed.querySelector(state.view === "posters" ? `[data-journal-section="${CSS.escape(day.slice(0, 7))}"]` : `[data-journal-day="${CSS.escape(day)}"]`);
      let node = find();
      if (!node) {
        await reload({ month: day.slice(0, 7) });
        for (let tries = 0; !find() && tries < 8 && state.page < state.pageCount && state.lastDay && state.lastDay >= day; tries += 1) {
          if (!(await loadPage())) break;
        }
        node = find();
      }
      if (node) flash(node);
    }

    function journalParams() {
      const params = filterParams();
      params.set("display_tz", profileDateTime.timeZone());
      params.set("period", state.period);
      if (state.anchor) params.set("anchor", state.anchor);
      return params;
    }

    async function loadJournal({ animate = true, fresh = false, motion = "" } = {}) {
      const seq = ++state.journalSeq;
      const query = journalParams().toString();
      if (fresh) state.journalCache.clear();
      const cached = state.journalCache.get(query);
      if (cached) return applyJournal(cached, animate, motion);
      const url = `/api/profile/history/journal?${query}`;
      let painted = false;
      const snapshot = !state.anchor && state.period === "week" ? listSnapshot(url, (data) => {
        applyJournal(data, painted ? false : animate, painted ? "" : motion);
        painted = true;
      }, rail) : null;
      if (!snapshot?.restored) {
        if (!state.journal) rail.innerHTML = `<section class="cw-journal-card is-loading"><p>${esc(T("common.status.loading"))}</p></section>`;
        rail.querySelector(".cw-journal-period")?.classList.add("is-busy");
      }
      try {
        const data = await busy(api(url, { viewCache: false }));
        if (seq !== state.journalSeq || (snapshot && !snapshot.current())) return;
        state.journalCache.set(query, data);
        if (snapshot) snapshot.update(data);
        else applyJournal(data, animate, motion);
      } catch {
        if (seq !== state.journalSeq || snapshot?.restored) return;
        rail.innerHTML = `<section class="cw-journal-card is-loading"><p>${esc(T("profile.journal.unavailable"))}</p></section>`;
      }
    }

    function applyJournal(data, animate, motion) {
      state.journal = data;
      state.anchor = String(data.period?.anchor || state.anchor);
      state.milestones = new Map();
      (Array.isArray(data.milestones) ? data.milestones : []).forEach((entry) => {
        if (!state.milestones.has(entry.day)) state.milestones.set(entry.day, []);
        state.milestones.get(entry.day).push(entry);
      });
      feed.querySelectorAll(".cw-journal-day").forEach(placeMilestones);
      renderRail(animate, motion);
    }

    function navButton(value, label, name, motion) {
      return `<button class="cw-journal-nav" type="button" data-period-anchor="${esc(value || "")}" data-period-motion="${motion}" aria-label="${esc(label)}" title="${esc(label)}"${value ? "" : " disabled"}>${icon(name)}</button>`;
    }

    function periodTitle(period) {
      if (period.kind === "year") return { title: period.start.slice(0, 4), sub: "" };
      if (period.kind === "month") return { title: dayLabel(period.start, { month: "long", year: "numeric" }), sub: "" };
      const short = (day) => dayLabel(day, { day: "numeric", month: "short" });
      const range = `${short(period.start)} – ${short(period.end)}`;
      const years = [...new Set([period.start, period.end].map((day) => dayLabel(day, { year: "numeric" })))].join(" – ");
      return period.end === period.today ? { title: T("profile.journal.periodLastWeek"), sub: `${range} · ${years}` } : { title: range, sub: years };
    }

    function bucketLabel(period, key) {
      if (period.kind === "year") return dayLabel(`${key}-01`, { month: "long", year: "numeric" });
      return dayLabel(key, { weekday: "short", day: "numeric", month: "short" });
    }

    function periodChange(period) {
      const before = Number(period.previous_plays) || 0;
      if (!before) return "";
      const change = Math.round(((Number(period.plays) - before) / before) * 100);
      const tip = T("profile.journal.periodCompare", { plays: plays(before) });
      const name = change > 0 ? "arrow_upward" : change < 0 ? "arrow_downward" : "remove";
      return `<span class="cw-journal-change" title="${esc(tip)}" aria-label="${esc(tip)}">${icon(name)}${esc(`${numberFmt.format(Math.abs(change))}%`)}</span>`;
    }

    function bucketCover(bucket) {
      const lead = bucket.items?.[0];
      return lead ? `<img class="cw-journal-cell-art" src="${esc(poster(lead, "w342"))}" alt="" decoding="async" loading="lazy" onerror="this.remove()">` : "";
    }

    function bucketButton(period, bucket, index, peak, body, extra = "") {
      const count = Number(bucket.count) || 0;
      const future = period.kind === "year" ? `${bucket.key}-01` > period.today : bucket.key > period.today;
      const tone = `${count ? "" : " is-empty"}${future ? " is-future" : ""}${!future && bucket.key === (period.kind === "year" ? period.today.slice(0, 7) : period.today) ? " is-today" : ""}`;
      const style = `--cw-journal-i:${index};--cw-journal-fill:${count ? Math.max(0.06, count / peak).toFixed(3) : 0}`;
      const label = `${bucketLabel(period, bucket.key)} · ${plays(count)}`;
      if (future || (!count && period.kind !== "year")) return `<span class="cw-journal-cell${tone}" style="${style}" aria-hidden="true">${body}</span>`;
      const action = period.kind === "year" ? `data-period-open="${esc(bucket.key)}-01" aria-label="${esc(`${label} · ${T("profile.journal.periodOpenMonth", { month: dayLabel(`${bucket.key}-01`, { month: "long" }) })}`)}"` : `data-journal-jump="${esc(bucket.key)}" aria-label="${esc(label)}"`;
      return `<button class="cw-journal-cell${tone}" type="button" style="${style}" data-period-bucket="${esc(bucket.key)}" ${action}${extra}>${body}</button>`;
    }

    function periodChart(period) {
      const buckets = Array.isArray(period.buckets) ? period.buckets : [];
      const peak = Math.max(1, ...buckets.map((bucket) => Number(bucket.count) || 0));
      const range = T("profile.journal.periodSummary", { start: dayLabel(period.start, { day: "numeric", month: "short" }), end: dayLabel(period.end, { day: "numeric", month: "short", year: "numeric" }) });
      if (period.kind === "month") {
        const first = profileDateTime.firstDay();
        const lead = (new Date(`${period.start}T12:00:00Z`).getUTCDay() - first + 7) % 7;
        const weekdays = Array.from({ length: 7 }, (_, index) => `<span>${esc(dayLabel(`2024-01-${String(7 + (first + index) % 7).padStart(2, "0")}`, { weekday: "narrow" }))}</span>`).join("");
        const cells = buckets.map((bucket, index) => bucketButton(period, bucket, index, peak, `${bucketCover(bucket)}<i>${Number(bucket.key.slice(8))}</i>${bucket.count ? `<b>${esc(numberFmt.format(bucket.count))}</b>` : ""}`)).join("");
        return `<div class="cw-journal-chart cw-journal-chart--month" role="group" aria-label="${esc(range)}"><div class="cw-journal-weekdays" aria-hidden="true">${weekdays}</div><div class="cw-journal-calendar">${'<span class="cw-journal-cell is-pad" aria-hidden="true"></span>'.repeat(lead)}${cells}</div></div>`;
      }
      const bars = buckets.map((bucket, index) => {
        const name = period.kind === "year" ? dayLabel(`${bucket.key}-01`, { month: "narrow" }) : dayLabel(bucket.key, { weekday: "narrow" });
        const sub = period.kind === "week" ? `<small>${Number(bucket.key.slice(8))}</small>` : "";
        return bucketButton(period, bucket, index, peak, `<b>${bucket.count ? esc(numberFmt.format(bucket.count)) : ""}</b><span class="cw-journal-bar"><span></span></span><i>${esc(name)}</i>${sub}`);
      }).join("");
      return `<div class="cw-journal-chart cw-journal-chart--${period.kind}" role="group" aria-label="${esc(range)}">${bars}</div>`;
    }

    function peekBucket(period, key) {
      const buckets = Array.isArray(period.buckets) ? period.buckets : [];
      return buckets.find((bucket) => bucket.key === key) || [...buckets].reverse().find((bucket) => Number(bucket.count) > 0) || null;
    }

    function peekMarkup(period, bucket) {
      if (!bucket) return `<p class="cw-journal-peek-empty">${esc(T("profile.journal.periodEmpty"))}</p>`;
      const items = Array.isArray(bucket.items) ? bucket.items : [];
      const covers = items.map((item, index) => {
        const tip = `${titleOf(item)}${Number(item.plays) > 1 ? ` · ${plays(item.plays)}` : ""}`;
        const day = epochOf(item.sort_epoch) ? profileDateTime.dayKey(epochOf(item.sort_epoch)) : "";
        return `<button class="cw-journal-peek-cover" type="button" style="--cw-journal-i:${index};--cw-journal-n:${items.length}"${day ? ` data-journal-jump="${esc(day)}"` : ""} title="${esc(tip)}" aria-label="${esc(tip)}"><img src="${esc(poster(item, "w342"))}" alt="" decoding="async" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'">${Number(item.plays) > 1 ? `<b>×${esc(numberFmt.format(item.plays))}</b>` : ""}</button>`;
      }).join("");
      const more = Number(bucket.more) > 0 ? `<span class="cw-journal-peek-more">${esc(T("profile.journal.periodMore", { count: numberFmt.format(bucket.more) }))}</span>` : "";
      return `<p class="cw-journal-peek-label"><strong>${esc(bucketLabel(period, bucket.key))}</strong><span>${esc(plays(bucket.count))}</span></p><div class="cw-journal-peek-covers">${covers}${more}</div>`;
    }

    function showPeek(key) {
      const period = state.journal?.period;
      const peek = rail.querySelector(".cw-journal-peek");
      if (!period || !peek || key === state.peekKey) return;
      state.peekKey = key;
      rail.querySelectorAll("[data-period-bucket].is-peek").forEach((node) => node.classList.remove("is-peek"));
      if (key) rail.querySelector(`[data-period-bucket="${CSS.escape(key)}"]`)?.classList.add("is-peek");
      peek.innerHTML = peekMarkup(period, peekBucket(period, key));
      peek.classList.remove("is-in");
      void peek.offsetWidth;
      peek.classList.add("is-in");
    }

    function fact(iconName, label, value, day = "") {
      const body = `${icon(iconName)}<span><small>${esc(label)}</small><strong>${esc(value)}</strong></span>`;
      return `<li>${day ? `<button type="button" data-journal-jump="${esc(day)}">${body}</button>` : `<span>${body}</span>`}</li>`;
    }

    function periodCard(period, motion) {
      const head = periodTitle(period);
      const tabs = ["week", "month", "year"].map((kind) => {
        const on = kind === period.kind;
        return `<button type="button" data-period-kind="${kind}" aria-pressed="${on}"${on ? ' class="active"' : ""}>${esc(T(`profile.journal.period${kind[0].toUpperCase()}${kind.slice(1)}`))}</button>`;
      }).join("");
      return `<section class="cw-journal-card cw-journal-period${motion ? ` is-${motion}` : ""}" data-period="${esc(period.kind)}" aria-label="${esc(T("profile.journal.summary"))}">
          <div class="cw-journal-period-switch" role="group" aria-label="${esc(T("profile.journal.period"))}">${tabs}</div>
          <div class="cw-journal-card-head"><span class="cw-journal-period-title"><strong>${esc(head.title)}</strong>${head.sub ? `<small>${esc(head.sub)}</small>` : ""}</span><span>${navButton(period.previous, T("profile.journal.periodEarlier"), "chevron_left", "back")}${navButton(period.next, T("profile.journal.periodLater"), "chevron_right", "forward")}</span></div>
          <dl class="cw-journal-stats"><div><dt>${esc(T("profile.journal.plays"))}${periodChange(period)}</dt><dd>${esc(numberFmt.format(Number(period.plays) || 0))}</dd></div><div><dt>${esc(T("profile.journal.titles"))}</dt><dd>${esc(numberFmt.format(Number(period.titles) || 0))}</dd></div><div><dt>${esc(T("profile.journal.activeDays"))}</dt><dd>${esc(numberFmt.format(Number(period.active_days) || 0))}</dd></div></dl>
          ${periodChart(period)}
          <div class="cw-journal-peek" aria-live="polite"></div>
        </section>`;
    }

    function renderRail(animate, motion = "") {
      const data = state.journal;
      if (!data?.period) return;
      const best = data.best_day;
      state.peekKey = null;
      rail.classList.toggle("is-new", !!animate);
      rail.innerHTML = `${periodCard(data.period, reduced() ? "" : motion)}
        <section class="cw-journal-card cw-journal-facts"><ul>
          ${fact("local_fire_department", T("profile.journal.currentStreak"), days(data.current_streak))}
          ${fact("trending_up", T("profile.journal.longestStreak"), days(data.longest_streak))}
          ${best ? fact("emoji_events", T("profile.journal.bestDay"), `${dayLabel(best.day, { day: "numeric", month: "short" })} · ${plays(best.count)}`, best.day) : ""}
          ${fact("movie", T("profile.journal.movies"), numberFmt.format(Number(data.movies) || 0))}
          ${fact("play_circle", T("profile.journal.episodes"), numberFmt.format(Number(data.episodes) || 0))}
        </ul></section>`;
      showPeek("");
    }

    function openRowActions(node) {
      const card = node.closest("[data-timeline-key]");
      const item = rowItem(node);
      if (!item) return;
      const reload = async () => {
        invalidateLists();
        await Promise.all([reloadQuiet(), loadJournal({ animate: false, fresh: true })]);
      };
      openCardActions(node, hubCardEntries("history", item, card, { reload, anchor: node }), { title: titleOf(item), subtitle: timelineCode(item) });
    }

    function openChip(node) {
      const actions = canWriteRecords() ? window.CW?.ItemActions : null;
      const card = node.closest("[data-timeline-key]");
      const item = rowItem(node);
      if (!actions || !item) return;
      const [provider, ...instance] = String(node.dataset.iaRef || "").split(":");
      void actions.openMenu({
        anchor: node.hidden ? node.closest(".cw-provider-strip")?.querySelector("[data-provider-overflow]") || node : node,
        feature: "history",
        item: { ...selectionFields(item), tmdb: item.tmdb },
        refs: { present: timelineEndpoints(item.present), missing: timelineEndpoints([...(item.missing || []), ...(item.acknowledged || [])]) },
        focus: node.dataset.iaRef ? { provider, instance: instance.join(":") || "default" } : null,
        rating: item.rating,
        epoch: epochOf(item.sort_epoch),
        scope: () => [card],
        onChanged: async () => {
          invalidateLists();
          await Promise.all([reloadQuiet(), loadJournal({ animate: false, fresh: true })]);
        },
        openDetails: () => openCardDetails(card),
      });
    }

    function toggleBinge(button) {
      const node = button.closest(".cw-journal-group");
      const list = node?.querySelector(".cw-journal-binge-items");
      if (!list) return;
      const open = list.hidden;
      list.hidden = !open;
      node.classList.toggle("is-open", open);
      const label = T(open ? "profile.journal.hideEpisodes" : "profile.journal.showEpisodes");
      button.setAttribute("aria-expanded", String(open));
      button.setAttribute("aria-label", label);
      button.title = label;
      const group = state.groups.get(node);
      if (group) group.open = open;
      if (open) {
        timelineImages.observe(list);
        refreshProviderStrips(list);
      }
    }

    async function reloadQuiet() {
      const top = window.scrollY;
      const pages = Math.max(1, state.page);
      journalRoot?.classList.add("is-still");
      resetFeed();
      for (let page = 0; page < pages; page += 1) if (!(await loadPage())) break;
      window.scrollTo({ top });
    }

    function fitRail() {
      const top = Math.min(76, window.innerHeight - rail.offsetHeight - 16);
      rail.style.setProperty("--cw-journal-rail-top", `${top}px`);
    }

    function refilter() {
      void reload();
      void loadJournal({ animate: false, fresh: true });
    }

    function wire() {
      let searchTimer = 0;
      if (typeof ResizeObserver === "function") new ResizeObserver(fitRail).observe(rail);
      window.addEventListener("resize", fitRail);
      $("#my-history-search")?.addEventListener("input", (event) => {
        clearTimeout(searchTimer);
        searchTimer = setTimeout(() => {
          const value = event.target.value.trim();
          if (value === state.search) return;
          state.search = value;
          refilter();
        }, 300);
      });
      document.querySelectorAll("[data-my-history-type]").forEach((button) => button.addEventListener("click", () => {
        const type = button.dataset.myHistoryType;
        if (type === state.type) return;
        state.type = type;
        document.querySelectorAll("[data-my-history-type]").forEach((node) => {
          const on = node === button;
          node.classList.toggle("active", on);
          node.setAttribute("aria-pressed", String(on));
        });
        refilter();
      }));
      setView(state.view);
      document.querySelectorAll("[data-my-history-view]").forEach((button) => button.addEventListener("click", () => setView(button.dataset.myHistoryView === "posters" ? "posters" : "list")));
      newest.addEventListener("click", () => {
        if (state.jumped) void reload();
        window.scrollTo({ top: 0, behavior: reduced() ? "auto" : "smooth" });
      });
      let topFrame = 0;
      window.addEventListener("scroll", () => {
        if (topFrame) return;
        topFrame = requestAnimationFrame(() => {
          topFrame = 0;
          updateTop();
        });
      }, { passive: true });
      rail.addEventListener("click", (event) => {
        const kind = event.target.closest("[data-period-kind]");
        if (kind) {
          if (kind.dataset.periodKind === state.period) return;
          state.period = kind.dataset.periodKind;
          state.anchor = state.period === "week" ? "" : state.anchor;
          return void loadJournal({ motion: "switch" });
        }
        const step = event.target.closest("[data-period-anchor]");
        if (step) {
          if (step.disabled) return;
          state.anchor = step.dataset.periodAnchor;
          return void loadJournal({ animate: false, motion: step.dataset.periodMotion });
        }
        const cell = event.target.closest("[data-period-bucket]");
        if (cell && state.periodTouch && state.peekKey !== cell.dataset.periodBucket) return showPeek(cell.dataset.periodBucket);
        const open = event.target.closest("[data-period-open]");
        if (open) {
          state.period = "month";
          state.anchor = open.dataset.periodOpen;
          return void loadJournal({ motion: "switch" });
        }
        const jump = event.target.closest("[data-journal-jump]");
        if (jump) void jumpTo(jump.dataset.journalJump);
      });
      rail.addEventListener("pointerdown", (event) => {
        state.periodTouch = event.pointerType === "touch";
      });
      rail.addEventListener("pointerover", (event) => {
        if (event.pointerType === "touch") return;
        const cell = event.target.closest?.("[data-period-bucket]");
        if (cell) showPeek(cell.dataset.periodBucket);
      });
      rail.addEventListener("focusin", (event) => {
        const cell = event.target.closest?.("[data-period-bucket]");
        if (cell?.matches(":focus-visible")) showPeek(cell.dataset.periodBucket);
      });
      feed.addEventListener("click", (event) => {
        const toggle = event.target.closest("[data-binge-toggle]");
        if (toggle) {
          event.preventDefault();
          event.stopPropagation();
          return toggleBinge(toggle);
        }
        const details = event.target.closest("[data-hub-details]");
        if (details) {
          event.preventDefault();
          event.stopPropagation();
          return openRowActions(details);
        }
        const chip = event.target.closest("[data-ia-chip]");
        if (chip) {
          event.preventDefault();
          event.stopPropagation();
          openChip(chip);
        }
      }, true);
      if (typeof IntersectionObserver === "function") {
        new IntersectionObserver((entries) => {
          if (entries.some((entry) => entry.isIntersecting) && !state.loading) void loadPage().then((ok) => ok && fillViewport());
        }, { rootMargin: "600px 0px" }).observe(sentinel);
      }
    }

    return {
      async init() {
        wire();
        await Promise.all([reload(), loadJournal()]);
      },
    };
  }

  async function initHistoryPage() {
    await resolveViewAs();
    void providerInstanceLabels.load();
    void loadOriginAccounts().catch(() => {});
    wirePosterOverlay();
    wireTrackerNotes();
    await createHistoryPage().init();
  }

  function createCalendarPage() {
    const feed = $("#my-calendar-feed");
    const rail = $("#my-calendar-rail");
    const notice = $("#my-calendar-notice");
    const VIEW_KEY = "cw.calendar.view";
    const firstDay = profileDateTime.firstDay();
    const savedView = (() => { try { return localStorage.getItem(VIEW_KEY) === "month" ? "month" : "week"; } catch { return "week"; } })();
    const state = { view: savedView, anchor: airingDay(), today: airingDay(), filter: "all", data: null, entries: [], byKey: new Map(), byDay: new Map(), seq: 0 };
    const downloads = { on: false, period: "", ready: false, rows: new Map(), servers: [], sent: new Map(), seq: 0, timer: 0 };
    const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
    const reduced = () => window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches;
    const toDate = (iso) => new Date(`${iso}T12:00:00Z`);
    const isoOf = (date) => date.toISOString().slice(0, 10);
    const addDays = (iso, count) => {
      const date = toDate(iso);
      date.setUTCDate(date.getUTCDate() + count);
      return isoOf(date);
    };
    const dayLabel = (iso, options) => profileDateTime.format(toDate(iso), { timeZone: "UTC", ...options });
    const offset = (iso) => Math.round((toDate(iso) - toDate(state.today)) / 86400000);
    const nearName = (iso) => ({ 0: T("common.time.today"), 1: T("common.time.tomorrow"), [-1]: T("common.time.yesterday") })[offset(iso)] || "";
    const weekStart = (iso) => addDays(iso, -((toDate(iso).getUTCDay() - firstDay + 7) % 7));
    const matches = (entry) => state.filter === "premieres" ? entry.premiere : state.filter === "finales" ? entry.finale : state.filter === "missing" ? downloadRow(entry)?.state === "missing" : true;

    function range(view = state.view, anchor = state.anchor) {
      if (view === "week") {
        const start = weekStart(anchor);
        return { start, end: addDays(start, 6) };
      }
      const start = `${anchor.slice(0, 7)}-01`;
      const next = toDate(start);
      next.setUTCMonth(next.getUTCMonth() + 1);
      return { start, end: addDays(isoOf(next), -1) };
    }

    function daysOf({ start, end }) {
      const out = [];
      for (let day = start; day <= end; day = addDays(day, 1)) out.push(day);
      return out;
    }

    function buildEntries(data) {
      const shows = new Map();
      for (const row of ["airing", "next", "premieres", "returning"].flatMap((name) => (Array.isArray(data?.[name]) ? data[name] : []))) {
        const tmdb = String(row?.show_ids?.tmdb || "");
        if (tmdb && !shows.has(tmdb)) shows.set(tmdb, { title: String(row.title || ""), year: row.year || "" });
      }
      const entries = new Map();
      const add = (entry) => {
        const key = `${entry.tmdb}:${entry.season}:${entry.episode}`;
        if (!entries.has(key)) entries.set(key, { premiere: entry.episode === 1, finale: false, binge: false, watched: false, runtime: null, episode_title: "", ...entry, key });
      };
      const seasons = data?.seasons && typeof data.seasons === "object" ? data.seasons : {};
      for (const [id, progress] of Object.entries(seasons)) {
        const [tmdb, number] = id.split(":");
        const show = shows.get(tmdb);
        const season = Number(number);
        const episodes = Array.isArray(progress?.episodes) ? progress.episodes : [];
        if (!show || !Number.isInteger(season) || !episodes.length) continue;
        const started = episodes.some((ep) => ep.status === "watched");
        for (const ep of episodes) {
          const episode = Number(ep.episode);
          if (!ep.air_date || !Number.isInteger(episode)) continue;
          const finale = ep.finale === true;
          add({ tmdb, season, episode, title: show.title, year: show.year, episode_title: String(ep.title || ""), air_date: ep.air_date, runtime: Number(ep.runtime) || null, watched: ep.status === "watched", finale, binge: finale && !started });
        }
      }
      for (const row of ["airing", "premieres", "returning"].flatMap((name) => (Array.isArray(data?.[name]) ? data[name] : []))) {
        const tmdb = String(row?.show_ids?.tmdb || "");
        const season = Number(row?.season);
        const episode = row?.episode == null ? 1 : Number(row.episode);
        if (!tmdb || !row.air_date || !Number.isInteger(season) || !Number.isInteger(episode)) continue;
        add({ tmdb, season, episode, title: shows.get(tmdb)?.title || String(row.title || ""), year: row.year || "", episode_title: String(row.episode_title || ""), air_date: row.air_date });
      }
      return [...entries.values()].sort((a, b) => a.air_date.localeCompare(b.air_date) || a.title.localeCompare(b.title) || a.season - b.season || a.episode - b.episode);
    }

    const itemOf = (entry) => ({
      type: "episode", key: `tmdb:${entry.tmdb}:${entry.season}:${entry.episode}`, title: entry.title, series_title: entry.title, year: entry.year,
      season: entry.season, episode: entry.episode, tmdb: entry.tmdb, ids: { tmdb: entry.tmdb }, show_ids: { tmdb: entry.tmdb },
    });

    const DOWNLOAD_MARKS = {
      missing: ["file_download_off", "profile.calendar.download.missing"],
      not_monitored: ["search_off", "profile.calendar.download.notMonitored"],
      requested: ["cloud_download", "profile.calendar.download.scheduled"],
      searching: ["search", "profile.calendar.download.searching"],
      available: ["download_done", "profile.calendar.download.have"],
    };

    const downloadsKnown = () => downloads.ready && downloads.servers.some((server) => !server.error);
    const unreachable = () => downloads.servers.filter((server) => server.error).map((server) => server.label).join(", ");

    function downloadRow(entry) {
      const row = downloads.rows.get(entry.key);
      return row?.date && Math.abs(toDate(row.date) - toDate(entry.air_date)) <= 86400000 ? row : null;
    }

    function downloadMark(entry) {
      const row = downloadRow(entry);
      if (!row) return "";
      if (row.state === "available") return row.state;
      const sent = downloads.sent.get(entry.key);
      if (sent && sent !== "busy") return sent;
      return row.state === "not_monitored" && entry.watched ? "" : row.state;
    }

    function downloadCell(entry) {
      if (!downloads.ready) return "";
      const write = window.CW?.ItemActions?.canWrite?.();
      const row = downloadRow(entry);
      const button = (act, name, label) => `<button type="button" class="cw-cal-get" data-calendar-get="${act}"${downloads.sent.get(entry.key) === "busy" ? " disabled" : ""}>${icon(name)}${esc(T(label))}</button>`;
      if (!row) {
        return write && downloadsKnown() && !entry.watched ? button("add", "download", "library.downloads.action") : "";
      }
      const mark = downloadMark(entry);
      if (!mark) return "";
      const names = downloads.servers.length > 1 ? (row.on || []).map((place) => downloads.servers.find((server) => server.server === place.server)?.label).filter(Boolean).join(", ") : "";
      const action = !write ? "" : mark === "missing" ? button("search", "search", "profile.calendar.download.search") : mark === "not_monitored" ? button("monitor", "bookmark_add", "profile.calendar.download.monitor") : "";
      const [name, label] = DOWNLOAD_MARKS[mark];
      return `<span class="cw-cal-status" data-download="${mark}"${names ? ` title="${esc(names)}"` : ""}>${icon(name)}${esc(T(label))}</span>${action}`;
    }

    function paintDownloads() {
      if (state.filter === "missing") return render();
      renderTools();
      feed.querySelectorAll("[data-calendar-download]").forEach((node) => {
        const entry = state.byKey.get(node.dataset.calendarDownload);
        const html = entry ? downloadCell(entry) : "";
        if (node.innerHTML === html) return;
        const focused = node.contains(document.activeElement);
        node.innerHTML = html;
        if (focused) (node.querySelector("button:not(:disabled)") || node).focus({ preventScroll: true });
      });
      feed.querySelectorAll("[data-calendar-group]").forEach((node) => {
        const group = node.dataset.calendarGroup.split(" ").map((key) => state.byKey.get(key)).filter(Boolean);
        if (!group.length) return;
        const { marks, label } = chipInfo(group);
        node.title = label;
        node.setAttribute("aria-label", label);
        node.querySelector(".cw-cal-marks")?.remove();
        node.insertAdjacentHTML("beforeend", marksHtml(marks));
      });
    }

    async function loadDownloads(force = false, wait = 200) {
      const items = window.CW?.ItemActions;
      if (!items?.downloadTypes || !state.data) return;
      if (!downloads.on) {
        const types = await items.downloadTypes();
        if (downloads.on || !types.includes("show")) return;
        downloads.on = true;
        const button = document.querySelector('[data-calendar-filter="missing"]');
        if (button) button.hidden = false;
      }
      const { start, end } = range();
      const period = `${start}:${end}`;
      if (!force && period === downloads.period) return;
      if (![...state.byDay.keys()].some((day) => day >= start && day <= end)) return;
      const seq = ++downloads.seq;
      window.clearTimeout(downloads.timer);
      if (period !== downloads.period) {
        Object.assign(downloads, { period, ready: false, rows: new Map(), servers: [] });
        paintDownloads();
      }
      downloads.timer = window.setTimeout(async () => {
        const data = await api(`/api/requests/calendar?start=${start}&end=${end}`).catch(() => null);
        if (seq !== downloads.seq) return;
        downloads.servers = data ? data.servers || [] : [{ server: "SONARR:default", label: "Sonarr", error: "failed" }];
        downloads.rows = new Map((data?.episodes || []).map((row) => [`${row.tmdb}:${row.season}:${row.episode}`, row]));
        downloads.ready = true;
        paintDownloads();
      }, wait);
    }

    async function getEpisode(entry, act) {
      const items = window.CW?.ItemActions;
      const row = downloadRow(entry);
      if (act === "add") return void items?.openHistory({ item: { ...itemOf(entry), type: "season" }, action: "download", direct: true });
      if (!row || downloads.sent.has(entry.key)) return;
      downloads.sent.set(entry.key, "busy");
      paintDownloads();
      const label = (result) => downloads.servers.find((server) => server.server === `${result.provider}:${result.instance}`)?.label || "Sonarr";
      let results = [];
      try {
        const res = await fetch("/api/requests/episodes", { method: "POST", cache: "no-store", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ episodes: row.on }) });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || !Array.isArray(data.results)) throw new Error(typeof data?.detail === "string" ? data.detail : T("common.status.failed"));
        results = data.results;
      } catch (error) {
        downloads.sent.delete(entry.key);
        paintDownloads();
        return toast(error?.message || T("common.status.failed"), true);
      }
      const done = results.filter((result) => result.ok);
      if (done.length) downloads.sent.set(entry.key, done.some((result) => result.searching) ? "searching" : "requested");
      else downloads.sent.delete(entry.key);
      paintDownloads();
      if (done.some((result) => result.searching)) void items.followSearch(done, { title: `${entry.title} S${entry.season}.E${entry.episode}`, type: "show", tmdb: entry.tmdb }).then((found) => {
        if (!found) return;
        downloads.sent.delete(entry.key);
        void loadDownloads(true, 0);
      });
      const failed = results.filter((result) => !result.ok);
      if (failed.length) toast(failed.map((result) => items.downloadError(result.reason, label(result))).join(" "), true);
      if (failed.length || done.some((result) => result.reason === "available")) void loadDownloads(true, 0);
    }

    function tags(entry) {
      const out = [];
      if (entry.premiere) out.push(["premiere", entry.season === 1 ? T("profile.calendar.seriesPremiere") : T("profile.calendar.premiere"), ""]);
      if (entry.finale) out.push(["finale", T("profile.calendar.finale"), ""]);
      if (entry.binge && entry.air_date <= state.today) out.push(["binge", T("profile.calendar.binge"), T("profile.calendar.bingeHint")]);
      return out.map(([kind, label, tip]) => `<span class="cw-cal-tag" data-kind="${kind}"${tip ? ` title="${esc(tip)}"` : ""}>${kind === "binge" ? icon("playlist_play") : ""}${esc(label)}</span>`).join("");
    }

    function rowArt(entry, item) {
      const still = watchlistPreviewArt(item, "w300");
      if (!still) return mediaRowPoster(item);
      const logo = entry.tmdb ? `<span class="cw-cal-logo"><img data-src="${esc(calendarArt(entry.tmdb, "logo", "w500"))}" alt="" decoding="async" onerror="this.parentNode.remove()"></span>` : "";
      return `<img class="cw-cal-row-still" data-src="${esc(still)}" data-fallback="${esc(poster(item, "w342"))}" alt="" decoding="async" onerror="const f=this.dataset.fallback;this.dataset.fallback='';if(f){this.src=f;this.classList.remove('cw-cal-row-still')}else{this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'}">${logo}`;
    }

    function row(entry, index) {
      const item = itemOf(entry);
      const code = `S${timelinePad(entry.season)}E${timelinePad(entry.episode)}`;
      const meta = [entry.episode_title, entry.runtime ? T("profile.calendar.minutes", { count: entry.runtime }) : ""].filter(Boolean).join(" · ");
      const aired = entry.air_date <= state.today;
      const near = nearName(entry.air_date);
      const distance = offset(entry.air_date);
      const when = near || (distance > 0 ? T("profile.airing.inDays", { count: distance }) : T("profile.calendar.daysAgo", { count: -distance }));
      const status = entry.watched
        ? `<span class="cw-cal-status is-watched">${icon("check_circle")}${esc(T("profile.media.watched"))}</span>`
        : `<span class="cw-cal-status">${icon(aired ? "radio_button_unchecked" : "schedule")}${esc(T(aired ? "profile.calendar.notWatched" : "profile.calendar.upcoming"))}</span>`;
      return `<div class="cw-journal-group"><article class="cw-hist-row cw-mrow cw-cal-row${entry.watched ? " is-watched" : ""}" data-calendar-key="${esc(entry.key)}" style="--cw-journal-i:${Math.min(index, 8)}">
          ${mediaRowBackdrop(item)}
          <button class="cw-hist-cell cw-hist-cell--art cw-tl-open" type="button" data-profile-poster-key="${esc(storePosterItem(item))}" aria-label="${esc(`${entry.title} ${code}`)}">${rowArt(entry, item)}</button>
          <span class="cw-hist-cell cw-hist-cell--title"><span class="cw-tl-title-stack"><span class="cw-tl-title-line"><strong>${esc(entry.title)}</strong><span class="cw-collection-pill">${esc(code)}</span>${tags(entry)}</span>${meta ? `<span class="cw-mrow-meta">${esc(meta)}</span>` : ""}</span></span>
          <span class="cw-hist-cell cw-hist-cell--when">${mediaRowLabel(T(aired ? "profile.calendar.aired" : "profile.calendar.airs"))}<strong>${esc(dayLabel(entry.air_date, { weekday: "short", day: "numeric", month: "short" }))}</strong><small>${esc(when)}</small></span>
          <span class="cw-hist-cell cw-hist-cell--type"></span>
          <span class="cw-hist-cell cw-hist-cell--where">${status}<span class="cw-cal-download" data-calendar-download="${esc(entry.key)}" tabindex="-1">${downloadCell(entry)}</span></span>
        </article></div>`;
    }

    function dayBlock(day, entries) {
      const near = nearName(day);
      return `<div class="cw-journal-day cw-cal-day${day === state.today ? " is-today" : ""}" data-journal-day="${esc(day)}">
          <div class="cw-journal-date"><small>${esc(dayLabel(day, { weekday: "short" }))}</small><strong>${esc(dayLabel(day, { day: "numeric" }))}</strong>${near ? `<span>${esc(near)}</span>` : ""}</div>
          <div class="cw-journal-items">${entries.length ? entries.map(row).join("") : `<p class="cw-cal-empty">${esc(T("profile.calendar.noEpisodes"))}</p>`}</div>
        </div>`;
    }

    function gapBlock(days) {
      const label = (day) => dayLabel(day, { weekday: "short", day: "numeric" });
      const span = days.length > 1 ? `${label(days[0])} – ${label(days.at(-1))}` : label(days[0]);
      return `<div class="cw-journal-day cw-cal-day is-gap" data-journal-days="${esc(days.join(" "))}"><span class="cw-cal-gap-dot" aria-hidden="true"></span><p class="cw-cal-empty"><strong>${esc(span)}</strong> · ${esc(T("profile.calendar.noEpisodes"))}</p></div>`;
    }

    function weekFeed(days) {
      const out = [];
      let gap = [];
      const flush = () => {
        if (gap.length) out.push(gapBlock(gap));
        gap = [];
      };
      for (const [day, entries] of days) {
        if (!entries.length && day !== state.today) {
          gap.push(day);
          continue;
        }
        flush();
        out.push(dayBlock(day, entries));
      }
      flush();
      const total = days.reduce((sum, [, entries]) => sum + entries.length, 0);
      const end = days.at(-1)[0];
      if (total < 4 && end >= state.today) out.push(comingUp(end));
      return out.join("");
    }

    function groupCode(group) {
      const entry = group[0];
      const numbers = group.map((row) => Number(row.episode)).sort((a, b) => a - b);
      return group.length > 1
        ? `S${timelinePad(entry.season)}E${timelinePad(numbers[0])}–E${timelinePad(numbers.at(-1))}`
        : `S${timelinePad(entry.season)}E${timelinePad(entry.episode)}`;
    }

    function comingUp(end) {
      const groups = [];
      for (const day of [...state.byDay.keys()].filter((key) => key > end).sort()) {
        for (const group of dayGroups((state.byDay.get(day) || []).filter(matches))) {
          groups.push([day, group]);
          if (groups.length >= 4) break;
        }
        if (groups.length >= 4) break;
      }
      if (!groups.length) return "";
      const rows = groups.map(([day, group]) => {
        const entry = group[0];
        const when = nearName(day) || T("profile.airing.inDays", { count: offset(day) });
        const detail = group.length > 1 ? T("profile.calendar.episodes", { count: group.length }) : entry.episode_title;
        const marks = tags({ ...entry, premiere: group.some((row) => row.premiere), finale: group.some((row) => row.finale), binge: false });
        return `<button class="cw-cal-next" type="button" data-calendar-week="${esc(day)}">
            <img data-src="${esc(poster(itemOf(entry), "w185"))}" alt="" decoding="async" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'">
            <span class="cw-cal-next-text"><small>${esc(`${dayLabel(day, { weekday: "short", day: "numeric", month: "short" })} · ${when}`)}</small><strong>${esc(entry.title)}</strong><span>${esc([groupCode(group), detail].filter(Boolean).join(" · "))}</span></span>
            ${marks ? `<span class="cw-cal-next-tags">${marks}</span>` : ""}
          </button>`;
      }).join("");
      return `<section class="cw-cal-ahead" aria-labelledby="cw-cal-ahead-title"><h2 id="cw-cal-ahead-title">${esc(T("profile.calendar.comingUp"))}</h2><div class="cw-cal-ahead-list">${rows}</div></section>`;
    }

    const monthGrid = () => state.view === "month" && !mobilePaging.matches;

    const calendarArt = (tmdb, kind, size) => `/art/tmdb/tv/${encodeURIComponent(tmdb)}?${kind === "logo" ? "" : "fallback=2&"}kind=${kind}&av=${encodeURIComponent(document.documentElement.dataset.cwArt || "t")}&size=${size}${window.CW?.ArtChoice?.param?.("tv", tmdb) || ""}`;

    let periodArt = null;

    function paintPeriodArt(card, url) {
      if (!card || !url) {
        if (periodArt) periodArt.dataset.url = "";
        return;
      }
      if (!periodArt) {
        periodArt = document.createElement("img");
        periodArt.className = "cw-journal-period-art";
        periodArt.alt = "";
        periodArt.decoding = "async";
        periodArt.setAttribute("aria-hidden", "true");
      }
      card.prepend(periodArt);
      if (periodArt.dataset.url === url) return;
      periodArt.dataset.url = url;
      const show = (result) => {
        if (periodArt.dataset.url !== url) return;
        if (result === "failed") {
          periodArt.classList.remove("is-ready");
          periodArt.removeAttribute("src");
          return;
        }
        periodArt.src = url;
        periodArt.classList.add("is-ready");
      };
      if (window.CW?.HeroSwap) window.CW.HeroSwap.preload(url, 4000).then(show);
      else show("ready");
    }

    function dayGroups(entries) {
      const groups = new Map();
      for (const entry of entries) {
        const id = `${entry.tmdb}:${entry.season}`;
        if (!groups.has(id)) groups.set(id, []);
        groups.get(id).push(entry);
      }
      return [...groups.values()];
    }

    function chipInfo(group) {
      const entry = group[0];
      const premiere = group.find((row) => row.premiere);
      const states = new Set(group.map(downloadMark));
      const download = Object.keys(DOWNLOAD_MARKS).find((key) => states.has(key));
      const marks = [
        premiere ? ["celebration", premiere.season === 1 ? T("profile.calendar.seriesPremiere") : T("profile.calendar.premiere")] : null,
        group.some((row) => row.finale) ? ["flag", T("profile.calendar.finale")] : null,
        group.some((row) => row.binge && row.air_date <= state.today) ? ["playlist_play", T("profile.calendar.binge")] : null,
        group.every((row) => row.watched) ? ["check_circle", T("profile.media.watched")] : null,
        download ? [DOWNLOAD_MARKS[download][0], T(DOWNLOAD_MARKS[download][1])] : null,
      ].filter(Boolean);
      const detail = group.length > 1 ? T("profile.calendar.episodes", { count: group.length }) : entry.episode_title;
      return { marks, detail, label: [entry.title, groupCode(group), detail, ...marks.map(([, text]) => text)].filter(Boolean).join(" · ") };
    }

    const marksHtml = (marks) => (marks.length ? `<i class="cw-cal-marks" aria-hidden="true">${marks.map(([name]) => `<span class="material-symbols-rounded" data-mark="${name}">${name}</span>`).join("")}</i>` : "");

    function chip(group, tile = "") {
      const entry = group[0];
      const item = itemOf(entry);
      const code = groupCode(group);
      const { marks, detail, label } = chipInfo(group);
      const watched = group.every((row) => row.watched);
      const art = tile
        ? `<img class="cw-cal-still" data-src="${esc(watchlistPreviewArt(item, tile === "solo" ? "w780" : "w300"))}" alt="" decoding="async" onerror="this.remove()">`
        : `<img data-src="${esc(poster(item, "w185"))}" alt="" decoding="async" onerror="this.remove()">`;
      const sub = tile !== "mini" && (tile === "solo" || group.length > 1) && detail ? `${code} · ${detail}` : code;
      const name = tile && tile !== "mini" && entry.tmdb
        ? `<span class="cw-cal-logo"><img data-src="${esc(calendarArt(entry.tmdb, "logo", "w500"))}" alt="" decoding="async" onload="this.closest('.cw-cal-chip').classList.add('has-logo')" onerror="this.closest('.cw-cal-chip')?.classList.remove('has-logo');this.remove()"><strong>${esc(entry.title)}</strong></span>`
        : `<strong>${esc(entry.title)}</strong>`;
      return `<button class="cw-cal-chip${tile ? ` is-tile is-${tile}` : ""}${group.length > 1 ? " is-drop" : ""}${watched ? " is-watched" : ""}" type="button" data-calendar-group="${esc(group.map((row) => row.key).join(" "))}" data-profile-poster-key="${esc(storePosterItem(item))}" title="${esc(label)}" aria-label="${esc(label)}">
          ${art}
          <span>${name}<small>${esc(sub)}</small></span>
          ${marksHtml(marks)}
        </button>`;
    }

    function todayHint(day) {
      let entry = null;
      for (const key of [...state.byDay.keys()].filter((value) => value > day).sort()) {
        entry = (state.byDay.get(key) || []).find(matches);
        if (entry) break;
      }
      if (!entry) return "";
      const when = nearName(entry.air_date) || T("profile.airing.inDays", { count: offset(entry.air_date) });
      return `<button class="cw-cal-hint" type="button" data-calendar-week="${esc(entry.air_date)}"><small>${esc(T("profile.calendar.next"))}</small><strong>${esc(entry.title)}</strong><small>${esc(when)}</small></button>`;
    }

    function monthBoard({ start, end }) {
      const first = weekStart(start);
      const last = addDays(weekStart(end), 6);
      const weekdays = Array.from({ length: 7 }, (_, index) => `<span>${esc(dayLabel(addDays("2024-01-07", (firstDay + index) % 7), { weekday: "short" }))}</span>`).join("");
      const days = daysOf({ start: first, end: last }).map((day) => {
        const outside = day < start || day > end;
        return { day, outside, groups: outside ? [] : dayGroups((state.byDay.get(day) || []).filter(matches)) };
      });
      const quiet = new Set();
      for (let index = 0; index < days.length; index += 7) {
        const week = days.slice(index, index + 7);
        if (week.every((cell) => !cell.groups.length)) week.forEach((cell) => quiet.add(cell.day));
      }
      const cells = days.map(({ day, outside, groups }) => {
        const tile = groups.length === 1 ? "solo" : groups.length === 2 ? "pair" : groups.length ? "mini" : "";
        const shown = groups.length > 4 ? groups.slice(0, 3) : groups;
        const more = groups.length - shown.length;
        const body = tile === "mini"
          ? `<div class="cw-cal-mosaic">${shown.map((group) => chip(group, tile)).join("")}${more > 0 ? `<button class="cw-cal-more is-tile" type="button" data-calendar-week="${esc(day)}">${esc(T("profile.calendar.more", { count: more }))}</button>` : ""}</div>`
          : `${groups.map((group) => chip(group, tile)).join("")}${!outside && day === state.today && !groups.length ? todayHint(day) : ""}`;
        const number = `<button class="cw-cal-num" type="button" data-calendar-week="${esc(day)}" aria-label="${esc(dayLabel(day, { weekday: "long", day: "numeric", month: "long" }))}">${Number(day.slice(8))}</button>`;
        const classes = ["cw-cal-cell", outside ? "is-outside" : "", day === state.today ? "is-today" : "", !outside && day < state.today ? "is-past" : "", quiet.has(day) ? "is-quiet" : "", tile === "solo" || tile === "mini" ? "has-tiles" : ""].filter(Boolean).join(" ");
        return `<div class="${classes}" data-journal-day="${esc(day)}">
            ${outside ? `<span class="cw-cal-num">${Number(day.slice(8))}</span>` : number}
            ${body}
          </div>`;
      }).join("");
      return `<div class="cw-cal-board"><div class="cw-cal-weekdays" aria-hidden="true">${weekdays}</div><div class="cw-cal-grid">${cells}</div></div>`;
    }

    const missingLoads = () => daysOf(range()).some((day) => state.byDay.has(day));

    function renderFeed() {
      timelineImages.release(feed);
      feed.querySelectorAll("[data-profile-poster-key]").forEach((node) => posterItems.delete(node.dataset.profilePosterKey));
      if (!state.data || (state.filter === "missing" && !downloads.ready && missingLoads())) {
        feed.innerHTML = empty(T("common.status.loading"), "calendar_month", true);
        return;
      }
      if (state.filter === "missing" && !daysOf(range()).some((day) => (state.byDay.get(day) || []).some(matches))) {
        const failed = downloads.ready && !downloadsKnown();
        feed.innerHTML = empty(failed ? T("profile.calendar.download.unreachable", { name: unreachable() }) : T("profile.calendar.noMissing"), failed ? "cloud_off" : "download_done", true);
        return;
      }
      if (monthGrid()) {
        feed.innerHTML = monthBoard(range());
        timelineImages.observe(feed);
        return;
      }
      const days = daysOf(range()).map((day) => [day, (state.byDay.get(day) || []).filter(matches)]);
      if (state.view === "week") {
        feed.innerHTML = weekFeed(days);
        timelineImages.observe(feed);
        return;
      }
      const shown = days.some(([, entries]) => entries.length) ? days.filter(([day, entries]) => entries.length || day === state.today) : [];
      const emptyKey = state.filter === "premieres" ? "profile.calendar.noPremieres" : state.filter === "finales" ? "profile.calendar.noFinales" : "profile.calendar.noEpisodesMonth";
      feed.innerHTML = shown.length ? shown.map(([day, entries]) => dayBlock(day, entries)).join("") : empty(T(emptyKey), "event_busy", true);
      timelineImages.observe(feed);
    }

    function counts(days) {
      const out = { episodes: 0, premieres: 0, finales: 0, missing: 0 };
      for (const day of days) {
        for (const entry of state.byDay.get(day) || []) {
          out.episodes += 1;
          if (entry.premiere) out.premieres += 1;
          if (entry.finale) out.finales += 1;
          if (downloadRow(entry)?.state === "missing") out.missing += 1;
        }
      }
      return out;
    }

    function fact(iconName, label, value, day = "", art = "") {
      const media = art ? `<span class="cw-cal-fact-art"><img src="${esc(art)}" alt="" decoding="async" onerror="this.remove()">${icon(iconName)}</span>` : icon(iconName);
      const body = `${media}<span><small>${esc(label)}</small><strong>${esc(value)}</strong></span>`;
      return `<li>${day ? `<button type="button" data-calendar-jump="${esc(day)}">${body}</button>` : `<span>${body}</span>`}</li>`;
    }

    function cell(day, index, peak, body) {
      const entries = (state.byDay.get(day) || []).filter(matches);
      const count = entries.length;
      const tone = `${count ? "" : " is-empty"}${day === state.today ? " is-today" : ""}`;
      const style = `--cw-journal-i:${index};--cw-journal-fill:${count ? Math.max(0.06, count / peak).toFixed(3) : 0}`;
      if (!count) return `<span class="cw-journal-cell${tone}" style="${style}" aria-hidden="true">${body(entries)}</span>`;
      const label = `${dayLabel(day, { weekday: "short", day: "numeric", month: "short" })} · ${T("profile.calendar.episodes", { count })}`;
      return `<button class="cw-journal-cell${tone}" type="button" style="${style}" data-calendar-jump="${esc(day)}" aria-label="${esc(label)}" title="${esc(label)}">${body(entries)}</button>`;
    }

    function chart({ start, end }) {
      const days = daysOf({ start, end });
      const peak = Math.max(1, ...days.map((day) => (state.byDay.get(day) || []).filter(matches).length));
      if (state.view === "month") {
        const lead = (toDate(start).getUTCDay() - firstDay + 7) % 7;
        const weekdays = Array.from({ length: 7 }, (_, index) => `<span>${esc(dayLabel(addDays("2024-01-07", (firstDay + index) % 7), { weekday: "narrow" }))}</span>`).join("");
        const cells = days.map((day, index) => cell(day, index, peak, (entries) => {
          const lead = entries[0];
          const cover = lead ? `<img class="cw-journal-cell-art" src="${esc(poster(itemOf(lead), "w342"))}" alt="" decoding="async" loading="lazy" onerror="this.remove()">` : "";
          return `${cover}<i>${Number(day.slice(8))}</i>${entries.length ? `<b>${esc(numberFmt.format(entries.length))}</b>` : ""}`;
        })).join("");
        return `<div class="cw-journal-chart cw-journal-chart--month" role="group"><div class="cw-journal-weekdays" aria-hidden="true">${weekdays}</div><div class="cw-journal-calendar">${'<span class="cw-journal-cell is-pad" aria-hidden="true"></span>'.repeat(lead)}${cells}</div></div>`;
      }
      const bars = days.map((day, index) => cell(day, index, peak, (entries) => `<b>${entries.length ? esc(numberFmt.format(entries.length)) : ""}</b><span class="cw-journal-bar"><span>${entries.length ? `<img class="cw-journal-bar-art" src="${esc(poster(itemOf(entries[0]), "w185"))}" alt="" decoding="async" loading="lazy" onerror="this.remove()">` : ""}</span></span><i>${esc(dayLabel(day, { weekday: "narrow" }))}</i><small>${Number(day.slice(8))}</small>`)).join("");
      return `<div class="cw-journal-chart cw-journal-chart--week" role="group">${bars}</div>`;
    }

    function renderRail() {
      if (!state.data) {
        rail.innerHTML = `<section class="cw-journal-card is-loading"><p>${esc(T("common.status.loading"))}</p></section>`;
        return;
      }
      const span = range();
      const total = counts(daysOf(span));
      const tally = new Map();
      for (const day of daysOf(span)) for (const entry of (state.byDay.get(day) || []).filter(matches)) if (entry.tmdb) tally.set(entry.tmdb, (tally.get(entry.tmdb) || 0) + 1);
      const lead = [...tally].sort((a, b) => b[1] - a[1])[0]?.[0] || "";
      const title = state.view === "month"
        ? dayLabel(span.start, { month: "long", year: "numeric" })
        : `${dayLabel(span.start, { day: "numeric", month: "short" })} – ${dayLabel(span.end, { day: "numeric", month: "short" })}`;
      const sub = state.view === "month" ? "" : [...new Set([span.start, span.end].map((day) => dayLabel(day, { year: "numeric" })))].join(" – ");
      const views = ["week", "month"].map((kind) => `<button type="button" data-calendar-view="${kind}" aria-pressed="${kind === state.view}"${kind === state.view ? ' class="active"' : ""}>${esc(T(kind === "week" ? "profile.journal.periodWeek" : "profile.journal.periodMonth"))}</button>`).join("");
      const nav = (step, label, name) => `<button class="cw-journal-nav" type="button" data-calendar-step="${step}" aria-label="${esc(label)}" title="${esc(label)}">${icon(name)}</button>`;
      const upcoming = state.entries.filter((entry) => entry.air_date >= state.today);
      const premiere = upcoming.find((entry) => entry.premiere);
      const finale = upcoming.find((entry) => entry.finale);
      const binge = state.entries.filter((entry) => entry.binge && entry.air_date <= state.today);
      const shows = new Set(state.entries.map((entry) => entry.tmdb)).size;
      const short = (day) => dayLabel(day, { day: "numeric", month: "short" });
      rail.innerHTML = `<section class="cw-journal-card cw-journal-period${lead ? " has-art" : ""}" data-period="${state.view}" aria-label="${esc(T("profile.calendar.summary"))}">
          <div class="cw-journal-period-switch" role="group" aria-label="${esc(T("profile.journal.period"))}">${views}</div>
          <div class="cw-journal-card-head"><span class="cw-journal-period-title"><strong>${esc(title)}</strong>${sub ? `<small>${esc(sub)}</small>` : ""}</span><span>${nav(-1, T("profile.journal.periodEarlier"), "chevron_left")}${nav(1, T("profile.journal.periodLater"), "chevron_right")}</span></div>
          <dl class="cw-journal-stats"><div><dt>${esc(T("profile.journal.episodes"))}</dt><dd>${esc(numberFmt.format(total.episodes))}</dd></div><div><dt>${esc(T("profile.calendar.premieres"))}</dt><dd>${esc(numberFmt.format(total.premieres))}</dd></div><div><dt>${esc(T("profile.calendar.finales"))}</dt><dd>${esc(numberFmt.format(total.finales))}</dd></div></dl>
          ${monthGrid() ? "" : chart(span)}
        </section>
        <section class="cw-journal-card cw-journal-facts"><ul>
          ${premiere ? fact("celebration", T("profile.calendar.nextPremiere"), `${premiere.title} · ${short(premiere.air_date)}`, premiere.air_date, poster(itemOf(premiere), "w185")) : ""}
          ${finale ? fact("flag", T("profile.calendar.nextFinale"), `${finale.title} · ${short(finale.air_date)}`, finale.air_date, poster(itemOf(finale), "w185")) : ""}
          ${binge.length ? fact("playlist_play", T("profile.calendar.readyToBinge"), binge.length === 1 ? binge[0].title : T("profile.calendar.seasons", { count: binge.length }), binge[binge.length - 1].air_date, binge.length === 1 ? poster(itemOf(binge[0]), "w185") : "") : ""}
          ${fact("live_tv", T("profile.calendar.following"), T("profile.calendar.shows", { count: shows }))}
        </ul></section>`;
      paintPeriodArt(lead ? rail.querySelector(".cw-journal-period") : null, lead ? calendarArt(lead, "backdrop", "w780") : "");
    }

    function renderTools() {
      const days = daysOf(range());
      const total = counts(days);
      document.querySelectorAll("[data-calendar-filter]").forEach((button) => {
        const on = button.dataset.calendarFilter === state.filter;
        button.classList.toggle("active", on);
        button.setAttribute("aria-pressed", String(on));
        const label = button.querySelector("[data-calendar-count]");
        if (label) label.textContent = state.data && (button.dataset.calendarFilter !== "missing" || downloadsKnown()) ? numberFmt.format(total[button.dataset.calendarFilter === "all" ? "episodes" : button.dataset.calendarFilter]) : "";
      });
      const data = state.data || {};
      const text = [
        data.metadata_available === false ? T("profile.airing.needsTmdb") : data.unavailable ? T("profile.airing.someUnavailable") : "",
        unreachable() ? T("profile.calendar.download.unreachable", { name: unreachable() }) : "",
      ].filter(Boolean).join(" ");
      notice.textContent = text;
      notice.hidden = !text;
    }

    function render() {
      $("#my-calendar")?.setAttribute("data-view", monthGrid() ? "month-grid" : state.view);
      renderTools();
      renderRail();
      renderFeed();
      void loadDownloads();
    }

    function jump(day) {
      const node = feed.querySelector(`[data-journal-day="${CSS.escape(day)}"]`) || feed.querySelector(`[data-journal-days~="${CSS.escape(day)}"]`);
      if (!node) return;
      node.scrollIntoView({ block: "start", behavior: reduced() ? "auto" : "smooth" });
      node.classList.remove("is-flash");
      void node.offsetWidth;
      node.classList.add("is-flash");
      setTimeout(() => node.classList.remove("is-flash"), 1400);
    }

    function show(day) {
      const span = range();
      if (day < span.start || day > span.end) state.anchor = day;
      render();
      requestAnimationFrame(() => jump(day));
    }

    function apply(data, day) {
      if (!data || data.ok === false) return;
      const first = !state.data;
      state.data = data;
      if (state.today !== day) {
        if (state.anchor === state.today) state.anchor = day;
        state.today = day;
      }
      state.entries = buildEntries(data);
      state.byKey = new Map(state.entries.map((entry) => [entry.key, entry]));
      state.byDay = new Map();
      for (const entry of state.entries) {
        if (!state.byDay.has(entry.air_date)) state.byDay.set(entry.air_date, []);
        state.byDay.get(entry.air_date).push(entry);
      }
      render();
      if (first) requestAnimationFrame(revealToday);
    }

    function revealToday() {
      if (state.view !== "week") return;
      const node = feed.querySelector(`.cw-cal-day.is-today`);
      if (!node || node.getBoundingClientRect().top < window.innerHeight - 160) return;
      node.scrollIntoView({ block: "center", behavior: "auto" });
    }

    async function load() {
      const seq = ++state.seq;
      const day = airingDay();
      try {
        const data = await api(`/api/profile/airing?day=${day}`);
        if (seq === state.seq) apply(data, day);
      } catch (error) {
        if (error?.name === "AbortError" || seq !== state.seq || state.data) return;
        notice.textContent = T("profile.calendar.loadFailed");
        notice.hidden = false;
        feed.innerHTML = "";
        rail.innerHTML = "";
      }
    }

    function wire() {
      document.querySelectorAll("[data-calendar-filter]").forEach((button) => button.addEventListener("click", () => {
        state.filter = button.dataset.calendarFilter || "all";
        render();
      }));
      $("#my-calendar-today")?.addEventListener("click", () => show(state.today));
      feed.addEventListener("click", (event) => {
        const get = event.target.closest("[data-calendar-get]");
        if (get) {
          const entry = state.byKey.get(get.closest("[data-calendar-download]")?.dataset.calendarDownload);
          if (entry) void getEpisode(entry, get.dataset.calendarGet);
          return;
        }
        const day = event.target.closest("[data-calendar-week]")?.dataset.calendarWeek;
        if (!day) return;
        state.view = "week";
        state.anchor = day;
        render();
        requestAnimationFrame(() => jump(day));
      });
      mobilePaging.addEventListener?.("change", () => { if (state.view === "month") render(); });
      rail.addEventListener("click", (event) => {
        const view = event.target.closest("[data-calendar-view]")?.dataset.calendarView;
        if (view) {
          state.view = view === "month" ? "month" : "week";
          try { localStorage.setItem(VIEW_KEY, state.view); } catch {}
          return render();
        }
        const step = Number(event.target.closest("[data-calendar-step]")?.dataset.calendarStep || 0);
        if (step) {
          if (state.view === "week") state.anchor = addDays(state.anchor, step * 7);
          else {
            const date = toDate(`${state.anchor.slice(0, 7)}-01`);
            date.setUTCMonth(date.getUTCMonth() + step);
            state.anchor = isoOf(date);
          }
          return render();
        }
        const day = event.target.closest("[data-calendar-jump]")?.dataset.calendarJump;
        if (day) show(day);
      });
      window.addEventListener("cw:view-updated", (event) => {
        const url = new URL(event.detail?.url || "", location.origin);
        if (url.pathname === "/api/profile/airing" && url.searchParams.get("day") === airingDay()) apply(event.detail.data, airingDay());
      });
      document.addEventListener("visibilitychange", () => {
        if (document.hidden) return;
        if (airingDay() !== state.today) void load();
        else if (downloads.ready) void loadDownloads(true);
      });
      window.addEventListener("cw:downloads-changed", (event) => {
        if (event.detail?.type !== "show") return;
        for (const wait of [1500, 8000]) window.setTimeout(() => void loadDownloads(true, 0), wait);
      });
    }

    return {
      async init() {
        wire();
        render();
        await load();
      },
    };
  }

  async function initCalendarPage() {
    await resolveViewAs();
    wirePosterOverlay();
    await createCalendarPage().init();
  }

  async function initRequestsPage() {
    await resolveViewAs();
    const page = await import(`/assets/js/requests/index.js?v=${encodeURIComponent(window.APP_VERSION || "")}`);
    await page.mount($("#my-requests"), { notify: (text, ok = true) => toast(text, !ok) });
  }

  async function initAccount() {
    window.CW.ProfilePage = { toast, covers: overviewCovers };
    document.dispatchEvent(new Event("cw:profile-page-ready"));
    wireSettingsNav();
    renderAccountSummary();
    void loadAccountBackdrop();
    wirePreferences();
    wireAvatar();
    wireForms();
    wireSecurity();
    wirePlexSso();
    wireOidcSso();
    await refreshProfile().catch(error => toast(error.message || T("profile.loadFailed"), true));
    void refreshPlexStatus();
    void refreshOidcStatus();
  }

  async function showBackLink() {
    const from = new URLSearchParams(location.search).get("returnTo");
    if (!from) return;
    const { pageBackLink } = await import(`/assets/js/page-return.js?v=${encodeURIComponent(window.APP_VERSION || "")}`);
    const back = pageBackLink(from, location.href, "profile");
    if (back.href === "#main") return;
    const link = document.createElement("a");
    link.className = "cw-page-back cw-profile-back";
    link.href = back.href;
    link.innerHTML = '<span class="material-symbols-rounded" aria-hidden="true">arrow_back</span>';
    link.append(back.label);
    const titles = $("#my-calendar .cw-my-history-titles");
    (titles || $(".cw-profile-shell"))?.prepend(link);
  }

  async function init() {
    void showBackLink();
    if (accountPage) return initAccount();
    if (historyPage) return initHistoryPage();
    if (calendarPage) return initCalendarPage();
    if (requestsPage) return initRequestsPage();
    preselectTab();
    const refreshView = url => {
      const parsed = new URL(url, location.origin);
      const host = cachedViewHost(url);
      if (!host) return;
      if (host.id === "profile-airing") return void loadAiring();
      if (host.id === "profile-upnext-list") return void upNextPanel.refresh();
      if (host.id === "profile-hero") return void loadHeroPreview({quiet:true}).catch(() => {});
      if (host.id === "profile-panel-overview") return void loadOverview().catch(() => {});
      if (parsed.pathname.endsWith("/collection")) return void loadCollection({quiet:true});
      const panels = {history:historyPanel, ratings:ratingsPanel, watchlist:watchlistPanel};
      void panels[parsed.pathname.split("/").pop()]?.refresh();
    };
    window.addEventListener("cw:view-status", event => {
      const {url, data} = event.detail;
      const host = cachedViewHost(url);
      if (host?.id === "profile-hero") return;
      window.CW?.ViewCache?.status(host, data, host?.id === "profile-airing" || host?.id === "profile-upnext-list" ? "upcoming episodes" : "items", () => { window.CW.ViewCache.retry(url); refreshView(url); }, new URL(url, location.origin).pathname);
    });
    window.addEventListener("cw:view-updated", event => refreshView(event.detail.url));
    await resolveViewAs();
    void window.CW?.ItemActions?.downloadTypes?.().then((types) => types.length && hubSide()?.render());
    const account = window.CW?.AuthState?.read?.()?.user;
    if (account) renderProfile({user:account});
    void refreshProfile().catch((error) => toast(error.message || T("profile.loadFailed"), true));
    hubSide()?.init({
      scope: () => profileCacheKey("titles"),
      scopeUrl,
      canWrite: canWriteRecords,
      accountName,
      providerIcon: (provider) => {
        const logo = providerLogo(provider);
        return logo ? `<img class="cw-side-logo" src="${esc(logo)}" alt="" loading="lazy">` : `<span class="cw-side-mark" aria-hidden="true">${esc(String(provider || "").slice(0, 2))}</span>`;
      },
      posterItem: (key) => posterItems.get(key) || null,
      rowHtml: sideRowHtml,
      chip: (ref, role, options) => timelineProviderChip(ref, role, options),
      itemAccounts,
      relTime,
      dateTimeHtml: timelineHtml({ day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit" }),
      openDetails: openMediaItem,
      selected: setHeroPick,
      originRefs,
      openOrigin,
      activityHtml: sideActivityHtml,
      activityClick: openActivityRow,
      afterRender: refreshProviderStrips,
      invalidate: invalidateLists,
    });
    void providerInstanceLabels.load().then(() => hubSide()?.render());
    void loadOriginAccounts().catch(() => {});
    historyPanel.wire();
    ratingsPanel.wire();
    playbackPanel.wire();
    upNextPanel.wire();
    watchlistPanel.wire();
    comparePanel?.wire();
    wireHubQuickAdd();
    wireTabs();
    $("#profile-airing")?.addEventListener("click", event => {
      const action = event.target.closest("[data-hub-calendar]")?.dataset.hubCalendar;
      if (!action) return;
      if (action === "premieres") return void openPremieres(event.target.closest("[data-hub-calendar]"));
      const calendar = $("#profile-airing-days");
      calendar.scrollTo({left:action === "today" ? 0 : calendar.scrollLeft + calendar.clientWidth * (action === "next" ? .8 : -.8), behavior:matchMedia("(prefers-reduced-motion: reduce)").matches ? "instant" : "smooth"});
    });
    $("#profile-airing-days")?.addEventListener("error", event => { if (event.target.tagName === "IMG") event.target.hidden = true; }, true);
    wireCollection();
    wireMobileRecordTools();
    wireHubSummary();
    wireHubPullRefresh();
    wirePosterOverlay();
    wireTrackerNotes();
    wireAccounts();
    wireHubLayout();
    wireHubReviews();
    wireProfileActivity();
    void openUpgradeNotice();
    if (nowTimer) clearInterval(nowTimer);
    nowTimer = setInterval(() => {
      if (document.visibilityState === "visible") refreshNowPlaying();
    }, 15000);
    document.addEventListener("visibilitychange", () => {
      if (document.hidden) return;
      void refreshNowPlaying();
      if (!$("#profile-panel-overview")?.classList.contains("active")) return;
      if (overviewProgressResume && !hubRefreshing) { clearTimeout(overviewLoadingTimer); overviewProgressResume(); }
    });
    void refreshNowPlaying();
  }

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init, { once: true });
  else init();
})();
