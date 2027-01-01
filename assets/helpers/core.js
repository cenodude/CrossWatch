/* assets/helpers/core.js */
/* CrossWatch - Core UI orchestration and shared helpers */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const CW = (window.CW ||= {});
  const API = CW.API || {};
  const DOM = CW.DOM || {};
  const META = CW.ProviderMeta || {};

  const byId = (id) => document.getElementById(id);
  const readText = (id, fallback = "") => {
    const el = byId(id);
    return el ? (el.textContent ?? fallback) : fallback;
  };
  const setValue = (id, value) => {
    const el = byId(id);
    if (el) el.value = value ?? "";
  };
  const setText = (id, value) => {
    const el = byId(id);
    if (el) el.textContent = value ?? "";
  };
  const onReady = (fn) => {
    if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", fn, { once: true });
    else fn();
  };
  const pageScriptsReady = document.readyState === "complete" ? Promise.resolve() : new Promise((resolve) => {
    document.addEventListener("DOMContentLoaded", resolve, { once: true });
    window.addEventListener("load", resolve, { once: true });
  });
  const raf = (fn) => (window.requestAnimationFrame || ((cb) => setTimeout(cb, 0)))(fn);

  const PROVIDER_ORDER = Array.isArray(META.order) ? META.order : [];
  const STATUS_PROVIDERS = typeof META.statusProviders === "function" ? META.statusProviders() : [];
  const BADGE_IDS = Object.fromEntries([
    ...STATUS_PROVIDERS.map((p) => [p.key, p.badgeId]),
    ["CROSSWATCH", typeof META.badgeId === "function" ? (META.badgeId("CROSSWATCH") || "badge-crosswatch") : "badge-crosswatch"],
  ]);
  const PAIR_ACTIVE_KEYS = [...PROVIDER_ORDER.filter((key) => key !== "CROSSWATCH"), "CROSSWATCH"];
  const PROVIDER_ALIASES = typeof META.aliasesMap === "function" ? META.aliasesMap() : {};
  const SIMPLE_PROVIDER_CHECKS = [
    { key: "PLEX", paths: [["plex"]], keys: ["account_token", "token"] },
    { key: "SIMKL", paths: [["simkl"], ["auth", "simkl"]], keys: ["access_token"] },
    { key: "TRAKT", paths: [["trakt"], ["auth", "trakt"]], keys: ["access_token"] },
    { key: "KITSU", paths: [["kitsu"]], keys: ["access_token"] },
    { key: "ANILIST", paths: [["anilist"], ["auth", "anilist"]], keys: ["access_token", "token"] },
    { key: "JELLYFIN", paths: [["jellyfin"], ["auth", "jellyfin"]], keys: ["access_token"] },
    { key: "EMBY", paths: [["emby"], ["auth", "emby"]], keys: ["access_token", "api_key", "token"] },
    { key: "MDBLIST", paths: [["mdblist"], ["auth", "mdblist"]], keys: ["api_key", "access_token"] },
    { key: "PUBLICMETADB", paths: [["publicmetadb"], ["auth", "publicmetadb"]], keys: ["api_key"] },
    { key: "MYANIMELIST", paths: [["myanimelist"]], keys: ["access_token"] },
    { key: "WETRAKR", paths: [["wetrakr"]], keys: ["access_token"] },
    { key: "PUNCHPLAY", paths: [["punchplay"], ["auth", "punchplay"]], keys: ["access_token"] },
    { key: "MOVIEPARADISE", paths: [["movieparadise"], ["auth", "movieparadise"]], keys: ["access_token"] },
    { key: "BINGEBASE", paths: [["bingebase"], ["auth", "bingebase"]], keys: ["access_token"] },
    { key: "FLICKLIST", paths: [["flicklist"], ["auth", "flicklist"]], keys: ["api_key", "access_token", "token"] },
    { key: "NUVIO", paths: [["nuvio"], ["auth", "nuvio"]], keys: ["access_token", "refresh_token"] },
    { key: "STREMIO", paths: [["stremio"], ["auth", "stremio"]], keys: ["auth_key", "authKey"] },
  ];

  const UI = (window._ui ||= { status: null, summary: null, pairedProviders: null });
  const state = {
    appDebug: false,
    busy: false,
    currentSummary: null,
    currentTab: "",
    lastStatusMs: 0,
    navSeq: 0,
    pairedFetchAt: 0,
  };
  let mainRefreshStarted = false;
  const AUTO_STATUS = false;
  const STATUS_MIN_INTERVAL = 60 * 1000;
  const UPDATE_CHECK_INTERVAL_MS = 12 * 60 * 60 * 1000;
  const UPDATE_CHECK_RETRY_MS = 5 * 60 * 1000;
  const PAIRS_CACHE_KEY = "cw.pairs.v1";
  const PAIRS_TTL_MS = 15_000;
  const STATUS_CACHE_KEY = "cw.status.v1";
  const statusCacheKey = () => `${STATUS_CACHE_KEY}.${String(window.CW?.OverviewProfile?.id || "").trim() || "all"}`;
  const DETAILS_MAX_LINES = 300;
  const authSetupPending = () => window.cwIsAuthSetupPending?.() === true;
  const ROUTE_TABS = new Set(["main", "snapshots", "capture_compare", "playlists", "editor", "analyzer", "events", "logs", "import_export", "interactive_sync", "maintenance", "backups", "downloads", "settings"]);
  const SETTINGS_PANES = new Set(["overview", "providers", "sync", "scrobbler", "scheduling", "app", "maintenance"]);
  let routeSyncing = false;

  function routeSegment(value) {
    try {
      value = decodeURIComponent(String(value || ""));
    } catch {
      value = String(value || "");
    }
    return value.trim().toLowerCase().replace(/-/g, "_");
  }

  function normalizeRouteTab(value) {
    const tab = routeSegment(value);
    return ROUTE_TABS.has(tab) ? tab : "main";
  }

  function canUseRouteTab(tab) {
    const normalized = normalizeRouteTab(tab);
    const auth = window.CW?.AuthState?.read?.();
    const managed = auth ? auth.isManaged : document.documentElement?.dataset?.cwRole === "user";
    if (!managed) return true;
    const perms = auth?.permissions || {};
    if (normalized === "main") return perms.dashboard !== false;
    if (normalized === "settings") return perms.write === true && !!document.getElementById("page-settings");
    if (["snapshots", "capture_compare", "playlists", "editor", "analyzer", "events", "logs", "import_export", "interactive_sync"].includes(normalized)) return perms.write === true;
    return false;
  }

  function allowedRouteTab(value) {
    const tab = normalizeRouteTab(value);
    if (canUseRouteTab(tab)) return tab;
    if (canUseRouteTab("main")) return "main";
    if (canUseRouteTab("snapshots")) return "snapshots";
    if (canUseRouteTab("playlists")) return "playlists";
    if (canUseRouteTab("editor")) return "editor";
    return "main";
  }

  function normalizeSettingsPane(value) {
    const pane = routeSegment(value);
    if (pane === "pairs") return "sync";
    if (pane === "automation") return "scheduling";
    if (pane === "ui" || pane === "security") return "app";
    return SETTINGS_PANES.has(pane) ? pane : "overview";
  }

  function trackerHubUrl(hash = window.location?.hash) {
    const raw = String(hash || "").replace(/^#\/?/, "");
    if (routeSegment(raw.split("?")[0].split("/")[0]) !== "tracker") return "";
    const query = new URLSearchParams(raw.includes("?") ? raw.slice(raw.indexOf("?") + 1) : "");
    const views = { overview: "overview", history: "history", shows: "history", movies: "history", watched: "history", watchlist: "watchlist", ratings: "ratings", progress: "playback", collection: "collection" };
    const out = new URLSearchParams();
    if (query.get("instance")) out.set("tracker", query.get("instance"));
    if (query.get("attention") === "1") out.set("tool", "cleanup");
    for (const name of ["month", "year"]) if (query.get(name)) out.set(name, query.get(name));
    const tab = out.has("tool") ? "history" : views[query.get("view")] || "overview";
    return `/hub#${tab}${out.toString() ? `?${out}` : ""}`;
  }

  if (window.location?.pathname === "/" && trackerHubUrl()) window.location.replace(trackerHubUrl());

  function readRouteHash() {
    const raw = String(window.location?.hash || "").replace(/^#\/?/, "");
    if (!raw) return { tab: "main", pane: "overview" };
    const [pathPart, queryPart = ""] = raw.split("?");
    const parts = pathPart.split("/").filter(Boolean);
    const tab = normalizeRouteTab(parts[0]);
    let pane = "overview";
    if (tab === "settings") {
      const queryPane = new URLSearchParams(queryPart).get("pane");
      pane = normalizeSettingsPane(parts[1] || queryPane || "");
    }
    return { tab, pane };
  }

  function routeHash(tab, pane) {
    if (tab === "import_export") return "#import_export" + (window.location.hash.startsWith("#import_export?") ? window.location.hash.slice(window.location.hash.indexOf("?")) : "");
    if (tab === "interactive_sync") return "#interactive_sync" + (window.location.hash.startsWith("#interactive_sync?") ? window.location.hash.slice(window.location.hash.indexOf("?")) : "");
    if (tab === "logs") return "#logs" + (window.location.hash.startsWith("#logs?") ? window.location.hash.slice(window.location.hash.indexOf("?")) : "");
    if (tab === "capture_compare") return "#capture_compare" + (window.location.hash.startsWith("#capture_compare?") ? window.location.hash.slice(window.location.hash.indexOf("?")) : "");
    if (tab === "events") return "#events" + (window.location.hash.startsWith("#events?") ? window.location.hash.slice(window.location.hash.indexOf("?")) : "");
    if (tab === "downloads") return "#downloads" + (window.location.hash.startsWith("#downloads?") ? window.location.hash.slice(window.location.hash.indexOf("?")) : "");
    if (tab === "maintenance") return "#maintenance" + (window.location.hash.startsWith("#maintenance?") ? window.location.hash.slice(window.location.hash.indexOf("?")) : "");
    if (tab === "playlists") return "#playlists" + (window.location.hash.startsWith("#playlists?") ? window.location.hash.slice(window.location.hash.indexOf("?")) : "");
    if (tab === "main") return document.documentElement.dataset.cwStartPage === "hub" ? "#main" : "";
    if (tab === "settings") {
      const settingsPane = normalizeSettingsPane(pane || window.__cwSettingsPane || "overview");
      return settingsPane === "overview" ? "#settings" : `#settings/${settingsPane}`;
    }
    return `#${tab}`;
  }

  function writeRouteHash(tab, pane) {
    if (routeSyncing) return;
    const nextHash = routeHash(normalizeRouteTab(tab), pane);
    if (window.location.hash === nextHash) return;
    const nextUrl = `${window.location.pathname}${window.location.search}${nextHash}`;
    try {
      window.history.replaceState(window.history.state, "", nextUrl);
    } catch {
      window.location.hash = nextHash;
    }
  }

  function pickCase(obj, key) {
    return obj?.[key] ?? obj?.[String(key).toLowerCase()] ?? obj?.[String(key).toUpperCase()];
  }

  function pathGet(obj, path) {
    return (path || []).reduce((acc, key) => (acc && typeof acc === "object" ? acc[key] : undefined), obj);
  }

  function hasValue(v) {
    return typeof v === "string" ? v.trim().length > 0 : !!v;
  }

  function hasAnyConfigValue(root, keys = []) {
    if (!root || typeof root !== "object") return false;
    if (keys.some((key) => hasValue(root[key]))) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some((inst) => inst && typeof inst === "object" && keys.some((key) => hasValue(inst[key])));
  }

  function hasTmdbConfig(root) {
    if (!root || typeof root !== "object") return false;
    const match = (block) => {
      if (!block || typeof block !== "object") return false;
      return ((hasValue(block.api_key) && hasValue(block.session_id)) || hasValue(block.account_id));
    };
    if (match(root)) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some(match);
  }

  function hasNuvioConfig(root) {
    if (!root || typeof root !== "object") return false;
    const match = (block) => {
      if (!block || typeof block !== "object") return false;
      return hasValue(block.profile_id) && (hasValue(block.access_token) || hasValue(block.refresh_token));
    };
    if (match(root)) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some(match);
  }

  function hasSiloConfig(root) {
    if (!root || typeof root !== "object") return false;
    const match = (block) => {
      if (!block || typeof block !== "object") return false;
      return hasValue(block.server_url) && hasValue(block.profile_id) && (hasValue(block.access_token) || hasValue(block.refresh_token)) && block.auth_error !== "reconnect_required";
    };
    if (match(root)) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some(match);
  }

  function hasTofaConfig(root) {
    if (!root || typeof root !== "object") return false;
    const match = (block) => {
      if (!block || typeof block !== "object") return false;
      return hasValue(block.server_url) && hasValue(block.profile_id) && (hasValue(block.access_token) || hasValue(block.refresh_token)) && block.auth_error !== "reconnect_required";
    };
    if (match(root)) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some(match);
  }

  function hasKodiConfig(root) {
    if (!root || typeof root !== "object") return false;
    const match = (block) => {
      if (!block || typeof block !== "object") return false;
      return hasValue(block.server) && block.connection_verified === true;
    };
    if (match(root)) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some(match);
  }

  function hasScrobConfig(root) {
    if (!root || typeof root !== "object") return false;
    const match = (block) => {
      if (!block || typeof block !== "object") return false;
      return hasValue(block.server_url) && hasValue(block.api_key) && (block.auth_method === "api_key" || (hasValue(block.username) && hasValue(block.password)));
    };
    if (match(root)) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some(match);
  }

  function hasCrosswatchConfig(root) {
    if (!root || typeof root !== "object") return false;
    const match = (block) => {
      if (!block || typeof block !== "object") return false;
      return block.connected === true && block.enabled !== false;
    };
    if (match(root)) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some(match);
  }

  function hasFloppyConfig(root) {
    if (!root || typeof root !== "object") return false;
    const match = (block) => {
      if (!block || typeof block !== "object") return false;
      return hasValue(block.server_url || block.server) && hasValue(block.api_token || block.token);
    };
    if (match(root)) return true;
    const instances = root.instances;
    if (!instances || typeof instances !== "object") return false;
    return Object.values(instances).some(match);
  }

  function stateAsBool(v) {
    if (v == null) return false;
    if (typeof v === "boolean") return v;
    if (typeof v === "object") {
      if ("connected" in v) return !!v.connected;
      if ("ok" in v) return !!v.ok;
      if ("authorized" in v) return !!v.authorized;
      if ("auth" in v) return !!v.auth;
      if ("status" in v) return /^(ok|connected|authorized|true|ready|valid)$/i.test(String(v.status));
    }
    return !!v;
  }

  function requestWithTimeout(url, options = {}, ms = 15000) {
    if (authSetupPending()) return Promise.reject(new Error("auth setup pending"));
    if (typeof API.f === "function") return API.f(url, options, ms);
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort("timeout"), ms);
    return fetch(url, { cache: "no-store", ...options, signal: ac.signal }).finally(() => clearTimeout(timer));
  }

  async function requestJSON(url, options = {}, ms = 15000) {
    if (typeof API.j === "function") return API.j(url, options, ms);
    const res = await requestWithTimeout(url, options, ms);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.json();
  }

  function queueSafe(fn) {
    queueMicrotask(() => {
      try { fn(); } catch {}
    });
  }

  function getConfiguredProviders(cfg = window._cfgCache || {}) {
    const set = new Set();
    for (const def of SIMPLE_PROVIDER_CHECKS) {
      if (def.key === "NUVIO") continue;
      if (def.paths.some((path) => hasAnyConfigValue(pathGet(cfg, path), def.keys))) set.add(def.key);
    }

    if ([cfg?.nuvio, cfg?.auth?.nuvio].some(hasNuvioConfig)) set.add("NUVIO");
    if ([cfg?.silo].some(hasSiloConfig)) set.add("SILO");
    if ([cfg?.tofa].some(hasTofaConfig)) set.add("TOFA");
    if ([cfg?.kodi, cfg?.auth?.kodi].some(hasKodiConfig)) set.add("KODI");
    if ([cfg?.floppy, cfg?.auth?.floppy].some(hasFloppyConfig)) set.add("FLOPPY");
    if ([cfg?.scrob, cfg?.auth?.scrob].some(hasScrobConfig)) set.add("SCROB");
    if ([cfg?.tmdb_sync, cfg?.auth?.tmdb_sync].some(hasTmdbConfig)) set.add("TMDB");
    if ([cfg?.tautulli, cfg?.auth?.tautulli].some((block) => hasAnyConfigValue(block, ["api_key", "server_url", "server"]))) set.add("TAUTULLI");
    if ([cfg?.tracearr, cfg?.auth?.tracearr].some((block) => hasAnyConfigValue(block, ["api_key", "server_url", "server"]))) set.add("TRACEARR");
    if (cfg?.fetcher?.browsers?.length) set.add("FETCHER");

    if ([cfg?.crosswatch, cfg?.CrossWatch].some(hasCrosswatchConfig)) set.add("CROSSWATCH");
    for (const key of [...set]) if (window.CW?.ProviderMeta?.isHidden?.(key)) set.delete(key);
    return set;
  }

  function textMatchesProvider(text, key) {
    const haystack = String(text || "").toUpperCase();
    return (PROVIDER_ALIASES[key] || [key]).some((alias) => haystack.includes(String(alias).toUpperCase()));
  }

  function resolveProviderKeyFromNode(node) {
    const direct = String(node?.getAttribute?.("data-sync-prov") || node?.dataset?.syncProv || node?.getAttribute?.("data-prov") || node?.dataset?.prov || "").toUpperCase();
    if (direct) return direct;

    const img = node?.querySelector?.('img[alt], .logo img[alt], [data-logo]');
    const logoText = `${img?.getAttribute?.("alt") || ""} ${img?.dataset?.logo || ""}`.trim();
    for (const key of PROVIDER_ORDER) {
      if (textMatchesProvider(logoText, key)) return key;
    }

    const titleNode = node?.querySelector?.('.title,.name,header,strong,h3,h4');
    const text = titleNode?.textContent || node?.textContent || "";
    for (const key of PROVIDER_ORDER) {
      if (textMatchesProvider(text, key)) return key;
    }

    return "";
  }

  function buildProviderOption(key) {
    const option = document.createElement("option");
    option.value = key;
    option.textContent = providerLabel(key);
    return option;
  }

  function applySyncVisibility() {
    const fromProviderList = Array.isArray(window.cx?.providers) ? window.cx.providers : [];
    const allowed = fromProviderList.some((item) => typeof item?.configured === "boolean")
      ? new Set(
          fromProviderList
            .filter((item) => item?.configured !== false)
            .map((item) => String(item?.key || item?.name || item?.label || "").trim().toUpperCase())
            .filter(Boolean)
        )
      : getConfiguredProviders();
    const host = byId("providers_list");
    if (host) {
      const named = host.querySelectorAll(".prov-card");
      const cards = named.length ? named : host.querySelectorAll(":scope > .card, :scope > *");

      cards.forEach((card) => {
        const cached = String(card.dataset?.prov || card.dataset?.syncProv || "").toUpperCase();
        const key = cached || resolveProviderKeyFromNode(card);
        if (!key) return;
        if (card.dataset.syncProv !== key) card.dataset.syncProv = key;
        const display = allowed.has(key) ? "" : "none";
        if (card.style.display !== display) card.style.display = display;
      });
    }

    const wanted = PROVIDER_ORDER.filter((key) => allowed.has(key))
      .sort((a, b) => providerLabel(a).localeCompare(providerLabel(b), undefined, { sensitivity: "base", numeric: true }));

    ["source-provider", "target-provider"].forEach((id) => {
      const select = byId(id);
      if (!select) return;
      const hadPlaceholder = !!select.options[0] && select.options[0].value === "";
      const current = Array.from(select.options || [], (option) => option.value).filter(Boolean);
      if (current.length === wanted.length && current.every((value, i) => value === wanted[i])) return;
      const previous = String(select.value || "").toUpperCase();
      select.innerHTML = "";
      if (hadPlaceholder) {
        const placeholder = document.createElement("option");
        placeholder.value = "";
        placeholder.textContent = "— select —";
        select.appendChild(placeholder);
      }
      wanted.forEach((key) => select.appendChild(buildProviderOption(key)));
      select.value = previous && allowed.has(previous) ? previous : (hadPlaceholder ? "" : select.value);
    });
  }

  let syncVisTick = 0;
  function scheduleApplySyncVisibility() {
    if (syncVisTick) return;
    syncVisTick = raf(() => {
      syncVisTick = 0;
      try { applySyncVisibility(); } catch (e) { console.warn("[sync-vis] apply failed", e); }
    });
  }

  function bindSyncVisibilityObservers() {
    const wire = (el) => {
      if (!el || el.__syncObs) return;
      const obs = new MutationObserver(scheduleApplySyncVisibility);
      obs.observe(el, { childList: true, subtree: true });
      el.__syncObs = obs;
    };

    wire(byId("providers_list"));
    wire(document.querySelector("#sec-sync .footer"));

    if (!window.__syncVisEvt) {
      window.addEventListener("settings-changed", (ev) => {
        if (ev?.detail?.scope === "settings") scheduleApplySyncVisibility();
      });
      window.__syncVisEvt = true;
    }

    scheduleApplySyncVisibility();
  }

  const pairsMemory = { scope: "", ts: 0, list: null, pending: null };

  function pairsCacheScope() {
    const auth = window.CW?.AuthState?.read?.();
    const managed = auth ? auth.isManaged : document.documentElement?.dataset?.cwRole === "user";
    const profileId = auth?.profileId || document.documentElement?.dataset?.cwProfileId || "";
    return managed ? `user:${String(profileId || "").trim() || "none"}` : "admin";
  }

  function pairsCacheKey() {
    return `${PAIRS_CACHE_KEY}:${pairsCacheScope()}`;
  }

  function _invalidatePairsCache() {
    const key = pairsCacheKey();
    pairsMemory.ts = 0;
    pairsMemory.list = null;
    pairsMemory.pending = null;
    pairsMemory.scope = "";
    try { localStorage.removeItem(key); localStorage.removeItem(PAIRS_CACHE_KEY); } catch {}
    try { CW.Cache?.invalidate?.("pairs"); } catch {}
  }

  function _savePairsCache(pairs) {
    const list = Array.isArray(pairs) ? pairs : [];
    const scope = pairsCacheScope();
    pairsMemory.scope = scope;
    pairsMemory.ts = Date.now();
    pairsMemory.list = list;
    try { localStorage.setItem(`${PAIRS_CACHE_KEY}:${scope}`, JSON.stringify({ pairs: list, t: pairsMemory.ts, scope })); } catch {}
  }

  function _loadPairsCache() {
    const scope = pairsCacheScope();
    if (pairsMemory.scope === scope && Array.isArray(pairsMemory.list) && pairsMemory.ts) return { pairs: pairsMemory.list, t: pairsMemory.ts };
    try {
      const cached = JSON.parse(localStorage.getItem(`${PAIRS_CACHE_KEY}:${scope}`) || "null");
      return cached?.scope === scope ? cached : null;
    } catch {
      return null;
    }
  }

  async function _getPairsFresh(force = false) {
    const now = Date.now();
    const scope = pairsCacheScope();
    if (!force && pairsMemory.scope === scope && Array.isArray(pairsMemory.list) && (now - pairsMemory.ts) < PAIRS_TTL_MS) return pairsMemory.list;
    if (pairsMemory.pending) return pairsMemory.pending;
    pairsMemory.pending = (async () => {
      try {
        const list = typeof API.Pairs?.list === "function"
          ? await API.Pairs.list(!!force)
          : await requestJSON("/api/pairs");
        _savePairsCache(list);
        return Array.isArray(list) ? list : [];
      } catch {
        const cached = _loadPairsCache();
        return Array.isArray(cached?.pairs) ? cached.pairs : [];
      }
    })().finally(() => {
      pairsMemory.pending = null;
    });

    return pairsMemory.pending;
  }

  const pairNumberTried = new Set();
  function pairNumber(id) {
    const key = String(id || "");
    if (!key) return 0;
    const live = Array.isArray(window.cx?.pairs) && window.cx.pairs.length ? window.cx.pairs : null;
    const list = live || _loadPairsCache()?.pairs;
    const index = Array.isArray(list) ? list.findIndex((pair) => String(pair?.id || "") === key) : -1;
    if (index < 0 && !pairNumberTried.has(key)) {
      pairNumberTried.add(key);
      void _getPairsFresh(Array.isArray(list));
    }
    return index + 1;
  }

  window.addEventListener("cw:auth-state-changed", () => {
    _invalidatePairsCache();
    try { window.cx && (window.cx.pairs = []); } catch {}
  });

  async function isWatchlistEnabledInPairs() {
    const cached = _loadPairsCache();
    if (cached && (Date.now() - (cached.t || 0)) < PAIRS_TTL_MS) {
      return (cached.pairs || []).some((pair) => !!pair?.features?.watchlist?.enable);
    }
    const list = await _getPairsFresh();
    return list.some((pair) => !!pair?.features?.watchlist?.enable);
  }

  function emptyActiveProviders() {
    return Object.fromEntries(PAIR_ACTIVE_KEYS.map((key) => [key, false]));
  }

  function toggleProviderBadges(active) {
    Object.entries(BADGE_IDS).forEach(([key, id]) => {
      const el = byId(id);
      if (el) el.classList.toggle("hidden", !active?.[key]);
    });
  }

  async function refreshPairedProviders(throttleMs = 5000) {
    const now = Date.now();
    if ((now - state.pairedFetchAt) < throttleMs && UI.pairedProviders) {
      toggleProviderBadges(UI.pairedProviders);
      return UI.pairedProviders;
    }

    state.pairedFetchAt = now;
    const pairs = await _getPairsFresh(false);
    const active = emptyActiveProviders();
    for (const pair of pairs) {
      if (!pair || pair.enabled === false) continue;
      const source = String(pair.source || "").toUpperCase();
      const target = String(pair.target || "").toUpperCase();
      if (source in active) active[source] = true;
      if (target in active) active[target] = true;
    }

    UI.pairedProviders = active;
    toggleProviderBadges(active);
    return active;
  }

  function normalizeProviderState(v) {
    if (typeof v === "boolean") return { connected: v };
    if (typeof v === "number") return { connected: v === 1 };
    if (v && typeof v === "object") return { ...v, connected: stateAsBool(v) };
    if (typeof v === "string") {
      const stateText = v.toLowerCase().trim();
      if (/^(ok|up|connected|ready|true|on|online|active)$/.test(stateText)) return { connected: true, status: v };
      if (/^(no|down|disconnected|false|off|disabled)$/.test(stateText)) return { connected: false, status: v };
    }
    return { connected: false };
  }

  function normalizeProviders(input) {
    const root = input || {};
    return Object.fromEntries(STATUS_PROVIDERS.map((def) => {
      const raw = pickCase(root, def.key) ?? def.legacy.map((field) => root?.[field]).find((v) => v !== undefined);
      return [def.key, normalizeProviderState(raw)];
    }));
  }

  function saveStatusCache(providers) {
    try {
      const payload = { providers: normalizeProviders(providers), updatedAt: Date.now(), v: 1 };
      window._statusCache = payload;
      localStorage.setItem(statusCacheKey(), JSON.stringify(payload));
    } catch {}
  }

  function loadStatusCache(maxAgeMs = 10 * 60 * 1000) {
    try {
      const memory = window._statusCache;
      if (memory?.providers && (Date.now() - (memory.updatedAt || 0)) <= maxAgeMs) {
        return { providers: normalizeProviders(memory.providers), updatedAt: memory.updatedAt };
      }
      const cached = JSON.parse(localStorage.getItem(statusCacheKey()) || "null");
      if (!cached?.providers) return null;
      if ((Date.now() - (cached.updatedAt || 0)) > maxAgeMs) return null;
      return { providers: normalizeProviders(cached.providers), updatedAt: cached.updatedAt };
    } catch {
      return null;
    }
  }

  function connState(value) {
    if (value == null) return "unknown";
    if (value === true || value === 1) return "ok";
    if (value === false || value === 0) return "no";
    if (typeof value === "string") {
      const stateText = value.toLowerCase().trim();
      if (/^(ok|up|connected|ready|true|on|online|active)$/.test(stateText)) return "ok";
      if (/^(no|down|disconnected|false|off|disabled)$/.test(stateText)) return "no";
      return "unknown";
    }
    if (typeof value === "object") {
      if (typeof value.connected === "boolean") return value.connected ? "ok" : "no";
      if (typeof value.ok === "boolean") return value.ok ? "ok" : "no";
      const stateText = String(value.status ?? value.state ?? "").toLowerCase().trim();
      if (/^(ok|up|connected|ready|true|on|online|active)$/.test(stateText)) return "ok";
      if (/^(no|down|disconnected|false|off|disabled)$/.test(stateText)) return "no";
    }
    return "unknown";
  }

  function instancesTooltip(info) {
    const inst = info?.instances;
    const summary = info?.instances_summary;
    if (!inst || typeof inst !== "object") return "";

    const parts = [];
    const ok = Number(summary?.ok);
    const total = Number(summary?.total);
    const rep = String(summary?.rep || info?.rep_instance || "");
    const used = Array.isArray(summary?.used) ? summary.used : (Array.isArray(info?.instances_used) ? info.instances_used : []);

    if (Number.isFinite(ok) && Number.isFinite(total) && total > 1) parts.push(T("dashboard.status.instancesShort", { ok, total }));
    if (used.length && (!Number.isFinite(total) || total > 1)) {
      const labelList = used.slice(0, 4).map((id) => (id === "default" ? T("common.labels.default") : String(id)));
      parts.push(T("dashboard.status.used", { list: `${labelList.join(", ")}${used.length > 4 ? "…" : ""}` }));
    }

    const entries = Object.entries(inst).slice(0, 6).map(([id, value]) => {
      const label = id === "default" ? T("common.labels.default") : String(id);
      const connected = !!(value && typeof value === "object" ? value.connected : value);
      return `${label}=${connected ? "OK" : "NO"}`;
    });
    if (entries.length && (!Number.isFinite(total) || total > 1 || entries.length > 1)) parts.push(entries.join(" · "));
    if (rep && rep !== "default" && (!Number.isFinite(total) || total > 1)) parts.push(T("dashboard.status.rep", { name: rep }));

    return parts.filter(Boolean).join(" · ");
  }

  function svgCrown() {
    return '<svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true"><path fill="currentColor" d="M3 7l4 3 5-6 5 6 4-3v10H3zM5 15h14v2H5z"/></svg>';
  }

  function svgCheck() {
    return '<svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true"><path fill="currentColor" d="M9 16.2L5.5 12.7l1.4-1.4 2.1 2.1 6-6 1.4 1.4z"/></svg>';
  }

  function setBadge(id, providerName, rawState, stale, providerKey, info) {
    const el = byId(id);
    if (!el) return;

    const stateText = connState(rawState);
    el.classList.remove("ok", "no", "unknown", "stale");
    el.classList.add("conn", stateText);
    if (stale) el.classList.add("stale");

    let tag = "";
    if (providerKey === "PLEX" && info?.plexpass) {
      const plan = String(info?.subscription?.plan || "").toLowerCase();
      const label = plan === "lifetime" ? `Plex Pass • ${T("dashboard.status.lifetime")}` : "Plex Pass";
      tag = `<span class="tag plexpass" title="${label}">${svgCrown()}${label}</span>`;
    } else if (providerKey === "TRAKT" && info?.vip) {
      const type = String(info.vip_type || "vip").toLowerCase();
      const label = /plus|ep/.test(type) ? "VIP+" : "VIP";
      tag = `<span class="tag vip" title="Trakt ${label}">${svgCheck()}${label}</span>`;
    } else if (providerKey === "WETRAKR" && (info?.vip || info?.plan === "vip")) {
      tag = `<span class="tag vip" title="WeTrakr VIP">${svgCrown()}VIP</span>`;
    } else if (providerKey === "MOVIEPARADISE" && (info?.vip || info?.plan === "premium")) {
      tag = `<span class="tag vip" title="Movie Paradise Premium">${svgCrown()}Premium</span>`;
    } else if (providerKey === "BINGEBASE" && (info?.vip || info?.plan === "pro")) {
      tag = `<span class="tag vip" title="BingeBase PRO">${svgCrown()}PRO</span>`;
    }

    const tips = [];
    const instanceTip = instancesTooltip(info);
    if (instanceTip) tips.push(instanceTip);
    if (providerKey === "MDBLIST") tips.push(...(META.mdblistAccountDetails?.(info) || []));
    if (providerKey === "SIMKL") tips.push(...(META.dailyQuotaDetails?.(info) || []));
    if (providerKey === "WETRAKR" && info && typeof info === "object") {
      if (info.username) tips.push(T("dashboard.status.account", { name: info.username }));
      if (info.vip || info.plan === "vip") tips.push(T("dashboard.status.plan", { plan: "VIP" }));
      else if (info.plan === "free") tips.push(T("dashboard.status.plan", { plan: T("dashboard.status.planFree") }));
      tips.push(...(META.dailyQuotaDetails?.(info) || []));
    }
    if (providerKey === "MOVIEPARADISE" && info && typeof info === "object") {
      if (info.username) tips.push(T("dashboard.status.account", { name: info.username }));
      if (info.vip || info.plan === "premium") tips.push(T("dashboard.status.plan", { plan: "Premium" }));
      else if (info.plan === "free") tips.push(T("dashboard.status.plan", { plan: T("dashboard.status.planFree") }));
      tips.push(...(META.movieParadiseQuotaDetails?.(info) || []));
    }
    if (providerKey === "BINGEBASE" && info && typeof info === "object") {
      if (info.username) tips.push(T("dashboard.status.account", { name: info.username }));
      if (info.vip || info.plan === "pro") tips.push(T("dashboard.status.plan", { plan: "PRO" }));
      else if (info.plan === "free") tips.push(T("dashboard.status.plan", { plan: T("dashboard.status.planFree") }));
      tips.push(...(META.dailyQuotaDetails?.(info) || []));
    }
    if (providerKey === "TRAKT" && info && typeof info === "object") {
      const limits = info.limits || {};
      const watchlist = limits.watchlist || {};
      const collection = limits.collection || {};
      tips.push(info.vip ? T("dashboard.status.vipAccount") : T("dashboard.status.freeAccount"));
      if (Number.isFinite(+watchlist.used) && Number.isFinite(+watchlist.item_count) && +watchlist.item_count > 0) {
        tips.push(T("dashboard.status.watchlistLimit", { used: watchlist.used, total: watchlist.item_count }));
      }
      if (Number.isFinite(+collection.used) && Number.isFinite(+collection.item_count) && +collection.item_count > 0) {
        tips.push(T("dashboard.status.collectionLimit", { used: collection.used, total: collection.item_count }));
      }
      if (info.last_limit_error?.feature && info.last_limit_error?.ts) {
        tips.push(T("dashboard.status.lastLimit", { feature: info.last_limit_error.feature, time: info.last_limit_error.ts }));
      }
    }
    el.title = tips.filter(Boolean).join(" · ");

    const labelState = stateText === "ok" ? TH("common.status.connected") : (stateText === "no" ? TH("common.status.notConnected") : TH("common.status.unknown"));
    el.innerHTML = `${tag}<span class="txt"><span class="dot ${stateText}"></span><span class="name">${providerName}</span><span class="state">· ${labelState}</span></span>`;
  }

  function renderConnectorStatus(providers, { stale = false } = {}) {
    const source = providers || {};
    STATUS_PROVIDERS.forEach((def) => {
      const info = pickCase(source, def.key);
      setBadge(def.badgeId, providerLabel(def.key), info ?? false, stale, def.key, info);
    });
  }

  function applyStatusSideEffects() {
    const opsCard = byId("ops-card");
    const onMain = opsCard ? !opsCard.classList.contains("hidden") : true;
    const logPanel = byId("log-panel");
    const layout = byId("layout");
    const statsCard = byId("stats-card");
    const statsVisible = !!(statsCard && !statsCard.classList.contains("hidden"));
    logPanel?.classList.toggle("hidden", !(state.appDebug && onMain));
    layout?.classList.toggle("full", onMain && !state.appDebug && !statsVisible);
  }

  function buildStatusUIState(statusPayload, providers) {
    return {
      can_run: !!statusPayload?.can_run,
      ...Object.fromEntries(STATUS_PROVIDERS.map((def) => [`${def.key.toLowerCase()}_connected`, !!providers?.[def.key]?.connected])),
    };
  }

  function extractProviderStatus(statusPayload) {
    const rawProviders = statusPayload?.providers || {};
    return Object.fromEntries(STATUS_PROVIDERS.map((def) => {
      const direct = pickCase(rawProviders, def.key);
      const legacy = def.legacy.map((field) => statusPayload?.[field]).find((value) => value !== undefined);
      return [def.key, normalizeProviderState(direct ?? legacy)];
    }));
  }

  let statusRequest = null;
  let statusScope = "";
  async function refreshStatus(force = false, verify = force) {
    if (authSetupPending()) return UI.status;
    const scope = pairsCacheScope();
    if (!force && statusRequest && statusScope === scope) return statusRequest;
    const now = Date.now();
    if (!force && statusScope === scope && state.lastStatusMs && (now - state.lastStatusMs) < STATUS_MIN_INTERVAL) return UI.status;
    statusScope = scope;
    const pending = (async () => {
      try {
        const [, payload] = await Promise.all([
          refreshPairedProviders(force ? 0 : 5000),
          typeof API.Status?.get === "function"
            ? API.Status.get(!!force, !!verify)
            : requestJSON(verify ? "/api/status?fresh=1" : "/api/status", {}, 15000),
        ]);
        if (scope !== pairsCacheScope()) return UI.status;
        state.lastStatusMs = Date.now();
        state.appDebug = !!payload?.debug;
        const providers = extractProviderStatus(payload);
        renderConnectorStatus(providers, { stale: false });
        saveStatusCache(providers);
        try {
          const configuredProviders = [...getConfiguredProviders()].filter((key) => Object.prototype.hasOwnProperty.call(providers, key));
          const detail = { payload, providers, configuredProviders };
          window.__CW_PROVIDER_STATUS__ = detail;
          document.dispatchEvent(new CustomEvent("cw-status-updated", { detail }));
        } catch {}
        UI.status = buildStatusUIState(payload, providers);
        recomputeRunDisabled();
        applyStatusSideEffects();
        return UI.status;
      } catch (e) {
        if (String(e?.message || e || "").includes("auth setup pending")) return UI.status;
        console.warn("refreshStatus failed", e);
        return UI.status;
      }
    })();
    statusRequest = pending;
    try { return await pending; }
    finally { if (statusRequest === pending) statusRequest = null; }
  }

  async function manualRefreshStatus() {
    if (manualRefreshStatus._inFlight) return;
    manualRefreshStatus._inFlight = true;

    setRefreshBusy(true);

    try {
      await refreshPairedProviders(0);
      const cached = loadStatusCache();
      if (cached?.providers) {
        renderConnectorStatus(cached.providers, { stale: true });
      } else if (UI.status) {
        renderConnectorStatus(Object.fromEntries(STATUS_PROVIDERS.map((def) => [def.key, { connected: !!UI.status?.[`${def.key.toLowerCase()}_connected`] }])), { stale: true });
      }

      try {
        await refreshStatus(true);
      } catch (e) {
        console.warn("Manual status refresh timed out; showing cached", e);
        const fallback = loadStatusCache();
        if (fallback?.providers) renderConnectorStatus(fallback.providers, { stale: true });
        queueSafe(() => { refreshStatus(true); });
      }
    } catch (e) {
      console.warn("Manual status refresh failed", e);
    } finally {
      setRefreshBusy(false);
      manualRefreshStatus._inFlight = false;
    }
  }

  function bootstrapStatusFromCache() {
    try {
      const cached = loadStatusCache();
      if (cached?.providers) renderConnectorStatus(cached.providers, { stale: true });
    } catch {}
    queueSafe(() => refreshPairedProviders(0));
  }

  function toLocal(iso) {
    if (!iso) return "—";
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return (window.CW?.I18n || window.__cwI18n)?.date?.(date);
  }

  function computeRedirectURI() {
    return `${location.origin}/callback`;
  }

  function flashCopy(btn, ok, msg) {
    if (!btn) {
      if (!ok) (window.CW?.MobileUI?.notice || window.alert)(msg || T("common.copy.failed"));
      return;
    }
    const previous = btn.textContent;
    btn.disabled = true;
    btn.textContent = ok ? T("common.copy.copiedCheck") : (msg || T("common.copy.failed"));
    setTimeout(() => {
      btn.textContent = previous;
      btn.disabled = false;
    }, 1200);
  }

  function recomputeRunDisabled() {
    const running = !!state.busy || !!UI.summary?.running || !!(window.syncBar?.isRunning?.());
    const canRun = UI.status ? !!UI.status.can_run : true;
    const pending = running && (state.cancelPending || !!UI.summary?.cancel_requested);
    if (!running) state.cancelPending = false;
    const runButton = byId("run");
    if (runButton) {
      runButton.classList.toggle("loading", running);
      runButton.classList.toggle("is-cancel", running);
      runButton.setAttribute("aria-busy", String(running));
      const icon = runButton.querySelector(".cw-sync-action-icon");
      const label = runButton.querySelector(".label");
      if (icon) icon.textContent = running ? "cancel" : "sync";
      if (label) label.textContent = running ? (pending ? T("dashboard.sync.cancelling") : T("common.actions.cancel")) : T("dashboard.sync.run");
      runButton.title = running ? T("dashboard.sync.cancelRunning") : T("dashboard.sync.runTitle");
      runButton.disabled = running ? pending : !canRun;
      if (window.syncBar?.isWaiting?.() || (window.syncBar?.isRunBusy?.() && !window.syncBar?.isRunning?.())) {
        runButton.disabled = true;
        if (label) label.textContent = window.syncBar?.isWaiting?.() ? T("dashboard.sync.waiting") : T("dashboard.sync.run");
        runButton.title = window.syncBar?.isWaiting?.() ? T("dashboard.sync.waitingPairs") : T("dashboard.sync.alreadyRunning");
      }
    }
    byId("cw-sync-split")?.classList.toggle("running", running);
    byId("cw-sync-split")?.classList.toggle("cancelling", pending);
    const menuButton = byId("run-menu");
    if (menuButton) menuButton.disabled = running || !canRun;
    if ((running || !canRun) && !byId("cw-sync-menu")?.classList.contains("hidden")) {
      try { cwCloseSyncMenu(); } catch {}
    }
  }

  window.setTimeline = function setTimeline(timeline) {
    if (window.UX?.updateTimeline) window.UX.updateTimeline(timeline || {});
    else window.dispatchEvent(new CustomEvent("ux:timeline", { detail: timeline || {} }));
  };

  function setSyncHeader(status, msg) {
    const icon = byId("sync-icon");
    if (icon) {
      icon.classList.remove("sync-ok", "sync-warn", "sync-bad");
      icon.classList.add(status);
    }
    setText("sync-status-text", msg);
  }

  function relTimeFromEpoch(epoch) {
    if (!epoch) return "";
    const ageSec = Math.max(1, Math.floor((Date.now() / 1000) - epoch));
    const units = [["y", 31536000], ["mo", 2592000], ["d", 86400], ["h", 3600], ["m", 60], ["s", 1]];
    for (const [label, span] of units) {
      if (ageSec >= span) return `${Math.floor(ageSec / span)}${label} ago`;
    }
    return "just now";
  }

  document.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape") {
      try { window.closeAbout?.(); } catch {}
    }
  });

  function enforceMainLayout() {
    const layout = byId("layout");
    if (!layout) return;
    layout.classList.remove("single", "full");
    byId("stats-card")?.classList.remove("hidden");
  }

  async function hardRefreshMain() {
    if (authSetupPending()) return;
    mainRefreshStarted = true;
    enforceMainLayout();
    if (!window.esSum) queueSafe(() => window.openSummaryStream?.());
    if (!window.esLogs) queueSafe(() => window.openLogStream?.());

    const pending = [
      refreshStatus(false),
      Promise.resolve(window.updatePreviewVisibility?.()),
      Promise.resolve(typeof window.Insights?.refreshInsightsFastThenFull === "function"
        ? window.Insights.refreshInsightsFastThenFull()
        : window.refreshInsights?.()),
    ];

    if (typeof window.refreshSchedulingBanner === "function") {
      window.refreshSchedulingBanner();
    } else {
      window.addEventListener("sched-banner-ready", () => {
        try { window.refreshSchedulingBanner?.(); } catch {}
      }, { once: true });
    }
    await Promise.allSettled(pending);
  }

  function setTabHeaderState(tab) {
    ["main", "snapshots", "capture_compare", "playlists", "editor", "analyzer", "events", "logs", "import_export", "maintenance", "backups", "downloads", "settings"].forEach((name) => {
      byId(`tab-${name}`)?.classList.toggle("active", name === tab || (name === "snapshots" && tab === "capture_compare"));
    });
    byId("tab-tools")?.classList.toggle("active", ["events", "logs", "editor", "analyzer", "import_export", "maintenance", "backups", "downloads"].includes(tab));
  }

  function setPageVisibility(tab) {
    byId("ops-card")?.classList.toggle("hidden", tab !== "main");
    byId("stats-card")?.classList.toggle("hidden", tab !== "main");
    if (tab !== "main") byId("placeholder-card")?.classList.add("hidden");

    byId("page-snapshots")?.classList.toggle("hidden", tab !== "snapshots");
    byId("page-capture_compare")?.classList.toggle("hidden", tab !== "capture_compare");
    byId("page-playlists")?.classList.toggle("hidden", tab !== "playlists");
    byId("page-editor")?.classList.toggle("hidden", tab !== "editor");
    byId("page-analyzer")?.classList.toggle("hidden", tab !== "analyzer");
    byId("page-maintenance")?.classList.toggle("hidden", tab !== "maintenance");
    byId("page-backups")?.classList.toggle("hidden", tab !== "backups");
    byId("page-downloads")?.classList.toggle("hidden", tab !== "downloads");
    byId("page-events")?.classList.toggle("hidden", tab !== "events");
    byId("page-logs")?.classList.toggle("hidden", tab !== "logs");
    byId("page-import_export")?.classList.toggle("hidden", tab !== "import_export");
    byId("page-interactive_sync")?.classList.toggle("hidden", tab !== "interactive_sync");
    byId("page-settings")?.classList.toggle("hidden", tab !== "settings");

    delete document.documentElement.dataset.cwInitialTab;
    document.documentElement.dataset.tab = tab;
    if (document.body) document.body.dataset.tab = tab;
  }

  async function ensurePageModule(key, src, namespace, extra = {}) {
    return CW.PageLoader?.ensure?.({ key, src, namespace, ...extra });
  }

  async function hydrateSettingsPage() {
    try {
      await ensurePageModule("settings-insight", "/assets/js/settings-insight.js", "SettingsInsight");
    } catch (e) {
      console.warn("Settings insight load failed:", e);
    }
    await pageScriptsReady;
    try { await window.loadConfig?.(); } catch {}
    try { await window.ensureProvidersPaneReady?.(); } catch {}

    if (typeof window.loadScheduling === "function") {
      await window.loadScheduling();
    } else {
      window.addEventListener("sched-banner-ready", () => {
        try { window.loadScheduling?.(); } catch {}
      }, { once: true });
    }

    try {
      ensureScrobbler();
      setTimeout(ensureScrobbler, 200);
    } catch {}
  }

  async function showTab(name) {
    if (routeSegment(name) === "tracker") return void window.location.assign(trackerHubUrl("#tracker"));
    let tab = allowedRouteTab(name);
    const auth = window.CW?.AuthState?.read?.();
    const managed = auth ? auth.isManaged : document.documentElement.dataset.cwRole === "user";
    if (managed) {
      const perms = auth?.permissions || {};
      const dashboardAllowed = perms.dashboard !== false;
      const writeAllowed = perms.write === true;
      if (!(tab === "main" && dashboardAllowed) && !(["snapshots", "capture_compare", "playlists", "editor", "analyzer", "events", "logs", "import_export"].includes(tab) && writeAllowed) && !(tab === "settings" && writeAllowed && byId(`page-${tab}`))) tab = allowedRouteTab(tab);
    }
    if (state.currentTab !== tab && window.CW?.MobileUI?.mobile()) await window.CW.MobileUI.beforeNavigate();
    writeRouteHash(tab);

    if (state.currentTab === tab && !(tab === "editor" && byId("page-editor")?.querySelector("[data-editor-load-error]"))) {
      if (tab === "interactive_sync") window.InteractiveSync?.refresh?.();
      if (tab === "backups") await window.BackupsPage?.mount?.(byId("page-backups"));
      if (tab === "downloads") await window.DownloadsPage?.mount?.(byId("page-downloads"));
      if (tab === "maintenance") await window.MaintenancePage?.mount?.(byId("page-maintenance"));
      if (tab === "capture_compare") await window.CaptureComparePage?.mount?.(byId("page-capture_compare"));
      if (tab === "events") await window.EventsPage?.mount?.(byId("page-events"));
      if (tab === "logs") await window.LogsPage?.mount?.(byId("page-logs"));
      if (tab === "settings") {
        const pane = normalizeSettingsPane(window.__cwSettingsPane || readRouteHash().pane || "overview");
        window.__cwSettingsPane = pane;
        setTimeout(() => window.cwSettingsSelect?.(pane), 0);
      }
      return;
    }

    const navSeq = ++state.navSeq;
    const previousTab = state.currentTab;
    const isCurrentNavigation = () => navSeq === state.navSeq;

    if (previousTab === "capture_compare") window.CaptureComparePage?.hide?.();
    if (previousTab === "events") window.EventsPage?.hide?.();
    if (previousTab === "backups") window.BackupsPage?.hide?.();
    if (previousTab === "logs") window.LogsPage?.hide?.();
    if (previousTab === "downloads") window.DownloadsPage?.hide?.();
    setTabHeaderState(tab);
    setPageVisibility(tab);
    document.dispatchEvent(new CustomEvent("tab-changed", { detail: { id: tab, tab } }));
    state.currentTab = tab;

    const layout = byId("layout");
    const logPanel = byId("log-panel");

    if (tab === "main") {
      enforceMainLayout();
      logPanel?.classList.remove("hidden");
      queueSafe(() => {
        if (isCurrentNavigation() && byId("det-log") && !window.esDet) {
          try { window.openDetailsLog?.(); } catch {}
        }
      });
      await hardRefreshMain();
      return;
    }

    layout?.classList.add("single");
    layout?.classList.remove("full");
    logPanel?.classList.add("hidden");

    if (tab === "snapshots") {
      try {
        await ensurePageModule("snapshots", "/assets/js/snapshots.js", "Snapshots", {
          refreshArgs: [true],
        });
      } catch (e) {
        console.warn("Snapshots load/refresh failed:", e);
      }
      if (!isCurrentNavigation()) return;
      return;
    }

    if (tab === "playlists") {
      try {
        await ensurePageModule("playlists", "/assets/js/playlists.js", "Playlists");
        window.Playlists?.mount?.(byId("page-playlists"));
      } catch (e) {
        console.warn("Playlists load/refresh failed:", e);
        const root = byId("page-playlists");
        if (root && !root.children.length) {
          root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.playlistsFailed") + '</div>';
        }
      }
      if (!isCurrentNavigation()) return;
      return;
    }

    if (tab === "interactive_sync") {
      await ensurePageModule("interactive-sync", "/assets/js/interactive-sync.js", "InteractiveSync");
      return;
    }

    if (tab === "backups") {
      try {
        await ensurePageModule("backups", "/assets/helpers/backups.js", "BackupsPage");
        if (!isCurrentNavigation()) return;
        await window.BackupsPage.mount(byId("page-backups"));
      } catch (error) {
        if (!isCurrentNavigation()) return;
        const root = byId("page-backups");
        if (root) root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.backupsFailed") + '</div>';
        console.error("Backup & Restore failed to load", error);
      }
      return;
    }

    if (tab === "maintenance") {
      try {
        const root = byId("page-maintenance");
        if (root && !root.querySelector(".cw-maint")) root.innerHTML = '<div class="cw-page-loading" role="status">' + TH("dashboard.pages.maintenanceLoading") + '</div>';
        await ensurePageModule("maintenance", "/assets/js/maintenance/index.js", "MaintenancePage");
        if (!isCurrentNavigation()) return;
        await window.MaintenancePage.mount(root);
      } catch (error) {
        if (!isCurrentNavigation()) return;
        const root = byId("page-maintenance");
        if (root) root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.maintenanceFailed") + '</div>';
        console.error("Maintenance tools failed to load", error);
      }
      return;
    }

    if (tab === "downloads") {
      try {
        await ensurePageModule("downloads", "/assets/js/downloads/index.js", "DownloadsPage");
        if (!isCurrentNavigation()) return;
        await window.DownloadsPage.mount(byId("page-downloads"));
      } catch (error) {
        if (!isCurrentNavigation()) return;
        window.DownloadsPage?.unmount?.();
        const root = byId("page-downloads");
        if (root) root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.downloadsFailed") + '</div>';
        console.error("Downloads failed to load", error);
      }
      return;
    }

    if (tab === "import_export") {
      try {
        await ensurePageModule("import-export", "/assets/js/import-export/index.js", "ImportExport");
        if (!isCurrentNavigation()) return;
        await window.ImportExport.mount(byId("page-import_export"));
      } catch (error) {
        if (!isCurrentNavigation()) return;
        window.ImportExport?.unmount?.();
        const root = byId("page-import_export");
        if (root) root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.importExportFailed") + '</div>';
        console.error("Import / Export failed to load", error);
      }
      return;
    }

    if (tab === "logs") {
      try {
        await ensurePageModule("logs", "/assets/js/logs.js", "LogsPage");
        if (!isCurrentNavigation()) return;
        await window.LogsPage.mount(byId("page-logs"));
      } catch (error) {
        if (!isCurrentNavigation()) return;
        window.LogsPage?.unmount?.();
        const root = byId("page-logs");
        if (root) root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.logsFailed") + '</div>';
      }
      return;
    }

    if (tab === "capture_compare") {
      try {
        const root = byId("page-capture_compare");
        if (root && !root.children.length) root.innerHTML = '<div class="cw-page-loading" role="status">' + TH("dashboard.pages.compareLoading") + '</div>';
        await ensurePageModule("capture-compare", "/assets/js/capture-compare/index.js", "CaptureComparePage");
        if (!isCurrentNavigation()) return;
        await window.CaptureComparePage.mount(root);
      } catch (error) {
        if (!isCurrentNavigation()) return;
        window.CaptureComparePage?.unmount?.();
        const root = byId("page-capture_compare");
        if (root) root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.compareFailed") + ' <a href="#snapshots">' + TH("dashboard.pages.backToCaptures") + '</a></div>';
        console.error("Capture Compare failed to load", error);
      }
      return;
    }

    if (tab === "events") {
      try {
        const root = byId("page-events");
        if (root && !root.children.length) {
          root.innerHTML = '<div class="cw-page-loading" role="status">' + TH("dashboard.pages.eventsLoading") + '</div>';
        }
        await ensurePageModule("events", "/assets/js/events/page.js", "EventsPage");
        if (!isCurrentNavigation()) return;
        await window.EventsPage.mount(byId("page-events"));
      } catch (error) {
        if (!isCurrentNavigation()) return;
        window.EventsPage?.unmount?.();
        const root = byId("page-events");
        if (root) root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.eventsFailed") + '</div>';
        console.error("Events failed to load", error);
      }
      return;
    }

    if (tab === "analyzer") {
      try {
        await ensurePageModule("analyzer", "/assets/js/analyzer/index.js", "Analyzer");
        if (!isCurrentNavigation()) return;
        await window.Analyzer.mount(byId("page-analyzer"));
      } catch (error) {
        if (!isCurrentNavigation()) return;
        const root = byId("page-analyzer");
        window.Analyzer?.unmount?.();
        if (root) root.innerHTML = '<div class="cw-page-load-error">' + TH("dashboard.pages.analyzerFailed") + '</div>';
        console.error("Analyzer failed to load", error);
      }
      return;
    }

    if (tab === "editor") {
      const root = byId("page-editor");
      if (root && !root.querySelector(".cw-root")) {
        root.setAttribute("aria-busy", "true");
        root.innerHTML = `<div class="cw-root cw-editor-skeleton">
          <div class="cw-topline cw-page-hero cw-page-hero-editor" data-hero-icon="edit_note">
            <div class="cw-head-copy cw-page-hero-copy"><div class="cw-page-hero-kicker">${TH("navigation.pages.editorKicker")}</div><div class="cw-title-row"><div><div class="cw-title cw-page-hero-title">${TH("navigation.pages.editor")}</div><div class="cw-sub cw-page-hero-sub">${TH("library.editor.heroSub")}</div></div></div></div>
            <div class="cw-hub-summary cw-page-hero-actions"><div class="cw-hub-summary-metrics"><div class="cw-hub-records-stat"><strong role="status">${TH("library.editor.loading")}</strong><span>${TH("common.status.pleaseWait")}</span></div></div></div>
          </div>
          <div class="cw-wrap" aria-hidden="true"><div class="cw-main">
            <div class="cw-controls cw-page-toolbar"><span class="cw-skeleton-bar cw-skeleton-search"></span><span class="cw-skeleton-bar cw-skeleton-action"></span><span class="cw-skeleton-bar cw-skeleton-action"></span></div>
            <div class="cw-table-wrap cw-page-table"><div class="cw-skeleton-table-head"><span class="cw-skeleton-bar"></span></div>${'<div class="cw-skeleton-table-row"><span class="cw-skeleton-bar"></span><span class="cw-skeleton-bar"></span><span class="cw-skeleton-bar"></span></div>'.repeat(6)}</div>
          </div><aside class="cw-side"><div class="ins-card cw-skeleton-sidebar cw-page-panel">${'<div><span class="cw-skeleton-bar cw-skeleton-label"></span><span class="cw-skeleton-bar cw-skeleton-field"></span></div>'.repeat(5)}</div></aside></div>
        </div>`;
      }
      try {
        await Promise.all([
          ensurePageModule("editor-datetime", "/assets/js/editor/datetime.js", "CrossWatchEditorDateTime"),
          ensurePageModule("editor-search", "/assets/js/editor/search.js", "CrossWatchEditorSearch"),
          ensurePageModule("editor-rows", "/assets/js/editor/rows.js", "CrossWatchEditorRows"),
          ensurePageModule("editor-sources", "/assets/js/editor/sources.js", "CrossWatchEditorSources"),
          ensurePageModule("editor-importers", "/assets/js/editor/importers.js", "CrossWatchEditorImporters"),
          ensurePageModule("editor-persistence", "/assets/js/editor/persistence.js", "CrossWatchEditorPersistence"),
          ensurePageModule("editor-table", "/assets/js/editor/table.js", "CrossWatchEditorTable"),
          ensurePageModule("editor-chrome", "/assets/js/editor/chrome.js", "CrossWatchEditorChrome"),
          ensurePageModule("editor-row-editor", "/assets/js/editor/row-editor.js", "CrossWatchEditorRowEditor"),
          ensurePageModule("editor-table-controller", "/assets/js/editor/table-controller.js", "CrossWatchEditorTableController"),
          ensurePageModule("editor-file-utils", "/assets/js/editor/file-utils.js", "CrossWatchEditorFileUtils"),
          ensurePageModule("editor-load-controller", "/assets/js/editor/load-controller.js", "CrossWatchEditorLoadController"),
          ensurePageModule("editor-extra-editors", "/assets/js/editor/extra-editors.js", "CrossWatchEditorExtraEditors"),
          ensurePageModule("editor-metadata-replacer", "/assets/js/editor/metadata-replacer.js", "CrossWatchEditorMetadataReplacer"),
        ]);
        if (!isCurrentNavigation()) return;
        await ensurePageModule("editor", "/assets/js/editor.js", "Editor");
      } catch (e) {
        console.warn("Editor load failed:", e);
        if (!isCurrentNavigation()) return;
        if (root) {
          root.removeAttribute("aria-busy");
          root.innerHTML = `<div class="cw-editor-loading" data-editor-load-error><h1>${TH("navigation.pages.editor")}</h1><p role="alert">${TH("library.editor.loadFailed")}</p><button type="button" class="btn">${TH("common.actions.tryAgain")}</button></div>`;
          root.querySelector("button").addEventListener("click", () => showTab("editor"));
        }
      }
      if (!isCurrentNavigation()) return;
      return;
    }

    if (tab === "settings") {
      await hydrateSettingsPage();
      if (!isCurrentNavigation()) return;
      const pane = normalizeSettingsPane(window.__cwSettingsPane || readRouteHash().pane || "overview");
      window.__cwSettingsPane = pane;
      setTimeout(() => window.cwSettingsSelect?.(pane), 0);
      return;
    }
  }

  window.addEventListener("hashchange", () => {
    const hub = trackerHubUrl();
    if (hub) return void window.location.replace(hub);
    const route = readRouteHash();
    const tab = allowedRouteTab(route.tab);
    routeSyncing = true;
    try {
      if (tab === "settings") window.__cwSettingsPane = route.pane;
      Promise.resolve(showTab(tab)).catch(() => {});
      if (tab === "settings") setTimeout(() => window.cwSettingsSelect?.(route.pane), 0);
    } finally {
      routeSyncing = false;
      if (tab !== route.tab) writeRouteHash(tab);
    }
  });

  document.addEventListener("cw-settings-pane-changed", (ev) => {
    const currentTab = String(state.currentTab || document.documentElement?.dataset?.tab || document.body?.dataset?.tab || "main").toLowerCase();
    if (currentTab !== "settings") return;
    const pane = normalizeSettingsPane(ev?.detail?.pane || window.__cwSettingsPane || "overview");
    window.__cwSettingsPane = pane;
    writeRouteHash("settings", pane);
  });

  document.addEventListener("tab-changed", (ev) => {
    const tab = String(ev?.detail?.id || ev?.detail?.tab || "").toLowerCase();
    if (tab !== "main") return;
    enforceMainLayout();
    setTimeout(() => {
      try { window.openSummaryStream?.(); } catch {}
      try { window.openLogStream?.(); } catch {}
      try { window.UX?.refresh?.(); } catch {}
      try { recomputeRunDisabled(); } catch {}
    }, 0);
  });

  window.addEventListener("cw-auth-setup-pending", (ev) => {
    if (ev?.detail?.pending !== false) return;
    const tab = String(state.currentTab || document.documentElement?.dataset?.tab || document.body?.dataset?.tab || "main").toLowerCase();
    if (tab !== "main") return;
    queueSafe(() => {
      hardRefreshMain().catch(() => {});
    });
  });

  window.addEventListener("cw:overview-profile-changed", () => {
    try { window.CW?.Cache?.invalidate?.(["status"]); } catch {}
    queueSafe(() => { refreshStatus(true, false); });
    const current = normalizeRouteTab(state.currentTab || document.documentElement?.dataset?.tab || document.body?.dataset?.tab || "main");
    const tab = allowedRouteTab(current);
    if (tab !== current) Promise.resolve(showTab(tab)).catch(() => {});
  });

  window.addEventListener("sync-complete", () => {
    try { window.CW?.Cache?.invalidate?.(["status"]); } catch {}
    queueSafe(() => { refreshStatus(true, false); });
  });

  window.addEventListener("load", () => {
    if (mainRefreshStarted) return;
    if (authSetupPending()) return;
    const tab = String(state.currentTab || document.documentElement?.dataset?.tab || document.body?.dataset?.tab || "main").toLowerCase();
    if (tab !== "main") return;
    queueSafe(() => {
      if (!mainRefreshStarted) hardRefreshMain().catch(() => {});
    });
  }, { once: true });

  let scrobblerInit = false;
  function ensureScrobbler() {
    if (scrobblerInit) return;
    const mount = byId("scrobble-mount") || byId("scrobbler");
    if (!mount) return;

    const start = () => {
      if (scrobblerInit) return;
      let boot;
      if (window.Scrobbler?.init) boot = window.Scrobbler.init({ mountId: mount.id });
      else if (window.Scrobbler?.mount) boot = window.Scrobbler.mount(mount, window._cfgCache || {});
      else return;
      Promise.resolve(boot).catch((err) => console.warn("[scrobbler] init failed", err));
      scrobblerInit = true;
    };

    if (window.Scrobbler) {
      start();
      return;
    }

    let script = byId("scrobbler-js");
    if (!script) {
      script = document.createElement("script");
      script.id = "scrobbler-js";
      const version = encodeURIComponent(String(window.__cwAssetVersions?.["/assets/js/scrobbler.js"] || window.APP_VERSION || window.__CW_VERSION__ || ""));
      script.src = `/assets/js/scrobbler.js${version ? `?v=${version}` : ""}`;
      script.defer = true;
      script.onload = start;
      script.onerror = () => console.warn("[scrobbler] script failed to load");
      document.head.appendChild(script);
    } else {
      script.onload = start;
    }
  }

  document.addEventListener("cw-settings-pane-changed", (e) => {
    if (String(e?.detail?.pane || "").toLowerCase() !== "scrobbler") return;
    try { window.loadConfig?.(); } catch {}
    if (scrobblerInit) {
      try { Promise.resolve(window.Scrobbler?.refresh?.()).catch((err) => console.warn("[scrobbler] refresh failed", err)); } catch {}
      return;
    }
    try { ensureScrobbler(); setTimeout(ensureScrobbler, 200); } catch {}
  });

  function toggleSection(id) {
    byId(id)?.classList.toggle("open");
  }

  function setBusy(on) {
    state.busy = !!on;
    window.busy = !!on;
    recomputeRunDisabled();
  }

  function escapeHtml(value) {
    return String(value || "").replace(/[&<>"']/g, (ch) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    }[ch] || ch));
  }

  function providerLabel(key) {
    try {
      return CW.ProviderMeta?.label?.(key) || String(key || "").trim().toUpperCase() || "?";
    } catch {
      return String(key || "").trim().toUpperCase() || "?";
    }
  }

  function featureEnabled(value) {
    if (value === true) return true;
    if (!value || typeof value !== "object") return false;
    return !!(value.enable ?? value.enabled);
  }

  function pairCanRun(pair) {
    if (!pair || pair.enabled === false) return false;
    const features = pair.features || {};
    const keys = ["watchlist", "ratings", "history", "progress", "playlists", "collection"];
    if (!pair.features) return true;
    return keys.some((key) => featureEnabled(features[key]));
  }

  const SYNC_FEATURE_DOT_CLASSES = {
    watchlist: "wl",
    ratings: "rt",
    history: "hi",
    progress: "pr",
    playlists: "pl",
    collection: "co",
  };

  const SYNC_FEATURE_KEYS = {
    watchlist: "common.media.watchlist",
    ratings: "profile.ratings.title",
    history: "profile.history.title",
    progress: "profile.playback.title",
    playlists: "navigation.tabs.playlists",
    collection: "profile.collection.title",
  };


  function syncFeatureOrder() {
    return ["watchlist", "ratings", "history", "progress", "playlists", "collection"];
  }

  function syncFeatureLabel(key) {
    const k = String(key || "").trim().toLowerCase();
    return SYNC_FEATURE_KEYS[k] ? T(SYNC_FEATURE_KEYS[k]) : (k || "?");
  }

  function enabledPairFeatures(pair) {
    const features = pair?.features || {};
    return syncFeatureOrder().filter((key) => SYNC_FEATURE_DOT_CLASSES[key] && featureEnabled(features[key]));
  }

  function syncFeatureDotsHTML(pair) {
    const enabled = enabledPairFeatures(pair);
    if (!enabled.length) return "";
    const label = enabled.map(syncFeatureLabel).join(", ");
    const dots = enabled
      .map((key) => {
        const cls = SYNC_FEATURE_DOT_CLASSES[key];
        const name = syncFeatureLabel(key);
        const writes = syncFeatureWrites(pair.features[key]);
        const tip = writes ? `${name}: ${writes}` : `${name} enabled`;
        return `<span class="cw-sync-feature-dot ${cls}" title="${escapeHtml(tip)}" aria-hidden="true"></span>`;
      })
      .join("");
    return `<span class="cw-sync-menu-features" role="img" aria-label="${escapeHtml(label)}">${dots}</span>`;
  }

  function syncFeatureWrites(value) {
    if (!value || typeof value !== "object") return "";
    if (value.add && value.remove) return "adds and removes";
    if (value.add) return "adds only";
    return value.remove ? "removes only" : "";
  }

  function syncMenuInstanceLabel(provider, instance) {
    const id = String(instance || "default").trim() || "default";
    const label = String(META.instanceLabel?.(provider, id) || id).trim();
    if (id.toLowerCase() === "default") return label === "Default instance" || label === T("connections.defaultInstance") || label.toLowerCase() === "default" ? "" : label;
    if (label !== id) return label;
    const [parent, ...user] = id.split("~");
    if (user.length) {
      const name = syncUserNames[String(provider || "").toUpperCase()]?.[id] || user.join("~");
      const owner = syncMenuInstanceLabel(provider, parent);
      return owner ? `${owner} · ${name}` : name;
    }
    const numbered = id.match(/(?:^|[-_])P(\d+)$/i);
    return numbered ? `P${numbered[1].padStart(2, "0")}` : id;
  }

  let syncUserNames = {};
  let syncUserNamesLoad = null;

  function loadSyncUserNames() {
    syncUserNamesLoad ||= fetch("/api/sync-user-labels", { credentials: "same-origin", cache: "no-store" })
      .then((response) => (response.ok ? response.json() : {}))
      .catch(() => ({}))
      .then((names) => { syncUserNames = names || {}; });
    return syncUserNamesLoad;
  }

  function syncProfilePillHTML(provider, instance, label) {
    const brand = META.brandInfo?.(provider) || {};
    const name = brand.label || providerLabel(provider);
    const profile = label || syncMenuInstanceLabel(provider, instance) || T("common.labels.default");
    return `<span class="cw-sync-provider" style="--sync-brand:${escapeHtml(brand.tone?.solid || "var(--accent)")}" title="${escapeHtml(`${name} · ${profile}`)}">${brand.icon ? `<img src="${escapeHtml(brand.icon)}" width="16" height="16" alt="${escapeHtml(name)}">` : `<span class="cw-sync-provider-name">${escapeHtml(name)}</span>`}<span class="cw-sync-provider-name">${escapeHtml(profile)}</span></span>`;
  }

  function syncPairRouteHTML(pair) {
    const source = syncProfilePillHTML(pair?.source, pair?.source_instance, pair?.source_label);
    if (!pair?.target) return source;
    const two = String(pair.mode || "").trim().toLowerCase() === "two-way";
    return `${source}<span class="cw-route-arrow${two ? " is-two" : ""} cw-sync-menu-arrow" aria-hidden="true"></span>${syncProfilePillHTML(pair.target, pair.target_instance, pair.target_label)}`;
  }

  function syncProfileRouteHTML(pair) {
    return `<span class="cw-sync-pair-route">${syncPairRouteHTML(pair)}</span>`;
  }

  function syncPairOptionData(pair, { tags = [], menuTags = [] } = {}) {
    const features = Array.isArray(pair?.features)
      ? Object.fromEntries(pair.features.map((key) => [key, true]))
      : pair?.features;
    const tag = (text) => `<span class="cw-sync-pair-tag">${escapeHtml(text)}</span>`;
    const selectedHtml = `${syncProfileRouteHTML(pair)}${syncFeatureDotsHTML({ features })}${tags.map(tag).join("")}`;
    const order = pair?.order ? `<span class="cw-sync-pair-order">${escapeHtml(pair.order)}</span>` : "";
    return { html: `${order}${selectedHtml}${menuTags.map(tag).join("")}`, selectedHtml };
  }

  function pairTitle(pair) {
    const source = providerLabel(pair.source);
    const target = providerLabel(pair.target);
    const sourceInst = syncMenuInstanceLabel(pair.source, pair.source_instance);
    const targetInst = syncMenuInstanceLabel(pair.target, pair.target_instance);
    const sourceLabel = sourceInst ? `${source} · ${sourceInst}` : source;
    const targetLabel = targetInst ? `${target} · ${targetInst}` : target;
    const arrow = String(pair.mode || "").trim().toLowerCase() === "two-way" ? "↔" : "→";
    return `${sourceLabel} ${arrow} ${targetLabel}`;
  }

  function clampMenuToViewport(menu, margin = 10) {
    if (!menu?.getBoundingClientRect) return;
    menu.style.transform = "";
    const rect = menu.getBoundingClientRect();
    let dx = 0;
    if (rect.right > window.innerWidth - margin) dx -= rect.right - (window.innerWidth - margin);
    if (rect.left < margin) dx += margin - rect.left;
    if (dx) menu.style.transform = `translateX(${Math.round(dx)}px)`;
  }

  function portalMenuToBody(menu) {
    if (!menu) return;
    if (!window.__cwSyncMenuHome) window.__cwSyncMenuHome = { parent: menu.parentNode, next: menu.nextSibling };
    if (menu.parentNode !== document.body) document.body.appendChild(menu);
  }

  function restoreMenuHome(menu) {
    const home = window.__cwSyncMenuHome;
    if (!menu || !home?.parent || menu.parentNode === home.parent) return;
    if (home.next && home.next.parentNode === home.parent) home.parent.insertBefore(menu, home.next);
    else home.parent.appendChild(menu);
  }

  function positionSyncMenu(anchor, menu) {
    if (!anchor?.getBoundingClientRect || !menu) return;
    const rect = anchor.getBoundingClientRect();
    const gap = 10;
    const margin = 10;
    Object.assign(menu.style, {
      position: "fixed",
      left: "0px",
      top: "0px",
      right: "auto",
      bottom: "auto",
      transform: "",
      zIndex: "99999",
    });

    const width = Math.max(240, menu.offsetWidth || 0);
    const height = Math.max(120, menu.offsetHeight || 0);
    let left = rect.right - width;
    let top = rect.bottom + gap;
    if (left < margin) left = margin;
    if (left + width > window.innerWidth - margin) left = window.innerWidth - margin - width;
    if (top + height > window.innerHeight - margin) {
      const above = rect.top - gap - height;
      top = above >= margin ? above : Math.max(margin, window.innerHeight - margin - height);
    }
    menu.style.left = `${Math.round(left)}px`;
    menu.style.top = `${Math.round(top)}px`;
    clampMenuToViewport(menu, margin);
  }

  function removeSyncMenuListeners() {
    if (window.__cwSyncMenuOutside) {
      document.removeEventListener("mousedown", window.__cwSyncMenuOutside, true);
      window.__cwSyncMenuOutside = null;
    }
    if (window.__cwSyncMenuEsc) {
      document.removeEventListener("keydown", window.__cwSyncMenuEsc, true);
      window.__cwSyncMenuEsc = null;
    }
    if (window.__cwSyncMenuPos) {
      window.removeEventListener("resize", window.__cwSyncMenuPos, true);
      window.removeEventListener("scroll", window.__cwSyncMenuPos, true);
      window.__cwSyncMenuPos = null;
    }
  }

  function cwCloseSyncMenu() {
    const btn = byId("run-menu");
    const menu = byId("cw-sync-menu");
    if (!menu) return;
    menu.classList.add("hidden");
    Object.assign(menu.style, { transform: "", visibility: "", left: "", top: "", right: "", bottom: "", position: "", zIndex: "" });
    if (btn) btn.setAttribute("aria-expanded", "false");
    restoreMenuHome(menu);
    removeSyncMenuListeners();
  }

  function buildSyncMenuButton(label, onClick, extraClass = "") {
    const button = document.createElement("button");
    button.type = "button";
    button.className = `cw-menu-item${extraClass ? ` ${extraClass}` : ""}`;
    button.setAttribute("role", "menuitem");
    button.textContent = label;
    button.addEventListener("click", onClick);
    return button;
  }

  async function cwBuildSyncMenu() {
    const menu = byId("cw-sync-menu");
    if (!menu) return;
    menu.innerHTML = "";
    const syncAll = buildSyncMenuButton(T("dashboard.sync.syncAll"), () => {
      cwCloseSyncMenu();
      runSync();
    }, "cw-sync-menu-all");
    const syncIcon = document.createElement("span");
    syncIcon.className = "material-symbols-rounded";
    syncIcon.setAttribute("aria-hidden", "true");
    syncIcon.textContent = "sync";
    syncAll.prepend(syncIcon);
    menu.appendChild(syncAll);

    const auth = window.CW?.AuthState?.read?.();
    let pairs = await _getPairsFresh(auth?.isManaged === true);
    window.cx = window.cx || {};
    window.cx.pairs = Array.isArray(pairs) ? pairs : [];
    const profileId = String(auth?.profileId || document.documentElement?.dataset?.cwProfileId || "").trim();
    if (auth?.isManaged === true) {
      pairs = (Array.isArray(pairs) ? pairs : []).filter((pair) => String(pair?.profile_id || "").trim() === profileId);
    }
    const runnable = (Array.isArray(pairs) ? pairs : []).filter(pairCanRun);
    if (!runnable.length) {
      const empty = document.createElement("div");
      empty.className = "cw-sync-menu-empty";
      empty.textContent = T("dashboard.sync.noEnabledPairs");
      menu.appendChild(empty);
      return;
    }

    runnable.forEach((pair) => {
      const row = document.createElement("div");
      row.className = "cw-sync-menu-row";
      row.setAttribute("role", "none");
      const button = document.createElement("button");
      const mode = String(pair.mode || "").toLowerCase();
      const modeLabel = mode === "two-way" ? "two-way" : (mode === "one-way" ? "one-way" : "");
      button.type = "button";
      button.className = "cw-menu-item";
      button.setAttribute("role", "menuitem");
      button.setAttribute("aria-label", T("dashboard.sync.pairLabel", { pair: pairTitle(pair) }));
      button.innerHTML = `<span class="cw-sync-menu-main"><span class="cw-sync-menu-title">${syncPairRouteHTML(pair)}</span>${syncFeatureDotsHTML(pair)}</span>${modeLabel ? `<span class="cw-sync-menu-meta">${escapeHtml(modeLabel)}</span>` : ""}`;
      button.addEventListener("click", () => {
        cwCloseSyncMenu();
        runSync({ pair_id: String(pair.id || "").trim() });
      });
      const review = buildSyncMenuButton("", () => {
        cwCloseSyncMenu();
        location.hash = `interactive_sync?pair=${encodeURIComponent(String(pair.id || "").trim())}`;
      });
      review.className = "cw-sync-menu-review";
      review.title = T("navigation.pages.interactiveSync");
      review.setAttribute("aria-label", T("dashboard.sync.interactivePairLabel", { pair: pairTitle(pair) }));
      review.innerHTML = '<span class="material-symbols-rounded" aria-hidden="true">fact_check</span>';
      row.append(button, review);
      menu.appendChild(row);
    });
  }

  async function cwToggleSyncMenu(ev) {
    try { ev?.preventDefault?.(); ev?.stopPropagation?.(); } catch {}
    const btn = byId("run-menu");
    const menu = byId("cw-sync-menu");
    if (!btn || !menu) return;
    if (!menu.classList.contains("hidden")) {
      cwCloseSyncMenu();
      return;
    }

    await cwBuildSyncMenu();
    portalMenuToBody(menu);
    menu.style.visibility = "hidden";
    menu.classList.remove("hidden");
    raf(() => {
      positionSyncMenu(btn, menu);
      menu.style.visibility = "";
    });
    btn.setAttribute("aria-expanded", "true");

    window.__cwSyncMenuPos = () => {
      const liveMenu = byId("cw-sync-menu");
      const liveBtn = byId("run-menu");
      if (!liveMenu || !liveBtn || liveMenu.classList.contains("hidden")) return;
      positionSyncMenu(liveBtn, liveMenu);
    };
    window.__cwSyncMenuOutside = (event) => {
      const target = event?.target;
      const liveBtn = byId("run-menu");
      if (!target || liveBtn?.contains?.(target) || menu.contains(target)) return;
      cwCloseSyncMenu();
    };
    window.__cwSyncMenuEsc = (event) => {
      if (event?.key === "Escape") cwCloseSyncMenu();
    };

    window.addEventListener("resize", window.__cwSyncMenuPos, true);
    window.addEventListener("scroll", window.__cwSyncMenuPos, true);
    document.addEventListener("mousedown", window.__cwSyncMenuOutside, true);
    document.addEventListener("keydown", window.__cwSyncMenuEsc, true);
  }

  function resetSyncButtons(pairId) {
    [byId("run"), byId("run-menu")].forEach((button) => {
      if (!button) return;
      button.removeAttribute("disabled");
      button.setAttribute("aria-busy", "false");
      button.classList.remove("glass");
      button.title = button.id === "run"
        ? (pairId ? T("dashboard.sync.runSingle") : T("dashboard.sync.runTitle"))
        : T("dashboard.sync.options");
    });
    try { window.syncBar?.reset?.(); } catch {}
  }

  function clearDetailsLogBeforeRun() {
    try { window.resetDetailsSyncLog?.(); } catch {}
    const details = byId("details");
    const isVisible = !!(details && !details.classList.contains("hidden"));
    if (!isVisible) {
      try { window.closeDetailsLog?.(); } catch {}
      return;
    }
    if (!window.esDet) {
      try { window.openDetailsLog?.(); } catch {}
    }
  }

  async function runSync(opts) {
    if (!!UI.summary?.running || window.syncBar?.isRunning?.()) {
      if (opts?.startOnly) return { ok: false, error: T("dashboard.sync.alreadyRunningShort") };
      return cancelSync();
    }
    if (state.busy) return { ok: false, error: T("dashboard.sync.busy") };
    try { cwCloseSyncMenu(); } catch {}

    let pairId = "";
    if (typeof opts === "string") pairId = opts;
    else if (opts && typeof opts === "object") pairId = String(opts.pair_id || opts.pairId || opts.id || "");
    pairId = pairId.trim();

    setBusy(true);
    try {
      window.UX?.updateTimeline?.({ start: true, pre: false, post: false, done: false });
      window.UX?.updateProgress?.({ pct: 0 });
    } catch {}

    clearDetailsLogBeforeRun();

    try {
      const init = { method: "POST" };
      if (pairId) {
        init.headers = { "Content-Type": "application/json" };
        init.body = JSON.stringify({ pair_id: pairId });
      }

      const response = await fetch("/api/run", init);
      let payload = null;
      try { payload = await response.json(); } catch {}

      if (!response.ok || !payload || payload.ok !== true) {
        setSyncHeader("sync-bad", `${T("dashboard.sync.failedStart")}${payload?.error ? ` – ${payload.error}` : ""}`);
        resetSyncButtons(pairId);
        window.UX?.updateTimeline?.({ start: false, pre: false, post: false, done: false });
        return { ...payload, ok: false, error: payload?.error || payload?.message || T("dashboard.sync.startFailed") };
      }

      if (payload.skipped) {
        const message = payload.skipped === "no_pairs_configured"
          ? T("dashboard.sync.noPairsSkipped")
          : T("dashboard.sync.skipped", { reason: payload.skipped });
        setSyncHeader("sync-warn", message);
        resetSyncButtons(pairId);
        window.UX?.updateTimeline?.({ start: false, pre: false, post: false, done: false });
        return payload;
      }
      return payload;
    } catch {
      setSyncHeader("sync-bad", T("dashboard.sync.serverUnreachable"));
      resetSyncButtons(pairId);
      window.UX?.updateTimeline?.({ start: false, pre: false, post: false, done: false });
      return { ok: false, error: T("dashboard.sync.serverUnreachable") };
    } finally {
      setBusy(false);
      recomputeRunDisabled();
      if (AUTO_STATUS) queueSafe(() => refreshStatus(false));
    }
  }

  async function cancelSync() {
    if (state.cancelPending) return;
    state.cancelPending = true;
    recomputeRunDisabled();
    try {
      const response = await fetch("/api/run/cancel", { method: "POST", cache: "no-store" });
      const payload = await response.json().catch(() => null);
      if (!response.ok || payload?.ok !== true) {
        state.cancelPending = false;
        setSyncHeader("sync-warn", payload?.error ? T("dashboard.sync.cancelFailedReason", { reason: payload.error }) : T("dashboard.sync.cancelFailed"));
      } else {
        setSyncHeader("sync-warn", T("dashboard.sync.cancellingBatch"));
      }
    } catch {
      state.cancelPending = false;
      setSyncHeader("sync-bad", T("dashboard.sync.serverUnreachable"));
    } finally {
      recomputeRunDisabled();
    }
  }

  function setStatsExpanded(expanded) {
    const card = byId("stats-card");
    if (!card) return;
    card.classList.toggle("collapsed", !expanded);
    card.classList.toggle("expanded", !!expanded);
    if (expanded) {
      try { refreshInsights(); } catch {}
    }
  }

  function isElementOpen(el) {
    if (!el) return false;
    if (el.classList?.contains("open") || el.classList?.contains("expanded") || el.classList?.contains("show")) return true;
    const style = window.getComputedStyle(el);
    return !(style.display === "none" || style.visibility === "hidden" || el.offsetHeight === 0);
  }

  function findDetailsButton() {
    return byId("btn-details")
      || document.querySelector('[data-action="details"], .btn-details')
      || Array.from(document.querySelectorAll("button")).find((btn) => String(btn.textContent || "").trim().toLowerCase() === "view details");
  }

  function findDetailsPanel() {
    return byId("sync-output") || byId("details") || document.querySelector('#sync-log, .sync-output, [data-pane="details"]');
  }

  function wireDetailsToStats() {
    const panel = findDetailsPanel();
    const btn = findDetailsButton();
    setStatsExpanded(isElementOpen(panel));
    btn?.addEventListener("click", () => setTimeout(() => setStatsExpanded(isElementOpen(panel)), 50));
    (byId("btn-sync") || document.querySelector('[data-action="sync"], .btn-sync'))?.addEventListener("click", () => setStatsExpanded(false));
  }

  async function refreshInsights() {
    return window.Insights?.refreshInsights?.apply(this, arguments);
  }

  async function refreshStats(force = false) {
    if (window.Insights?.refreshStats) return window.Insights.refreshStats(force);
    return null;
  }

  function _initStatsTooltip() {
    const chart = byId("stats-chart");
    const tip = byId("stats-tip");
    if (!chart || !tip) return;

    [
      [document.querySelector(".bar.week"), T("dashboard.stats.lastWeek"), "added"],
      [document.querySelector(".bar.month"), T("dashboard.stats.lastMonth"), "added"],
      [document.querySelector(".bar.now"), T("dashboard.stats.now"), "items"],
    ].forEach(([el, label, unit]) => {
      if (!el) return;
      const show = (x, y) => {
        tip.textContent = T(unit === "added" ? "dashboard.stats.tipAdded" : "dashboard.stats.tipItems", { label, count: Number(el.dataset.v || 0) });
        tip.style.left = `${x}px`;
        tip.style.top = `${y}px`;
        tip.hidden = false;
        tip.classList.add("show");
      };
      el.addEventListener("mousemove", (ev) => {
        const rect = chart.getBoundingClientRect();
        show(ev.clientX - rect.left, ev.clientY - rect.top);
      });
      el.addEventListener("mouseleave", () => {
        tip.hidden = true;
        tip.classList.remove("show");
      });
      el.addEventListener("touchstart", (ev) => {
        const touch = ev.touches?.[0];
        if (!touch) return;
        const rect = chart.getBoundingClientRect();
        show(touch.clientX - rect.left, touch.clientY - rect.top);
      }, { passive: true });
      el.addEventListener("touchend", () => {
        tip.hidden = true;
        tip.classList.remove("show");
      }, { passive: true });
    });
  }

  async function checkForUpdate() {
    if (document.documentElement?.dataset?.cwRole === "user") return null;
    try {
      const payload = await requestJSON("/api/update", {}, 15000);
      const current = String(payload.current_version ?? payload.current ?? "0.0.0").trim();
      const latestValue = payload.latest_version ?? payload.latest;
      const latest = latestValue ? String(latestValue).trim() : null;
      const url = payload.html_url || payload.url || "https://github.com/cenodude/CrossWatch/releases";
      const hasUpdate = !!payload.update_available;
      const updateDetail = { current, latest, url, available: hasUpdate, known: true };
      window.__CW_UPDATE_STATUS__ = updateDetail;
      try { document.dispatchEvent(new CustomEvent("cw-update-status", { detail: updateDetail })); } catch {}

      const versionEl = byId("app-version");
      if (versionEl) versionEl.textContent = T("dashboard.update.version", { version: current });

      const badge = byId("st-update");
      if (badge) {
        if (hasUpdate && latest) {
          const changed = latest !== (badge.dataset.lastLatest || "");
          badge.classList.add("badge", "upd");
          badge.innerHTML = `<a href="${url}" target="_blank" rel="noopener" title="${TH("dashboard.update.openRelease")}">${TH("dashboard.update.latestAvailable", { version: latest })}</a>`;
          badge.classList.remove("hidden");
          if (changed) {
            badge.dataset.lastLatest = latest;
            badge.classList.remove("reveal");
            void badge.offsetWidth;
            badge.classList.add("reveal");
          }
        } else {
          badge.classList.add("hidden");
          badge.classList.remove("reveal");
          badge.textContent = "";
          badge.removeAttribute("aria-label");
          delete badge.dataset.lastLatest;
        }
      }

      return updateDetail;
    } catch (err) {
      const updateDetail = { current: String(window.CW_CURRENT_VERSION || ""), latest: null, url: "", available: false, known: true, unavailable: true };
      window.__CW_UPDATE_STATUS__ = updateDetail;
      try { document.dispatchEvent(new CustomEvent("cw-update-status", { detail: updateDetail })); } catch {}
      console.debug("Version check failed:", err);
      return null;
    }
  }

  (function initUpdateChecks() {
    if (window.__cwUpdateInitDone) return;
    window.__cwUpdateInitDone = true;
    let retryTimer = null;
    const run = async () => {
      try {
        if (document.documentElement?.dataset?.cwRole === "user") return;
        if (window.__cwAuthBootstrapPromise) {
          try { await window.__cwAuthBootstrapPromise; } catch {}
        }
        if (authSetupPending()) return;
        const result = await checkForUpdate();
        if (result) {
          if (retryTimer) clearTimeout(retryTimer);
          retryTimer = null;
        } else if (!retryTimer) {
          retryTimer = setTimeout(() => {
            retryTimer = null;
            run();
          }, UPDATE_CHECK_RETRY_MS);
        }
      } catch (e) {
        console.debug("checkForUpdate failed:", e);
      }
    };
    onReady(run);
    setInterval(run, UPDATE_CHECK_INTERVAL_MS);
    window.addEventListener("auth-changed", run);
  })();

  function renderSummaryCore(summary) {
    state.currentSummary = summary;
    UI.summary = summary;

    const chips = {
      "chip-plex": summary.plex_post ?? summary.plex_pre,
      "chip-simkl": summary.simkl_post ?? summary.simkl_pre,
      "chip-dur": summary.duration_sec != null ? `${summary.duration_sec}s` : "–",
      "chip-exit": summary.exit_code != null ? String(summary.exit_code) : "–",
    };
    Object.entries(chips).forEach(([id, value]) => setText(id, value ?? "–"));

    if (summary.running) setSyncHeader("sync-warn", summary.cancel_requested ? T("dashboard.sync.cancelling") : T("dashboard.sync.running"));
    else if (summary.cancelled) setSyncHeader("sync-warn", T("dashboard.sync.cancelledPartial"));
    else if (summary.exit_code === 0) setSyncHeader("sync-ok", String(summary.result || "").toUpperCase() === "EQUAL" ? `${T("dashboard.sync.inSync")} ` : `${T("dashboard.sync.synced")} `);
    else if (summary.exit_code != null) setSyncHeader("sync-bad", `${T("dashboard.sync.attention")} ⚠️`);
    else setSyncHeader("sync-warn", T("dashboard.sync.idleHint"));

    setText("det-cmd", summary.cmd || "–");
    setText("det-ver", summary.version || "–");
    setText("det-start", toLocal(summary.started_at));
    setText("det-finish", toLocal(summary.finished_at));
    recomputeRunDisabled();
  }

  const previousRenderSummary = window.renderSummary;
  function renderSummary(summary) {
    try { previousRenderSummary?.(summary); } catch {}
    try { renderSummaryCore(summary); } catch {}
    try { refreshStats(false); } catch {}
  }
  window.renderSummary = renderSummary;

  async function copySummary(btn) {
    const summary = state.currentSummary || UI.summary;
    if (!summary) {
      flashCopy(btn, false, T("dashboard.details.noSummary"));
      return false;
    }

    const lines = [
      T("dashboard.details.copy.status", { value: readText("sync-status-text", "—") }),
      T("dashboard.details.copy.command", { value: summary.cmd || "—" }),
      T("dashboard.details.copy.version", { value: summary.version || "—" }),
      T("dashboard.details.copy.started", { value: toLocal(summary.started_at) }),
      T("dashboard.details.copy.finished", { value: toLocal(summary.finished_at) }),
      T("dashboard.details.copy.duration", { value: summary.duration_sec != null ? `${summary.duration_sec}s` : "—" }),
      T("dashboard.details.copy.exit", { value: summary.exit_code != null ? String(summary.exit_code) : "—" }),
    ];

    const ok = (await window.cwCopyText?.(lines.join("\n"))) === true;
    flashCopy(btn, ok);
    return ok;
  }

  function setRefreshBusy(busy) {
    document.querySelectorAll('#btn-status-refresh').forEach(btn => {
      btn.disabled = !!busy;
      btn.classList.toggle("loading", !!busy);
      btn.setAttribute("aria-busy", String(!!busy));
      btn.setAttribute("aria-label", busy ? T("dashboard.status.checking") : T("dashboard.status.refresh"));
      btn.title = busy ? T("dashboard.status.checkingEllipsis") : T("dashboard.status.recheck");
    });
    byId("conn-badges")?.setAttribute("aria-busy", String(!!busy));
    document.querySelectorAll('.cw-sync-refresh-status').forEach(label => { label.hidden = !busy; });
  }

  window.openAbout = window.openAbout || (async (props = {}) => {
    const v = encodeURIComponent(String(window.__CW_VERSION__ || window.CW_ASSET_VERSION || Date.now()));
    const mod = await import(`/assets/js/modals/about.js?v=${v}`);
    return mod.openAboutModal?.(props);
  });
  window.cxEnsureCfgModal = window.cxEnsureCfgModal || function () {};
  window.wireSecretTouch = window.wireSecretTouch || function wireSecretTouch(id) {
    const el = byId(id);
    if (!el || el.__wiredTouch) return;
    el.addEventListener("input", () => {
      el.dataset.touched = "1";
      el.dataset.masked = "0";
    });
    el.__wiredTouch = true;
  };

  window.maskSecret = function maskSecret(elOrId) {
    const el = typeof elOrId === "string" ? byId(elOrId) : elOrId;
    if (!el) return;
    el.dataset.masked = "0";
    el.dataset.loaded = "1";
    el.dataset.touched = "";
    el.dataset.clear = "";
  };


  function normalizePairPayload(data, editingId = "") {
    const src = String(data?.source || "").trim();
    const dst = String(data?.target || "").trim();
    const mode = String(data?.mode || "one-way").toLowerCase() === "two-way" ? "two-way" : "one-way";
    const enabled = data?.enabled !== false;
    const features = data?.features || {};
    const basic = (value) => ({ enable: !!value?.enable, add: !!value?.add, remove: !!value?.remove });

    return {
      id: String(editingId || data?.id || "").trim() || undefined,
      source: src,
      target: dst,
      enabled,
      mode,
      features: {
        watchlist: basic(features.watchlist),
        ratings: {
          ...basic(features.ratings),
          types: Array.isArray(features.ratings?.types) ? features.ratings.types : undefined,
          mode: features.ratings?.mode,
          from_date: features.ratings?.from_date,
        },
        history: basic(features.history),
        playlists: basic(features.playlists),
        collection: basic(features.collection),
      },
    };
  }

  function renderConnectionsSafe() {
    try { window.renderConnections?.(); } catch {}
  }

  async function loadPairs(force = false) {
    try {
      const list = await _getPairsFresh(!!force);
      window.cx = window.cx || {};
      window.cx.pairs = Array.isArray(list) ? list : [];
      document.dispatchEvent(new Event("cw:sync-data-changed"));
      renderConnectionsSafe();
      return window.cx.pairs;
    } catch (e) {
      console.warn("[cx] loadPairs failed", e);
      return [];
    }
  }

  async function deletePair(id) {
    if (!id) return false;
    try {
      if (typeof API.Pairs?.delete === "function") await API.Pairs.delete(id);
      else {
        const res = await fetch(`/api/pairs/${encodeURIComponent(id)}`, { method: "DELETE" });
        if (res.status === 409) {
          const data = await res.json().catch(() => null);
          (window.CW?.MobileUI?.notice || window.alert)(window.CW?.API?.pairInUseMessage?.(data) || T("dashboard.sync.deleteBusy"));
        }
        if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
      }
      _invalidatePairsCache();
      await loadPairs(true);
      return true;
    } catch (e) {
      console.warn("[cx] deletePair failed", e);
      return false;
    }
  }

  async function cxSavePair(data, editingId = "") {
    try {
      const payload = normalizePairPayload(data, editingId);
      if (typeof API.Pairs?.save === "function") await API.Pairs.save(payload);
      else {
        const id = payload.id;
        const url = id ? `/api/pairs/${encodeURIComponent(id)}` : "/api/pairs";
        const method = id ? "PUT" : "POST";
        const res = await fetch(url, {
          method,
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
      }
      _invalidatePairsCache();
      await loadPairs(true);
      return { ok: true };
    } catch (e) {
      console.warn("[cx] cxSavePair failed", e);
      return { ok: false, error: String(e?.message || e) };
    }
  }

  window.addEventListener("cx:open-modal", (ev) => {
    try {
      if (typeof window.cxOpenModalFor === "function") window.cxOpenModalFor(ev.detail || {});
    } catch (e) {
      console.warn("cx modal bridge failed", e);
    }
  });

  function fixFormLabels(root = document) {
    if (typeof DOM.fixFormLabels === "function") return DOM.fixFormLabels(root);
    let uid = 0;
    root.querySelectorAll("label").forEach((label) => {
      if (label.hasAttribute("for")) return;
      if (label.querySelector("input,select,textarea")) return;
      let control = label.nextElementSibling;
      while (control && !control.matches?.("input,select,textarea")) control = control.nextElementSibling;
      if (!control) control = label.parentElement?.querySelector?.("input,select,textarea");
      if (!control) return;
      if (!control.id) control.id = `auto_lbl_${++uid}`;
      label.setAttribute("for", control.id);
    });
  }

Object.assign(window, {
  _setVal: setValue,
  getConfiguredProviders,
  applySyncVisibility, scheduleApplySyncVisibility, bindSyncVisibilityObservers,
  _invalidatePairsCache, isWatchlistEnabledInPairs,
  loadStatusCache, renderConnectorStatus, refreshStatus, manualRefreshStatus,
  computeRedirectURI, recomputeRunDisabled, relTimeFromEpoch,
  showTab, toggleSection, runSync, cancelSync,
  copySummary, loadPairs, cxSavePair,
  cwToggleSyncMenu, DETAILS_MAX_LINES,
});
CW.checkForUpdate = checkForUpdate;
CW.syncProfilePillHTML = syncProfilePillHTML;
CW.syncInstanceLabel = syncMenuInstanceLabel;
CW.pairNumber = pairNumber;
CW.syncProfileRouteHTML = syncProfileRouteHTML;
CW.syncFeatureDotsHTML = syncFeatureDotsHTML;
CW.syncPairOptionData = syncPairOptionData;
CW.loadSyncUserNames = loadSyncUserNames;
CW.searchPairs = async () => {
  const auth = window.CW?.AuthState?.read?.();
  let pairs = await _getPairsFresh(false);
  const profileId = String(auth?.profileId || document.documentElement?.dataset?.cwProfileId || "").trim();
  if (auth?.isManaged === true) pairs = (Array.isArray(pairs) ? pairs : []).filter((pair) => String(pair?.profile_id || "").trim() === profileId);
  return (Array.isArray(pairs) ? pairs : []).filter(pairCanRun).map((pair) => ({
    id: String(pair.id || "").trim(),
    title: pairTitle(pair),
    words: [providerLabel(pair.source), providerLabel(pair.target)],
  })).filter((pair) => pair.id);
};

  onReady(() => {
    loadSyncUserNames();
    const authPendingAtReady = authSetupPending();
    try { fixFormLabels(); } catch {}
    try { wireDetailsToStats(); } catch {}
    try { _initStatsTooltip(); } catch {}
    try {
      const route = readRouteHash();
      if (route.tab === "settings") window.__cwSettingsPane = route.pane;
      showTab(route.tab);
    } catch {}
    try { loadPairs(false); } catch {}
    try { window.mountMetadataProviders?.(); } catch {}
    try { window.cwSchedProviderEnsure?.(); } catch {}
    try { bindSyncVisibilityObservers(); } catch {}
    try { window.cwInitPendingProtoBanner?.(); } catch {}
    bootstrapStatusFromCache();

    if (authPendingAtReady) {
      Promise.resolve(window.__cwAuthBootstrapPromise)
        .catch(() => null)
        .finally(() => {
          if (authSetupPending()) return;
          const tab = String(state.currentTab || document.documentElement?.dataset?.tab || document.body?.dataset?.tab || "main").toLowerCase();
          if (tab !== "main") return;
          queueSafe(() => {
            if (!mainRefreshStarted) hardRefreshMain().catch(() => {});
          });
        });
    }
  });
})();
