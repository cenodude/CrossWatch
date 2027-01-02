/* assets/js/global-search.js */
/* CrossWatch - global search for titles, pages, settings and actions */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
const RECENT_KEY = "cw.search.recent";
const JUMP_KEY = "cw.search.jump";
const FIELDS_KEY = "cw.search.settings";
const PICK_KEY = "cw.search.capture";
const FIELD_SKIP = new Set(["overview", "providers", "sync"]);
const EPISODE_RE = /^(.+?)[\s.]+(?:s(\d{1,2})(?:\s*e(\d{1,4}))?|(\d{1,2})x(\d{1,4}))$/i;
const RECENT_MAX = 5;
const WATCHED_MAX = 5;
const GROUP_MAX = 6;
const TITLE_LIMIT = 8;
const QUERY_MIN = 2;
const CACHE_MAX = 30;
const DEBOUNCE_MS = 180;

const NAV_PAGES = [
  ["main", "sync", "navigation.tabs.main"],
  ["profile", "bar_chart", "navigation.tabs.hub"],
  ["snapshots", "photo_library", "navigation.tabs.captures"],
  ["playlists", "queue_music", "navigation.tabs.playlists"],
];
const HUB_TABS = [
  ["overview", "space_dashboard", "profile.tabs.overview", ""],
  ["discover", "explore", "profile.discover.title", ""],
  ["watchlist", "bookmark", "common.media.watchlist", "watchlist"],
  ["history", "history", "profile.history.title", ""],
  ["ratings", "star", "profile.ratings.title", ""],
  ["collection", "video_library", "profile.tabs.collection", ""],
  ["playback", "play_circle", "profile.overview.continueWatching", "playback"],
  ["upnext", "queue_play_next", "profile.upNext.title", ""],
  ["compare", "compare", "profile.compare.title", ""],
];
const SETTING_PARTS = [
  ["app", "ui", "settings.app.tabs.ui", "dashboard_customize"],
  ["app", "ui", "settings.ui.appearance.theme", "palette"],
  ["app", "security", "settings.app.tabs.security", "lock"],
  ["scheduling", "basic", "sync.schedule.tabs.standard", "schedule"],
  ["scheduling", "advanced", "sync.schedule.tabs.advanced", "tune"],
  ["scheduling", "webhooks", "sync.schedule.tabs.webhooks", "webhook"],
];
const SOURCE_LABELS = {
  history: ["history", "profile.history.title"],
  watchlist: ["bookmark", "common.media.watchlist"],
  ratings: ["star", "profile.ratings.title"],
  collection: ["video_library", "profile.tabs.collection"],
};
const THEMES = [["flat-dark", "settings.ui.appearance.flatDark", "dark_mode"], ["flat-light", "settings.ui.appearance.flatLight", "light_mode"], ["auto", "settings.ui.appearance.auto", "brightness_auto"], ["original", "settings.ui.appearance.original", "palette"]];
const HUB_ROUTES = { history: "history/synced", watchlist: "watchlist", ratings: "ratings", collection: "collection" };
const ENTRY_GROUPS = [
  ["pages", "navigation.search.pages"],
  ["settings", "navigation.tabs.settings"],
  ["profiles", "profile.menu.viewAs"],
  ["commands", "navigation.search.commands"],
  ["pairs", "navigation.search.pairs"],
  ["playlists", "navigation.tabs.playlists"],
  ["captures", "navigation.tabs.captures"],
  ["tools", "navigation.tabs.tools"],
  ["actions", "navigation.search.actions"],
];

const state = {
  dialog: null,
  input: null,
  list: null,
  entries: [],
  options: [],
  active: -1,
  query: "",
  titles: [],
  titleQuery: "",
  loading: false,
  failed: false,
  timer: 0,
  enter: false,
  seq: 0,
  groupSeq: 0,
  abort: null,
  cache: new Map(),
  watched: [],
  watchedReady: false,
  watchedSeq: 0,
  titleMatch: "",
  tracker: "",
  actions: null,
  openSeq: 0,
  extras: "",
};

const fold = (value) => String(value ?? "").normalize("NFKD").replace(/[\u0300-\u036f]/g, "").toLowerCase().trim();
const needleOf = (value) => String(value ?? "").normalize("NFC").toLowerCase().trim();
const clean = (value) => String(value ?? "").replace(/\s+/g, " ").trim().replace(/[:\uff1a]$/, "").trim();
const $id = (id) => document.getElementById(id);
const appHref = (hash) => `${document.documentElement.dataset.cwRole === "user" ? "/?main=1" : "/"}#${hash}`;
const onHub = () => window.location.pathname === "/hub";
const permOff = (name) => document.documentElement.dataset[`cwPerm${name[0].toUpperCase()}${name.slice(1)}`] === "off";

function node(tag, className, text) {
  const el = document.createElement(tag);
  if (className) el.className = className;
  if (text !== undefined) el.textContent = text;
  return el;
}

function icon(name) {
  const el = node("span", "material-symbols-rounded", name);
  el.setAttribute("aria-hidden", "true");
  return el;
}

function menuLabel(item) {
  const label = [...item.children].find((child) => !child.classList.contains("material-symbols-rounded"));
  return String(label?.textContent || "").trim();
}

function goHub(hash) {
  if (onHub()) window.location.hash = hash;
  else window.location.href = `/hub#${hash}`;
}

function scope() {
  const auth = window.CW?.AuthState?.read?.();
  const managed = auth ? auth.isManaged : document.documentElement.dataset.cwRole === "user";
  const profile = String(auth?.profileId || document.documentElement.dataset.cwProfileId || "").trim();
  return managed ? `user:${profile || "none"}` : "admin";
}

function scopedUrl(path) {
  if (typeof window.CW?.ProfileViewAs?.scope === "function") return window.CW.ProfileViewAs.scope(path);
  const overview = window.CW?.OverviewProfile;
  const profile = overview?.isAdmin ? String(overview.id || "").trim() : "";
  return profile ? `${path}${path.includes("?") ? "&" : "?"}user_profile=${encodeURIComponent(profile)}` : path;
}

function recentKey() {
  return `${RECENT_KEY}:${scope()}`;
}

function openPane(pane) {
  if ($id("cw-settings-menu") && typeof window.cwSettingsMenuSelect === "function") return window.cwSettingsMenuSelect(pane);
  window.showTab?.("settings");
  window.cwSettingsSelect?.(pane);
}

function retry(step, tries = 60) {
  const run = () => {
    if (step() || --tries <= 0) return;
    window.setTimeout(run, 60);
  };
  window.setTimeout(run, 0);
}

function reveal(spot) {
  const sub = spot.closest(".cw-subpanel[data-sub]");
  if (sub && !sub.classList.contains("active")) document.querySelector(`#sched-pane-tabs [data-sub="${CSS.escape(sub.dataset.sub)}"]`)?.click();
  const tab = spot.closest(".cw-app-panel[data-tab]");
  if (tab && !tab.classList.contains("active")) window.cwUiSettingsSelect?.(tab.dataset.tab);
  for (let box = spot.closest("details:not([open])"); box; box = box.parentElement?.closest("details:not([open])")) box.open = true;
}

function shown(spot) {
  if (spot.offsetParent !== null) return spot;
  const label = spot.id ? document.querySelector(`label[for="${CSS.escape(spot.id)}"]`) : null;
  return label && label.offsetParent !== null ? label : null;
}

function jump(target) {
  if (target.pane === "app" && target.sub) {
    retry(() => typeof window.cwUiSettingsJump === "function" && (window.cwUiSettingsJump(target.sub), true));
  } else if (target.pane === "scheduling" && target.sub) {
    retry(() => {
      const tab = document.querySelector(`#sched-pane-tabs [data-sub="${CSS.escape(target.sub)}"]`);
      if (tab) tab.click();
      return !!tab;
    });
  }
  if (target.anchor) {
    retry(() => {
      const spot = $id(target.anchor);
      if (!spot) return false;
      reveal(spot);
      const visible = shown(spot);
      if (!visible) return false;
      const control = spot.matches("input, select, textarea");
      visible.scrollIntoView({ block: control ? "center" : "start", behavior: "smooth" });
      if (control && visible === spot && !window.matchMedia?.("(pointer: coarse)").matches) spot.focus({ preventScroll: true });
      return true;
    });
  }
}

function runSetting(target) {
  const local = !!$id("page-settings") && typeof window.cwSettingsSelect === "function";
  if ((target.sub || target.anchor) && !local) {
    try { window.sessionStorage.setItem(JUMP_KEY, JSON.stringify(target)); } catch {}
  }
  openPane(target.pane);
  if (local) jump(target);
}

function collectPages(out) {
  for (const [route, glyph, key] of NAV_PAGES) {
    const tab = $id(`tab-${route}`);
    if (tab) out.push({ id: `page:${route}`, group: "pages", icon: glyph, label: T(key), run: () => tab.click() });
  }
  if (!$id("tab-profile")) return;
  const hub = T("navigation.tabs.hub");
  for (const [key, glyph, label, perm] of HUB_TABS) {
    if (perm && permOff(perm)) continue;
    const button = onHub() ? document.querySelector(`[data-profile-tab="${key}"]`) : key !== "discover";
    if (!button || button.hidden) continue;
    out.push({ id: `hub:${key}`, group: "pages", icon: glyph, label: T(label), sub: hub, run: () => goHub(key) });
  }
  out.push({ id: "page:calendar", group: "pages", icon: "calendar_month", label: T("navigation.account.calendar"), sub: hub, run: () => { window.location.href = "/calendar"; } });
  if (document.querySelector('[data-cw-profile-menu-action="requests"]:not([hidden])')) out.push({ id: "page:requests", group: "pages", icon: "movie_info", label: T("navigation.account.requests"), sub: hub, run: () => { window.location.href = "/requests"; } });
  out.push({ id: "page:account", group: "pages", icon: "person", label: T("navigation.account.myProfile"), run: () => { window.location.href = "/profile"; } });
}

function collectTools(out) {
  document.querySelectorAll("#cw-tools-menu .cw-menu-item").forEach((item) => {
    if (item.hidden || !item.id.startsWith("tab-")) return;
    const route = item.id.slice(4);
    const label = menuLabel(item);
    if (!label) return;
    out.push({ id: `tool:${route}`, group: "tools", icon: item.querySelector(".cw-menu-icon")?.textContent?.trim() || "handyman", label, run: () => window.cwToolsMenuSelect?.(route) });
  });
}

function collectSettings(out) {
  const panes = new Map();
  const items = document.querySelectorAll("#cw-settings-menu .cw-menu-item[data-settings-pane]");
  if (items.length) {
    items.forEach((item) => panes.set(item.dataset.settingsPane, { label: menuLabel(item), icon: item.querySelector(".cw-menu-icon")?.textContent?.trim() || "settings" }));
  } else {
    document.querySelectorAll("#cw-settings-nav .cw-settings-nav-btn[data-pane]").forEach((item) => {
      panes.set(item.dataset.pane, { label: String(item.querySelector("strong")?.textContent || "").trim(), icon: item.querySelector(".material-symbols-rounded")?.textContent?.trim() || "settings" });
    });
  }
  const settings = T("navigation.tabs.settings");
  for (const [pane, info] of panes) {
    if (info.label) out.push({ id: `set:${pane}`, group: "settings", icon: info.icon, label: info.label, sub: settings, run: () => runSetting({ pane }) });
  }
  for (const [pane, sub, key, glyph] of SETTING_PARTS) {
    if (!panes.has(pane)) continue;
    out.push({ id: `set:${pane}:${key}`, group: "settings", icon: glyph, label: T(key), sub: panes.get(pane).label, run: () => runSetting({ pane, sub }) });
  }
  const meta = window.CW?.ProviderMeta;
  if (!panes.has("providers") || !meta?.order) return;
  const connections = panes.get("providers").label;
  const status = window.loadStatusCache?.()?.providers || null;
  for (const key of meta.order) {
    const info = meta.get?.(key);
    if (!info?.label) continue;
    const live = status?.[key];
    const mark = typeof live?.connected === "boolean" ? T(live.connected ? "navigation.search.connected" : "navigation.search.notConnected") : "";
    out.push({ id: `prov:${key}`, group: "settings", icon: "device_hub", label: info.label, sub: [connections, mark].filter(Boolean).join(" \u00b7 "), words: info.aliases || [], run: () => runSetting({ pane: "providers", anchor: info.authSectionId || "" }) });
  }
}

function fieldLabel(label) {
  const copy = label.cloneNode(true);
  copy.querySelectorAll("small, .hint, .help, .muted, .material-symbols-rounded, [aria-hidden='true'], select, input, textarea, button").forEach((part) => part.remove());
  return clean(copy.textContent);
}

function readFields() {
  const page = $id("page-settings");
  if (!page) return null;
  const out = [];
  const seen = new Set();
  page.querySelectorAll(".cw-settings-pane[data-pane] label[for]").forEach((label) => {
    const pane = label.closest(".cw-settings-pane[data-pane]").dataset.pane;
    const control = label.htmlFor ? $id(label.htmlFor) : null;
    if (FIELD_SKIP.has(pane) || !control || !page.contains(control) || control.type === "hidden") return;
    const text = fieldLabel(label);
    const key = `${pane}|${fold(text)}`;
    if (text.length < 2 || text.length > 60 || seen.has(key)) return;
    seen.add(key);
    const head = control.closest(".cw-subpanel, .cw-settings-panel, section, fieldset")?.querySelector("h4, h3, legend");
    out.push({ pane, anchor: control.id, label: text, section: clean(head?.textContent).slice(0, 60) });
  });
  return out;
}

function settingFields() {
  const key = `${FIELDS_KEY}:${scope()}:${document.documentElement.lang || ""}`;
  const version = String(window.APP_VERSION || "");
  const live = readFields();
  if (live) {
    const record = JSON.stringify({ v: version, items: live });
    try { if (window.localStorage.getItem(key) !== record) window.localStorage.setItem(key, record); } catch {}
    return live;
  }
  try {
    const saved = JSON.parse(window.localStorage.getItem(key) || "null");
    return saved?.v === version && Array.isArray(saved.items) ? saved.items : [];
  } catch {
    return [];
  }
}

function collectFields(out) {
  const panes = new Map(out.filter((entry) => /^set:[^:]+$/.test(entry.id)).map((entry) => [entry.id.slice(4), entry.label]));
  if (!panes.size) return;
  const known = new Set(out.filter((entry) => entry.group === "settings").map((entry) => fold(entry.label)));
  for (const field of settingFields()) {
    if (!panes.has(field.pane) || known.has(fold(field.label))) continue;
    out.push({
      id: `field:${field.pane}:${field.anchor}`,
      group: "settings",
      icon: "tune",
      label: field.label,
      sub: [panes.get(field.pane), field.section].filter(Boolean).join(" \u00b7 "),
      run: () => runSetting({ pane: field.pane, anchor: field.anchor }),
    });
  }
}

function collectActions(out) {
  const run = $id("run");
  if (run && !run.disabled) out.push({ id: "act:sync", group: "actions", icon: "sync", label: T("dashboard.sync.run"), run: () => { window.showTab?.("main"); run.click(); } });
  const ask = $id("cw-ask-button");
  if (ask && !ask.disabled) out.push({ id: "act:ask", group: "actions", icon: "auto_awesome", label: T("navigation.aboutMenu.assistant"), run: () => ask.click() });
  const bell = $id("cw-notifications-button");
  if (bell) out.push({ id: "act:notifications", group: "actions", icon: "notifications", label: T("common.notifications.title"), run: () => bell.click() });
  if (typeof window.openHelp === "function") out.push({ id: "act:help", group: "actions", icon: "help", label: T("navigation.aboutMenu.help"), run: () => window.openHelp() });
  if (typeof window.cwAboutMenuSelect === "function") out.push({ id: "act:about", group: "actions", icon: "info", label: T("navigation.account.aboutCrossWatch"), run: () => window.cwAboutMenuSelect("about") });
}

function collectViewAs(out) {
  const overview = window.CW?.OverviewProfile;
  if (!overview?.isAdmin || typeof overview.setActive !== "function") return;
  const current = String(overview.id || "");
  const sub = T("profile.menu.viewAs");
  const keys = [sub, "view"];
  if (current) out.push({ id: "viewas:", group: "profiles", icon: "groups", label: T("navigation.search.stopViewAs", { name: overview.label || current }), sub, names: [overview.label || current, T("profile.menu.allProfiles")], keys, run: () => overview.setActive("") });
  for (const row of overview.profiles || []) {
    if (!row?.id || row.id === current) continue;
    out.push({ id: `viewas:${row.id}`, group: "profiles", icon: "person", label: T("navigation.search.viewAs", { name: row.label || row.id }), sub, names: [String(row.label || row.id)], keys, run: () => overview.setActive(row.id) });
  }
}

async function setTheme(value) {
  const root = document.documentElement;
  window.CWTheme?.apply?.(value, { persist: true });
  try {
    const res = await fetch("/api/profile", { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ preferences: { theme: value } }) });
    if (!res.ok) return;
    root.dataset.cwUserTheme = value;
    window.dispatchEvent(new CustomEvent("cw:user-theme-changed"));
  } catch {}
}

function collectCommands(out) {
  const sub = T("navigation.search.commands");
  if (window.CWTheme?.apply) {
    let stored = "";
    try { stored = window.localStorage.getItem("cw.ui.theme") || ""; } catch {}
    const current = window.CWTheme.normalize?.(document.documentElement.dataset.cwUserTheme || stored) || "";
    for (const [value, key, glyph] of THEMES) {
      if (value === current) continue;
      out.push({ id: `theme:${value}`, group: "commands", icon: glyph, label: T("navigation.search.themeTo", { theme: T(key) }), sub, names: [T(key)], keys: [T("settings.ui.appearance.theme"), "theme"], run: () => void setTheme(value) });
    }
  }
  const i18n = window.CW?.I18n;
  if (typeof i18n?.setLanguage === "function") {
    for (const row of i18n.languages || []) {
      if (!row?.code || row.code === i18n.lang) continue;
      out.push({ id: `lang:${row.code}`, group: "commands", icon: "translate", label: T("navigation.search.languageTo", { language: row.name || row.code }), sub, names: [String(row.name || row.code)], keys: [T("common.language.label"), "language"], run: () => void i18n.setLanguage(row.code).catch(() => {}) });
    }
  }
  if (typeof window.manualRefreshStatus === "function" && $id("run")) {
    out.push({ id: "cmd:status", group: "commands", icon: "refresh", label: T("dashboard.status.refresh"), sub, run: () => void window.manualRefreshStatus() });
  }
}

function collect() {
  const out = [];
  collectPages(out);
  collectSettings(out);
  collectFields(out);
  collectTools(out);
  collectActions(out);
  collectViewAs(out);
  collectCommands(out);
  return out;
}

const WORD_SPLIT = /[\s/&,.()-]+/;

function rank(entry, query) {
  const label = fold(entry.label);
  if (entry.names) {
    if (query.length >= 4 && label.startsWith(query)) return 0;
    if (query.length >= 3 && entry.names.some((name) => fold(name).startsWith(query) || fold(name).split(WORD_SPLIT).some((word) => word.startsWith(query)))) return 1;
    return query.length >= 4 && (entry.keys || []).some((key) => fold(key).startsWith(query)) ? 3 : -1;
  }
  if (label.startsWith(query)) return 0;
  if (label.split(WORD_SPLIT).some((word) => word.startsWith(query))) return 1;
  const words = [entry.sub, ...(entry.words || [])].map(fold);
  if (words.some((word) => word.split(WORD_SPLIT).some((part) => part.startsWith(query)))) return 3;
  if (query.length < 3) return -1;
  if (label.includes(query)) return 2;
  if (words.some((word) => word.includes(query))) return 4;
  return -1;
}

function titleKey(item) {
  return `${item.kind}|${fold(item.title)}|${item.year || ""}`;
}

function readRecent() {
  try {
    const raw = JSON.parse(window.localStorage.getItem(recentKey()) || "[]");
    return Array.isArray(raw) ? raw.slice(0, RECENT_MAX) : [];
  } catch {
    return [];
  }
}

function remember(record) {
  const key = record.title ? `t:${titleKey(record.title)}` : `e:${record.id}`;
  const rest = readRecent().filter((item) => (item.title ? `t:${titleKey(item.title)}` : `e:${item.id}`) !== key);
  try { window.localStorage.setItem(recentKey(), JSON.stringify([record, ...rest].slice(0, RECENT_MAX))); } catch {}
}

function artUrl(item) {
  const id = String(item.tmdb ?? "").trim();
  if (!/^\d+$/.test(id)) return "";
  const kind = item.kind === "movie" ? "movie" : "tv";
  const title = item.title ? `&title=${encodeURIComponent(item.title)}` : "";
  const year = item.kind === "movie" && item.year ? `&year=${encodeURIComponent(String(item.year))}` : "";
  return `/art/tmdb/${kind}/${encodeURIComponent(id)}?fallback=2&kind=poster&size=w342${title}${year}${window.CW?.ArtChoice?.param?.(kind, id) || ""}`;
}

function parseEpisode(text) {
  const found = EPISODE_RE.exec(text);
  if (!found || found[1].trim().length < QUERY_MIN) return null;
  const season = Number(found[2] ?? found[4]);
  const episode = found[3] ?? found[5];
  return { title: found[1].replace(/\./g, " ").trim(), view: episode == null ? { season } : { season, episode: Number(episode) } };
}

function viewCode(view) {
  if (!view) return "";
  const season = `S${String(view.season).padStart(2, "0")}`;
  return view.episode == null ? season : `${season}E${String(view.episode).padStart(2, "0")}`;
}

function openTitle(item, view = null, downloads = false) {
  const modal = window.CW?.ProfileMediaModal;
  const tmdb = String(item.tmdb ?? "").trim();
  const target = { type: item.kind === "movie" ? "movie" : "show", tmdb, ids: { tmdb }, title: item.title, year: item.year };
  if (/^\d+$/.test(tmdb) && modal?.canOpen?.(target)) {
    void modal.open(target, downloads ? { downloads: { ...view } } : view ? { view } : {});
    return;
  }
  const first = item.sources?.[0];
  if (first) showInHub(item, first);
}

function showInHub(item, source) {
  const type = source.type ? `&type=${encodeURIComponent(source.type)}` : "";
  goHub(`${HUB_ROUTES[source.tab] || source.tab}?q=${encodeURIComponent(item.title)}${type}`);
}

function canQuickAdd() {
  return !!window.CW?.ItemActions?.canWrite?.() && typeof window.openManualWatchedModal === "function";
}

function quickAdd(item, options, view = null) {
  const tmdb = String(item.tmdb ?? "").trim();
  const base = view && item.kind !== "movie"
    ? { type: view.episode == null ? "season" : "episode", title: item.title, season: view.season, ...(view.episode == null ? {} : { episode: view.episode }), show_ids: { tmdb } }
    : { type: item.kind === "movie" ? "movie" : "show", title: item.title, year: item.year, ids: { tmdb } };
  window.CW.ItemActions.openHistory({ item: base, ...options });
}

function actionOptions(item, view) {
  const options = [];
  const add = (glyph, label, sub, run) => {
    const lead = node("span", "cw-search-tile");
    lead.append(icon(glyph));
    options.push({ lead, label, sub, run: () => { remember({ title: item }); run(); } });
  };
  const back = node("span", "cw-search-tile");
  back.append(icon("arrow_back"));
  options.push({ lead: back, label: T("navigation.search.back"), sub: "", stay: true, run: hideActions });
  add("info", T("navigation.search.openDetails"), "", () => openTitle(item, view));
  if (canQuickAdd() && /^\d+$/.test(String(item.tmdb ?? "").trim())) {
    const code = item.kind === "movie" ? "" : viewCode(view?.episode == null ? null : view);
    add("check_circle", code ? T("navigation.search.markEpisode", { episode: code }) : T("navigation.search.markWatched"), "", () => quickAdd(item, { action: "history" }, code ? view : null));
    if (!permOff("watchlist")) add("bookmark_add", T("navigation.search.addWatchlist"), "", () => quickAdd(item, { action: "watchlist" }));
    add("star", T("navigation.search.rate"), "", () => quickAdd(item, { mode: "rate" }));
    if (item.kind === "movie") add("video_library", T("navigation.search.addCollection"), "", () => quickAdd(item, { action: "collection" }));
    const held = state.actions?.held;
    if (held?.state === "available") add(held.icon, held.label, "", () => openTitle(item, view, true));
    else if (state.downloads?.includes(item.kind === "movie" ? "movie" : "show")) add(held?.icon || "download", held?.label || T("navigation.search.download"), "", () => quickAdd(item, { action: "download", direct: true }, item.kind === "movie" ? null : view));
  }
  const hub = T("navigation.tabs.hub");
  if (state.tracker && window.CW?.ItemActions?.canWrite?.()) {
    add("manage_history", T("navigation.search.showChanges"), hub, () => goHub(`history?tracker=${encodeURIComponent(state.tracker)}&tool=changes&q=${encodeURIComponent(item.title)}`));
  }
  for (const source of item.sources || []) {
    const [glyph, key] = SOURCE_LABELS[source.tab] || [];
    if (glyph) add(glyph, T("navigation.search.showIn", { list: T(key) }), hub, () => showInHub(item, source));
  }
  return options;
}

function showActions(item, view) {
  state.actions = { item, view };
  render();
  state.input?.focus();
  const types = window.CW?.ItemActions?.downloadTypes;
  if (!types || !canQuickAdd()) return;
  void types().then((found) => {
    const changed = String(state.downloads || "") !== String(found);
    state.downloads = found;
    if (state.actions?.item !== item) return;
    if (changed) render();
    void window.CW.ItemActions.downloadHeld?.({ type: item.kind, tmdb: String(item.tmdb ?? "").trim() }).then((held) => {
      if (!held || state.actions?.item !== item) return;
      state.actions.held = held;
      render();
    });
  });
}

function hideActions() {
  state.actions = null;
  render();
  state.input?.focus();
}

function findOption(query) {
  const lead = node("span", "cw-search-tile");
  lead.append(icon("travel_explore"));
  const show = !!parseEpisode(query);
  return {
    lead,
    label: T("navigation.search.findTmdb", { query }),
    sub: "",
    run: () => window.openManualWatchedModal({ query: show ? parseEpisode(query).title : query, queryType: show ? "show" : "movie" }),
  };
}

function titleOption(item, view = null) {
  const glyph = item.kind === "movie" ? "movie" : "tv";
  const src = artUrl(item);
  let lead;
  if (src) {
    lead = node("img", "cw-search-cover");
    lead.alt = "";
    lead.loading = "lazy";
    lead.decoding = "async";
    lead.addEventListener("error", () => {
      const tile = node("span", "cw-search-tile is-cover");
      tile.append(icon(glyph));
      lead.replaceWith(tile);
    }, { once: true });
    lead.src = src;
  } else {
    lead = node("span", "cw-search-tile is-cover");
    lead.append(icon(glyph));
  }
  const kind = T(item.kind === "movie" ? "common.media.movie" : "common.media.show");
  const chips = node("span", "cw-search-chips");
  for (const source of item.sources || []) {
    const [glyphName, key] = SOURCE_LABELS[source.tab] || [];
    if (!glyphName) continue;
    const chip = node("span", "cw-search-chip");
    chip.title = T(key);
    chip.append(icon(glyphName));
    if (source.tab === "ratings" && source.rating != null) chip.append(document.createTextNode(String(source.rating)));
    chip.append(node("span", "cw-search-sr", T(key)));
    chips.append(chip);
  }
  return {
    lead,
    label: item.title || T("common.media.untitled"),
    sub: [kind, item.year, viewCode(view)].filter(Boolean).join(" · "),
    chips,
    run: () => { remember({ title: item }); openTitle(item, view); },
    more: () => showActions(item, view),
  };
}

function entryOption(entry) {
  const lead = node("span", "cw-search-tile");
  lead.append(icon(entry.icon));
  return { lead, label: entry.label, sub: entry.sub || "", run: () => { remember({ id: entry.id }); entry.run(); } };
}

function buildGroup(label, options, note) {
  if (!options.length && !note) return null;
  const group = node("div", "cw-search-section");
  group.setAttribute("role", "group");
  const head = node("div", "cw-search-group", label);
  state.groupSeq += 1;
  head.id = `cw-search-group-${state.groupSeq}`;
  head.setAttribute("role", "presentation");
  group.setAttribute("aria-labelledby", head.id);
  group.append(head);
  for (const option of options) {
    const index = state.options.length;
    const row = node("div", "cw-search-item");
    row.id = `cw-search-option-${index}`;
    row.setAttribute("role", "option");
    row.setAttribute("aria-selected", "false");
    row.dataset.index = String(index);
    const copy = node("span", "cw-search-copy");
    copy.append(node("span", "cw-search-label", option.label));
    if (option.sub) copy.append(node("span", "cw-search-sub", option.sub));
    row.append(option.lead, copy);
    if (option.chips?.childElementCount) row.append(option.chips);
    if (option.more) {
      const more = node("button", "cw-search-more");
      more.type = "button";
      more.tabIndex = -1;
      more.title = T("navigation.search.moreActions");
      more.setAttribute("aria-label", T("navigation.search.moreActions"));
      more.append(icon("chevron_right"));
      more.addEventListener("click", (event) => {
        event.stopPropagation();
        option.more();
      });
      row.append(more);
    }
    state.options.push({ row, run: option.run, more: option.more || null, stay: !!option.stay });
    group.append(row);
  }
  if (note) group.append(note);
  return group;
}

function render() {
  const query = fold(state.query);
  const list = state.list;
  state.options = [];
  state.active = -1;
  const sections = [];
  if (state.actions) {
    const { item, view } = state.actions;
    sections.push(buildGroup([item.title, viewCode(view)].filter(Boolean).join(" \u00b7 "), actionOptions(item, view)));
  } else if (!query) {
    const byId = new Map(state.entries.map((entry) => [entry.id, entry]));
    const saved = readRecent();
    const recent = saved.map((item) => (item.title ? titleOption(item.title) : byId.has(item.id) ? entryOption(byId.get(item.id)) : null)).filter(Boolean);
    const seen = new Set(saved.filter((item) => item.title).map((item) => titleKey(item.title)));
    const watched = state.watched.filter((item) => !seen.has(titleKey(item))).map((item) => titleOption(item, item.view || null));
    if (state.watchedReady && !recent.length && !watched.length) sections.push(node("div", "cw-search-note", T("navigation.search.hint")));
    sections.push(buildGroup(T("navigation.search.recent"), recent));
    sections.push(buildGroup(T("navigation.search.watched"), watched));
  } else {
    const needle = needleOf(state.query);
    if (needle.length >= QUERY_MIN) {
      const fresh = state.titleQuery === needle;
      const titles = fresh ? state.titles : [];
      const view = parseEpisode(needle)?.view || null;
      let note = null;
      if (state.loading && !titles.length) note = node("div", "cw-search-note is-inline", T("navigation.search.searching"));
      else if (state.failed && fresh) note = node("div", "cw-search-note is-inline", T("navigation.search.failed"));
      sections.push(buildGroup(T("navigation.search.titles"), titles.map((item) => titleOption(item, view)), note));
    }
    const groups = ENTRY_GROUPS.map(([name, key]) => [name, T(key)])
      .map(([name, label]) => {
        const hits = state.entries
          .filter((entry) => entry.group === name)
          .map((entry) => [rank(entry, query), entry])
          .filter(([score]) => score >= 0)
          .sort((a, b) => a[0] - b[0])
          .slice(0, GROUP_MAX);
        return { label, hits, best: hits.length ? hits[0][0] : Infinity };
      })
      .sort((a, b) => a.best - b.best);
    for (const group of groups) sections.push(buildGroup(group.label, group.hits.map(([, entry]) => entryOption(entry))));
    if (needleOf(state.query).length >= QUERY_MIN && state.titleQuery === needleOf(state.query) && !state.loading && state.titleMatch !== "id" && canQuickAdd()) {
      sections.push(buildGroup(T("dashboard.quickAdd.title"), [findOption(state.query.trim())]));
    }
  }
  const filled = sections.filter(Boolean);
  if (query && (!filled.length || (!state.options.length && !state.loading))) {
    list.replaceChildren(...filled, node("div", "cw-search-note", T("navigation.search.empty", { query: state.query.trim() })));
  } else {
    list.replaceChildren(...filled);
  }
  setActive(state.actions && state.options.length > 1 ? 1 : state.options.length ? 0 : -1, false);
}

function setActive(index, scroll = true) {
  const previous = state.options[state.active];
  if (previous) previous.row.setAttribute("aria-selected", "false");
  state.active = index;
  const current = state.options[index];
  if (!current) {
    state.input?.removeAttribute("aria-activedescendant");
    return;
  }
  current.row.setAttribute("aria-selected", "true");
  state.input.setAttribute("aria-activedescendant", current.row.id);
  if (scroll) current.row.scrollIntoView({ block: "nearest" });
}

function choose(index) {
  const option = state.options[index];
  if (!option) return;
  if (option.stay) return option.run();
  close();
  option.run();
}

async function fetchWatched() {
  const seq = ++state.watchedSeq;
  state.watched = [];
  state.watchedReady = false;
  state.tracker = "";
  let items = [];
  let tracker = "";
  try {
    const url = scopedUrl(`/api/profile/search/recent?limit=${WATCHED_MAX}`);
    const response = await fetch(url, { headers: { Accept: "application/json" }, cache: "no-store" });
    const data = response.ok ? await response.json() : null;
    items = Array.isArray(data?.items) ? data.items.slice(0, WATCHED_MAX) : [];
    tracker = String(data?.tracker || "");
  } catch {}
  if (seq !== state.watchedSeq || !state.dialog?.open) return;
  state.watched = items;
  state.tracker = tracker;
  state.watchedReady = true;
  if (!fold(state.query)) render();
}

async function fetchTitles(query) {
  const seq = ++state.seq;
  state.abort?.abort();
  if (state.cache.has(query)) {
    ({ items: state.titles, match: state.titleMatch } = state.cache.get(query));
    state.titleQuery = query;
    state.loading = false;
    state.failed = false;
    render();
    pressEnter();
    return;
  }
  const abort = new AbortController();
  state.abort = abort;
  state.loading = true;
  state.failed = false;
  render();
  try {
    const episode = parseEpisode(query);
    const params = new URLSearchParams({ q: episode?.title || kindWords(query), limit: String(TITLE_LIMIT) });
    if (episode) params.set("kind", "show");
    const url = scopedUrl(`/api/profile/search?${params}`);
    const response = await fetch(url, { signal: abort.signal, headers: { Accept: "application/json" }, cache: "no-store" });
    const data = response.ok ? await response.json() : null;
    if (seq !== state.seq) return;
    if (!data?.ok) throw new Error("search_failed");
    const items = Array.isArray(data.items) ? data.items : [];
    const match = String(data.match || "");
    state.cache.set(query, { items, match });
    while (state.cache.size > CACHE_MAX) state.cache.delete(state.cache.keys().next().value);
    state.titles = items;
    state.titleMatch = match;
    state.titleQuery = query;
    state.loading = false;
    render();
    pressEnter();
  } catch (error) {
    if (abort.signal.aborted || seq !== state.seq) return;
    state.titles = [];
    state.titleMatch = "";
    state.titleQuery = query;
    state.loading = false;
    state.failed = true;
    render();
    pressEnter();
  }
}

function kindWords(query) {
  const words = new Map([[fold(T("common.media.movie")), "movie"], [fold(T("common.media.show")), "show"]]);
  return query.split(/\s+/).map((word) => words.get(fold(word)) || word).join(" ");
}

async function getJson(path) {
  const response = await fetch(path, { headers: { Accept: "application/json" }, cache: "no-store" });
  return response.ok ? response.json() : null;
}

async function loadPairs() {
  const run = $id("run");
  if (!run || run.disabled || typeof window.runSync !== "function" || typeof window.CW?.searchPairs !== "function") return;
  const seq = state.openSeq;
  let pairs = [];
  try { pairs = await window.CW.searchPairs(); } catch {}
  if (seq !== state.openSeq || !state.dialog?.open || !pairs.length) return;
  const sub = T("navigation.search.runPair");
  for (const pair of pairs) {
    state.entries.push({ id: `pair:${pair.id}`, group: "pairs", icon: "sync_alt", label: pair.title, sub, words: pair.words || [], run: () => { window.showTab?.("main"); void window.runSync({ pair_id: pair.id, startOnly: true }); } });
  }
  if (!state.actions) render();
}

function playlistEntries(endpoints) {
  const sub = T("navigation.tabs.playlists");
  return (Array.isArray(endpoints) ? endpoints : []).filter((ep) => ep?.id && ep?.name).map((ep) => ({
    id: `list:${ep.id}`,
    group: "playlists",
    icon: "queue_music",
    label: String(ep.name),
    sub: [sub, ep.provider_label].filter(Boolean).join(" \u00b7 "),
    run: () => openPlaylist(String(ep.id)),
  }));
}

function captureEntries(snapshots) {
  const label = (provider) => window.CW?.ProviderMeta?.label?.(provider) || String(provider || "");
  return (Array.isArray(snapshots) ? snapshots : []).filter((snap) => snap?.path).map((snap) => {
    const when = Number(snap.mtime) > 0 ? new Date(Number(snap.mtime) * 1000).toLocaleString() : "";
    const name = [label(snap.provider), snap.feature].filter(Boolean).join(" \u00b7 ");
    return {
      id: `capture:${snap.path}`,
      group: "captures",
      icon: "photo_library",
      label: snap.label ? `${snap.label} (${name})` : name || String(snap.path),
      sub: when,
      words: [snap.provider, snap.feature, snap.instance].filter(Boolean).map(String),
      run: () => openCapture(String(snap.path)),
    };
  });
}

function openPlaylist(id) {
  const hash = `playlists?list=${encodeURIComponent(id)}`;
  if ($id("page-playlists")) window.location.hash = hash;
  else window.location.href = appHref(hash);
}

function openCapture(path) {
  try { window.sessionStorage.setItem(PICK_KEY, path); } catch {}
  if ($id("page-snapshots") && typeof window.Snapshots?.pick === "function") {
    $id("tab-snapshots")?.click();
    void window.Snapshots.pick();
  } else {
    window.location.href = appHref("snapshots");
  }
}

async function loadExtras() {
  if (state.extras) return;
  state.extras = "loading";
  const seq = state.openSeq;
  const jobs = [];
  if ($id("tab-playlists")) jobs.push(getJson("/api/playlists/endpoints").then((data) => playlistEntries(data?.endpoints)));
  if ($id("tab-snapshots")) jobs.push(getJson("/api/snapshots/list").then((data) => captureEntries(data?.snapshots)));
  const found = (await Promise.all(jobs.map((job) => job.catch(() => [])))).flat();
  if (seq !== state.openSeq || !state.dialog?.open) return;
  state.extras = "done";
  state.entries.push(...found);
  if (!state.actions) render();
}

function pressEnter() {
  if (!state.enter) return;
  state.enter = false;
  choose(state.active);
}

function onInput() {
  state.query = state.input.value;
  state.enter = false;
  state.actions = null;
  if (fold(state.query)) void loadExtras();
  const query = needleOf(state.query);
  window.clearTimeout(state.timer);
  if (query.length < QUERY_MIN) {
    state.seq += 1;
    state.abort?.abort();
    state.loading = false;
    render();
    return;
  }
  if (state.cache.has(query)) {
    void fetchTitles(query);
    return;
  }
  state.loading = true;
  render();
  state.timer = window.setTimeout(() => void fetchTitles(query), DEBOUNCE_MS);
}

function onKey(event) {
  if (event.isComposing) return;
  const count = state.options.length;
  const current = state.options[state.active];
  const atEnd = state.input.selectionStart === state.input.value.length && state.input.selectionEnd === state.input.value.length;
  if (state.actions && (event.key === "Escape" || (event.key === "ArrowLeft" && atEnd) || (event.key === "Tab" && event.shiftKey))) {
    event.preventDefault();
    hideActions();
    return;
  }
  if (!state.actions && current?.more && ((event.key === "ArrowRight" && atEnd) || (event.key === "Tab" && !event.shiftKey))) {
    event.preventDefault();
    current.more();
    return;
  }
  if (event.key === "ArrowDown" || event.key === "ArrowUp") {
    event.preventDefault();
    if (!count) return;
    const step = event.key === "ArrowDown" ? 1 : -1;
    setActive(state.active < 0 ? 0 : (state.active + step + count) % count);
  } else if (event.key === "Enter") {
    event.preventDefault();
    if (state.loading && needleOf(state.query).length >= QUERY_MIN) state.enter = true;
    else choose(state.active);
  }
}

function build() {
  const dialog = node("dialog", "cw-search-dialog");
  dialog.id = "cw-search";
  dialog.setAttribute("aria-label", T("navigation.search.label"));
  const field = node("div", "cw-search-field");
  const input = node("input", "cw-search-input");
  Object.assign(input, { type: "text", autocomplete: "off", spellcheck: false, placeholder: T("navigation.search.placeholder") });
  input.setAttribute("inputmode", "search");
  input.setAttribute("enterkeyhint", "go");
  input.setAttribute("role", "combobox");
  input.setAttribute("aria-expanded", "true");
  input.setAttribute("aria-controls", "cw-search-list");
  input.setAttribute("aria-autocomplete", "list");
  input.setAttribute("aria-label", T("navigation.search.label"));
  const closer = node("button", "cw-search-close");
  closer.type = "button";
  closer.setAttribute("aria-label", T("common.actions.close"));
  closer.title = T("common.actions.close");
  closer.append(icon("close"));
  field.append(icon("search"), input, closer);
  const list = node("div", "cw-search-list");
  list.id = "cw-search-list";
  list.setAttribute("role", "listbox");
  list.setAttribute("aria-label", T("navigation.search.label"));
  dialog.append(field, list);
  input.addEventListener("input", onInput);
  input.addEventListener("keydown", onKey);
  closer.addEventListener("click", () => close());
  list.addEventListener("pointermove", (event) => {
    const row = event.target.closest?.(".cw-search-item");
    if (row) {
      const index = Number(row.dataset.index);
      if (index !== state.active) setActive(index, false);
    }
  });
  list.addEventListener("click", (event) => {
    const row = event.target.closest?.(".cw-search-item");
    if (row) choose(Number(row.dataset.index));
  });
  dialog.addEventListener("click", (event) => { if (event.target === dialog) close(); });
  dialog.addEventListener("close", reset);
  document.body.append(dialog);
  Object.assign(state, { dialog, input, list });
}

function reset() {
  if (state.dialog?.open) return;
  window.clearTimeout(state.timer);
  state.seq += 1;
  state.abort?.abort();
  Object.assign(state, { query: "", titles: [], titleQuery: "", titleMatch: "", loading: false, failed: false, enter: false, abort: null, actions: null, extras: "" });
  state.openSeq += 1;
  state.cache.clear();
  if (state.input) state.input.value = "";
  document.getElementById("cw-search-button")?.setAttribute("aria-expanded", "false");
}

export function close() {
  if (state.dialog?.open) state.dialog.close();
}

export function open() {
  if (!state.dialog) build();
  if (!state.dialog.open) {
    window.cwCloseSettingsMenu?.();
    window.cwCloseToolsMenu?.();
    state.entries = collect();
    state.query = "";
    state.actions = null;
    state.extras = "";
    state.openSeq += 1;
    state.input.value = "";
    state.dialog.showModal();
    document.getElementById("cw-search-button")?.setAttribute("aria-expanded", "true");
    void fetchWatched();
    void loadPairs();
    if (readRecent().some((item) => /^(list|capture):/.test(String(item.id || "")))) void loadExtras();
    render();
  }
  state.input.focus();
  state.input.select();
}

export function resume() {
  let target = null;
  try {
    target = JSON.parse(window.sessionStorage.getItem(JUMP_KEY) || "null");
    window.sessionStorage.removeItem(JUMP_KEY);
  } catch {}
  if (target?.pane && $id("page-settings")) jump(target);
}
