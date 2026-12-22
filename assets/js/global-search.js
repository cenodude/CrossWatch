/* assets/js/global-search.js */
/* CrossWatch - global search for titles, pages, settings and actions */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
const RECENT_KEY = "cw.search.recent";
const JUMP_KEY = "cw.search.jump";
const FIELDS_KEY = "cw.search.settings";
const FIELD_SKIP = new Set(["overview", "providers", "sync"]);
const EPISODE_RE = /^(.+?)[\s.]+(?:s(\d{1,2})(?:\s*e(\d{1,4}))?|(\d{1,2})x(\d{1,4}))$/i;
const RECENT_MAX = 5;
const GROUP_MAX = 6;
const TITLE_LIMIT = 8;
const QUERY_MIN = 2;
const CACHE_MAX = 30;
const DEBOUNCE_MS = 180;

const NAV_PAGES = [
  ["main", "home", "navigation.tabs.main"],
  ["profile", "bar_chart", "navigation.tabs.hub"],
  ["snapshots", "photo_library", "navigation.tabs.captures"],
  ["playlists", "queue_music", "navigation.tabs.playlists"],
];
const HUB_TABS = [
  ["overview", "space_dashboard", "profile.tabs.overview", ""],
  ["watchlist", "bookmark", "common.media.watchlist", "watchlist"],
  ["history", "history", "profile.history.title", ""],
  ["ratings", "star", "profile.ratings.title", ""],
  ["collection", "video_library", "profile.tabs.collection", ""],
  ["playback", "play_circle", "profile.overview.continueWatching", "playback"],
  ["upnext", "queue_play_next", "profile.upNext.title", ""],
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
};

const fold = (value) => String(value ?? "").normalize("NFKD").replace(/[\u0300-\u036f]/g, "").toLowerCase().trim();
const needleOf = (value) => String(value ?? "").normalize("NFC").toLowerCase().trim();
const clean = (value) => String(value ?? "").replace(/\s+/g, " ").trim().replace(/[:\uff1a]$/, "").trim();
const $id = (id) => document.getElementById(id);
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
    const button = onHub() ? document.querySelector(`[data-profile-tab="${key}"]`) : true;
    if (!button || button.hidden) continue;
    out.push({ id: `hub:${key}`, group: "pages", icon: glyph, label: T(label), sub: hub, run: () => goHub(key) });
  }
  out.push({ id: "page:calendar", group: "pages", icon: "calendar_month", label: T("navigation.account.calendar"), sub: hub, run: () => { window.location.href = "/calendar"; } });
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
  for (const key of meta.order) {
    const info = meta.get?.(key);
    if (!info?.label) continue;
    out.push({ id: `prov:${key}`, group: "settings", icon: "device_hub", label: info.label, sub: connections, words: info.aliases || [], run: () => runSetting({ pane: "providers", anchor: info.authSectionId || "" }) });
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

function collect() {
  const out = [];
  collectPages(out);
  collectSettings(out);
  collectFields(out);
  collectTools(out);
  collectActions(out);
  return out;
}

const WORD_SPLIT = /[\s/&,.()-]+/;

function rank(entry, query) {
  const label = fold(entry.label);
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

function openTitle(item, view = null) {
  const modal = window.CW?.ProfileMediaModal;
  const tmdb = String(item.tmdb ?? "").trim();
  const target = { type: item.kind === "movie" ? "movie" : "show", tmdb, ids: { tmdb }, title: item.title, year: item.year };
  if (/^\d+$/.test(tmdb) && modal?.canOpen?.(target)) {
    void modal.open(target, view ? { view } : {});
    return;
  }
  const first = item.sources?.[0];
  if (!first) return;
  const type = first.type ? `&type=${encodeURIComponent(first.type)}` : "";
  const route = first.tab === "history" ? "history/synced" : first.tab;
  goHub(`${route}?q=${encodeURIComponent(item.title)}${type}`);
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
    state.options.push({ row, run: option.run });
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
  if (!query) {
    const byId = new Map(state.entries.map((entry) => [entry.id, entry]));
    const recent = readRecent().map((item) => (item.title ? titleOption(item.title) : byId.has(item.id) ? entryOption(byId.get(item.id)) : null)).filter(Boolean);
    sections.push(buildGroup(T("navigation.search.recent"), recent));
    sections.push(buildGroup(T("navigation.search.pages"), state.entries.filter((entry) => entry.group === "pages").slice(0, 8).map(entryOption)));
    sections.push(buildGroup(T("navigation.search.actions"), state.entries.filter((entry) => entry.group === "actions").map(entryOption)));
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
    const groups = [["pages", T("navigation.search.pages")], ["settings", T("navigation.tabs.settings")], ["tools", T("navigation.tabs.tools")], ["actions", T("navigation.search.actions")]]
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
  }
  const filled = sections.filter(Boolean);
  if (!filled.length || (!state.options.length && query && !state.loading)) {
    list.replaceChildren(...filled, node("div", "cw-search-note", T("navigation.search.empty", { query: state.query.trim() })));
  } else {
    list.replaceChildren(...filled);
  }
  setActive(state.options.length ? 0 : -1, false);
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
  close();
  option.run();
}

async function fetchTitles(query) {
  const seq = ++state.seq;
  state.abort?.abort();
  if (state.cache.has(query)) {
    state.titles = state.cache.get(query);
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
    const params = new URLSearchParams({ q: episode?.title || query, limit: String(TITLE_LIMIT) });
    if (episode) params.set("kind", "show");
    const url = window.CW?.ProfileViewAs?.scope?.(`/api/profile/search?${params}`) || `/api/profile/search?${params}`;
    const response = await fetch(url, { signal: abort.signal, headers: { Accept: "application/json" }, cache: "no-store" });
    const data = response.ok ? await response.json() : null;
    if (seq !== state.seq) return;
    if (!data?.ok) throw new Error("search_failed");
    const items = Array.isArray(data.items) ? data.items : [];
    state.cache.set(query, items);
    while (state.cache.size > CACHE_MAX) state.cache.delete(state.cache.keys().next().value);
    state.titles = items;
    state.titleQuery = query;
    state.loading = false;
    render();
    pressEnter();
  } catch (error) {
    if (abort.signal.aborted || seq !== state.seq) return;
    state.titles = [];
    state.titleQuery = query;
    state.loading = false;
    state.failed = true;
    render();
    pressEnter();
  }
}

function pressEnter() {
  if (!state.enter) return;
  state.enter = false;
  choose(state.active);
}

function onInput() {
  state.query = state.input.value;
  state.enter = false;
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
  closer.append(node("kbd", "", "Esc"), icon("close"));
  field.append(icon("search"), input, closer);
  const list = node("div", "cw-search-list");
  list.id = "cw-search-list";
  list.setAttribute("role", "listbox");
  list.setAttribute("aria-label", T("navigation.search.label"));
  const foot = node("div", "cw-search-foot");
  foot.setAttribute("aria-hidden", "true");
  const hint = (keys, label) => {
    const part = node("span");
    keys.forEach((key) => part.append(node("kbd", "", key)));
    part.append(document.createTextNode(label));
    return part;
  };
  foot.append(hint(["↑", "↓"], T("navigation.search.move")), hint(["↵"], T("common.actions.open")), hint(["Esc"], T("common.actions.close")));
  dialog.append(field, list, foot);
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
  window.clearTimeout(state.timer);
  state.seq += 1;
  state.abort?.abort();
  Object.assign(state, { query: "", titles: [], titleQuery: "", loading: false, failed: false, enter: false, abort: null });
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
    state.input.value = "";
    state.dialog.showModal();
    document.getElementById("cw-search-button")?.setAttribute("aria-expanded", "true");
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
