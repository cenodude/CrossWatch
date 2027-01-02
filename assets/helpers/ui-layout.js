/* assets/helpers/ui-layout.js */
/* CrossWatch - Saved page layout for desktop and phone */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  if (window.CW?.UILayout) return;
  const root = document.documentElement;
  const phone = window.matchMedia("(max-width:760px)");
  const HOSTS = { hub_overview: ".cw-hub-blocks", hub_tabs: ".cw-profile-tabs", sync_widgets: ".cw-dashboard-widgets" };
  const SCROLLERS = ".trk-calendar,#profile-progress,#profile-upnext-row,#profile-discover-row,.cw-hub-spot-rail";
  const LOOKS = { covers: "2", playback: "default", overview: "default", discover: "artwork" };
  const clone = (value) => JSON.parse(JSON.stringify(value));
  const read = () => {
    try { return JSON.parse(root.dataset.cwLayout || "null"); } catch { return null; }
  };

  let layout = read();
  let confirmed = layout && clone(layout);
  let waiting = 0;
  let queue = Promise.resolve();

  const device = () => (phone.matches ? "phone" : "desktop");
  const get = (name, surface) => layout?.[name]?.[surface] || null;
  const hidden = (surface, key, name = device()) => !!get(name, surface)?.hidden?.includes(key);
  const order = (surface, name = device()) => [...(get(name, surface)?.order || [])];
  const defaults = (surface) => clone(layout?.defaults?.[surface] || {});
  const look = (name) => (device() === "phone" && layout?.phone?.phone_look?.[name]) || LOOKS[name];
  const style = (key, surface = "hub_overview") => (device() === "desktop" ? layout?.desktop?.[surface]?.style?.[key] || layout?.defaults?.[surface]?.style?.[key] : surface === "hub_discover" || key === "discover" ? look("discover") : "") || "default";
  const isMap = (value) => !!value && typeof value === "object" && !Array.isArray(value);
  const isSet = (path) => !!layout?.set?.includes(path);

  function sortNodes(host, keys) {
    const nodes = [...host.children].filter((node) => node.dataset.lay);
    const wanted = [...nodes].sort((a, b) => keys.indexOf(a.dataset.lay) - keys.indexOf(b.dataset.lay));
    if (!wanted.length || wanted.every((node, index) => node === nodes[index])) return;
    const places = [...host.querySelectorAll(SCROLLERS)].map((node) => [node, node.scrollLeft]);
    const focused = host.contains(document.activeElement) ? document.activeElement : null;
    const mark = document.createComment("");
    nodes[0].before(mark);
    mark.replaceWith(...wanted);
    for (const [node, left] of places) if (left) node.scrollLeft = left;
    if (focused && focused !== document.activeElement) focused.focus({ preventScroll: true });
  }

  function apply(source = "") {
    if (!layout) return;
    root.dataset.cwLabels = layout.phone?.phone_nav?.labels || "default";
    root.dataset.cwLook = Object.entries(layout.phone?.phone_look || {}).filter(([name, value]) => value !== LOOKS[name]).map(([name, value]) => `${name}-${value}`).join(" ");
    root.dataset.cwPhoneOff = (layout.phone?.sync_phone?.hidden || []).join(" ");
    for (const [surface, selector] of Object.entries(HOSTS)) {
      const host = document.querySelector(selector);
      if (!host) continue;
      for (const node of host.querySelectorAll(":scope > [data-lay]")) {
        const key = node.dataset.lay;
        node.dataset.off = ["desktop", "phone"].filter((name) => hidden(surface, key, name)).join(" ");
        if (node.dataset.style) node.dataset.style = get("desktop", surface)?.style?.[key] || "default";
        for (const name of ["desktop", "phone"]) node.style.setProperty(`--lay-${name}`, String(order(surface, name).indexOf(key)));
      }
      sortNodes(host, order(surface));
    }
    if (source) window.dispatchEvent(new CustomEvent("cw:layout-changed", { detail: { source } }));
  }

  function take(next, source) {
    if (!next) return;
    confirmed = clone(next);
    if (waiting || JSON.stringify(next) === JSON.stringify(layout)) return;
    layout = clone(next);
    apply(source);
  }

  async function send(change) {
    const response = await fetch("/api/profile", {
      method: "POST",
      credentials: "same-origin",
      cache: "no-store",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ preferences: { layout: change } }),
    });
    const data = await response.json().catch(() => ({}));
    if (!response.ok || data?.ok === false || !data?.layout) throw new Error(data?.error || `HTTP ${response.status}`);
    return data.layout;
  }

  function save(change) {
    if (!layout) return Promise.reject(new Error("layout unavailable"));
    const next = clone(layout);
    for (const [name, surfaces] of Object.entries(change)) {
      for (const [surface, value] of Object.entries(surfaces)) {
        const saved = next[name][surface] || {};
        next[name][surface] = { ...saved, ...Object.fromEntries(Object.entries(clone(value)).map(([field, item]) => [field, isMap(item) ? { ...saved[field], ...item } : item])) };
        if (!next.set.includes(`${name}.${surface}`)) next.set.push(`${name}.${surface}`);
      }
    }
    layout = next;
    waiting += 1;
    apply("change");
    const result = queue.then(() => send(change));
    queue = result.then((saved) => {
      waiting -= 1;
      take(saved, "saved");
    }, () => {
      waiting -= 1;
      take(confirmed, "failed");
    });
    return result.then(() => queue);
  }

  async function refresh() {
    if (!layout || waiting) return;
    try {
      const response = await fetch("/api/profile", { credentials: "same-origin", cache: "no-store" });
      if (response.ok) take((await response.json())?.layout, "refresh");
    } catch {}
  }

  const stored = (key) => {
    try { return localStorage.getItem(key); } catch { return null; }
  };
  const storedMap = (key) => {
    try {
      const value = JSON.parse(stored(key) || "null");
      return isMap(value) ? value : null;
    } catch { return null; }
  };
  const OLD_LANES = [["watchlist", "large"], ["ratings", "large"], ["history", "small"], ["progress", "small"], ["playlists", "small"], ["collection", "small"]];
  const oldLaneDefault = (raw) => OLD_LANES.every(([key, size], index) => (key === "collection" && raw[key] == null) || (isMap(raw[key]) && Number(raw[key].order) === index && raw[key].size === size && raw[key].hidden === false));

  function oldBlocks(raw, surface, choices) {
    const base = defaults(surface);
    const row = (key) => (isMap(raw[key]) ? raw[key] : {});
    const at = (key) => (Number.isFinite(+row(key).order) ? +row(key).order : base.order.indexOf(key));
    const out = { order: [...base.order].sort((a, b) => at(a) - at(b)), hidden: base.order.filter((key) => row(key).hidden === true) };
    for (const [field, pick] of Object.entries(choices)) out[field] = Object.fromEntries(base.order.map((key) => [key, pick(row(key), base[field][key], key)]));
    return out;
  }

  function importBrowserLayout() {
    if (!layout?.defaults?.sync_lanes) return;
    const change = { desktop: {}, phone: {} };
    const add = (name, surface, value) => {
      if (!value || isSet(`${name}.${surface}`)) return;
      const base = defaults(surface);
      if (Object.keys(value).some((field) => JSON.stringify(value[field]) !== JSON.stringify(base[field]))) change[name][surface] = value;
    };
    const lanes = storedMap("cw.syncHub.layout.v1");
    if (lanes && !oldLaneDefault(lanes)) {
      const value = oldBlocks(lanes, "sync_lanes", { size: (row, size) => (["small", "large"].includes(row.size) ? row.size : size) });
      add("desktop", "sync_lanes", value);
      add("phone", "sync_lanes", { order: value.order, hidden: value.hidden });
    }
    const widgets = storedMap("cw.dashboardWidgets.layout.v3");
    if (widgets) {
      const size = (row, base) => (["small", "large"].includes(row.size) ? row.size : base) === "large" ? "large" : +row.span === 2 ? "wide" : "small";
      add("desktop", "sync_widgets", oldBlocks(widgets, "sync_widgets", {
        size,
        view: (row, base, key) => {
          const posters = size(row, defaults("sync_widgets").size[key]) === "large" ? row.horizontalView === "poster" : row.view === "icon" || (row.view !== "grid" && key === "watchlist");
          return posters ? "posters" : "cards";
        },
      }));
    }
    add("phone", "sync_phone", { hidden: [...(stored("cw.mobile.syncResults") === "1" ? [] : ["results"]), ...(stored("cw.mobile.providerStats") === "0" ? ["statistics"] : [])] });
    const found = Object.fromEntries(Object.entries(change).filter(([, surfaces]) => Object.keys(surfaces).length));
    if (Object.keys(found).length) void save(found).catch(() => {});
  }

  window.CW = window.CW || {};
  window.CW.UILayout = { get ready() { return !!layout; }, device, get, hidden, order, style, look, defaults, looks: () => ({ ...LOOKS }), isSet, save, refresh };
  phone.addEventListener("change", () => apply("device"));
  window.addEventListener("pageshow", (event) => { if (event.persisted) void refresh(); });
  importBrowserLayout();
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", () => apply(), { once: true });
  else apply();
})();
