/* assets/js/main.js */
/* CrossWatch - Main UI Module */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

(() => {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const cfg = window._cfgCache;
  const key = cfg?.tmdb?.api_key;
  const hasTmdb = typeof key === "string" ? key.trim().length > 0 : !!key;
  if (cfg && (cfg.ui?.show_playingcard === false || !hasTmdb)) {
    document.documentElement.classList.add("cw-playing-card-disabled");
  }
})();

(() => {
  const featureMeta = window.CW?.FeatureMeta || {};
  const featureLabel = (key) => featureMeta.label?.(key) || String(key || "");
  const FEATS = [
    ["watchlist", "movie"],
    ["ratings", "star"],
    ["history", "play_arrow"],
    ["progress", "timelapse"],
    ["playlists", "queue_music"],
    ["collection", "inventory_2"]
  ].map(([key, icon]) => ({ key, icon, label: featureLabel(key) }));
  const FEAT_KEYS = FEATS.map((f) => f.key);
  const LAYOUT_KEY = "cw.syncHub.layout.v1";
  const DEFAULT_LAYOUT = {
    watchlist: { order: 0, size: "small", hidden: false },
    ratings: { order: 1, size: "small", hidden: false },
    history: { order: 2, size: "small", hidden: false },
    progress: { order: 3, size: "small", hidden: false },
    playlists: { order: 4, size: "small", hidden: false },
    collection: { order: 5, size: "small", hidden: false }
  };
  const LEGACY_DEFAULT_LAYOUT = {
    watchlist: { order: 0, size: "large", hidden: false },
    ratings: { order: 1, size: "large", hidden: false },
    history: { order: 2, size: "small", hidden: false },
    progress: { order: 3, size: "small", hidden: false },
    playlists: { order: 4, size: "small", hidden: false },
    collection: { order: 5, size: "small", hidden: false }
  };
  const DEFAULT_ENABLED = { watchlist: true, ratings: true, history: true, progress: true, playlists: true, collection: true };
  const EMPTY_ENABLED = () => Object.fromEntries(FEAT_KEYS.map((k) => [k, false]));
  const mkLane = () => ({ added: 0, removed: 0, updated: 0, spotAdd: [], spotRem: [], spotUpd: [] });
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const safe = (fn, ...args) => {
    try { return fn?.(...args); } catch {}
  };
  const nowTs = () => Date.now();
  const parseTs = (v) => {
    let n = typeof v === "number" ? v : Date.parse(v || 0);
    if (!Number.isFinite(n)) return 0;
    return n < 1e12 ? n * 1000 : n;
  };
  const last25 = (arr) => arr.slice(-25).reverse();
  const laneHasCounts = (lane) => (+lane?.added || 0) + (+lane?.removed || 0) + (+lane?.updated || 0) > 0;
  const on = (target, names, fn) => names.forEach((name) => target.addEventListener(name, fn));

  const elProgress = document.getElementById("ux-progress");
  const elLanes = document.getElementById("ux-lanes");
  const elSpot = document.getElementById("ux-spotlight");
  if (!elProgress || !elLanes || !elSpot) return;

  const sync = new window.SyncBar({
    el: elProgress,
    onStart: () => safe(window.startRunVisuals, true),
    onStop: () => safe(window.stopRunVisuals)
  });
  window.syncBar = sync;
  (window.CW ||= {}).syncBar = sync;

  let summary = null;
  window.CW.getRunSummary = () => summary;
  let summaryRevision = 0;
  let enabledFromPairs = null;
  let lastPairsAt = 0;
  let lastSummaryEventAt = 0;
  let renderTO = null;
  let lastRenderAt = 0;
  let finishedForRun = null;
  let prevRunKey = null;
  let sumBusy = false;
  let sumAbort = null;
  let logHydratedForRun = null;
  let pairsRefreshTO = null;
  let spotsModal = null;
  let esSummary = null;
  let esLogs = null;
  let runButtonWired = false;
  let hubLayoutHost = null;
  let dragLaneKey = "";
  const hydratedLanes = Object.create(null);
  const lastCounts = Object.create(null);
  const lastLaneTs = Object.fromEntries(FEAT_KEYS.map((k) => [k, 0]));

  const runKeyOf = (s) => s?.run_id || s?.run_uuid || s?.raw_started_ts || (s?.started_at ? Date.parse(s.started_at) : null);
  const defaultEnabledMap = () => ({ ...DEFAULT_ENABLED });
  const getEnabledMap = () => enabledFromPairs ?? (summary?.enabled || defaultEnabledMap());
  const normalizeLayout = (raw) => Object.fromEntries(FEAT_KEYS
    .map((key, idx) => {
      const base = DEFAULT_LAYOUT[key];
      const row = raw?.[key] && typeof raw[key] === "object" ? raw[key] : {};
      const order = Number.isFinite(+row.order) ? +row.order : base.order;
      return [key, { order, size: ["small", "large"].includes(row.size) ? row.size : base.size, hidden: row.hidden === true, _idx: idx }];
    })
    .sort((a, b) => a[1].order - b[1].order || a[1]._idx - b[1]._idx)
    .map(([key, row], order) => [key, { order, size: row.size, hidden: row.hidden }]));
  const isLegacyDefaultLayout = (raw) => {
    if (!raw || typeof raw !== "object") return false;
    const legacyKeys = ["watchlist", "ratings", "history", "progress", "playlists"];
    const legacyMatch = legacyKeys.every((key) => {
      const row = raw[key];
      const legacy = LEGACY_DEFAULT_LAYOUT[key];
      return row && typeof row === "object" && Number(row.order) === legacy.order && row.size === legacy.size && row.hidden === legacy.hidden;
    });
    if (!legacyMatch) return false;
    const collection = raw.collection;
    if (collection == null) return true;
    const legacy = LEGACY_DEFAULT_LAYOUT.collection;
    return typeof collection === "object" && Number(collection.order) === legacy.order && collection.size === legacy.size && collection.hidden === legacy.hidden;
  };
  const readLayout = () => {
    try {
      const raw = JSON.parse(localStorage.getItem(LAYOUT_KEY) || "null");
      if (isLegacyDefaultLayout(raw)) {
        try { localStorage.setItem(LAYOUT_KEY, JSON.stringify(DEFAULT_LAYOUT)); } catch {}
        return normalizeLayout(DEFAULT_LAYOUT);
      }
      return normalizeLayout(raw);
    }
    catch { return normalizeLayout(null); }
  };
  let hubLayout = readLayout();
  const persistLayout = () => {
    try { localStorage.setItem(LAYOUT_KEY, JSON.stringify(hubLayout)); } catch {}
  };
  const orderedFeats = (includeHidden = false) => FEATS
    .map((feat) => ({ ...feat, layout: hubLayout[feat.key] || DEFAULT_LAYOUT[feat.key] }))
    .filter((feat) => includeHidden || !feat.layout.hidden)
    .sort((a, b) => a.layout.order - b.layout.order);
  const getDisplayFeats = () => FEATS;
  const getVisibleFeats = () => orderedFeats(false);
  const fmtDelta = (a, r, u) => [a && `+${a}`, r && `-${r}`, u && `~${u}`].filter(Boolean).join(" / ");

  const fetchJSON = async (url, fallback = null, signal) => {
    try {
      const r = await fetch(`${url}${url.includes("?") ? "&" : "?"}_ts=${nowTs()}`, { credentials: "same-origin", cache: "no-store", signal });
      return r.ok ? await r.json() : fallback;
    } catch {
      return fallback;
    }
  };

  const authSetupPending = () => window.cwIsAuthSetupPending?.() === true;
  const managedReadOnly = () => document.documentElement?.dataset?.cwRole === "user" && document.documentElement?.dataset?.cwPermWrite !== "on";

  const ensureOpsStatusDock = () => {
    const card = document.querySelector("#ops-card");
    const row = card?.querySelector?.(".action-row");
    if (!card || !row) return;
    let dock = Array.from(card.children || []).find((node) => node?.classList?.contains("cw-status-dock")) || row.querySelector(".cw-status-dock");
    if (!dock) dock = Object.assign(document.createElement("div"), { className: "cw-status-dock" });
    if (dock.parentElement !== card || dock.previousElementSibling !== row) row.insertAdjacentElement("afterend", dock);
  };
  ensureOpsStatusDock();
  window.addEventListener("cw:ops-layout-refresh", ensureOpsStatusDock);

  const toInt = (v) => Number.isInteger(v) ? v : typeof v === "number" && Number.isFinite(v) && Math.floor(v) === v ? v : typeof v === "string" && /^\d+$/.test(v.trim()) ? parseInt(v.trim(), 10) : null;
  const titleOf = (x) => {
    if (typeof x === "string") return x;
    if (!x || typeof x !== "object") return "item";
    const key = String(x.key || "");
    const show = String(x.series_title || x.show_title || "").trim();
    const rawTitle = String(x.title || "").trim();
    const looksLikeIdLabel = (v) => {
      const s = String(v || "").trim().toLowerCase();
      if (!s) return false;
      if (key && s === key.trim().toLowerCase()) return true;
      return /^(tmdb|imdb|tvdb|trakt|slug|mdblist|mal|anilist|kitsu):/.test(s);
    };
    const mKey = key.match(/#s(\d{1,3})e(\d{1,3})/i);
    const mRaw = rawTitle.match(/^s(\d{1,3})e(\d{1,3})$/i);
    let season = toInt(x.season), episode = toInt(x.episode), type = String(x.type || "").toLowerCase();
    if (mKey) [season, episode] = [season ?? +mKey[1], episode ?? +mKey[2]];
    if (mRaw) [season, episode] = [season ?? +mRaw[1], episode ?? +mRaw[2]];
    if (type === "episode" || mKey || mRaw || (show && season != null && episode != null)) {
      if (show && season != null && episode != null) return `${show} - S${String(season).padStart(2, "0")}E${String(episode).padStart(2, "0")}`;
      if (typeof x.display_title === "string" && /S\d{2}E\d{2}/i.test(x.display_title)) return x.display_title.trim();
      if (show) return show;
    }
    if (typeof x.display_title === "string" && x.display_title.trim()) return x.display_title.trim();
    if (type === "season") {
      const seasonLabel = rawTitle || (toInt(x.season) != null ? T("common.media.seasonN", { n: String(toInt(x.season)) }) : "");
      return show && seasonLabel ? `${show} - ${seasonLabel}` : show || seasonLabel || "item";
    }
    if ((type === "show" || type === "anime") && show && looksLikeIdLabel(rawTitle)) return show;
    const title = String(x.title || x.name || "").trim();
    if (show && looksLikeIdLabel(title)) return show;
    return show && title && show.toLowerCase() === title.toLowerCase() ? show : title || x.series_title || x.name || x.key || "item";
  };

  const synthSpots = (items, key) => {
    const arr = Array.isArray(items) ? [...items] : [];
    const tsOf = (it) => {
      const v = it?.ts ?? it?.seen_ts ?? it?.sync_ts ?? it?.ingested_ts ?? it?.watched_at ?? it?.rated_at ?? 0;
      const n = typeof v === "number" ? v : Date.parse(v);
      return Number.isFinite(n) ? n : 0;
    };
    arr.sort((a, b) => tsOf(b) - tsOf(a));
    const out = { a: [], r: [], u: [] };
    for (const it of arr) {
      const act = String(it?.action || it?.op || it?.change || "").toLowerCase();
      const tag = key === "history" && (it?.watched || it?.watched_at || act.includes("watch") || act.includes("scrobble")) ? "a"
        : key === "ratings" && (act.includes("rate") || "rating" in (it || {})) ? "a"
        : key === "progress" && ["progress", "resume", "position", "offset"].some((s) => act.includes(s)) ? "u"
        : key === "playlists" && (act.includes("add") || act.includes("playlist")) ? "a"
        : act.includes("add") ? "a"
        : ["rem", "del", "unwatch"].some((s) => act.includes(s)) ? "r"
        : "u";
      const bucket = out[tag];
      if (bucket.length < 3) bucket.push(titleOf(it));
      if (out.a.length + out.r.length + out.u.length >= 3) break;
    }
    return out;
  };

  const guardLaneOverwrite = (key, payload, ts = nowTs()) => {
    const sum = (+payload.added || 0) + (+payload.removed || 0) + (+payload.updated || 0);
    const prev = hydratedLanes[key];
    const prevSum = prev ? (+prev.added || 0) + (+prev.removed || 0) + (+prev.updated || 0) : 0;
    if (sync.isRunning() && sum === 0 && prevSum > 0) return false;
    if (ts < (lastLaneTs[key] || 0)) return false;
    lastLaneTs[key] = ts;
    return true;
  };

  const summaryVisible = () => {
    const scope = String(window.CW?.OverviewProfile?.id || "");
    return !scope || (summary?.summary_scope === scope && summary?.details_available === true);
  };

  const getLaneStats = (sum, key) => {
    if (!summaryVisible()) return mkLane();
    const f = sum?.features?.[key] || sum?.[key] || {};
    const out = {
      added: (f.added ?? 0) | 0,
      removed: (f.removed ?? 0) | 0,
      updated: (f.updated ?? 0) | 0,
      items: Array.isArray(f.items) ? f.items : [],
      spotAdd: Array.isArray(f.spotlight_add) ? f.spotlight_add : [],
      spotRem: Array.isArray(f.spotlight_remove) ? f.spotlight_remove : [],
      spotUpd: Array.isArray(f.spotlight_update) ? f.spotlight_update : []
    };
    const prev = hydratedLanes[key];
    const prevHasSpots = !!((prev?.spotAdd?.length || 0) + (prev?.spotRem?.length || 0) + (prev?.spotUpd?.length || 0));
    const outHasSpots = !!(out.spotAdd.length + out.spotRem.length + out.spotUpd.length);
    if (!out.added && !out.removed && !out.updated && hydratedLanes[key] && sync.isRunning()) return { ...hydratedLanes[key] };
    if (!outHasSpots && prevHasSpots) {
      out.spotAdd = Array.isArray(prev?.spotAdd) ? prev.spotAdd : out.spotAdd;
      out.spotRem = Array.isArray(prev?.spotRem) ? prev.spotRem : out.spotRem;
      out.spotUpd = Array.isArray(prev?.spotUpd) ? prev.spotUpd : out.spotUpd;
    }
    if (!out.spotAdd.length && !out.spotRem.length && !out.spotUpd.length && out.items.length) {
      const s = synthSpots(out.items, key);
      out.spotAdd = s.a; out.spotRem = s.r; out.spotUpd = s.u;
    }
    if (guardLaneOverwrite(key, out)) hydratedLanes[key] = out;
    return out;
  };

  const laneState = (key) => {
    if (!getEnabledMap()[key]) return "skip";
    if (summary?.exit_code != null && summary.exit_code !== 0) return "err";
    return sync.isRunning() ? "run" : sync.state().timeline.done ? "ok" : "skip";
  };

  const ensureSpotsModal = () => {
    if (spotsModal) return spotsModal;
    spotsModal = Object.assign(document.createElement("div"), { id: "ux-spots-modal", className: "ux-spots-modal hidden" });
    spotsModal.innerHTML = `<div class="ux-spots-backdrop"></div><div class="ux-spots-card"><div class="ux-spots-h"><div class="ux-spots-title"></div><button class="ux-spots-close" aria-label="${TH("common.actions.close")}">✕</button></div><div class="ux-spots-body"></div></div>`;
    document.body.appendChild(spotsModal);
    const close = () => spotsModal?.classList.add("hidden");
    spotsModal.querySelector(".ux-spots-close").onclick = close;
    spotsModal.querySelector(".ux-spots-backdrop").onclick = close;
    document.addEventListener("keydown", (e) => e.key === "Escape" && close());
    return spotsModal;
  };

  const openSpotsModal = (label, buckets) => {
    const modal = ensureSpotsModal();
    const body = modal.querySelector(".ux-spots-body");
    const meta = { add: ["t-add", T("dashboard.stats.added"), "mdi mdi-plus"], rem: ["t-rem", T("dashboard.stats.removed"), "mdi mdi-delete-outline"], upd: ["t-upd", T("dashboard.spots.updated"), "mdi mdi-sync"] };
    const stampOf = (it) => !it || typeof it === "string" ? 0 : parseTs(it.added_at ?? it.listed_at ?? it.watched_at ?? it.rated_at ?? it.last_watched_at ?? it.user_rated_at ?? it.ts ?? it.seen_ts ?? it.ingested_ts ?? it.sync_ts ?? 0);
    const all = ["add", "rem", "upd"].flatMap((kind) => (buckets[kind] || []).map((it) => typeof it === "object" && it ? { ...it, __kind: kind } : { title: it, __kind: kind }));
    const rows = all.sort((a, b) => stampOf(b) - stampOf(a)).slice(0, 25);
    const hasRem = (buckets.rem || []).length > 0;
    const columns = hasRem ? [rows.filter((it) => it.__kind !== "rem"), rows.filter((it) => it.__kind === "rem")] : [rows.filter((it) => it.__kind !== "rem")];
    const mkCol = (items) => !items.length ? `<div class="muted small">${TH("dashboard.spots.noItems")}</div>` : items.map((it) => {
      const [cls, text, icon] = meta[it.__kind] || meta.add;
      const d = stampOf(it) ? (window.CW?.ProfileDateTime?.format?.(new Date(stampOf(it)), { day: "numeric", month: "numeric", year: "numeric" }) ?? new Date(stampOf(it)).toLocaleDateString()) : "";
      return `<div class="ux-sec-row"><span class="tag ${cls}"><i class="${icon}"></i> ${text}</span><span class="ux-title">${esc(titleOf(it))}</span>${d ? `<span class="ux-date">${esc(d)}</span>` : ""}</div>`;
    }).join("");
    modal.querySelector(".ux-spots-title").textContent = `${label} - last 25`;
    body.classList.toggle("single", !hasRem);
    body.innerHTML = columns.map((items, i) => `<div class="ux-col ${hasRem ? i ? "ux-col-rem" : "ux-col-add" : "ux-col-full"}">${mkCol(items)}</div>`).join("");
    modal.classList.remove("hidden");
  };

  const laneArtOn = () => {
    const cfg = window._cfgCache && typeof window._cfgCache === "object" ? window._cfgCache : {};
    return cfg.tmdb_configured === true || !!String(cfg.tmdb?.api_key || "").trim();
  };

  const spotPoster = (item, size = "w92") => {
    if (!item || typeof item !== "object") return "";
    const type = String(item.type || "").toLowerCase(), ids = item.ids || {}, showIds = item.show_ids || {};
    const movie = type === "movie" || (!type && !showIds.tmdb && !item.series_title && !item.show_title);
    const kind = movie ? "movie" : "tv";
    const tmdb = String((movie ? ids.tmdb : showIds.tmdb || (["show", "anime"].includes(type) ? ids.tmdb : "")) || "");
    return /^\d{1,10}$/.test(tmdb) ? `/art/tmdb/${kind}/${tmdb}?fallback=2&size=${size}${window.CW?.ArtChoice?.param?.(kind, tmdb) || ""}` : "";
  };

  const spotQuery = (item) => item && typeof item === "object" ? String(item.title || item.series_title || item.show_title || item.name || "").trim() : "";

  let spotPeek = null;
  const hideSpotPeek = () => spotPeek?.classList.remove("is-on");
  const showSpotPeek = (img) => {
    const box = img.closest(".spot-art")?.getBoundingClientRect();
    if (!box) return;
    if (!spotPeek) {
      spotPeek = Object.assign(document.createElement("div"), { className: "spot-peek" });
      spotPeek.setAttribute("aria-hidden", "true");
      spotPeek.append(Object.assign(document.createElement("img"), { alt: "", decoding: "async" }));
      document.body.append(spotPeek);
    }
    const peekImg = spotPeek.firstChild, small = img.getAttribute("src") || "", large = small.replace("size=w92", "size=w185");
    spotPeek.dataset.src = large;
    peekImg.src = small;
    if (large !== small) {
      const hi = new Image();
      hi.onload = () => { if (spotPeek.dataset.src === large) peekImg.src = large; };
      hi.src = large;
    }
    const w = spotPeek.offsetWidth || 112, h = spotPeek.offsetHeight || 168;
    const left = Math.max(8, Math.min(box.left - 6, window.innerWidth - w - 8));
    const top = Math.max(8, Math.min(box.top + box.height / 2 - h / 2, window.innerHeight - h - 8));
    spotPeek.style.left = `${Math.round(left)}px`;
    spotPeek.style.top = `${Math.round(top)}px`;
    spotPeek.style.transformOrigin = `${Math.round(box.left + box.width / 2 - left)}px ${Math.round(box.top + box.height / 2 - top)}px`;
    requestAnimationFrame(() => spotPeek.classList.add("is-on"));
  };
  if (elLanes) {
    elLanes.addEventListener("pointerover", (ev) => {
      const img = ev.pointerType === "mouse" ? ev.target.closest?.(".spot-art img") : null;
      if (img) showSpotPeek(img);
    });
    elLanes.addEventListener("pointerout", (ev) => { if (ev.target.closest?.(".spot-art img")) hideSpotPeek(); });
    window.addEventListener("scroll", hideSpotPeek, { passive: true, capture: true });
  }

  const openLaneEvents = (runId, feature, q = "") => {
    hideSpotPeek();
    window.openEvents?.({ domain: "sync", mode: "titles", visibility: "all", runId, what: feature, q });
  };

  const createSpotRow = (kind, item, link = null) => {
    const row = Object.assign(document.createElement("div"), { className: `spot spot-${kind}` });
    const art = laneArtOn() ? spotPoster(item) : "";
    row.innerHTML = `${laneArtOn() ? `<div class="spot-art" aria-hidden="true">${art ? `<img src="${esc(art)}" alt="" loading="lazy" decoding="async">` : ""}</div>` : ""}${kind === "add" ? "" : `<i class="spot-mark" role="img" aria-label="${esc(T(kind === "rem" ? "dashboard.main.removed" : "dashboard.main.updated"))}">${kind === "rem" ? "\u2212" : "~"}</i>`}<span></span>`;
    row.lastChild.textContent = titleOf(item);
    row.querySelector(".spot-art img")?.addEventListener("error", (event) => event.currentTarget.remove(), { once: true });
    const q = link ? spotQuery(item) : "";
    if (q) {
      row.classList.add("spot-link");
      row.tabIndex = 0;
      row.setAttribute("role", "link");
      row.title = T("sync.guards.openEvents");
      const open = () => openLaneEvents(link.runId, link.feature, q);
      row.addEventListener("click", (event) => { if (!event.target.closest(".chip.more")) open(); });
      row.addEventListener("keydown", (event) => { if (event.key === "Enter" && event.target === row) { event.preventDefault(); open(); } });
    }
    return row;
  };

  const lastSynced = (key) => window.Insights?.lastSynced?.(key) || null;

  const ratingText = (value) => {
    const rating = Number(value);
    return rating > 0 ? `${rating.toLocaleString((window.CW?.I18n || window.__cwI18n)?.locale, { maximumFractionDigits: 1 })}/10` : "";
  };

  const lastDetailText = (key, detail) => {
    if (detail.op === "remove") return T("dashboard.stats.removed");
    if (key === "ratings" && ratingText(detail.rating)) return ratingText(detail.rating);
    if (key === "history" || key === "progress") {
      if (detail.episodes) return T("profile.calendar.episodes", { count: detail.episodes });
      return detail.episode == null ? "" : `S${String(detail.season).padStart(2, "0")}E${String(detail.episode).padStart(2, "0")}`;
    }
    return T(detail.op === "update" ? "dashboard.spots.updated" : "dashboard.stats.added");
  };

  const createLastSynced = (key, last) => {
    const strip = Object.assign(document.createElement("div"), { className: "lane-last", hidden: true, tabIndex: 0, title: T("sync.guards.openEvents") });
    strip.setAttribute("role", "link");
    const [first] = last.items;
    const when = new Intl.RelativeTimeFormat((window.CW?.I18n || window.__cwI18n)?.locale || undefined, { numeric: "auto" }).format(-last.ago, "day");
    const detail = lastDetailText(key, first.detail);
    const covers = laneArtOn() ? last.items.slice(0, 3).map((item) => spotPoster(item)) : [];
    strip.innerHTML = `${covers.length ? `<div class="lane-last-art" aria-hidden="true">${covers.map((src) => `<span>${src ? `<img src="${esc(src)}" alt="" loading="lazy" decoding="async">` : ""}</span>`).join("")}</div>` : ""}<div class="lane-last-text"><div class="lane-last-when">${TH("dashboard.lanes.lastSynced", { when })}</div><div class="lane-last-title"><span>${esc(first.title)}</span>${detail ? `<b>${esc(detail)}</b>` : ""}</div>${last.count > 1 ? `<div class="lane-last-more">${TH("dashboard.spots.more", { count: last.count - 1 })}</div>` : ""}</div>`;
    strip.querySelectorAll("img").forEach((img) => img.addEventListener("error", () => img.remove(), { once: true }));
    const open = () => openLaneEvents("", key === "playlists" ? "" : key);
    strip.addEventListener("click", open);
    strip.addEventListener("keydown", (event) => { if (event.key === "Enter") { event.preventDefault(); open(); } });
    return strip;
  };

  const laneSettled = () => {
    const last = sync.lastRun();
    return summaryVisible() && !sync.isRunning() && (last ? last.changes != null : sync.state().timeline.done);
  };

  const emptyLaneText = (enabled, total, updatedOnly) => {
    if (!summaryVisible()) return T(summary ? "dashboard.lanes.noDetails" : "dashboard.lanes.loading");
    if (!enabled) return T("dashboard.lanes.notConfigured");
    if (total > 0) return T(updatedOnly ? "dashboard.insights.changesUpdated" : "dashboard.syncbar.changes", { count: total });
    if (laneSettled()) return T("dashboard.lanes.noChanges");
    return T(sync.lastRun() && !sync.isRunning() ? "dashboard.lanes.noDetails" : "dashboard.lanes.awaiting");
  };

  const saveAndRenderLayout = (next = hubLayout) => {
    hubLayout = normalizeLayout(next);
    persistLayout();
    renderLanes();
    renderHubLayoutStrip();
  };

  const patchLayout = (key, patch) => hubLayout[key] && saveAndRenderLayout({ ...hubLayout, [key]: { ...hubLayout[key], ...patch } });

  const moveLaneTo = (sourceKey, targetKey, after = false) => {
    if (!sourceKey || !targetKey || sourceKey === targetKey || !hubLayout[sourceKey] || !hubLayout[targetKey]) return;
    const keys = orderedFeats(true).map((feat) => feat.key).filter((key) => key !== sourceKey);
    const targetIdx = keys.indexOf(targetKey);
    keys.splice(targetIdx < 0 ? keys.length : targetIdx + (after ? 1 : 0), 0, sourceKey);
    saveAndRenderLayout(Object.fromEntries(keys.map((key, order) => [key, { ...hubLayout[key], order }])));
  };

  const renderHubLayoutStrip = () => {
    if (!hubLayoutHost) return;
    const hiddenCount = orderedFeats(true).filter((feat) => feat.layout.hidden).length + (window.CW?.DashboardWidgets?.hiddenCount?.() || 0);
    const unhideAll = hubLayoutHost.querySelector("[data-layout-action='show-all']");
    if (unhideAll) {
      const label = hiddenCount ? T("dashboard.layout.unhide", { count: hiddenCount }) : T("dashboard.layout.noHidden");
      unhideAll.disabled = hiddenCount === 0;
      unhideAll.title = label;
      unhideAll.setAttribute("aria-label", label);
      unhideAll.dataset.hiddenCount = String(hiddenCount);
      unhideAll.classList.toggle("has-hidden", hiddenCount > 0);
    }
    hubLayoutHost.classList.toggle("has-hidden", hiddenCount > 0);
  };

  const ensureHubLayoutStrip = () => {
    if (hubLayoutHost) return;
    const actions = document.querySelector("#ops-card .cw-main-card-head-actions");
    if (!actions) return;
    const refreshBtn = document.getElementById("btn-status-refresh");
    const wrap = Object.assign(document.createElement("div"), { className: "cw-hub-layout-strip" });
    wrap.setAttribute("aria-label", T("dashboard.layout.hiddenBlocks"));
    wrap.innerHTML = `
      <button type="button" class="iconbtn cw-hub-layout-toggle" title="${TH("dashboard.layout.tools")}" aria-label="${TH("dashboard.layout.tools")}" aria-expanded="false">
        <span class="material-symbols-rounded" aria-hidden="true">dashboard_customize</span>
      </button>
      <div class="cw-hub-layout-actions" aria-label="${TH("dashboard.layout.toolsActions")}">
        <button type="button" class="iconbtn cw-hub-refresh-proxy" title="${TH("dashboard.status.recheck")}" aria-label="${TH("dashboard.status.refresh")}"></button>
        <button type="button" class="iconbtn cw-hub-unhide-all" data-layout-action="show-all" title="${TH("dashboard.layout.noHidden")}" aria-label="${TH("dashboard.layout.unhideAll")}" disabled>
          <span class="material-symbols-rounded" aria-hidden="true">visibility</span>
        </button>
      </div>
      <span class="cw-hub-refresh-status" role="status" hidden>${TH("dashboard.status.checkingEllipsis")}</span>
    `;
    actions.insertBefore(wrap, refreshBtn || null);
    hubLayoutHost = wrap;
    hubLayoutHost.querySelector(".cw-hub-refresh-proxy").innerHTML = refreshBtn?.innerHTML || `<span class="material-symbols-rounded" aria-hidden="true">refresh</span>`;
    const toggleTools = (open) => {
      hubLayoutHost.classList.toggle("is-open", open);
      hubLayoutHost.querySelector(".cw-hub-layout-toggle")?.setAttribute("aria-expanded", open ? "true" : "false");
      document.getElementById("ux-lanes")?.classList.toggle("is-layout-mode", open);
    };
    hubLayoutHost.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button");
      if (!btn) return;
      if (btn.classList.contains("cw-hub-layout-toggle")) {
        ev.stopPropagation();
        toggleTools(!hubLayoutHost.classList.contains("is-open"));
      } else if (btn.dataset.layoutAction === "show-all") {
        toggleTools(false);
        saveAndRenderLayout(Object.fromEntries(FEAT_KEYS.map((key) => [key, { ...hubLayout[key], hidden: false }])));
        window.CW?.DashboardWidgets?.showAll?.();
      } else if (btn.classList.contains("cw-hub-refresh-proxy")) {
        document.getElementById("btn-status-refresh")?.click();
      }
    });
    document.addEventListener("click", (ev) => {
      if (!hubLayoutHost?.contains(ev.target) && !ev.target.closest('#btn-status-refresh, #ux-lanes .lane-controls')) toggleTools(false);
    });
    renderHubLayoutStrip();
  };
  window.addEventListener("cw:dashboard-widgets-layout-changed", renderHubLayoutStrip);
  window.addEventListener("load", renderHubLayoutStrip);

  const createLaneControls = (feat) => {
    const iconButton = (icon, title, cls = "") => {
      const node = Object.assign(document.createElement("button"), { className: `lane-control ${cls}`.trim(), type: "button", title });
      node.setAttribute("aria-label", title);
      node.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">${icon}</span>`;
      return node;
    };
    const controls = Object.assign(document.createElement("div"), { className: "lane-controls" });
    const drag = iconButton("drag_indicator", T("dashboard.layout.dragLane", { name: feat.label }), "lane-drag");
    drag.setAttribute("draggable", "true");
    drag.addEventListener("dragstart", (ev) => {
      dragLaneKey = feat.key;
      ev.dataTransfer.effectAllowed = "move";
      ev.dataTransfer.setData("text/plain", feat.key);
      ev.currentTarget.closest(".lane")?.classList.add("is-dragging");
    });
    drag.addEventListener("dragend", () => {
      dragLaneKey = "";
      document.querySelectorAll("#ux-lanes .lane").forEach((node) => {
        node.classList.remove("is-dragging", "is-drop-target");
        delete node.dataset.dropPosition;
      });
    });

    const size = feat.layout.size === "large" ? "small" : "large";
    const resize = iconButton(feat.layout.size === "large" ? "view_compact" : "view_agenda", T(size === "large" ? "dashboard.layout.makeLarge" : "dashboard.layout.makeSmall", { name: feat.label }));
    resize.addEventListener("click", (ev) => { ev.stopPropagation(); patchLayout(feat.key, { size }); });
    const hide = iconButton("visibility_off", T("dashboard.layout.hideLane", { name: feat.label }));
    hide.addEventListener("click", (ev) => { ev.stopPropagation(); patchLayout(feat.key, { hidden: true }); });
    controls.append(drag, resize, hide);
    return controls;
  };

  const wireLaneDrop = (lane, key) => {
    lane.addEventListener("dragover", (ev) => {
      if (!dragLaneKey || dragLaneKey === key) return;
      ev.preventDefault();
      ev.dataTransfer.dropEffect = "move";
      const r = lane.getBoundingClientRect();
      const horizontal = r.width >= r.height * 1.25;
      const after = horizontal
        ? ev.clientX > r.left + r.width / 2
        : ev.clientY > r.top + r.height / 2;
      lane.dataset.dropPosition = after ? "after" : "before";
      lane.classList.add("is-drop-target");
    });
    lane.addEventListener("dragleave", () => {
      lane.classList.remove("is-drop-target");
      delete lane.dataset.dropPosition;
    });
    lane.addEventListener("drop", (ev) => {
      ev.preventDefault();
      const after = lane.dataset.dropPosition === "after";
      lane.classList.remove("is-drop-target");
      delete lane.dataset.dropPosition;
      moveLaneTo(ev.dataTransfer.getData("text/plain") || dragLaneKey, key, after);
    });
  };

  const placeSpotMore = (lane, visible) => {
    const more = lane._spotMore, rows = lane.querySelectorAll(".lane-body > .spot:not(.muted)");
    const count = Math.max(0, Number(lane.dataset.spotTotal || 0) - visible);
    if (!more) return;
    if (!count || !visible) return void more.remove();
    more.textContent = T("dashboard.spots.more", { count });
    rows[visible - 1]?.appendChild(more);
  };

  const fitLaneSpots = () => {
    const lanes = [...elLanes.querySelectorAll(".lane[data-spot-base]")];
    for (const lane of lanes) {
      const base = Number(lane.dataset.spotBase || 0);
      lane.querySelectorAll(".lane-body > .spot:not(.muted)").forEach((row, index) => { row.style.display = index < base ? "" : "none"; });
      placeSpotMore(lane, base);
    }
    for (const lane of lanes) {
      const rows = [...lane.querySelectorAll(".lane-body > .spot:not(.muted)")], base = Number(lane.dataset.spotBase || 0);
      if (!base || rows.length <= base) continue;
      const box = lane.getBoundingClientRect(), body = lane.querySelector(".lane-body").getBoundingClientRect();
      const pad = parseFloat(getComputedStyle(lane).paddingBottom) || 0, gap = parseFloat(getComputedStyle(lane.querySelector(".lane-body")).rowGap) || 0;
      const rowHeight = rows[0].getBoundingClientRect().height + gap;
      const extra = rowHeight > 0 ? Math.max(0, Math.floor((box.bottom - pad - body.bottom) / rowHeight)) : 0;
      const visible = Math.min(rows.length, base + extra);
      rows.forEach((row, index) => { row.style.display = index < visible ? "" : "none"; });
      placeSpotMore(lane, visible);
    }
  };

  const fitLastSynced = () => {
    const strips = [...elLanes.querySelectorAll(".lane-last")];
    strips.forEach((strip) => { strip.hidden = true; strip.classList.remove("is-small"); });
    const room = strips.map((strip) => {
      const lane = strip.parentElement, pad = parseFloat(getComputedStyle(lane).paddingBottom) || 0;
      return lane.getBoundingClientRect().bottom - pad - strip.previousElementSibling.getBoundingClientRect().bottom - 5;
    });
    strips.forEach((strip, index) => {
      strip.hidden = false;
      if (strip.offsetHeight > room[index]) strip.classList.add("is-small");
      if (strip.offsetHeight > room[index]) strip.hidden = true;
    });
  };

  let laneFitFrame = 0;
  const queueLaneFit = () => {
    if (!laneFitFrame) laneFitFrame = requestAnimationFrame(() => { laneFitFrame = 0; fitLaneSpots(); fitLastSynced(); });
  };
  if ("ResizeObserver" in window) {
    const laneObserver = new ResizeObserver(queueLaneFit);
    for (const el of [elLanes, document.getElementById("stats-activity"), document.getElementById("stat-providers")]) if (el) laneObserver.observe(el);
  }

  function renderLanes() {
    hideSpotPeek();
    ensureHubLayoutStrip();
    const displayFeats = getVisibleFeats();
    const wrap = Object.assign(document.createElement("div"), { className: `lanes lanes-count-${displayFeats.length}` });
    const running = sync.isRunning();
    for (const feat of displayFeats) {
      const enabled = !!getEnabledMap()[feat.key];
      const { added, removed, updated, items, spotAdd, spotRem, spotUpd } = getLaneStats(summary || {}, feat.key);
      const lane = Object.assign(document.createElement("div"), { className: `lane lane-size-${feat.layout.size}${enabled ? "" : " disabled"}` });
      lane.dataset.laneKey = feat.key;
      lane.style.setProperty("--lane-rgb", `var(--cw-feature-${feat.key}-rgb)`);
      wireLaneDrop(lane, feat.key);
      const total = (added || 0) + (removed || 0) + (updated || 0);
      if (running && enabled && total > (lastCounts[feat.key] ?? 0)) {
        lane.classList.add("shake");
        setTimeout(() => lane.classList.remove("shake"), 450);
      }
      lastCounts[feat.key] = total;

      const chipState = laneState(feat.key);
      const statusText = !summaryVisible() ? T(summary ? "common.status.unavailable" : "common.status.loadingShort") : summary?.waiting ? T("dashboard.sync.waiting") : "";
      const header = Object.assign(document.createElement("div"), { className: "lane-h" });
      header.innerHTML = `<div class="lane-ico"><span class="material-symbols-rounded material-symbol" aria-hidden="true">${feat.icon}</span></div><div class="lane-title">${feat.label}</div><div class="lane-badges">${enabled && total ? `<span class="delta"><b>${fmtDelta(added, removed, updated)}</b></span>` : ""}${statusText ? `<span class="chip skip">${esc(statusText)}</span>` : enabled && chipState === "skip" ? "" : `<span class="chip ${chipState}">${TH(!enabled ? "dashboard.main.disabled" : chipState === "err" ? "dashboard.main.failed" : chipState === "ok" ? "dashboard.main.synced" : "dashboard.main.running")}</span>`}</div>`;
      if (!summaryVisible()) header.querySelector(".delta")?.remove();
      header.appendChild(createLaneControls(feat));
      lane.appendChild(header);

      const body = Object.assign(document.createElement("div"), { className: "lane-body" });
      const pick = (lists, from, to) => lists.flatMap(([kind, list]) => list.slice(from, to).map((x) => [kind, x]));
      let lists = [["add", (spotAdd || []).slice(0, 4)], ["rem", (spotRem || []).slice(0, 4)], ["upd", (spotUpd || []).slice(0, 4)]];
      if (!lists.some(([, list]) => list.length) && items?.length) {
        const s = synthSpots(items, feat.key);
        lists = [["add", s.a], ["rem", s.r], ["upd", s.u]];
      }
      const spots = [...pick(lists, 0, 2), ...pick(lists, 2, 4)];

      const cappedTotal = Math.min(25, total);
      if (!enabled || !cappedTotal || !spots.length) {
        const updatedOnly = updated && !added && !removed;
        body.appendChild(Object.assign(document.createElement("div"), { className: "spot muted small", textContent: emptyLaneText(enabled, total, updatedOnly) }));
        const last = enabled && !total && laneSettled() ? lastSynced(feat.key) : null;
        if (last) {
          lane.classList.add("has-last");
          lane._last = createLastSynced(feat.key, last);
        }
      } else {
        const base = Math.min(3, cappedTotal, spots.length);
        const runId = String(summary?.run_id || "");
        const link = runId && feat.key !== "playlists" ? { runId, feature: feat.key } : null;
        spots.slice(0, cappedTotal).forEach(([kind, item], index) => {
          const row = createSpotRow(kind, item, link);
          const rating = feat.key === "ratings" && kind !== "rem" ? ratingText(item?.rating) : "";
          if (rating) row.append(Object.assign(document.createElement("b"), { className: "spot-rating", textContent: rating }));
          if (index >= base) row.style.display = "none";
          body.appendChild(row);
        });
        lane.dataset.spotBase = String(base);
        lane.dataset.spotTotal = String(cappedTotal);
        const more = Object.assign(document.createElement("span"), { className: "chip more", title: T(link ? "sync.guards.openEvents" : "dashboard.spots.showRecent") });
        more.style.marginLeft = "auto";
        more.addEventListener("click", (ev) => {
          ev.stopPropagation();
          if (link) openLaneEvents(link.runId, link.feature);
          else openSpotsModal(feat.label, { add: spotAdd, rem: spotRem, upd: spotUpd });
        });
        lane._spotMore = more;
        placeSpotMore(lane, base);
        const markArt = laneArtOn() ? spots.map(([, item]) => spotPoster(item, "w185")).find(Boolean) : "";
        if (markArt) {
          const mark = Object.assign(document.createElement("div"), { className: "lane-mark" });
          mark.setAttribute("aria-hidden", "true");
          const img = Object.assign(document.createElement("img"), { src: markArt, alt: "", loading: "lazy", decoding: "async" });
          img.addEventListener("error", () => mark.remove(), { once: true });
          mark.append(img);
          lane.prepend(mark);
        }
      }

      lane.appendChild(body);
      if (lane._last) lane.appendChild(lane._last);
      wrap.appendChild(lane);
    }
    elLanes.replaceChildren(wrap);
    queueLaneFit();
  }

  const renderAll = () => { renderLanes(); elSpot.textContent = ""; };

  let lastSeen = "";
  window.addEventListener("cw:activity-changed", () => {
    const seen = JSON.stringify(FEAT_KEYS.map((key) => lastSynced(key)));
    if (seen === lastSeen) return;
    lastSeen = seen;
    renderLanes();
  });

  async function pullPairs() {
    const profile = String(window.CW?.OverviewProfile?.id || "");
    const arr = await fetchJSON("/api/pairs", null);
    if (profile !== String(window.CW?.OverviewProfile?.id || "")) return;
    if (!Array.isArray(arr)) return;
    sync.setPairCount(arr.filter((pair) => pair?.enabled !== false).length);
    if (!arr.length) return void (enabledFromPairs = EMPTY_ENABLED());
    const enabled = EMPTY_ENABLED();
    for (const pair of arr) {
      if (pair?.enabled === false) continue;
      const feats = pair?.features || {};
      for (const key of FEAT_KEYS) if (feats[key] && (feats[key].enable === true || feats[key].enabled === true)) enabled[key] = true;
    }
    enabledFromPairs = enabled;
  }

  const queuePairsRefresh = () => {
    clearTimeout(pairsRefreshTO);
    pairsRefreshTO = setTimeout(() => {
      pullPairs().finally(() => {
        lastPairsAt = nowTs();
        renderLanes();
      });
    }, 250);
  };
  window.addEventListener("cx:pairs:changed", queuePairsRefresh);
  document.addEventListener("config-saved", queuePairsRefresh);
  window.addEventListener("sync-complete", queuePairsRefresh);

  const needsSpotlights = (s) => {
    const feats = s?.features;
    if (!feats) return false;
    return getDisplayFeats().some(({ key }) => {
      const lane = feats[key] || {};
      return laneHasCounts(lane) && !((lane.spotlight_add?.length || 0) + (lane.spotlight_remove?.length || 0) + (lane.spotlight_update?.length || 0));
    });
  };

  const queueLogHydration = (runKey) => {
    if (!runKey) return;
    setTimeout(() => {
      if (logHydratedForRun !== runKey) {
        logHydratedForRun = runKey;
        hydrateFromLog();
      }
    }, 300);
  };

  function hydrateFromLog() {
    if (window.CW?.OverviewProfile?.id) return false;
    const txt = document.getElementById("det-log")?.innerText || document.getElementById("det-log")?.textContent || "";
    if (!txt) return false;
    const tallies = Object.create(null);
    const ensureLane = (k) => (tallies[k] ||= mkLane());
    const mapFeat = (s) => {
      const f = String(s || "").trim().toLowerCase();
      return !f ? "" : f === "watch" || f === "watched" ? "history" : f;
    };

    let lastFeatHint = "";
    for (const raw of txt.split(/\n+/).slice(-800)) {
      const idx = raw.indexOf("{");
      if (idx < 0) {
        const m = raw.match(/feature["']?\s*:\s*"?(\w+)"?/i);
        if (m) lastFeatHint = mapFeat(m[1]) || lastFeatHint;
        continue;
      }
      let obj;
      try { obj = JSON.parse(raw.slice(idx)); } catch { continue; }
      if (!obj?.event) continue;

      const feat = mapFeat(obj.feature);
      if (feat) lastFeatHint = feat;
      if (obj.event === "snapshot:start") sync.snapStart(obj);
      if (obj.event === "snapshot:progress" || obj.event === "progress:snapshot") sync.snap({ done: obj.done, total: obj.total, final: !!obj.final, dst: obj.dst, feature: obj.feature });
      if (/^apply:/.test(obj.event || "")) {
        if (/:start$/.test(obj.event)) sync.applyStart({ ...obj, feature: lastFeatHint });
        if (/:progress$/.test(obj.event)) sync.applyProg({ ...obj, feature: lastFeatHint });
        if (/:done$/.test(obj.event)) sync.applyDone({ ...obj, feature: lastFeatHint, count: obj.result?.count || obj.count });
        const lane = ensureLane(lastFeatHint || feat || obj.feature);
        const cnt = +(obj.result?.count || obj.count || 0);
        let bucket = null;
        if (/^apply:add:done$/.test(obj.event)) { lane.added += cnt; bucket = lane.spotAdd; }
        else if (/^apply:remove:done$/.test(obj.event)) { lane.removed += cnt; bucket = lane.spotRem; }
        else if (/^apply:update:done$/.test(obj.event)) { lane.updated += cnt; bucket = lane.spotUpd; }
        if (bucket && Array.isArray(obj.spotlight)) {
          const seen = new Set(bucket.map((it) => JSON.stringify(it)));
          for (const item of obj.spotlight) {
            const sig = JSON.stringify(item);
            if (seen.has(sig)) continue;
            bucket.push(item);
            seen.add(sig);
            if (bucket.length >= 25) break;
          }
        }
      }
      if (obj.event === "spotlight" && (feat || obj.feature) && obj.action && obj.title) {
        const lane = ensureLane(feat || lastFeatHint || obj.feature);
        const act = String(obj.action).toLowerCase();
        if (act === "add" && lane.spotAdd.length < 25) lane.spotAdd.push(obj.title);
        if (act === "remove" && lane.spotRem.length < 25) lane.spotRem.push(obj.title);
        if (act === "update" && lane.spotUpd.length < 25) lane.spotUpd.push(obj.title);
      }
    }
    if (!Object.keys(tallies).length) return false;

    summary ||= {}; summary.features ||= {};
    for (const [feat, lane] of Object.entries(tallies)) {
      const prev = summary.features[feat] || {};
      const sa = prev.spotlight_add?.length ? prev.spotlight_add.slice(0, 25) : last25(lane.spotAdd);
      const sr = prev.spotlight_remove?.length ? prev.spotlight_remove.slice(0, 25) : last25(lane.spotRem);
      const su = prev.spotlight_update?.length ? prev.spotlight_update.slice(0, 25) : last25(lane.spotUpd);
      const merged = {
        added: Math.max(prev.added || 0, lane.added || 0),
        removed: Math.max(prev.removed || 0, lane.removed || 0),
        updated: Math.max(prev.updated || 0, lane.updated || 0),
        spotlight_add: sa,
        spotlight_remove: sr,
        spotlight_update: su
      };
      if (!guardLaneOverwrite(feat, merged)) continue;
      summary.features[feat] = merged;
      hydratedLanes[feat] = { added: merged.added, removed: merged.removed, updated: merged.updated, items: [], spotAdd: merged.spotlight_add || [], spotRem: merged.spotlight_remove || [], spotUpd: merged.spotlight_update || [] };
    }
    summary.enabled = { ...defaultEnabledMap(), ...(summary.enabled || {}) };
    renderAll();
    return true;
  }

  const runBtn = () => document.getElementById("run");
  const setRunButtonState = (running) => {
    const btn = runBtn();
    if (btn) {
      btn.setAttribute("aria-busy", running ? "true" : "false");
      btn.classList.toggle("glass", !!running);
      btn.title = running ? T("dashboard.sync.runningTitle") : T("dashboard.sync.runTitle");
    }
    safe(window.recomputeRunDisabled);
    if (btn && (sync.isWaiting?.() || (sync.isRunBusy?.() && !sync.isRunning()))) {
      btn.disabled = true;
      btn.title = sync.isWaiting?.() ? T("dashboard.sync.waitingPairs") : T("dashboard.sync.alreadyRunning");
    }
  };

  const wireRunButton = () => {
    const btn = runBtn();
    if (!btn || runButtonWired) return;
    runButtonWired = true;
    btn.addEventListener("click", () => {
      if (!btn.disabled && !btn.classList.contains("glass")) setRunButtonState(true);
    }, { capture: true });
  };

  const scheduleRender = () => {
    const now = nowTs();
    if (now - lastRenderAt < 200) {
      clearTimeout(renderTO);
      return void (renderTO = setTimeout(() => {
        lastRenderAt = nowTs();
        renderAll();
      }, 200));
    }
    lastRenderAt = now;
    renderAll();
  };

  function applySummarySnapshot(s, source) {
    if (!s) return;
    if (JSON.stringify(s.pair_scope_ids || []) !== JSON.stringify(summary?.pair_scope_ids || []) || s.details_available !== summary?.details_available) {
      for (const key of FEAT_KEYS) { delete hydratedLanes[key]; delete lastCounts[key]; lastLaneTs[key] = 0; }
      spotsModal?.classList.add("hidden");
    }
    if (s.progress_scoped && !s.running && !s.timeline?.start && !s.timeline?.done) sync.reset();
    lastSummaryEventAt = nowTs();
    const runKey = runKeyOf(s) || "_";
    if (runKey !== prevRunKey) {
      for (const key of FEAT_KEYS) { delete hydratedLanes[key]; delete lastCounts[key]; lastLaneTs[key] = 0; }
      finishedForRun = null;
      prevRunKey = runKey;
      logHydratedForRun = null;
    }

    const { running, justFinished } = sync.fromSummary(s);
    summary = s;
    window.dispatchEvent(new CustomEvent("cw:run-summary-changed"));
    setRunButtonState(running);

    if (justFinished && finishedForRun !== runKey) {
      finishedForRun = runKey;
      if ("_optimistic" in sync) sync._optimistic = false;
      safe(window.updatePreviewVisibility);
      safe(window.refreshSchedulingBanner);
      safe(window.Insights?.refreshInsights || window.refreshInsights);
      try {
        if (needsSpotlights(s)) queueLogHydration(runKey);
      } catch {}
      try {
        window.dispatchEvent(new CustomEvent("sync-complete", { detail: { at: nowTs(), summary: s, source: source || "?" } }));
      } catch {}
    }

    if (!summary.enabled) summary.enabled = defaultEnabledMap();
    scheduleRender();

    if (!sync.state().timeline.done) return;
    const hasFeatures = summary?.features && Object.values(summary.features).some((v) => laneHasCounts(v) || v?.spotlight_add?.length || v?.spotlight_remove?.length || v?.spotlight_update?.length);
    if (needsSpotlights(summary)) {
      queueLogHydration(runKey);
    } else if (!hasFeatures) {
      queueLogHydration(runKey);
    }
  }

  const pullSummary = async () => {
    if (authSetupPending()) return;
    if (window.CW?.OverviewProfile?.ready) await window.CW.OverviewProfile.ready;
    if (sumBusy) return;
    sumBusy = true;
    const revision = summaryRevision;
    try {
      safe(sumAbort?.abort?.bind(sumAbort));
      sumAbort = new AbortController();
      const scope = String(window.CW?.OverviewProfile?.id || "");
      const url = scope ? `/api/run/summary?user_profile=${encodeURIComponent(scope)}` : "/api/run/summary";
      const snap = await fetchJSON(url, null, sumAbort.signal);
      if (snap && revision === summaryRevision) applySummarySnapshot(snap, "poll");
    } finally {
      if (revision === summaryRevision) sumBusy = false;
    }
  };

  window.openSummaryStream = async function openSummaryStream() {
    try {
      if (window.CW?.OverviewProfile?.ready) await window.CW.OverviewProfile.ready;
      if (authSetupPending()) {
        safe(esSummary?.close?.bind(esSummary));
        esSummary = null;
        window.esSum = null;
        return;
      }
      safe(esSummary?.close?.bind(esSummary));
      const url = new URL("/api/run/summary/stream", document.baseURI);
      url.searchParams.set("_ts", String(nowTs()));
      const viewAs = String(window.CW?.OverviewProfile?.id || "").trim();
      const revision = summaryRevision;
      if (viewAs) url.searchParams.set("user_profile", viewAs);
      esSummary = new EventSource(url.toString());
      window.esSum = esSummary;
      const stream = esSummary;
      const current = () => revision === summaryRevision && esSummary === stream;
      const listen = (events, handler) => on(stream, events, (event) => { if (current() && !viewAs) handler(event); });
      esSummary.onmessage = (ev) => {
        if (!current()) return;
        try { applySummarySnapshot(JSON.parse(ev.data || "{}"), "sse"); } catch {}
      };
      listen(["run:start", "run:pair", "feature:start"], () => safe(sync.markInit?.bind(sync)));
      listen(["run:pair", "one:plan", "two:plan"], (e) => {
        try { sync.setPair(JSON.parse(e.data || "{}")); } catch {}
      });
      listen(["snapshot:start"], (e) => {
        try { sync.snapStart(JSON.parse(e.data || "{}")); } catch {}
      });
      listen(["progress:snapshot", "snapshot:progress"], (e) => {
        try { sync.snap(JSON.parse(e.data || "{}")); } catch {}
      });
      listen(["progress:apply", "apply:add:progress", "apply:update:progress", "apply:remove:progress"], (e) => {
        try { sync.applyProg(JSON.parse(e.data || "{}")); } catch {}
      });
      listen(["apply:add:start", "apply:update:start", "apply:remove:start"], (e) => {
        try { sync.applyStart(JSON.parse(e.data || "{}")); } catch {}
      });
      listen(["apply:add:done", "apply:update:done", "apply:remove:done"], (e) => {
        try { sync.applyDone(JSON.parse(e.data || "{}")); } catch {}
      });
      listen(["run:error", "run:aborted"], () => {
        try { sync.error(); setRunButtonState(false); } catch {}
      });
      esSummary.onopen = () => { if (current()) safe(summaryStream.onOpen.bind(summaryStream)); };
      esSummary.onerror = () => { if (current()) summaryStream.onError(); };
    } catch {}
  };

  const summaryStream = window.CW.createSummaryStreamController({
    isHidden: () => document.hidden,
    openStream: () => window.openSummaryStream(),
    closeStream: () => {
      safe(esSummary?.close?.bind(esSummary));
      esSummary = null;
      window.esSum = null;
    },
    pullSummary: () => pullSummary().then(renderAll),
  });

  window.openLogStream = function openLogStream() {
    try {
      safe(esLogs?.close?.bind(esLogs));
      esLogs = null;
      window.esLogs = null;
    } catch {}
  };

  window.UX = {
    updateTimeline: (tl) => sync.updateTimeline(tl || {}),
    updateProgress: (payload) => payload?.pct != null && sync.updatePct(payload.pct),
    refresh: () => pullSummary().then(renderAll)
  };

  window.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      summaryStream.onVisibility();
      return;
    }
    if (authSetupPending()) return;
    summaryStream.onVisibility();
    openLogStream();
  });

  window.addEventListener("auth-changed", () => {
    if (authSetupPending()) return;
    openSummaryStream();
    openLogStream();
    pullSummary().then(renderAll);
  });

  window.addEventListener("cw:overview-profile-changed", () => {
    summaryRevision++;
    summary = null;
    window.dispatchEvent(new CustomEvent("cw:run-summary-changed"));
    sumBusy = false;
    safe(sumAbort?.abort?.bind(sumAbort));
    sync.forgetRun();
    for (const key of FEAT_KEYS) { delete hydratedLanes[key]; delete lastCounts[key]; lastLaneTs[key] = 0; }
    spotsModal?.classList.add("hidden");
    renderAll();
    safe(() => window.openSummaryStream?.());
    safe(() => pullSummary());
    safe(queuePairsRefresh);
  });

  window.addEventListener("cw-auth-setup-pending", (ev) => {
    if (ev?.detail?.pending) {
      try { esSummary?.close?.(); } catch {}
      esSummary = null;
      window.esSum = null;
    }
  });

  async function tick() {
    if (document.hidden) {
      clearTimeout(tick._t);
      tick._t = setTimeout(tick, 6000);
      return;
    }
    if (authSetupPending()) {
      try { esSummary?.close?.(); } catch {}
      esSummary = null;
      window.esSum = null;
      clearTimeout(tick._t);
      tick._t = setTimeout(tick, 4000);
      return;
    }
    const now = nowTs();
    const running = sync.isRunning();
    const sseUp = esSummary?.readyState === 1;
    if (!sseUp || !summary || (running && now - lastSummaryEventAt > 15000)) await pullSummary();
    if (now - lastPairsAt > 120000) queuePairsRefresh();
    if (running && !sync.state().timeline.pre && !sync.state().timeline.post && now - sync._lastPhaseAt > 900) {
      sync.updatePct(Math.min((sync._pctMemo || 0) + 2, 24));
    }
    if (running && now - sync.lastEvent() > 20000) {
      openSummaryStream();
      openLogStream();
    }
    clearTimeout(tick._t);
    tick._t = setTimeout(tick, running ? 2000 : 6000);
  }

  renderAll();
  queuePairsRefresh();
  if (!managedReadOnly()) {
    wireRunButton();
    openSummaryStream();
    openLogStream();
    tick();
  }
})();

(() => {
  const DOC = document.documentElement;
  DOC.dataset.tab ||= "main";
  const isMain = () => DOC.dataset.tab === "main";
  const hidePreview = () => document.getElementById("placeholder-card")?.classList.add("hidden");
  const guard = (name) => {
    const orig = window[name];
    if (typeof orig !== "function") return;
    window[name] = function (...args) {
      if (!isMain()) return hidePreview();
      return orig.apply(this, args);
    };
  };

  const showTab = window.showTab;
  window.showTab = function (name) {
    const requested = name || "main";
    const args = [requested, ...Array.prototype.slice.call(arguments, 1)];
    const ret = typeof showTab === "function" ? showTab.apply(this, args) : undefined;
    try {
      DOC.dataset.tab = requested;
    } catch {}
    return ret;
  };

  ["updateWatchlistPreview", "updatePreviewVisibility", "loadWall", "loadWatchlist"].forEach(guard);
  document.addEventListener("tab-changed", () => !isMain() && hidePreview());
  document.addEventListener("visibilitychange", () => document.visibilityState === "visible" && !isMain() && hidePreview());
})();

(() => {
  const DOC = document.documentElement;
  const mobile = matchMedia("(max-width:760px)");
  const TRIGGER = 64;
  const LIMIT = 96;
  let el = null;
  let startX = 0;
  let startY = 0;
  let dist = 0;
  let tracking = false;
  let busy = false;
  const onHome = () => mobile.matches && DOC.dataset.tab === "main";
  const atTop = () => (document.scrollingElement?.scrollTop || 0) <= 0;
  const covered = () => document.body.classList.contains("cx-modal-open") || !!document.querySelector("dialog[open], #cw-mobile-nav-toggle[aria-expanded='true']");
  const sync = () => DOC.classList.toggle("cw-home-pull-on", onHome());
  const indicator = () => {
    if (el?.isConnected) return el;
    el = Object.assign(document.createElement("div"), { id: "cw-home-pull", className: "cw-home-pull", innerHTML: '<span class="material-symbols-rounded">refresh</span>' });
    el.setAttribute("aria-hidden", "true");
    document.body.appendChild(el);
    return el;
  };
  const show = (px) => {
    const node = indicator();
    node.style.top = `${Math.max(0, document.querySelector("body>header")?.getBoundingClientRect().bottom || 0)}px`;
    node.style.setProperty("--cw-pull", `${px}px`);
    node.style.setProperty("--cw-pull-turn", `${Math.round(px * 3)}deg`);
    node.style.opacity = String(Math.min(1, px / TRIGGER));
    node.classList.toggle("is-ready", px >= TRIGGER);
    node.classList.add("is-on");
  };
  const hide = () => {
    dist = 0;
    el?.classList.remove("is-on", "is-ready", "is-busy");
  };
  const run = async () => {
    busy = true;
    indicator().classList.add("is-busy");
    window.CW?.MobileUI?.feedback?.();
    window.dispatchEvent(new CustomEvent("watchlist:refresh", { detail: { source: "pull" } }));
    const work = Promise.allSettled([
      window.CW?.DashboardWidgets?.refresh?.({ force: true, preserve: true }),
      window.Insights?.refreshInsights?.(true),
      window.UX?.refresh?.(),
      window.updatePlayingCard?.(),
    ]);
    await Promise.race([work, new Promise((done) => setTimeout(done, 8000))]);
    busy = false;
    hide();
  };
  document.addEventListener("touchstart", (event) => {
    tracking = false;
    if (busy || event.touches.length !== 1 || !onHome() || !atTop() || covered()) return;
    startX = event.touches[0].clientX;
    startY = event.touches[0].clientY;
    dist = 0;
    tracking = true;
  }, { passive: true });
  document.addEventListener("touchmove", (event) => {
    if (!tracking) return;
    const dy = event.touches[0].clientY - startY;
    const dx = Math.abs(event.touches[0].clientX - startX);
    if (!dist && (dy <= 0 || dx > dy)) {
      tracking = false;
      return;
    }
    if (!atTop()) {
      tracking = false;
      hide();
      return;
    }
    dist = Math.max(0, Math.min(LIMIT, dy * 0.5));
    if (dist) show(dist);
    else hide();
  }, { passive: true });
  const end = (event) => {
    if (!tracking) return;
    tracking = false;
    if (event.type === "touchend" && dist >= TRIGGER) void run();
    else hide();
  };
  document.addEventListener("touchend", end, { passive: true });
  document.addEventListener("touchcancel", end, { passive: true });
  mobile.addEventListener("change", sync);
  document.addEventListener("tab-changed", sync);
  sync();
})();

(() => {
  const ROOT_ID = "cw-quick-add";
  const SESSION_KEY = "cw.quick_add.desktop_peek.v1";
  const DESKTOP_POS_KEY = "cw.quick_add.desktop_top.v1";
  const MOBILE_POS_KEY = "cw.quick_add.mobile_bottom.v1";
  const DOC = document.documentElement;
  let root = null;
  let closeTimer = 0;
  let peekTimer = 0;
  let dragState = null;
  let authWriteAllowed = window.CW?.AuthState?.read?.()?.isManaged ? window.CW.AuthState.read().permissions.write === true : null;

  const currentTab = () => String(DOC.dataset.tab || document.body?.dataset?.tab || "main").trim().toLowerCase();
  const canWrite = () => {
    const auth = window.CW?.AuthState?.read?.();
    if (auth?.isManaged) return auth.permissions.write === true;
    return authWriteAllowed === true || (authWriteAllowed === null && DOC.dataset.cwRole !== "user");
  };
  const onMainTab = () => currentTab() === "main";
  const uiCfg = () => (window._cfgCache && typeof window._cfgCache === "object" ? window._cfgCache.ui || {} : {});
  const accountQuickAddEnabled = () => {
    const auth = window.CW?.AuthState?.read?.();
    const prefs = auth?.preferences || auth?.user?.preferences || {};
    return prefs.quick_add !== false;
  };
  const desktopEnabled = () => uiCfg().show_quick_add_desktop !== false && accountQuickAddEnabled();
  const mobileEnabled = () => uiCfg().show_quick_add_mobile !== false && accountQuickAddEnabled();
  const canOpen = () => typeof window.openManualWatchedModal === "function";
  const hasTmdbMetadata = () => {
    const cfg = window._cfgCache && typeof window._cfgCache === "object" ? window._cfgCache : {};
    const fromBlock = (blk) => {
      if (!blk || typeof blk !== "object") return false;
      if (String(blk.api_key || "").trim()) return true;
      const insts = blk.instances;
      if (!insts || typeof insts !== "object") return false;
      return Object.values(insts).some((value) => value && typeof value === "object" && String(value.api_key || "").trim());
    };
    return cfg.tmdb_configured === true || fromBlock(cfg.tmdb);
  };
  const clamp = (n, min, max) => Math.min(max, Math.max(min, n));
  const readStoredNumber = (key, fallback) => {
    try {
      const raw = window.localStorage.getItem(key);
      const val = Number.parseFloat(raw || "");
      return Number.isFinite(val) ? val : fallback;
    } catch {
      return fallback;
    }
  };
  const writeStoredNumber = (key, value) => {
    try { window.localStorage.setItem(key, String(value)); } catch {}
  };
  const isMobileLayout = () => {
    try {
      if (window.matchMedia?.("(max-width: 860px)")?.matches) return true;
      if (window.matchMedia?.("(pointer: coarse)")?.matches) return true;
    } catch {}
    return false;
  };

  const ensureRoot = () => {
    if (root && root.isConnected) return root;
    if (!document.getElementById("cw-quick-add-style")) {
      const style = document.createElement("link");
      style.id = "cw-quick-add-style";
      style.rel = "stylesheet";
      style.href = `/assets/css/quick-add.css?v=${encodeURIComponent(window.APP_VERSION || "1")}`;
      document.head.appendChild(style);
    }
    root = document.createElement("div");
    root.id = ROOT_ID;
    root.className = "hidden";
    root.innerHTML = `
      <div class="cw-qa-shell cw-qa-desktop">
        <button type="button" class="cw-qa-tab" aria-label="${TH("dashboard.quickAdd.tabLabel")}" title="${TH("dashboard.quickAdd.title")}">
          <span class="cw-qa-plus material-symbols-rounded" aria-hidden="true">add</span>
          <span class="cw-qa-tab-text"><strong>${TH("dashboard.quickAdd.title")}</strong><small>${TH("dashboard.quickAdd.subtitle")}</small></span>
        </button>
        <button type="button" class="cw-qa-grip" aria-label="${TH("dashboard.quickAdd.moveLabel")}" title="${TH("dashboard.quickAdd.moveHint")}"><span class="material-symbols-rounded" aria-hidden="true">drag_indicator</span></button>
      </div>
      <button type="button" class="cw-qa-shell cw-qa-fab" aria-label="${TH("dashboard.quickAdd.fabLabel")}" title="${TH("dashboard.quickAdd.fabHint")}">
        <span class="cw-qa-plus material-symbols-rounded" aria-hidden="true">add</span>
      </button>
    `;
    document.body.appendChild(root);

    const desktop = root.querySelector(".cw-qa-desktop");
    const tabBtn = root.querySelector(".cw-qa-tab");
    const fabBtn = root.querySelector(".cw-qa-fab");
    const gripBtn = root.querySelector(".cw-qa-grip");
    let suppressClickUntil = 0;
    const mobilePositionBounds = () => {
      const viewport = window.visualViewport;
      const height = window.innerHeight || 0;
      const top = Math.max(viewport?.offsetTop || 0, document.querySelector('body > header')?.getBoundingClientRect().bottom || 0);
      const bottomInset = Math.max(0, height - ((viewport?.offsetTop || 0) + (viewport?.height || height)));
      const nav = document.getElementById('cw-mobile-bottom-nav');
      const navRect = nav?.getBoundingClientRect();
      const minimum = Math.max(16 + bottomInset, navRect?.height ? height - navRect.top + 12 : 16, document.body.classList.contains('cw-has-bottom-nav') ? 80 : 16);
      const maximum = Math.max(minimum, height - top - (fabBtn?.getBoundingClientRect().height || 52) - 32);
      return { minimum, maximum };
    };
    const applyStoredPosition = () => {
      root.style.setProperty("--cw-qa-desktop-top", `${clamp(readStoredNumber(DESKTOP_POS_KEY, 66), 18, 88)}%`);
      const { minimum, maximum } = mobilePositionBounds();
      root.style.setProperty("--cw-qa-mobile-bottom", `${clamp(readStoredNumber(MOBILE_POS_KEY, 22), minimum, maximum)}px`);
    };
    const openModal = () => {
      if (typeof window.openManualWatchedModal === "function") window.openManualWatchedModal();
    };
    const openDrawer = () => {
      clearTimeout(closeTimer);
      root.classList.add("is-open");
      root.classList.remove("is-peek");
    };
    const queueClose = () => {
      clearTimeout(closeTimer);
      closeTimer = window.setTimeout(() => {
        if (desktop?.contains(document.activeElement)) return;
        root.classList.remove("is-open");
      }, 180);
    };
    const clearDrag = () => {
      dragState = null;
      root.classList.remove("is-dragging");
    };
    const beginDrag = (event, kind) => {
      if (!event.isPrimary) return;
      const target = kind === "desktop" ? desktop : fabBtn;
      if (!target) return;
      const { minimum, maximum } = mobilePositionBounds();
      const startBottom = clamp(parseFloat(root.style.getPropertyValue("--cw-qa-mobile-bottom")) || 22, minimum, maximum);
      dragState = { kind, startX: event.clientX, startY: event.clientY, startBottom, moved: false, pointerId: event.pointerId };
      target.setPointerCapture?.(event.pointerId);
      clearTimeout(closeTimer);
    };
    const moveDrag = (event) => {
      if (!dragState || event.pointerId !== dragState.pointerId) return;
      const dy = event.clientY - dragState.startY;
      const dx = event.clientX - dragState.startX;
      if (!dragState.moved && Math.abs(dy) < 4 && Math.abs(dx) < 4) return;
      if (!dragState.moved) root.classList.add("is-dragging");
      dragState.moved = true;
      if (dragState.kind === "desktop") {
        const pct = clamp((event.clientY / Math.max(window.innerHeight || 1, 1)) * 100, 18, 88);
        root.style.setProperty("--cw-qa-desktop-top", `${pct}%`);
      } else {
        const { minimum, maximum } = mobilePositionBounds();
        const bottom = clamp(dragState.startBottom - dy, minimum, maximum);
        root.style.setProperty("--cw-qa-mobile-bottom", `${bottom}px`);
      }
    };
    const endDrag = (event) => {
      if (!dragState || event.pointerId !== dragState.pointerId) return;
      const { kind, moved } = dragState;
      desktop?.releasePointerCapture?.(event.pointerId);
      fabBtn?.releasePointerCapture?.(event.pointerId);
      clearDrag();
      if (moved) {
        suppressClickUntil = Date.now() + 250;
        if (kind === "desktop") writeStoredNumber(DESKTOP_POS_KEY, parseFloat(root.style.getPropertyValue("--cw-qa-desktop-top")) || 66);
        else writeStoredNumber(MOBILE_POS_KEY, parseFloat(root.style.getPropertyValue("--cw-qa-mobile-bottom")) || 22);
        root.classList.remove("is-open", "is-peek");
      }
    };
    const onOpenClick = (event) => {
      if (Date.now() < suppressClickUntil) {
        event.preventDefault();
        event.stopPropagation();
        return;
      }
      openModal();
    };

    applyStoredPosition();
    window.addEventListener("resize", applyStoredPosition);
    window.visualViewport?.addEventListener("resize", applyStoredPosition);
    desktop?.addEventListener("mouseenter", openDrawer);
    desktop?.addEventListener("mouseleave", queueClose);
    desktop?.addEventListener("focusin", openDrawer);
    desktop?.addEventListener("focusout", () => window.setTimeout(() => {
      if (desktop?.contains(document.activeElement)) return;
      queueClose();
    }, 0));
    tabBtn?.addEventListener("click", onOpenClick);
    gripBtn?.addEventListener("pointerdown", (event) => {
      event.preventDefault();
      event.stopPropagation();
      beginDrag(event, "desktop");
    });
    gripBtn?.addEventListener("keydown", event => {
      if (!["ArrowUp", "ArrowDown"].includes(event.key)) return;
      event.preventDefault();
      const current = parseFloat(root.style.getPropertyValue("--cw-qa-desktop-top")) || 66;
      const next = clamp(current + (event.key === "ArrowUp" ? -3 : 3), 18, 88);
      root.style.setProperty("--cw-qa-desktop-top", `${next}%`);
      writeStoredNumber(DESKTOP_POS_KEY, next);
    });
    window.addEventListener("pointermove", moveDrag);
    window.addEventListener("pointerup", endDrag);
    window.addEventListener("pointercancel", endDrag);
    fabBtn?.addEventListener("pointerdown", (event) => beginDrag(event, "mobile"));
    fabBtn?.addEventListener("click", onOpenClick);
    window.addEventListener("blur", clearDrag);
    return root;
  };

  const maybePeek = () => {
    if (!root || !root.classList.contains("is-desktop") || root.classList.contains("hidden")) return;
    try {
      if (sessionStorage.getItem(SESSION_KEY) === "1") return;
      sessionStorage.setItem(SESSION_KEY, "1");
    } catch {}
    clearTimeout(peekTimer);
    root.classList.add("is-peek");
    peekTimer = window.setTimeout(() => root?.classList.remove("is-peek"), 2200);
  };

  const syncVisibility = () => {
    const el = ensureRoot();
    const mobile = isMobileLayout();
    const tmdbReady = hasTmdbMetadata();
    if (window._cfgCache && Object.keys(window._cfgCache).length) document.documentElement.dataset.cwTmdb = tmdbReady ? "on" : "off";
    const showDesktop = canWrite() && !mobile && onMainTab() && desktopEnabled() && tmdbReady;
    const showMobile = canWrite() && mobile && onMainTab() && mobileEnabled() && tmdbReady;
    const showAny = showDesktop || showMobile;
    el.classList.toggle("hidden", !showAny);
    el.classList.toggle("is-desktop", showDesktop);
    el.classList.toggle("is-mobile", showMobile);
    el.classList.toggle("is-ready", canOpen());
    el.querySelector(".cw-qa-tab").disabled = !canOpen();
    el.querySelector(".cw-qa-fab").disabled = !canOpen();
    if (!showDesktop) el.classList.remove("is-open", "is-peek");
    if (showDesktop) maybePeek();
  };

  const refreshAuthAccess = async () => {
    try {
      const res = await fetch("/api/app-auth/status", { cache: "no-store", credentials: "same-origin" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const status = await res.json();
      const auth = window.CW?.AuthState?.apply?.(status);
      authWriteAllowed = auth?.isManaged ? auth.permissions.write === true : null;
    } catch {
      const auth = window.CW?.AuthState?.read?.();
      authWriteAllowed = auth?.isManaged ? auth.permissions.write === true : null;
    }
    syncVisibility();
  };

  const refreshSoon = () => syncVisibility();
  window.addEventListener("resize", syncVisibility, { passive: true });
  document.addEventListener("visibilitychange", () => document.visibilityState === "visible" && syncVisibility());
  document.addEventListener("tab-changed", syncVisibility);
  document.addEventListener("config-saved", syncVisibility);
  window.addEventListener("cw:auth-state-changed", syncVisibility);
  window.addEventListener("auth-changed", refreshAuthAccess);
  window.addEventListener("load", syncVisibility, { once: true });
  window.setInterval(syncVisibility, 1500);
  refreshAuthAccess();
  refreshSoon();
})();
