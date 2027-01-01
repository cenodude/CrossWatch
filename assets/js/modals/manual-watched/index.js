/* assets/js/modals/manual-watched/index.js */
/* Manual watched item modal */

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const STORAGE_KEY = "cw.manualWatched.providers";
const ACTIONS_KEY = "cw.manualWatched.actions";
const ACTIONS = [
  ["history", T("library.quickAdd.history"), "history", T("library.quickAdd.historyHint"), "history_enabled"],
  ["watchlist", T("library.quickAdd.watchlist"), "bookmark_add", T("library.quickAdd.watchlistHint"), "watchlist_enabled"],
  ["rating", T("library.quickAdd.rating"), "star", T("library.quickAdd.ratingHint"), "ratings_enabled"],
  ["collection", T("library.quickAdd.collection"), "inventory_2", T("library.quickAdd.collectionHint"), "collection_enabled"],
];

const fjson = async (url, opts = {}) => {
  const r = await fetch(url, { cache: "no-store", ...opts });
  const data = await r.json().catch(() => ({}));
  if (!r.ok || data?.ok === false) {
    const invalid = (data.results || []).filter(row => row.rating?.error === "unsupported_rating");
    if (invalid.length) throw new Error(T("library.quickAdd.ratingNotSaved", {names: invalid.map(row => row.provider).join(", ")}));
    throw new Error(data?.error || (opts.method && opts.method !== "GET" ? T("library.quickAdd.notSaved") : T("library.quickAdd.notLoaded")));
  }
  return data || {};
};

const loadActionMemory = () => {
  try {
    const raw = JSON.parse(localStorage.getItem(ACTIONS_KEY) || "null");
    if (!raw || typeof raw !== "object" || Array.isArray(raw) || !raw.actions || typeof raw.actions !== "object") return null;
    const actions = Object.fromEntries(ACTIONS.map(([key]) => [key, raw.actions[key] === true]));
    if (!Object.values(actions).some(Boolean)) return null;
    return { actions, dateMode: raw.date_mode === "release" ? "release" : "today" };
  } catch {
    return null;
  }
};
const saveActionMemory = (actions, dateMode) => {
  try {
    localStorage.setItem(ACTIONS_KEY, JSON.stringify({ actions: Object.fromEntries(ACTIONS.map(([key]) => [key, !!actions[key]])), date_mode: dateMode === "release" ? "release" : "today" }));
  } catch {}
};

const newRequestId = () => globalThis.crypto?.randomUUID?.() || `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}-${Math.random().toString(36).slice(2)}`;
const postOnce = async (url, body) => {
  try {
    const r = await fetch(url, { method: "POST", cache: "no-store", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    const data = await r.json().catch(() => null);
    return !data || Number(r.status) >= 500 || data.error === "still_saving" ? null : { ...data, ok: r.ok && data.ok !== false };
  } catch {
    return null;
  }
};
const JOB_POLL_MS = 700;
const JOB_AWAY_MS = 2500;
const JOB_MISSES = 20;
const MARKS_WAIT_MS = 400;
const JOB_ICONS = { waiting: "schedule", running: "progress_activity", done: "check_circle", issues: "error", failed: "error" };
const wait = (ms) => new Promise((resolve) => window.setTimeout(resolve, ms));
const jobPath = (id, mode = "") => `/api/editor/jobs/${encodeURIComponent(id)}${mode === "follow" ? "?follow=1" : mode === "away" ? "?away=1" : ""}`;
const jobHref = () => {
  const at = globalThis.location;
  return at ? `${at.pathname}${at.search}${at.hash}` : "/";
};
const refreshBell = () => window.dispatchEvent(new CustomEvent("cw:notifications-refresh"));
const getJob = async (url) => {
  const r = await fetch(url, { cache: "no-store" });
  const data = await r.json().catch(() => null);
  if (!r.ok) throw Object.assign(new Error(String(data?.error || "")), { status: r.status });
  return data;
};

const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (m) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[m]));
const providerKey = (item) => `${String(item?.provider || "").toUpperCase()}:${String(item?.instance || "default")}`;
const mediaLabel = (type) => String(type || "").toLowerCase() === "show" ? T("library.quickAdd.show") : T("library.quickAdd.movie");
const GENRES = { 28: "action", 12: "adventure", 16: "animation", 35: "comedy", 80: "crime", 99: "documentary", 18: "drama", 10751: "family", 14: "fantasy", 36: "history", 27: "horror", 10402: "music", 9648: "mystery", 10749: "romance", 878: "scienceFiction", 10770: "tvMovie", 53: "thriller", 10752: "war", 37: "western", 10759: "actionAdventure", 10762: "kids", 10763: "news", 10764: "reality", 10765: "sciFiFantasy", 10766: "soap", 10767: "talk", 10768: "warPolitics" };
const artType = (type) => String(type || "").toLowerCase() === "show" ? "tv" : "movie";
const todayLocal = () => new Date().toISOString().slice(0, 10);
const closeModal = () => window.cxCloseModal?.();
let activeCleanup = null;
let closeShieldCleanup = null;

const installCloseShield = () => {
  closeShieldCleanup?.();
  const shield = document.createElement("div");
  const until = Date.now() + 900;
  const swallow = (e) => {
    if (Date.now() > until) return cleanup();
    e.preventDefault();
    e.stopPropagation();
    e.stopImmediatePropagation?.();
  };
  const cleanup = () => {
    events.forEach((name) => document.removeEventListener(name, swallow, true));
    shield.remove();
    if (closeShieldCleanup === cleanup) closeShieldCleanup = null;
  };
  const events = ["pointerdown", "pointerup", "mousedown", "mouseup", "touchstart", "touchend", "click"];
  Object.assign(shield.style, {
    position: "fixed",
    inset: "0",
    zIndex: "2147483647",
    background: "transparent",
    pointerEvents: "auto",
    touchAction: "none",
  });
  shield.setAttribute("aria-hidden", "true");
  document.body?.appendChild(shield);
  events.forEach((name) => document.addEventListener(name, swallow, true));
  window.setTimeout(cleanup, 900);
  closeShieldCleanup = cleanup;
};

const closeModalAfterTap = () => {
  installCloseShield();
  window.setTimeout(closeModal, 80);
};

const HELD_SOURCES = { history: "synced", watchlist: "watchlist", rating: "ratings", collection: "collection" };

const targetName = (target) => target.display || target.label || target.provider;

const watchedRefs = (held, picked) => {
  if (!picked) return held?.synced?.present || [];
  const rows = held?.synced?.episodes || [];
  return rows.filter((row) => picked.some((pick) => pick.season === row.season && pick.episode === row.episode)).flatMap((row) => row.present || []);
};

const watchedTargets = (held, targets, picked) => {
  const refs = watchedRefs(held, picked);
  return targets.filter((target) => refs.some((row) => providerKey(row) === providerKey(target)));
};

const watchedEpisodes = (held, target, picked) => (held?.synced?.episodes || [])
  .filter((row) => picked.some((pick) => pick.season === row.season && pick.episode === row.episode))
  .filter((row) => (row.present || []).some((ref) => providerKey(ref) === providerKey(target)))
  .map((row) => ({ season: row.season, episode: row.episode }));

const historyFits = (item, show, picking) => !show || item?.[picking ? "history_episodes" : "history_whole_show"] !== false;

export default {
  async mount(root, props = {}) {
    if (!document.getElementById("cw-quick-add-style")) {
      const style = document.createElement("link");
      style.id = "cw-quick-add-style";
      style.rel = "stylesheet";
      style.href = `/assets/css/quick-add.css?v=${encodeURIComponent(window.APP_VERSION || "1")}`;
      document.head.appendChild(style);
    }
    const shell = root.closest(".cx-modal-shell");
    shell?.classList.add("cw-manual-watched-modal");
    root.style.setProperty("--cxModalMaxW", "760px");
    root.style.setProperty("--cxModalMaxH", "700px");
    activeCleanup?.();

    const updateVisualViewport = () => {
      const height = Math.max(
        320,
        Math.round(window.visualViewport?.height || window.innerHeight || document.documentElement.clientHeight || 0)
      );
      if (height) root.style.setProperty("--mwVisualViewportH", `${height}px`);
    };
    updateVisualViewport();
    window.visualViewport?.addEventListener("resize", updateVisualViewport, { passive: true });
    window.visualViewport?.addEventListener("scroll", updateVisualViewport, { passive: true });
    window.addEventListener("resize", updateVisualViewport, { passive: true });
    activeCleanup = () => {
      window.visualViewport?.removeEventListener("resize", updateVisualViewport);
      window.visualViewport?.removeEventListener("scroll", updateVisualViewport);
      window.removeEventListener("resize", updateVisualViewport);
      root.style.removeProperty("--mwVisualViewportH");
      state.rx.review.gen += 1;
      state.closed = true;
      for (const job of [state.job, state.dl.job]) if (job?.state === "running") void getJob(jobPath(job.id, "away")).catch(() => null).then(refreshBell);
    };

    const plAsk = props?.playlist?.endpoint ? { endpoint: String(props.playlist.endpoint), op: props.playlist.op === "remove" ? "remove" : "add" } : null;
    const dlSearch = props?.action === "download" && !props?.item?.tmdb && !props?.tracker && !plAsk && props?.mode !== "rows";
    const state = {
      type: props?.item?.type === "show" || (!props?.item && props?.queryType === "show") ? "show" : "movie",
      providers: [],
      selectedProviders: new Set(),
      remembered: [],
      accountsTouched: false,
      query: props?.item?.tmdb ? "" : String(props?.query || "").trim().slice(0, 200),
      results: [],
      searching: false,
      selectedItem: props?.item?.tmdb ? { ...props.item } : props?.mode === "rows" && props?.rowsCtx ? { type: "rows", title: "" } : null,
      held: null,
      titleLoading: !!props?.item?.tmdb && !plAsk,
      dateMode: "today",
      watchedOn: todayLocal(),
      watchedUntil: todayLocal(),
      watchedTime: "",
      actions: { history: true, watchlist: false, rating: false, collection: false },
      rating: props?.mode === "rate" && Number(props?.rating) > 0 ? Number(props.rating) : 8,
      rated: false,
      ratingUnset: false,
      scope: props?.item?.type === "show" && Number.isInteger(props?.season) ? "episodes" : "show",
      listSource: "tmdb",
      lists: new Map(),
      seasonEps: new Map(),
      activeSeason: Number.isInteger(props?.season) ? props.season : null,
      pickSeason: props?.item?.type === "show" && Number.isInteger(props?.season) ? props.season : null,
      pickEpisode: props?.item?.type === "show" && Number.isInteger(props?.season) && Number.isInteger(props?.episode) ? props.episode : null,
      mode: props?.mode === "rows" && props?.rowsCtx ? "rows" : props?.mode === "remove" ? "manage" : ["manage", "rate"].includes(props?.mode) ? props.mode : "add",
      canSearch: !props?.item?.tmdb && !(props?.mode === "rows" && props?.rowsCtx),
      step: plAsk ? (props?.item?.tmdb ? "check" : "search") : props?.item?.tmdb && ["rate", "remove"].includes(props?.mode) ? "details" : props?.item?.tmdb || (props?.mode === "rows" && props?.rowsCtx) ? "what" : "search",
      rx: { ctx: props?.rowsCtx || null, rows: {}, op: "", all: false, providers: [], selected: new Set(), previewId: "", emptyReason: "", loading: false, loadedFor: "", gen: 0, discover: false, error: "", result: null, when: "same", on: "", at: "",
        review: { gen: 0, loading: false, stamp: "", items: [], accounts: new Map(), active: "", filter: "", page: 0, query: "", open: new Set(), sent: new Map() } },
      pl: { ask: plAsk, info: null, error: "" },
      picked: new Map(),
      epScores: new Map(),
      seasonScores: new Map(),
      scoreFor: "",
      epDates: new Map(),
      dateFor: "",
      removing: props?.mode === "remove" && !!props?.item?.tmdb,
      removeKind: "",
      rmTargets: {},
      plays: new Map(),
      rmPlays: new Set(),
      rmEpisodes: new Set(),
      rmWhole: false,
      rmSeasons: new Set(),
      rmRatings: new Set(),
      rmOff: new Set(),
      rmPick: new Map(),
      rmOpen: "",
      ev: { loading: false, trackers: [], error: "" },
      samePlay: 0,
      suggest: new Map(),
      marks: new Map(),
      extraSeason: "",
      extraEpisode: "",
      resetListScroll: false,
      saving: false,
      job: null,
      closed: false,
      bootId: "",
      sentBody: null,
      pending: null,
      pendingSince: 0,
      finished: false,
      retry: null,
      report: null,
      status: "",
      statusTone: "",
      full: false,
      unlist: true,
      community: null,
      redating: false,
      dl: { asked: dlSearch || (props?.action === "download" && !!props?.item?.tmdb && !props?.tracker), kinds: null, failed: false, gen: 0, servers: [], admin: false, on: false, touched: false, loading: false, status: new Map(), selected: new Set(), mode: Number.isInteger(props?.season) ? "pick" : "default", seasons: new Map(), picked: new Set(Number.isInteger(props?.season) ? [props.season] : []), optionsOpen: false, options: new Map(), job: null, results: null },
      redate: { loading: false, plays: [], revision: "", error: "", picked: new Set(), scope: "latest" },
    };
    const askedAction = ACTIONS.some(([key]) => key === props?.action) ? props.action : "";
    state.dl.on = state.dl.asked;
    const direct = !!props?.direct && !!state.selectedItem;
    const managing = direct && props?.start === "details";
    const sameEpoch = Number(props?.sameEpoch) || 0;
    const tracker = props?.tracker?.instance ? { instance: String(props.tracker.instance), watchlistKey: String(props.tracker.watchlistKey || "") } : null;
    const onlyKey = tracker ? providerKey({ provider: "CROSSWATCH", instance: tracker.instance }) : "";
    const allowedRow = (row) => !onlyKey || providerKey(row) === onlyKey;
    const askedAccounts = tracker ? [onlyKey] : (Array.isArray(props?.accounts) ? props.accounts : []).map(providerKey);
    const opened = !!state.selectedItem && ["manage", "rate"].includes(props?.mode);
    const itemAccounts = (Array.isArray(props?.itemAccounts) ? props.itemAccounts : []).map(providerKey);
    const recalled = direct || state.removing || state.dl.asked ? null : loadActionMemory();
    if (direct && sameEpoch) state.dateMode = "same";
    if (state.mode !== "rate" && recalled && (!askedAction || recalled.actions[askedAction])) {
      state.actions = { ...recalled.actions };
      state.dateMode = recalled.dateMode;
      if (state.actions.rating) {
        state.rating = null;
        state.ratingUnset = true;
      }
    } else if (askedAction) {
      state.actions = { history: false, watchlist: false, rating: false, collection: false, [askedAction]: true };
    }
    if (state.removing || state.dl.asked) ACTIONS.forEach(([key]) => { state.actions[key] = false; });
    if (direct && state.mode !== "rate" && state.pickEpisode != null) state.picked.set(`${props.season}:${props.episode}`, { season: props.season, episode: props.episode, air_date: "" });

    if (tracker && props?.quick === "rate" && !(Number(props?.rating) > 0)) {
      state.rating = null;
      state.ratingUnset = true;
    }
    if (state.mode === "rate" && state.scope === "episodes") {
      if (state.pickEpisode != null) state.picked.set(`${props.season}:${props.episode}`, { season: props.season, episode: props.episode, air_date: "" });
      else {
        state.pickSeason = null;
        state.seasonScores.set(props.season, state.rating);
      }
    }

    const PM = window.CW?.ProviderMeta;
    const logoHtml = (p) => {
      const src = PM?.logLogoPath?.(p) || PM?.logoPath?.(p) || "";
      const label = PM?.label?.(p) || p;
      return src ? `<img src="${esc(src)}" alt="">` : `<span>${esc(String(label).slice(0, 2).toUpperCase())}</span>`;
    };
    const loadRemembered = () => {
      try {
        const raw = JSON.parse(localStorage.getItem(STORAGE_KEY) || "[]");
        return Array.isArray(raw) ? raw.map((v) => String(v || "")) : [];
      } catch {
        return [];
      }
    };
    const saveSelection = () => {
      try { localStorage.setItem(STORAGE_KEY, JSON.stringify([...state.selectedProviders])); } catch {}
    };
    const renderPoster = (item) => !item?.tmdb
      ? `<div class="cw-mw-poster"><div class="cw-mw-ghost">${TH("library.quickAdd.noArt")}</div></div>`
      : `<div class="cw-mw-poster"><img src="/art/tmdb/${artType(item.type)}/${encodeURIComponent(String(item.tmdb))}?fallback=2&size=w185${window.CW?.ArtChoice?.param?.(artType(item.type), item.tmdb) || ""}" alt=""></div>`;
    const selectedTargets = () => state.providers.filter((item) => state.selectedProviders.has(providerKey(item)));
    const selectedActionKeys = () => ACTIONS.map(([key]) => key).filter((key) => !!state.actions[key]);
    const supportsAction = (item, key) => {
      const action = ACTIONS.find(([k]) => k === key);
      return !!(action && item?.[action[4]]);
    };
    const actionScope = () => state.providers;
    const availableActions = () => ACTIONS.filter(([key]) => actionScope().some((p) => supportsAction(p, key)));
    const canTake = (item, key) => {
      if (!supportsAction(item, key)) return false;
      if (key === "watchlist" && offWatchlist(item)) return false;
      if (key === "history") return historyFits(item, isShow(), pickingEpisodes());
      const types = key === "rating" && isShow() ? item.ratings_types : null;
      if (!types) return true;
      if (!ratesEpisodes()) return types.show !== false;
      const takesSeason = state.seasonScores.size > 0 && types.season !== false;
      return takesSeason || (types.episode !== false && (state.picked.size > 0 || !state.seasonScores.size));
    };
    const offWatchlist = (item) => !!item?.watchlist_excludes_watched
      && (!!state.actions.history || (state.held?.synced?.present || []).some((row) => providerKey(row) === providerKey(item)));
    const takenActions = (item) => selectedActionKeys().filter((key) => canTake(item, key));
    const providerCompatible = (item) => !selectedActionKeys().length || takenActions(item).length > 0;
    const isSynced = (item) => {
      const keys = takenActions(item);
      return keys.length > 0 && keys.every((key) => item.in_pair?.[key] === true);
    };
    const heldRefs = (key) => {
      if (key !== "rating" || contextSeason() == null) return heldPart(key)?.present || [];
      return (contextEpisode() != null ? heldEpisodes("rating") : heldSeasons()).flatMap((row) => row.present || []);
    };
    const holdsTitle = (item) => takenActions(item).some((key) => heldRefs(key).some((row) => providerKey(row) === providerKey(item)));
    const defaultAccounts = () => {
      if (!opened) return state.providers.filter((item) => isSynced(item) || holdsTitle(item));
      const holders = (keys) => state.providers.filter((item) => keys.some((key) => heldRefs(key).some((row) => providerKey(row) === providerKey(item))));
      return [selectedActionKeys(), ["history"], ["watchlist", "rating", "collection"]].map(holders).find((rows) => rows.some(providerCompatible)) || state.providers.filter(isSynced);
    };
    const compatibleProviders = () => state.providers.filter(providerCompatible);
    const selectedCompatibleTargets = () => selectedTargets().filter(providerCompatible);
    const ratingScale = () => {
      const empty = {values: [], max: 10, display_factor: 1};
      const targets = selectedCompatibleTargets().filter(item => canTake(item, "rating"));
      if (!targets.length) return {...empty, values: Array.from({length: 10}, (_, i) => i + 1)};
      if (targets.some(item => !Array.isArray(item.rating_scale?.values))) return {...empty, unavailable: true};
      const scales = targets.map(item => item.rating_scale);
      const first = scales[0] || empty;
      const display = scale => JSON.stringify([scale.max, scale.display_factor, scale.labels || null]);
      const sharedDisplay = scales.every(scale => display(scale) === display(first));
      return {...(sharedDisplay ? first : empty), values: first.values.filter(value => scales.every(scale => scale.values.includes(value)))};
    };
    const ratingWord = (value) => { const n = Number(value) * 2; return value != null && Number.isInteger(n) && n >= 1 && n <= 20 ? T(`tracker.rate.l${n}`) : ""; };
    const ratingLabel = value => {
      const scale = ratingScale();
      return value == null ? T("library.quickAdd.chooseRating") : scale.labels?.[value] || `${value * scale.display_factor}/${scale.max}`;
    };
    const nearestScore = (value) => {
      const values = ratingScale().values;
      if (!values.length || value == null) return null;
      return values.reduce((best, choice) => Math.abs(choice - value) < Math.abs(best - value) ? choice : best);
    };
    const epScore = (season, episode) => state.epScores.get(epKey(season, episode)) ?? state.rating;
    const ratesEpisodes = () => !!state.actions.rating && isShow() && pickingEpisodes();
    const scoreStars = (current, attr) => {
      const scale = ratingScale();
      if (!scale.values.length) return "";
      if (scale.labels) return `<div class="cw-mw-chips">${scale.values.map((score) => `<button type="button" class="cw-mw-chip ${score === current ? "active" : ""}" ${attr}="${score}">${esc(scale.labels[score])}</button>`).join("")}</div>`;
      return `<div class="cw-mw-mini-stars">${scale.values.map((score) => `<button type="button" class="${score <= current ? "on" : ""}" ${attr}="${score}" aria-label="${TH("library.quickAdd.rate", {value: String(ratingLabel(score))})}"><span class="material-symbols-rounded" aria-hidden="true">star</span></button>`).join("")}<em>${esc([ratingLabel(current), ratingWord(current)].filter(Boolean).join(" · "))}</em></div>`;
    };
    const removeRatingIcon = (attr) => `<button type="button" class="cw-mw-rating-remove" ${attr} title="${TH("library.quickAdd.flow.removeRating")}" aria-label="${TH("library.quickAdd.flow.removeRating")}"${state.saving ? " disabled" : ""}><span class="material-symbols-rounded" aria-hidden="true">cancel</span></button>`;
    const ratingChoices = (remove = "") => {
      const scale = ratingScale();
      if (scale.unavailable) return `<span class="cw-mw-muted">${TH("library.quickAdd.ratingUnavailable")}</span>`;
      if (scale.labels) return `<div class="cw-mw-rating-row"><div class="cw-mw-chips" role="group" aria-label="${TH("library.quickAdd.rating")}">${scale.values.map(score => `<button type="button" class="cw-mw-chip cw-mw-reaction ${score === state.rating ? "active" : ""}" data-rating="${score}" aria-pressed="${score === state.rating}" aria-label="${TH("library.quickAdd.rate", {value: String(ratingLabel(score))})}">${esc(scale.labels[score])}</button>`).join("")}</div>${remove}</div>`;
      if (!scale.values.length) return `<span class="cw-mw-muted">${TH("library.quickAdd.noShared")}</span>`;
      const half = scale.values.some(value => !Number.isInteger(value * scale.display_factor));
      const count = scale.max * (half ? 2 : 1);
      const slots = Array.from({length: count}, (_, i) => (i + 1) / (half ? 2 : 1) / scale.display_factor);
      return `<div class="cw-mw-rating"><div class="cw-mw-rating-summary"><strong data-rating-value>${esc(ratingLabel(state.rating))}</strong><span data-rating-word>${esc(ratingWord(state.rating) || T("library.quickAdd.yourRating"))}</span></div><div class="cw-mw-rating-row"><div class="cw-mw-stars${half ? " is-half" : ""}" style="--mw-rating-slots:${count}" role="group" aria-label="${TH("library.quickAdd.rating")}">${slots.map(score => `<button type="button" class="cw-mw-star${half && Number.isInteger(score * scale.display_factor) ? " is-right" : ""}${score <= state.rating ? " is-lit" : ""}" data-rating="${score}" aria-pressed="${score === state.rating}" aria-label="${TH("library.quickAdd.rate", {value: String(ratingLabel(score))})}"${scale.values.includes(score) && !state.saving ? "" : " disabled"}><span class="material-symbols-rounded" aria-hidden="true">star</span></button>`).join("")}</div>${remove}</div></div>`;
    };
    const previewRating = value => {
      const summary = root.querySelector("[data-rating-value]");
      if (summary) summary.textContent = ratingLabel(value);
      const word = root.querySelector("[data-rating-word]");
      if (word) word.textContent = ratingWord(value) || T("library.quickAdd.yourRating");
      root.querySelectorAll(".cw-mw-star").forEach(button => {
        button.classList.toggle("is-lit", Number(button.getAttribute("data-rating")) <= value);
      });
    };
    const normalizeActions = () => {
      if (state.removing || state.redating) state.dl.on = false;
      if (state.providers.length) {
        const allowed = new Set(availableActions().map(([key]) => key));
        ACTIONS.forEach(([key]) => { if (!allowed.has(key)) state.actions[key] = false; });
        if (!state.removing && !state.redating && !direct && !state.dl.on && state.mode !== "rate" && !selectedActionKeys().length && allowed.size) state.actions[[...allowed][0]] = true;
      }
      for (const key of [...state.selectedProviders]) {
        const item = state.providers.find((p) => providerKey(p) === key);
        if (!item) state.selectedProviders.delete(key);
      }
      if (!state.accountsTouched && !state.remembered.some((key) => state.providers.some((p) => providerKey(p) === key)) && selectedActionKeys().length) {
        state.selectedProviders = new Set(defaultAccounts().map(providerKey));
      }
      if (!state.actions.rating) {
        if (state.mode !== "rate") state.rating = 8;
        state.ratingUnset = false;
      } else if (!state.ratingUnset && (state.mode !== "rate" || !state.titleLoading)) {
        const scale = ratingScale();
        if (!scale.unavailable && !scale.values.includes(state.rating)) {
          const band = scale.bands?.find(band => state.rating >= band.min && state.rating < band.max);
          const value = state.rating ?? 8;
          state.rating = band && scale.values.includes(band.value) ? band.value : !scale.values.length ? null : scale.values.reduce((best, choice) => {
            const distance = Math.abs(choice - value) - Math.abs(best - value);
            return distance < 0 || (distance === 0 && choice > best) ? choice : best;
          });
        }
      }
      if (state.actions.rating && !ratingScale().unavailable) {
        for (const [key, value] of [...state.epScores]) state.epScores.set(key, nearestScore(value) ?? value);
        for (const [key, value] of [...state.seasonScores]) state.seasonScores.set(key, nearestScore(value) ?? value);
        if (oneScore() && contextEpisode() == null && state.rating != null) setScore(state.rating);
      }
      if (state.providers.length && !listSources().some((row) => row.key === state.listSource)) {
        state.listSource = "tmdb";
        clearPicks();
        state.activeSeason = null;
      }
    };
    const pad2 = (n) => String(n).padStart(2, "0");
    const epKey = (season, episode) => `${season}:${episode}`;
    const epCode = (season, episode) => `S${pad2(season)}E${pad2(episode)}`;
    const seasonName = (season) => Number(season) === 0 ? T("profile.media.specials") : T("profile.media.seasonN", {n: String(season)});
    const isShow = () => String(state.selectedItem?.type || "").toLowerCase() === "show";
    const episodeChoice = () => isShow() && !!(state.actions.history || state.actions.rating);
    const dated = () => !!(state.actions.history || state.actions.collection);
    const pickingEpisodes = () => episodeChoice() && state.scope === "episodes";
    const canUndated = () => !!state.actions.history && state.providers.some((item) => item.undated_write) && (!isShow() || pickingEpisodes());
    const datedPlays = () => (state.plays.get(singleKey())?.rows || []).filter((play) => Number(play.epoch));
    const sameWaiting = () => sameEpoch > 0 && state.dateMode === "same" && (state.titleLoading || !!state.plays.get(singleKey())?.loading);
    let landed = false;
    const landDirect = () => {
      if (landed || !direct || managing || state.mode === "rate" || state.removing || state.titleLoading || sameWaiting()) return;
      landed = true;
      normalizeActions();
      if (state.step !== "check") {
        if (!selectedActionKeys().length && !dlOn()) state.step = "what";
        return;
      }
      const steps = flowSteps().filter((step) => step !== "search" && step !== "what" && step !== "check");
      const wholeShow = isShow() && !!state.actions.history && singleKey() === null;
      state.step = (wholeShow && "details") || (!selectedActionKeys().length && "what") || steps.find((step) => stepError(step)) || "check";
    };
    const settleSame = () => {
      if (!sameEpoch || state.dateMode !== "same" || sameWaiting()) return;
      const plays = datedPlays();
      if (canSame()) {
        state.samePlay = plays.reduce((best, play, index) => (Math.abs(Number(play.epoch) - sameEpoch) < Math.abs(Number(plays[best].epoch) - sameEpoch) ? index : best), 0);
        return;
      }
      const day = new Date(sameEpoch * 1000);
      state.dateMode = "custom";
      state.watchedOn = `${day.getFullYear()}-${pad2(day.getMonth() + 1)}-${pad2(day.getDate())}`;
      state.watchedTime = `${pad2(day.getHours())}:${pad2(day.getMinutes())}:${pad2(day.getSeconds())}`;
    };
    const canSame = () => !!state.actions.history && singleKey() !== null && datedPlays().length > 0;
    const dateModeNow = () => state.dateMode === "range" && !pickingEpisodes() ? "custom" : state.dateMode === "none" && !canUndated() ? "today" : state.dateMode === "same" && !canSame() ? "today" : state.dateMode;
    const listSources = () => [
      { key: "tmdb", label: "TMDB" },
      ...selectedTargets().filter((p) => p.episode_list).map((p) => ({ key: providerKey(p), label: p.display || p.label || p.provider })),
    ];
    const sourceLabel = () => listSources().find((row) => row.key === state.listSource)?.label || "TMDB";
    const listKey = () => `${state.listSource}|${state.selectedItem?.tmdb}`;
    const listState = () => state.lists.get(listKey()) || null;
    const seasonState = (season) => state.seasonEps.get(`${listKey()}|${season}`) || null;
    const activeSeasonNumber = () => {
      const seasons = listState()?.seasons || [];
      const row = seasons.find((s) => s.season === state.activeSeason) || seasons.find((s) => s.season > 0) || seasons[0];
      return row ? row.season : state.activeSeason;
    };
    const pickedRows = () => [...state.picked.values()].sort((a, b) => a.season - b.season || a.episode - b.episode);
    const applySeasonPick = () => {
      const season = state.pickSeason;
      if (season == null || state.listSource !== "tmdb") return;
      const episodes = seasonState(season)?.episodes;
      if (!Array.isArray(episodes)) return;
      const today = todayLocal();
      episodes.filter((ep) => (state.pickEpisode == null ? !ep.air_date || String(ep.air_date) <= today : Number(ep.episode) === state.pickEpisode)).forEach((ep) => state.picked.set(epKey(season, ep.episode), { season, episode: ep.episode, air_date: ep.air_date || "" }));
      state.pickSeason = null;
    };
    const epDate = (key) => state.actions.history && pickingEpisodes() ? state.epDates.get(key) || null : null;
    const epDateMode = (key) => {
      const own = epDate(key);
      if (!own || (own.mode === "none" && !canUndated())) return "";
      return own.mode === "release" && !state.picked.get(key)?.air_date ? "" : own.mode;
    };
    const rowMode = (row) => epDateMode(epKey(row.season, row.episode)) || dateModeNow();
    const sharedDateRows = () => pickedRows().filter((row) => !epDateMode(epKey(row.season, row.episode)));
    const usesSharedDate = () => dated() && (!!state.actions.collection || !pickingEpisodes() || !state.picked.size || sharedDateRows().length > 0);
    const niceDate = (value) => value ? I18N()?.date?.(`${value}T12:00:00Z`, { dateStyle: "medium", timeZone: "UTC" }) || value : "";
    const exactStamp = (day, time) => {
      if (!day || !time) return "";
      const at = new Date(`${day}T${time.length === 5 ? `${time}:00` : time}`);
      return Number.isFinite(at.getTime()) ? at.toISOString().replace(/\.\d{3}Z$/, "Z") : "";
    };
    const futureAt = (day, time) => { const stamp = exactStamp(day, time); return !!stamp && Date.parse(stamp) > Date.now(); };
    const niceWhen = (day, time) => { const stamp = exactStamp(day, time); return stamp ? I18N()?.date?.(stamp, { dateStyle: "medium", timeStyle: "medium" }) || `${day} ${time}` : niceDate(day); };
    const whenInputs = (dateRole, timeRole, day, time, extra = "", max = "") => `<div class="cw-mw-range"><label><span>${TH("library.quickAdd.dateOn")}</span><input type="date" class="cw-mw-date" data-role="${dateRole}"${extra}${max ? ` max="${max}"` : ""} value="${esc(day || "")}"></label><label><span>${TH("library.quickAdd.timeAt")}</span><input type="time" step="1" class="cw-mw-date" data-role="${timeRole}"${extra} value="${esc(time || "")}"></label></div>`;
    const dateError = () => {
      const mode = dateModeNow();
      if (usesSharedDate()) {
        if (["custom", "range"].includes(mode) && !state.watchedOn) return T("library.quickAdd.chooseDate");
        if (mode === "custom" && futureAt(state.watchedOn, state.watchedTime)) return T("tracker.log.badDate");
        if (mode === "range" && !state.watchedUntil) return T("library.quickAdd.chooseDate");
        if (mode === "range" && state.watchedUntil < state.watchedOn) return T("library.quickAdd.rangeOrder");
      }
      const blank = pickedRows().find((row) => epDateMode(epKey(row.season, row.episode)) === "custom" && !epDate(epKey(row.season, row.episode)).on);
      if (blank) return `${epCode(blank.season, blank.episode)}: ${T("library.quickAdd.chooseDate")}`;
      const ahead = pickedRows().find((row) => epDateMode(epKey(row.season, row.episode)) === "custom" && futureAt(epDate(epKey(row.season, row.episode)).on, epDate(epKey(row.season, row.episode)).at));
      return ahead ? `${epCode(ahead.season, ahead.episode)}: ${T("tracker.log.badDate")}` : "";
    };
    const dateLabel = (mode, on, airDate, at = "") => {
      if (mode === "none") return T("library.quickAdd.flow.noDate");
      if (mode === "release") return niceDate(airDate) || T("library.quickAdd.releaseDate");
      if (mode === "custom") return niceWhen(on, at) || T("library.quickAdd.chooseDateBtn");
      if (mode === "range") return T("library.quickAdd.dateRange");
      if (mode === "same") return playWhen(datedPlays()[state.samePlay]);
      return T("library.quickAdd.today");
    };
    const sharedDateLabel = () => dateLabel(dateModeNow(), state.watchedOn, "", state.watchedTime);
    const epDateLabel = (key, airDate, plan) => {
      const mode = epDateMode(key);
      if (mode) return dateLabel(mode, state.epDates.get(key).on, airDate, state.epDates.get(key).at);
      return dateModeNow() === "range" ? niceDate(plan.get(key)) || T("library.quickAdd.dateRange") : dateLabel(dateModeNow(), state.watchedOn, airDate, state.watchedTime);
    };
    const rangePlan = () => {
      if (dateModeNow() !== "range" || !state.watchedOn || !state.watchedUntil || state.watchedUntil < state.watchedOn) return new Map();
      const begin = Date.parse(`${state.watchedOn}T12:00:00Z`);
      const end = Date.parse(`${state.watchedUntil}T12:00:00Z`);
      if (!Number.isFinite(begin) || !Number.isFinite(end)) return new Map();
      const rows = sharedDateRows();
      const step = (end - begin) / Math.max(1, rows.length - 1);
      const now = Date.now();
      return new Map(rows.map((row, index) => [epKey(row.season, row.episode), new Date(Math.min(begin + step * index, now)).toISOString().slice(0, 10)]));
    };
    const airLabel = (airDate) => {
      if (!airDate) return "";
      const upcoming = String(airDate) > todayLocal();
      const text = I18N()?.date?.(`${airDate}T12:00:00Z`, { dateStyle: "medium", timeZone: "UTC" }) || airDate;
      return upcoming ? T("library.quickAdd.flow.airs", {date: text}) : text;
    };
    const epDateHtml = (airDate, seen = false, picked = false) => `${esc(airLabel(airDate))}${seen ? ` · <em>${esc(T(picked ? "library.quickAdd.flow.addsRewatchShort" : "library.quickAdd.flow.watchedShort"))}</em>` : ""}`;
    const clearPicks = () => {
      state.picked = new Map();
      state.epScores = new Map();
      state.seasonScores = new Map();
      state.epDates = new Map();
      state.scoreFor = "";
      state.dateFor = "";
    };
    const resetEpisodes = () => {
      state.scope = "show";
      state.listSource = "tmdb";
      state.activeSeason = null;
      clearPicks();
      state.extraSeason = "";
      state.extraEpisode = "";
      state.removeKind = "";
      state.rmTargets = {};
      state.plays = new Map();
      state.rmPlays = new Set();
      state.rmEpisodes = new Set();
      state.rmWhole = false;
      state.rmSeasons = new Set();
      state.rmRatings = new Set();
      state.rmOff = new Set();
      state.rmPick = new Map();
      state.rmOpen = "";
      dlReset();
    };
    const titleToken = () => `${isShow() ? "show" : "movie"}:${state.selectedItem?.tmdb || ""}`;
    const oneScore = () => state.mode === "rate" && contextSeason() != null && pickingEpisodes() && !!state.actions.rating && !state.actions.history;
    const savedScore = () => {
      const part = heldPart("rating");
      if (contextSeason() == null) return part?.rating;
      const rows = contextEpisode() != null ? part?.episodes : part?.seasons;
      return (rows || []).find((row) => Number(row.season) === contextSeason() && (contextEpisode() == null || Number(row.episode) === contextEpisode()))?.rating;
    };
    const setScore = (value) => {
      state.rating = value;
      if (state.mode === "rate" && contextSeason() != null && contextEpisode() == null) state.seasonScores.set(contextSeason(), value);
    };
    const ratedKey = () => contextSeason() == null ? "title" : contextEpisode() == null ? String(contextSeason()) : epKey(contextSeason(), contextEpisode());
    const pickError = () => pickingEpisodes() && !state.picked.size && (state.actions.history || !state.seasonScores.size) ? T("library.quickAdd.pickEpisode") : "";
    const usesSharedScore = () => !!state.actions.rating && (!ratesEpisodes() || pickedRows().some((row) => !state.epScores.has(epKey(row.season, row.episode))));
    const untakenAction = () => selectedActionKeys().some((key) => !selectedCompatibleTargets().some((item) => canTake(item, key)));
    const locked = () => !!(state.pending || state.report || state.finished || (dlSolo() && state.dl.results));
    const validation = () => {
      if (locked()) return "";
      if (!state.selectedItem) return T("library.quickAdd.selectItem");
      if (state.titleLoading || sameWaiting()) return T("library.quickAdd.checking");
      if (dlSolo()) return dlError();
      if (!selectedActionKeys().length) return T("library.quickAdd.selectAction");
      if (!selectedCompatibleTargets().length) return T("library.quickAdd.selectProvider");
      if (dateError()) return dateError();
      if (pickError()) return pickError();
      if (untakenAction()) return T("library.quickAdd.selectProvider");
      if (pickingEpisodes() && state.listSource !== "tmdb") {
        const targets = selectedCompatibleTargets();
        if (targets.length !== 1 || providerKey(targets[0]) !== state.listSource) return T("library.quickAdd.listOnly", {name: sourceLabel()});
      }
      if (state.actions.rating && ratingScale().unavailable) return T("library.quickAdd.ratingUnavailable");
      if (state.actions.rating && !ratingScale().values.length) return T("library.quickAdd.noSharedShort");
      if (usesSharedScore() && state.rating == null) return T("library.quickAdd.chooseRating");
      if (usesSharedScore() && !ratingScale().values.includes(Number(state.rating))) return T("library.quickAdd.chooseSupported");
      return dlError();
    };
    const setStatus = (text = "", tone = "") => {
      state.status = text;
      state.statusTone = tone;
      render();
    };
    const subtitle = () => {
      const item = state.selectedItem || {};
      const parts = [mediaLabel(item.type), item.year || ""];
      if (props?.episode != null && props?.season != null) parts.splice(0, 2, T("library.quickAdd.flow.episodeCode", {season: String(props.season), episode: String(props.episode)}));
      else if (props?.season != null) parts.splice(0, 2, seasonName(props.season));
      return parts.filter(Boolean).join(" · ");
    };
    const titleBar = () => `
      <div class="cw-mw-top">
        ${renderPoster(state.selectedItem)}
        <div class="cw-mw-who"><b>${esc(state.selectedItem.title || T("library.quickAdd.untitled"))}</b><small>${esc(subtitle())}</small></div>
        ${state.canSearch && !locked() && !state.saving ? `<button type="button" class="cw-mw-link" data-role="change">${TH("library.quickAdd.change")}</button>` : ""}
        ${managing && !state.removing && !state.saving && !locked() && canRemove() && removeKinds().includes("history") ? `<button type="button" class="cw-btn cw-mw-top-action" data-remove-watch><span class="material-symbols-rounded" aria-hidden="true">delete</span><span>${TH("profile.cards.removeWatches")}</span></button>` : ""}
      </div>
    `;

    const searchStep = () => `
      <div class="cw-mw-form">
        <div class="cw-mw-searchbar">
          <div class="cw-mw-media-toggle">
            ${takesType("movie") ? `<button type="button" class="cw-mw-chip ${state.type === "movie" ? "active" : ""}" data-type="movie">${TH("library.quickAdd.movies")}</button>` : ""}
            ${takesType("show") ? `<button type="button" class="cw-mw-chip ${state.type === "show" ? "active" : ""}" data-type="show">${TH("library.quickAdd.shows")}</button>` : ""}
          </div>
          <div class="cw-mw-search">
            <input class="cw-mw-input" data-role="query" type="search" placeholder="${TH("library.quickAdd.searchTitle")}" autocomplete="off" autocapitalize="none" spellcheck="false" inputmode="search" enterkeyhint="search" value="${esc(state.query)}">
            <button type="button" class="cw-btn primary" data-role="search" aria-label="${TH("library.quickAdd.search")}"><span class="material-symbols-rounded">search</span></button>
          </div>
        </div>
        <div class="cw-mw-results">${resultsHtml()}</div>
        <div class="cw-mw-suggest">${state.query.trim() ? "" : suggestionsHtml()}</div>
      </div>
    `;

    const titleMarks = (item) => {
      const held = state.marks.get(`${item.type}:${item.tmdb}`) || {};
      const episodes = Number(held.history?.episodes) || 0;
      return [
        held.history && ["check", held.history.whole ? T("common.media.watched") : episodes ? T("profile.media.episodesWatched", { count: episodes }) : T("library.downloads.page.lib.watched.partly")],
        held.watchlist && ["bookmark", T("common.media.watchlist")],
        held.rating != null && ["star", T("events.titles.ratedValue", { rating: String(held.rating) })],
        held.collection && ["video_library", T("library.quickAdd.collection")],
      ].filter(Boolean);
    };
    const marksHtml = (type, tmdb, list) => titleMarks({ type, tmdb })
      .filter(([icon]) => list !== "foryou" || icon !== "bookmark")
      .map(([icon, label]) => {
        const glyph = `<span class="material-symbols-rounded" aria-hidden="true">${icon}</span>`;
        return list ? `<span class="cw-mw-mark" role="img" title="${esc(label)}" aria-label="${esc(label)}">${glyph}</span>` : `<span class="cw-mw-mark">${glyph}${esc(label)}</span>`;
      }).join("");
    const marksRow = (item, list = "") => `<span class="cw-mw-marks" data-marks="${esc(item.tmdb)}" data-marks-list="${list}">${marksHtml(item.type, item.tmdb, list)}</span>`;
    const loadMarks = async (type, items) => {
      const ids = [...new Set(items.map((item) => String(item.tmdb)))];
      if (onlyKey || !ids.length) return;
      const profile = viewerProfile() ? `&user_profile=${encodeURIComponent(viewerProfile())}` : "";
      const data = await fjson(`/api/profile/title-marks?type=${type}&tmdb=${encodeURIComponent(ids.join(","))}${profile}`, { signal: AbortSignal.timeout(3000) }).catch(() => null);
      if (!data) return;
      ids.forEach((id) => state.marks.set(`${type}:${id}`, data.titles?.[id] || {}));
      if (state.type !== type) return;
      root.querySelectorAll?.("[data-marks]")?.forEach((node) => {
        const tmdb = node.getAttribute("data-marks");
        if (ids.includes(tmdb)) node.innerHTML = marksHtml(type, tmdb, node.getAttribute("data-marks-list"));
      });
    };
    const pickTile = (item, list, index) => `<div class="cw-mw-pick-cell"><button type="button" class="cw-mw-pick" data-pick="${list}:${index}" title="${esc([item.title, item.year].filter(Boolean).join(" · "))}">${renderPoster(item)}${item.year ? `<span class="cw-mw-pick-year">${esc(item.year)}</span>` : ""}<span class="cw-mw-pick-foot">${marksRow(item, list)}<span class="cw-mw-pick-title">${esc(item.title || T("library.quickAdd.untitled"))}</span></span></button>${infoButton(item)}</div>`;
    const suggestionsHtml = () => {
      const data = state.suggest.get(state.type);
      if (!data) return "";
      if (data.loading) return `<div class="cw-mw-picks-state">${TH("library.quickAdd.flow.loadingPicks")}</div>`;
      const rows = [["foryou", T("library.quickAdd.flow.fromWatchlist"), data.foryou], ["trending", T("library.quickAdd.flow.trending"), data.trending]]
        .filter(([, , items]) => items.length)
        .map(([key, label, items]) => `<section class="cw-mw-picks"><div class="cw-mw-picks-head"><h3>${esc(label)}</h3><span class="cw-mw-picks-nav" data-picks-nav-for="${key}" hidden><button type="button" data-picks-nav="${key}:-1" aria-label="${TH("library.quickAdd.flow.scrollBack")}"><span class="material-symbols-rounded" aria-hidden="true">chevron_left</span></button><button type="button" data-picks-nav="${key}:1" aria-label="${TH("library.quickAdd.flow.scrollMore")}"><span class="material-symbols-rounded" aria-hidden="true">chevron_right</span></button></span></div><div class="cw-mw-picks-row" data-picks-row="${key}">${items.map((item, index) => pickTile(item, key, index)).join("")}</div></section>`);
      return rows.join("");
    };
    const syncPickNav = () => {
      root.querySelectorAll?.("[data-picks-row]")?.forEach((row) => {
        const nav = root.querySelector(`[data-picks-nav-for="${row.getAttribute("data-picks-row")}"]`);
        if (!nav) return;
        nav.hidden = row.scrollWidth <= row.clientWidth + 2;
        const [back, more] = nav.querySelectorAll("button");
        if (back) back.disabled = row.scrollLeft <= 2;
        if (more) more.disabled = row.scrollLeft + row.clientWidth >= row.scrollWidth - 2;
        if (!row.dataset.navBound) {
          row.dataset.navBound = "1";
          row.addEventListener("scroll", syncPickNav, { passive: true });
        }
      });
    };
    const loadSuggestions = async (type, retried = false) => {
      if (state.suggest.has(type)) return;
      state.suggest.set(type, { loading: true, foryou: [], trending: [] });
      const settle = (url) => fjson(url, { signal: AbortSignal.timeout(8000) }).catch(() => null);
      const profile = viewerProfile() ? `&user_profile=${encodeURIComponent(viewerProfile())}` : "";
      const [wall, trending] = await Promise.all([settle(`/api/state/wall?limit=100${profile}`), settle(`/api/metadata/trending?typ=${encodeURIComponent(type)}&limit=12`)]);
      const kind = (item) => (["show", "tv", "anime"].includes(String(item?.type || "").toLowerCase()) ? "show" : "movie");
      const foryou = (Array.isArray(wall?.items) ? wall.items : [])
        .map((item) => ({ tmdb: String(item.tmdb ?? item.ids?.tmdb ?? ""), type: kind(item), title: item.title || "", year: item.year || "" }))
        .filter((item) => item.tmdb && item.type === type)
        .slice(0, 12);
      const pending = wall?._view?.ready === false;
      const popular = Array.isArray(trending?.results) ? trending.results.map((item) => ({ ...item, tmdb: String(item.tmdb), type })) : [];
      await Promise.race([loadMarks(type, [...foryou, ...popular]), wait(MARKS_WAIT_MS)]);
      state.suggest.set(type, { loading: false, foryou, trending: popular });
      if (state.step === "search" && !state.query.trim() && state.type === type) syncSearchDom(false);
      if (pending && !retried) window.setTimeout(() => {
        if (!root.isConnected || state.step !== "search") return;
        state.suggest.delete(type);
        void loadSuggestions(type, true);
      }, 2500);
    };
    const mediaCard = (item) => {
      const card = window.CW?.ProfileMediaModal;
      return card?.canOpen?.(item) ? card : null;
    };
    const infoButton = (item) => {
      const label = TH("sync.mapping.detailsFor", { title: item.title || T("library.quickAdd.untitled") });
      const attrs = `class="cw-mw-info" data-result-info="${esc(item.tmdb)}" title="${label}" aria-label="${label}"`;
      return mediaCard(item)
        ? `<button type="button" ${attrs} aria-haspopup="dialog"><span class="material-symbols-rounded" aria-hidden="true">info</span></button>`
        : `<a ${attrs} href="https://www.themoviedb.org/${artType(item.type)}/${encodeURIComponent(item.tmdb)}" target="_blank" rel="noopener"><span class="material-symbols-rounded" aria-hidden="true">open_in_new</span></a>`;
    };
    const openInfo = (node) => {
      const picks = state.suggest.get(state.type);
      const item = [...state.results, ...(picks?.foryou || []), ...(picks?.trending || [])].find((row) => String(row.tmdb) === node.getAttribute("data-result-info"));
      if (item) void mediaCard(item)?.open(item, { over: true });
    };
    const resultFacts = (item) => {
      const votes = Number(item.vote_count) || 0;
      const score = votes ? Number(item.vote_average) || 0 : 0;
      const genres = (item.genre_ids || []).map((id) => GENRES[id]).filter(Boolean).slice(0, 2).map((key) => T(`library.genres.${key}`)).join(", ");
      if (!score && !genres) return "";
      return `<div class="cw-mw-result-facts">${score ? `<b title="${TH("profile.media.tmdbScoreVotes", { votes })}"><span class="material-symbols-rounded" aria-hidden="true">star</span>${score.toFixed(1)}</b>` : ""}${genres ? `<span>${esc(genres)}</span>` : ""}</div>`;
    };
    const resultsHtml = () => {
      if (state.searching) return `<div class="cw-mw-empty">${TH("library.quickAdd.searching")}</div>`;
      if (!state.query.trim()) return "";
      if (!state.results.length) return `<div class="cw-mw-empty">${TH("library.quickAdd.noResults")}</div>`;
      return state.results.map((item) => {
        const active = state.selectedItem && String(state.selectedItem.tmdb) === String(item.tmdb) && state.selectedItem.type === item.type;
        return `<div class="cw-mw-result-row"><button type="button" class="cw-mw-result ${active ? "active" : ""}" data-result-tmdb="${esc(item.tmdb)}">
          ${renderPoster(item)}
          <div>
            <div class="cw-mw-result-title"><span>${esc(item.title || T("library.quickAdd.untitled"))}</span>${item.year ? `<span class="cw-mw-meta">${esc(item.year)}</span>` : ""}${plHas(item) ? `<span class="cw-mw-meta">${TH("playlists.quick.inList")}</span>` : ""}</div>
            ${resultFacts(item)}
            ${marksRow(item)}
            ${item.overview ? `<div class="cw-mw-overview">${esc(item.overview)}</div>` : ""}
          </div>
        </button>${infoButton(item)}</div>`;
      }).join("");
    };

    const optionCards = () => availableActions().map(([key, label, icon, note]) => `
      <button type="button" class="cw-mw-opt${state.actions[key] ? " on" : ""}" data-action="${esc(key)}" aria-pressed="${state.actions[key] ? "true" : "false"}">
        <span class="cw-mw-opt-icon"><span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span></span>
        <span class="cw-mw-opt-text"><b>${esc(key === "history" ? (isShow() ? T("library.quickAdd.flow.markEpisodes") : T("library.quickAdd.watched")) : label)}</b><small>${esc(note)}</small></span>
        <span class="cw-mw-opt-tick"><span class="material-symbols-rounded" aria-hidden="true">check</span></span>
      </button>`).join("") || (state.dl.servers.length ? "" : `<p class="cw-mw-muted">${TH("library.quickAdd.noProvider")}</p>`);
    const downloadCard = () => !state.dl.servers.length ? "" : `<button type="button" class="cw-mw-opt${dlOn() ? " on" : ""}" data-dl-toggle aria-pressed="${dlOn()}">
        <span class="cw-mw-opt-icon"><span class="material-symbols-rounded" aria-hidden="true">download</span></span>
        <span class="cw-mw-opt-text"><b>${TH("library.downloads.action")}</b><small>${TH(isShow() ? "library.downloads.hintShow" : "library.downloads.hintMovie")}</small></span>
        <span class="cw-mw-opt-tick"><span class="material-symbols-rounded" aria-hidden="true">check</span></span>
      </button>`;

    const providerGroups = () => {
      const providers = compatibleProviders();
      const isServer = (item) => !!item.media_server;
      const ordered = [...providers.filter((item) => !isServer(item)), ...providers.filter(isServer)];
      const main = ordered.filter((item) => String(item.instance || "default") === "default");
      const other = ordered.filter((item) => String(item.instance || "default") !== "default");
      if (!main.length) return { main: other, other: [], open: true };
      return { main, other, open: state.otherAccounts || other.some((item) => state.selectedProviders.has(providerKey(item))) };
    };

    const accountSub = (item) => {
      const pairs = item.in_pair;
      if (!pairs || typeof pairs !== "object") return "";
      return isSynced(item) ? T("library.quickAdd.flow.synced") : T("library.quickAdd.flow.notSynced");
    };
    const accountRows = () => {
      const groups = providerGroups();
      const row = (item) => {
        const key = providerKey(item);
        const active = state.selectedProviders.has(key);
        const instance = String(item.instance || "default");
        const account = instance === "default" ? "" : item.instance_label || instance;
        const sub = [account, accountSub(item)].filter(Boolean).join(" · ");
        return `<button type="button" class="cw-mw-acc${active ? " on" : ""}" data-provider-key="${esc(key)}" role="switch" aria-checked="${active ? "true" : "false"}">
          <span class="cw-mw-acc-logo">${logoHtml(item.provider)}</span>
          <span class="cw-mw-acc-text"><b>${esc(item.label || item.provider)}</b>${sub ? `<small>${esc(sub)}</small>` : ""}</span>
          <span class="cw-mw-switch" aria-hidden="true"></span>
        </button>`;
      };
      if (!groups.main.length) return `<p class="cw-mw-muted">${TH("library.quickAdd.noCombination")}</p>`;
      const list = [...groups.main, ...(groups.open ? groups.other : [])];
      const kept = state.actions.watchlist && !state.actions.history ? state.providers.filter((item) => supportsAction(item, "watchlist") && offWatchlist(item)) : [];
      return `<div class="cw-mw-box is-accounts">${list.map(row).join("")}</div>${kept.map((item) => `<p class="cw-mw-muted">${esc(item.label || item.provider)}: ${TH("library.quickAdd.flow.watchedOffWatchlist")}</p>`).join("")}
        <div class="cw-mw-links">
          ${groups.other.length && !groups.open ? `<button type="button" class="cw-mw-link" data-role="more-accounts"><span class="material-symbols-rounded" aria-hidden="true">expand_more</span>${TH("library.quickAdd.flow.moreAccounts", {count: groups.other.length})}</button>` : ""}
          <span class="cw-mw-grow"></span>
          <button type="button" class="cw-mw-link" data-role="select-all">${TH("library.quickAdd.selectAll")}</button>
          <button type="button" class="cw-mw-link" data-role="clear-providers">${TH("library.quickAdd.clear")}</button>
        </div>`;
    };

    const seenEpisode = (season, episode) => (state.held?.synced?.episodes || []).some((row) => Number(row.season) === Number(season) && Number(row.episode) === Number(episode) && (row.present || []).length);
    const whenPick = (key, airDate, mode) => {
      const option = (name, label) => `<button type="button" class="${mode === name ? "on" : ""}" data-ep-when-mode="${name}" aria-pressed="${mode === name}">${TH(label)}</button>`;
      return `<div class="cw-mw-ep-scorepick">
        <div class="cw-mw-seg">${option("today", "library.quickAdd.today")}${airDate ? option("release", "library.quickAdd.releaseDate") : ""}${option("custom", "library.quickAdd.chooseDateBtn")}${canUndated() ? option("none", "library.quickAdd.flow.noDate") : ""}</div>
        ${mode === "custom" ? whenInputs("ep-date", "ep-time", state.epDates.get(key).on, state.epDates.get(key).at, ` data-key="${key}"`) : ""}
        ${mode ? `<button type="button" class="cw-mw-link" data-ep-when-reset="${key}">${TH("library.quickAdd.flow.useSharedDate", {date: sharedDateLabel()})}</button>` : ""}
      </div>`;
    };
    const episodeRow = (season, ep, plan) => {
      const on = state.picked.has(epKey(season, ep.episode));
      const seen = state.actions.history && seenEpisode(season, ep.episode);
      const key = epKey(season, ep.episode);
      const own = state.epScores.has(key);
      const score = on && ratesEpisodes() ? `<button type="button" class="cw-mw-ep-score${own ? " is-own" : ""}" data-ep-score="${key}" aria-expanded="${state.scoreFor === key}" aria-label="${TH("library.quickAdd.flow.episodeScore", {code: epCode(season, ep.episode)})}"><span class="material-symbols-rounded" aria-hidden="true">star</span>${esc(ratingLabel(epScore(season, ep.episode)).split("/")[0])}</button>` : "";
      const mode = epDateMode(key);
      const when = on && state.actions.history ? `<button type="button" class="cw-mw-ep-when${mode ? " is-own" : ""}" data-ep-when="${key}" aria-expanded="${state.dateFor === key}" aria-label="${TH("library.quickAdd.flow.episodeDate", {code: epCode(season, ep.episode)})}: ${esc(epDateLabel(key, ep.air_date, plan))}"><span class="material-symbols-rounded" aria-hidden="true">event</span><span data-ep-when-label>${esc(epDateLabel(key, ep.air_date, plan))}</span></button>` : "";
      const whenPicker = when && state.dateFor === key ? whenPick(key, ep.air_date, mode) : "";
      const picker = state.scoreFor === key && score ? `<div class="cw-mw-ep-scorepick">${scoreStars(epScore(season, ep.episode), "data-ep-pick")}${own ? `<button type="button" class="cw-mw-link" data-ep-reset="${key}">${TH("library.quickAdd.flow.useShared", {score: ratingLabel(state.rating)})}</button>` : ""}</div>` : "";
      return `<div class="cw-mw-ep-row${on ? " active" : ""}"><button type="button" class="cw-mw-ep${on ? " active" : ""}${seen ? " is-seen" : ""}" data-ep="${season}:${ep.episode}" aria-pressed="${on ? "true" : "false"}">
        <span class="cw-mw-ep-check material-symbols-rounded" aria-hidden="true">check</span>
        <span class="cw-mw-ep-num">${pad2(ep.episode)}</span>
        <span class="cw-mw-ep-text"><span class="cw-mw-ep-name">${esc(ep.name || T("profile.media.episodeN", {n: String(ep.episode)}))}</span>
        <span class="cw-mw-ep-date">${epDateHtml(ep.air_date, seen, on && rowMode({ season, episode: ep.episode }) !== "none")}</span></span>
      </button>${when || score ? `<span class="cw-mw-ep-chips">${when}${score}</span>` : ""}${whenPicker}${picker}</div>`;
    };

    const seasonRateButton = (season) => {
      const value = state.seasonScores.get(season);
      return `<button type="button" class="cw-mw-season-rate${value != null ? " is-own" : ""}" data-season-score="${season}"><span class="material-symbols-rounded" aria-hidden="true">star</span>${value != null ? TH("library.quickAdd.flow.seasonRated", {score: ratingLabel(value)}) : TH("library.quickAdd.flow.rateSeason")}</button>`;
    };
    const seasonBlock = () => {
      const list = listState();
      if (!list || list.loading) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.loadingEpisodes")}</div>`;
      if (list.error) return `<div class="cw-mw-eps-state">${esc(list.error)}</div>`;
      const seasons = list.seasons || [];
      if (!seasons.length) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.noEpisodesList")}</div>`;
      const current = activeSeasonNumber();
      const active = seasons.find((row) => row.season === current) || seasons[0];
      const picked = pickedRows();
      const tabs = seasons.map((row) => {
        const count = picked.filter((p) => p.season === row.season).length;
        return `<button type="button" class="cw-mw-season ${row.season === active.season ? "active" : ""} ${count ? "has-picks" : ""}" data-season-tab="${row.season}">${esc(row.name || seasonName(row.season))}<em>${count ? `${count}/${row.episode_count}` : row.episode_count}</em></button>`;
      }).join("");
      const eps = seasonState(active.season);
      const episodes = Array.isArray(eps?.episodes) ? eps.episodes : [];
      let body;
      if (!eps || eps.loading) body = `<div class="cw-mw-eps-state">${TH("library.quickAdd.loadingSeason", {name: active.name || seasonName(active.season)})}</div>`;
      else if (eps.error) body = `<div class="cw-mw-eps-state">${esc(eps.error)}</div>`;
      else if (!episodes.length) body = `<div class="cw-mw-eps-state">${TH("library.quickAdd.noEpisodesSeason")}</div>`;
      else {
        const plan = rangePlan();
        body = `<div class="cw-mw-eplist">${episodes.map((ep) => episodeRow(active.season, ep, plan)).join("")}</div>`;
      }
      const all = episodes.length && episodes.every((ep) => state.picked.has(epKey(active.season, ep.episode)));
      const toggle = episodes.length ? `<button type="button" class="cw-mw-link" data-role="eps-season-all">${TH(all ? "library.quickAdd.clearSeason" : "library.quickAdd.selectSeason")}</button>` : "";
      const inSeason = picked.filter((p) => p.season === active.season).length;
      const clearAll = picked.length && (!all || picked.length > inSeason) ? `<button type="button" class="cw-mw-link" data-role="eps-clear">${TH("library.quickAdd.clear")}</button>` : "";
      return `<div class="cw-mw-seasons">${tabs}</div>
        <div class="cw-mw-eps-season-head"><b>${esc(active.name || seasonName(active.season))}</b><span class="cw-mw-muted">${TH("profile.media.count.episode", {count: Number(active.episode_count) || 0})}</span>${ratesEpisodes() ? seasonRateButton(active.season) : ""}${toggle}${clearAll}</div>
        ${ratesEpisodes() && state.scoreFor === `season:${active.season}` ? `<div class="cw-mw-ep-scorepick">${scoreStars(state.seasonScores.get(active.season) ?? state.rating, "data-season-pick")}${state.seasonScores.has(active.season) ? `<button type="button" class="cw-mw-link" data-season-clear="${active.season}">${TH("library.quickAdd.flow.noSeasonRating")}</button>` : ""}</div>` : ""}
        ${body}`;
    };

    const extraBlock = () => {
      const known = new Set();
      const prefix = `${listKey()}|`;
      for (const [key, value] of state.seasonEps) {
        if (!key.startsWith(prefix) || !Array.isArray(value?.episodes)) continue;
        const season = Number(key.slice(prefix.length));
        value.episodes.forEach((ep) => known.add(epKey(season, ep.episode)));
      }
      const extras = pickedRows().filter((row) => !known.has(epKey(row.season, row.episode)));
      const tags = extras.map((row) => `<button type="button" class="cw-mw-eps-tag" data-remove-ep="${row.season}:${row.episode}" aria-label="${TH("library.quickAdd.removeEpisode", {code: epCode(row.season, row.episode)})}">${epCode(row.season, row.episode)}<span class="material-symbols-rounded" aria-hidden="true">close</span></button>`).join("");
      return `<div class="cw-mw-eps-extra">
        <span>${TH("library.quickAdd.missingEpisode")}</span>
        <label>S <input type="number" min="0" inputmode="numeric" data-role="extra-season" value="${esc(state.extraSeason)}" aria-label="${TH("library.quickAdd.seasonNumber")}"></label>
        <label>E <input type="number" min="1" inputmode="numeric" data-role="extra-episode" value="${esc(state.extraEpisode)}" aria-label="${TH("library.quickAdd.episodeNumber")}"></label>
        <button type="button" class="cw-mw-chip" data-role="extra-add">${TH("library.quickAdd.add")}</button>
      </div>
      ${tags ? `<div class="cw-mw-eps-tags">${tags}</div>` : ""}`;
    };

    const scopeSwitch = () => `<div class="cw-mw-seg" role="radiogroup" aria-label="${TH("library.quickAdd.whatWatched")}">
      <button type="button" class="${state.scope === "episodes" ? "on" : ""}" data-scope="episodes" role="radio" aria-checked="${state.scope === "episodes"}">${TH("library.quickAdd.pickEpisodes")}</button>
      <button type="button" class="${state.scope === "show" ? "on" : ""}" data-scope="show" role="radio" aria-checked="${state.scope === "show"}">${TH("library.quickAdd.wholeShow")}</button>
    </div>`;
    const episodesCard = () => {
      const sources = listSources();
      const sourceSelect = sources.length > 1
        ? `<label class="cw-mw-eps-source">${TH("library.quickAdd.episodeList")}<select data-role="episode-source">${sources.map((row) => `<option value="${esc(row.key)}" ${row.key === state.listSource ? "selected" : ""}>${esc(row.label)}</option>`).join("")}</select></label>`
        : "";
      const count = state.picked.size;
      const note = state.listSource !== "tmdb"
        ? `<div class="cw-mw-eps-note"><span class="material-symbols-rounded" aria-hidden="true">info</span><span>${TH("library.quickAdd.numbersFollow", {name: sourceLabel()})}</span></div>`
        : "";
      const picker = state.scope === "episodes" ? `
        ${sourceSelect ? `<div class="cw-mw-eps-bar">${sourceSelect}</div>` : ""}
        ${note}
        ${seasonBlock()}
        ${extraBlock()}` : "";
      return picker && `<div class="cw-mw-eps">${picker}</div>`;
    };

    const pickedForHeld = () => (pickingEpisodes() ? pickedRows() : null);

    const IA = () => window.CW?.ItemActions;
    const REMOVE_FEATURES = { history: "history", rating: "ratings", watchlist: "watchlist", collection: "collection" };
    const tmdbKey = () => String(state.selectedItem?.tmdb || "");
    const baseTitle = () => ({ type: isShow() ? "show" : "movie", title: state.selectedItem?.title || "", year: state.selectedItem?.year || "", ids: { tmdb: tmdbKey() } });
    const baseEpisode = (season, episode) => ({ type: "episode", title: state.selectedItem?.title || "", season: Number(season), episode: Number(episode), show_ids: { tmdb: tmdbKey() } });
    const baseSeason = (season) => ({ type: "season", title: state.selectedItem?.title || "", season: Number(season), show_ids: { tmdb: tmdbKey() } });
    const contextSeason = () => (props?.season != null ? Number(props.season) : null);
    const contextEpisode = () => (props?.episode != null ? Number(props.episode) : null);
    const singleKey = () => (!isShow() ? "" : contextSeason() != null && contextEpisode() != null ? epKey(contextSeason(), contextEpisode()) : null);
    const heldPart = (key) => state.held?.[HELD_SOURCES[key]] || null;
    const inContext = (row) => (contextSeason() == null || Number(row.season) === contextSeason()) && (contextEpisode() == null || Number(row.episode) === contextEpisode());
    const heldEpisodes = (key) => (heldPart(key)?.episodes || []).filter((row) => (row.present || []).length && inContext(row));
    const heldSeasons = () => contextEpisode() != null ? [] : (heldPart("rating")?.seasons || []).filter((row) => (row.present || []).length && (contextSeason() == null || Number(row.season) === contextSeason()));
    const titlePresent = (key) => contextSeason() == null ? (heldPart(key)?.present || []) : [];
    const heldWhole = () => {
      const whole = isShow() && contextSeason() == null ? heldPart("history")?.whole : null;
      return whole && (whole.present || []).length ? whole : null;
    };
    const heldWatchedSeasons = () => !isShow() || contextEpisode() != null ? [] : (heldPart("history")?.seasons || []).filter((row) => (row.present || []).length && (contextSeason() == null || Number(row.season) === contextSeason()));
    const removeKinds = () => {
      const kinds = heldKinds();
      const more = kinds.some((kind) => kind !== "collection" || titlePresent(kind).some((ref) => String(ref.provider).toUpperCase() === "CROSSWATCH"));
      return more && contextSeason() == null && IA()?.removeEverything ? [...kinds, "everything"] : kinds;
    };
    const heldKinds = () => ["history", "rating", "watchlist", "collection"].filter((key) => {
      if (key === "history") return isShow() ? !!heldWhole() || heldWatchedSeasons().length > 0 || heldEpisodes("history").length > 0 : titlePresent("history").length > 0;
      if (key === "rating") return titlePresent("rating").length > 0 || heldEpisodes("rating").length > 0 || heldSeasons().length > 0;
      return titlePresent(key).length > 0;
    });
    const canRemove = () => !!IA()?.removeItems && !!state.held && removeKinds().length > 0;
    const accName = (ref) => {
      const row = state.providers.find((item) => providerKey(item) === providerKey(ref));
      if (row) return targetName(row);
      return PM?.placeLabel?.(ref.provider, ref.instance) || PM?.label?.(ref.provider) || ref.provider;
    };
    const rmTarget = (feature, ref) => allowedRow(ref) ? (state.rmTargets[feature] || []).find((row) => providerKey(row) === providerKey(ref)) || null : null;
    const playWhen = (play) => Number(play?.epoch) ? (I18N()?.date?.(Number(play.epoch) * 1000) || "") : T("library.quickAdd.flow.noDate");
    const loadRemoveTargets = async () => {
      const ia = IA();
      if (!ia?.targets || Object.keys(state.rmTargets).length) return;
      const token = titleToken();
      const kinds = Object.values(REMOVE_FEATURES);
      const typeFor = (feature) => !isShow() ? "movie" : feature === "history" || contextEpisode() != null ? "episode" : contextSeason() != null && feature === "ratings" ? "season" : "show";
      const found = await Promise.all(kinds.map((feature) => ia.targets(feature, ia.targetQuery({ ...baseTitle(), type: typeFor(feature) })).catch(() => ({ rows: [], others: [] }))));
      const partTargets = (held, type) => held ? ia.targets("history", ia.targetQuery({ ...baseTitle(), type })).catch(() => ({ rows: [], others: [] })) : null;
      const [whole, season] = await Promise.all([partTargets(!!heldWhole(), "show"), partTargets(heldWatchedSeasons().length > 0, "season")]);
      if (titleToken() !== token) return;
      state.rmTargets = Object.fromEntries(kinds.map((feature, index) => [feature, [...(found[index].rows || []), ...(found[index].others || [])]]));
      if (whole) state.rmTargets.whole = [...(whole.rows || []), ...(whole.others || [])];
      if (season) state.rmTargets.season = [...(season.rows || []), ...(season.others || [])];
      render();
    };
    const PLAY_MATCH_SECONDS = 300;
    let askedPlay = state.removing ? Number(props?.removeEpoch) || 0 : 0;
    const pickAskedPlay = (key) => {
      const rows = state.plays.get(key)?.rows;
      if (!askedPlay || !rows || !state.removing || state.removeKind !== "history" || key !== singleKey()) return;
      const asked = askedPlay;
      askedPlay = 0;
      const gap = (play) => Math.abs(Number(play.epoch) - asked);
      const best = rows.reduce((found, play, index) => (found < 0 || gap(play) < gap(rows[found]) ? index : found), -1);
      if (best >= 0 && gap(rows[best]) <= PLAY_MATCH_SECONDS) state.rmPlays.add(`${key}|${best}`);
    };
    const loadPlays = async (key) => {
      if (state.plays.has(key) || !tmdbKey()) return;
      const plays = state.plays;
      plays.set(key, { loading: true });
      const [season, episode] = key ? key.split(":") : [];
      const scope = window.CW?.ProfileViewAs?.scope || String;
      try {
        const data = await fjson(scope(`/api/profile/title/plays?tmdb=${encodeURIComponent(tmdbKey())}${key ? `&season=${encodeURIComponent(season)}&episode=${encodeURIComponent(episode)}` : ""}`));
        plays.set(key, { rows: (Array.isArray(data.plays) ? data.plays : []).map(pruneRow).filter((play) => !onlyKey || (play.present || []).length) });
      } catch (err) {
        plays.set(key, { error: String(err?.message || T("library.quickAdd.flow.playsFailed")) });
      }
      if (plays !== state.plays) return;
      pickAskedPlay(key);
      settleSame();
      landDirect();
      render();
    };
    const rmEntries = () => state.removeKind === "everything" ? [...evTrackers(), ...evAccounts()] : kindEntries(state.removeKind, state);
    const kindEntries = (kind, picks) => {
      const feature = REMOVE_FEATURES[kind];
      const ia = IA();
      const out = new Map();
      const add = (ref, item, line, dedupe) => {
        const all = dedupe.startsWith("all|");
        if (!rmTarget(dedupe === "whole" ? "whole" : kind === "history" && dedupe.startsWith("season|") ? "season" : feature, ref)) return;
        const key = `${dedupe}|${providerKey(ref)}`;
        if (!out.has(key)) out.set(key, { ref: { provider: String(ref.provider || "").toUpperCase(), instance: String(ref.instance || "default") }, item, line, all, feature, part: dedupe, rating: ref.rating ?? null });
      };
      const what = (key) => key ? epCode(...key.split(":").map(Number)) : "";
      if (kind === "history") {
        if (picks.rmMovie) titlePresent("history").forEach((ref) => add(ref, baseTitle(), T("library.quickAdd.flow.rmAllOfIt"), "all|"));
        const whole = picks.rmWhole ? heldWhole() : null;
        const show = baseTitle();
        for (const ref of whole?.present || []) add(ref, { ...show, ids: { ...whole.ids, ...show.ids } }, T("library.quickAdd.flow.rmWholeShow"), "whole");
        for (const row of heldWatchedSeasons().filter((entry) => picks.rmSeasons.has(String(entry.season)))) {
          const part = baseSeason(row.season);
          for (const ref of row.present) add(ref, { ...part, show_ids: { ...row.ids, ...part.show_ids } }, T("library.quickAdd.flow.rmWholeSeason", {what: seasonName(row.season)}), `season|${row.season}`);
        }
        for (const pick of picks.rmPlays) {
          const [key, index] = pick.split("|");
          const play = state.plays.get(key)?.rows?.[Number(index)];
          if (!play) continue;
          const base = key ? baseEpisode(...key.split(":")) : baseTitle();
          for (const ref of play.present || []) {
            const target = rmTarget(feature, ref);
            if (!target) continue;
            const all = ia.clearsAllPlays(play, ref, target);
            const line = all
              ? T(key ? "library.quickAdd.flow.rmAllOfEpisode" : "library.quickAdd.flow.rmAllOfIt", {what: what(key)})
              : T(key ? "library.quickAdd.flow.rmPlayOfEpisode" : "library.quickAdd.flow.rmPlay", {what: what(key), when: playWhen(play)});
            add(ref, ia.playItem(base, play, ref, target), line, all ? `all|${key}` : `play|${pick}`);
          }
        }
        for (const key of picks.rmEpisodes) {
          const row = heldEpisodes("history").find((entry) => epKey(entry.season, entry.episode) === key);
          for (const ref of row?.present || []) add(ref, baseEpisode(row.season, row.episode), T("library.quickAdd.flow.rmAllOfEpisode", {what: what(key)}), `all|${key}`);
        }
      } else if (kind === "rating") {
        for (const key of picks.rmRatings) {
          if (key === "title") titlePresent("rating").forEach((ref) => add(ref, baseTitle(), T("library.quickAdd.flow.rmRating"), "title"));
          else if (!key.includes(":")) heldSeasons().filter((row) => String(row.season) === key).forEach((row) => (row.present || []).forEach((ref) => add(ref, baseSeason(row.season), T("library.quickAdd.flow.rmRatingOf", {what: seasonName(row.season)}), key)));
          else heldEpisodes("rating").filter((row) => epKey(row.season, row.episode) === key).forEach((row) => (row.present || []).forEach((ref) => add(ref, baseEpisode(row.season, row.episode), T("library.quickAdd.flow.rmRatingOf", {what: what(key)}), key)));
        }
      } else if (kind) {
        titlePresent(kind).forEach((ref) => add(ref, baseTitle(), T(kind === "watchlist" ? "library.quickAdd.flow.rmWatchlist" : "library.quickAdd.flow.rmCollection"), "title"));
      }
      return [...out.values()];
    };
    const EV_FEATURES = ["history", "ratings", "watchlist", "progress", "collection"];
    const evCounts = (counts) => EV_FEATURES.filter((feature) => Number(counts?.[feature]) > 0).map((feature) => T(`library.quickAdd.flow.ev.${feature}`, {count: Number(counts[feature])}));
    const evLoad = async (into, items, redraw) => {
      const load = Object.assign(into, { loading: true, trackers: [], error: "", token: {} }).token;
      try {
        const data = await fjson("/api/tracker/titles/preview", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ items }) });
        if (into.token !== load) return;
        into.trackers = (Array.isArray(data.trackers) ? data.trackers : []).map((row) => ({ ...row, ref: { provider: "CROSSWATCH", instance: String(row.instance || "default") } }));
      } catch (err) {
        if (into.token !== load) return;
        into.error = err?.message === "too_many_titles" ? T("library.quickAdd.flow.evTooMany", {limit: 500}) : T("library.quickAdd.flow.evFailed");
      }
      into.loading = false;
      redraw();
    };
    const heldKeys = () => new Set(["history", "rating", "watchlist", "collection"].flatMap((key) => {
      const part = heldPart(key);
      return part ? [part, part.whole, ...(part.episodes || []), ...(part.seasons || [])].flatMap((row) => (row?.present || []).map(providerKey)) : [];
    }));
    const evTrackers = () => state.ev.trackers.filter((row) => allowedRow(row.ref) && (heldKeys().has(providerKey(row.ref)) || Object.keys(state.rmTargets).some((feature) => rmTarget(feature, row.ref))))
      .flatMap((row) => EV_FEATURES.filter((feature) => Number(row.counts?.[feature]) > 0)
        .map((feature) => ({ ref: row.ref, tracker: row, feature, line: T(`library.quickAdd.flow.ev.${feature}`, {count: Number(row.counts[feature])}) })));
    const evAccounts = () => {
      const every = {
        rmMovie: !isShow(),
        rmWhole: isShow(),
        rmPlays: new Set(),
        rmSeasons: new Set(heldWatchedSeasons().map((row) => String(row.season))),
        rmEpisodes: new Set(isShow() ? heldEpisodes("history").map((row) => epKey(row.season, row.episode)) : []),
        rmRatings: new Set(["title", ...heldSeasons().map((row) => String(row.season)), ...heldEpisodes("rating").map((row) => epKey(row.season, row.episode))]),
      };
      const own = (kind) => {
        const accounts = new Map();
        for (const entry of kindEntries(kind, every)) {
          if (entry.ref.provider === "CROSSWATCH") continue;
          const key = providerKey(entry.ref);
          accounts.set(key, [...(accounts.get(key) || []), entry]);
        }
        return accounts;
      };
      const history = [...own("history").values()].flatMap((rows) => {
        const whole = rows.filter((row) => row.part === "whole");
        if (whole.length) return whole;
        const seasons = new Set(rows.filter((row) => row.part.startsWith("season|")).map((row) => row.part.split("|")[1]));
        const kept = rows.filter((row) => row.part.startsWith("season|") || !seasons.has(row.part.split("|")[1].split(":")[0]));
        const episodes = kept.filter((row) => row.part.startsWith("all|") && row.part !== "all|").length;
        return kept.map((row) => row.part.startsWith("all|") && row.part !== "all|" ? { ...row, line: T("library.quickAdd.flow.evEpisodes", {count: episodes}) } : row);
      });
      const ratings = [...own("rating").values()].flatMap((rows) => rows.map((row) => ({ ...row, line: T("library.quickAdd.flow.ev.ratings", {count: rows.length}) })));
      const watchlist = [...own("watchlist").values()].flat().map((row) => ({ ...row, line: T("library.quickAdd.flow.ev.watchlist", {count: 1}) }));
      return [...history, ...ratings, ...watchlist];
    };
    const rmIsOn = (ref) => {
      const key = providerKey(ref);
      if (state.removeKind !== "everything") return !state.rmOff.has(key);
      return state.rmPick.get(key) ?? (String(ref.provider).toUpperCase() === "CROSSWATCH" && heldKeys().has(key));
    };
    const evState = () => state.ev.loading || !Object.keys(state.rmTargets).length ? T("library.quickAdd.checking") : state.ev.error || (rmEntries().length ? "" : T(Object.values(state.rmTargets).some((rows) => rows.length) ? "library.quickAdd.flow.noRemoveAccounts" : "library.quickAdd.flow.evFailed"));
    const evNotes = (trackers, chosen, lasting) => {
      const back = new Map();
      trackers.flatMap((row) => row.returns_from || []).filter((ref) => !chosen.has(providerKey(ref))).forEach((ref) => back.set(providerKey(ref), accName(ref)));
      return [
        back.size ? T("library.quickAdd.flow.evReturns", {names: [...back.values()].join(", ")}) : "",
        lasting.length ? T("library.quickAdd.flow.evNoUndo", {names: lasting.join(", ")}) : "",
      ].filter(Boolean).map((text) => `<p class="cw-mw-muted" data-ev-note>${esc(text)}</p>`).join("");
    };
    const rmAccounts = () => {
      const seen = new Map();
      rmEntries().forEach((entry) => { if (!seen.has(providerKey(entry.ref))) seen.set(providerKey(entry.ref), entry.ref); });
      return [...seen.values()];
    };
    const rmOnlyOne = () => rmAccounts().length === 1 && state.removeKind !== "everything";
    const rmChosen = () => rmOnlyOne() || tracker ? rmEntries() : rmEntries().filter((entry) => rmIsOn(entry.ref));
    const pickRemoveKind = (kind) => {
      state.removeKind = kind;
      state.rmPlays = new Set();
      state.rmEpisodes = new Set();
      state.rmWhole = kind === "history" && !!heldWhole() && !heldWatchedSeasons().length && !heldEpisodes("history").length;
      state.rmSeasons = new Set(kind === "history" && contextSeason() != null && !heldEpisodes("history").length ? heldWatchedSeasons().map((row) => String(row.season)) : []);
      state.rmRatings = new Set();
      state.rmOff = new Set();
      state.rmPick = new Map();
      state.rmOpen = "";
      if (kind === "everything") {
        const token = titleToken();
        void evLoad(state.ev, [baseTitle()], () => { if (titleToken() === token) render(); });
      }
      if (kind === "watchlist" || kind === "collection") state.rmRatings = new Set();
      if (kind === "rating" && contextSeason() == null && titlePresent("rating").length) state.rmRatings.add("title");
      if (kind === "history" && singleKey() !== null) {
        void loadPlays(singleKey());
        pickAskedPlay(singleKey());
      }
    };
    const box = (on) => `<span class="cw-mw-box-tick${on ? " on" : ""}" aria-hidden="true"><span class="material-symbols-rounded">check</span></span>`;
    const smallLogo = (provider) => {
      const src = PM?.logoPath?.(provider) || "";
      return src ? `<img src="${esc(src)}" alt="">` : `<b>${esc(String(PM?.label?.(provider) || provider).slice(0, 2).toUpperCase())}</b>`;
    };
    const logos = (refs) => `<span class="cw-mw-logos">${refs.map((ref) => `<span class="cw-mw-acc-logo is-small" title="${esc(accName(ref))}">${smallLogo(ref.provider)}</span>`).join("")}</span>`;
    const playRows = (key) => {
      const data = state.plays.get(key);
      if (!data || data.loading) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.flow.loadingPlays")}</div>`;
      if (data.error) return `<div class="cw-mw-eps-state">${esc(data.error)}</div>`;
      if (!data.rows.length) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.flow.noPlays")}</div>`;
      return data.rows.map((play, index) => {
        const id = `${key}|${index}`;
        const on = state.rmPlays.has(id);
        const refs = play.present || [];
        return `<button type="button" class="cw-mw-rm${on ? " on" : ""}" data-rm-play="${esc(id)}" aria-pressed="${on}">${box(on)}<span class="cw-mw-rm-text"><b>${esc(playWhen(play))}</b><small>${esc(T("library.quickAdd.flow.onAccounts", {names: refs.map(accName).join(", ")}))}</small></span>${logos(refs)}</button>`;
      }).join("");
    };
    const removeDetails = () => {
      const kinds = removeKinds();
      const labels = { history: T("library.quickAdd.flow.kindWatches"), rating: T("library.quickAdd.flow.kindRating"), watchlist: T("library.quickAdd.watchlist"), collection: T("library.quickAdd.collection"), everything: T("library.quickAdd.flow.kindEverything") };
      const seg = kinds.length > 1 ? `<div class="cw-mw-seg is-wrap" role="radiogroup">${kinds.map((kind) => `<button type="button" class="${state.removeKind === kind ? "on" : ""}" data-remove-kind="${kind}" role="radio" aria-checked="${state.removeKind === kind}">${esc(labels[kind])}</button>`).join("")}</div>` : "";
      let body = "";
      if (state.removeKind === "everything") {
        const entries = rmEntries();
        const names = { history: labels.history, ratings: T("library.actions.feature.ratings"), watchlist: labels.watchlist, progress: T("library.actions.resumePoints"), collection: labels.collection };
        body = evState() ? `<div class="cw-mw-eps-state">${esc(evState())}</div>` : `<div class="cw-mw-box">${EV_FEATURES.map((feature) => {
          const refs = [...new Map(entries.filter((entry) => entry.feature === feature).map((entry) => [providerKey(entry.ref), entry.ref])).values()];
          return refs.length ? `<div class="cw-mw-rm is-static" data-ev-row="${feature}"><span class="cw-mw-rm-text"><b>${esc(names[feature])}</b><small>${esc(T("library.quickAdd.flow.onAccounts", {names: refs.map(accName).join(", ")}))}</small></span>${logos(refs)}</div>` : "";
        }).join("")}</div>`;
      } else if (state.removeKind === "history" && singleKey() !== null) body = `<div class="cw-mw-box">${playRows(singleKey())}</div>`;
      else if (state.removeKind === "history") {
        const whole = heldWhole();
        const wholeRow = whole ? `<button type="button" class="cw-mw-rm${state.rmWhole ? " on" : ""}" data-rm-whole aria-pressed="${state.rmWhole}">${box(state.rmWhole)}<span class="cw-mw-rm-text"><b>${TH("library.quickAdd.wholeShow")}</b><small>${esc(T("library.quickAdd.flow.allWatchesOn", {names: whole.present.map(accName).join(", ")}))}</small></span>${logos(whole.present)}</button>` : "";
        const seasonRows = heldWatchedSeasons().map((row) => {
          const on = state.rmSeasons.has(String(row.season));
          return `<button type="button" class="cw-mw-rm${on ? " on" : ""}" data-rm-season="${esc(row.season)}" aria-pressed="${on}">${box(on)}<span class="cw-mw-rm-text"><b>${esc(seasonName(row.season))}</b><small>${esc(T("library.quickAdd.flow.allWatchesOn", {names: row.present.map(accName).join(", ")}))}</small></span>${logos(row.present)}</button>`;
        }).join("");
        body = `<div class="cw-mw-box">${wholeRow}${seasonRows}${heldEpisodes("history").map((row) => {
          const key = epKey(row.season, row.episode);
          const on = state.rmEpisodes.has(key);
          const open = state.rmOpen === key;
          return `<div class="cw-mw-rm-group"><div class="cw-mw-rm-line"><button type="button" class="cw-mw-rm${on ? " on" : ""}" data-rm-ep="${key}" aria-pressed="${on}">${box(on)}<span class="cw-mw-rm-text"><b>${esc(epCode(row.season, row.episode))}</b><small>${esc(T("library.quickAdd.flow.allWatchesOn", {names: (row.present || []).map(accName).join(", ")}))}</small></span>${logos(row.present || [])}</button><button type="button" class="cw-mw-rm-open" data-rm-open="${key}" aria-expanded="${open}" aria-label="${TH("library.quickAdd.flow.pickSingle")}"><span class="material-symbols-rounded" aria-hidden="true">${open ? "expand_less" : "expand_more"}</span></button></div>${open ? `<div class="cw-mw-rm-plays">${playRows(key)}</div>` : ""}</div>`;
        }).join("")}</div>`;
      } else if (state.removeKind === "rating") {
        const rows = [
          ...(titlePresent("rating").length ? [["title", isShow() ? T("library.quickAdd.flow.showRatingLabel") : T("library.quickAdd.yourRating"), heldPart("rating")?.rating, titlePresent("rating")]] : []),
          ...heldSeasons().map((row) => [String(row.season), seasonName(row.season), row.rating, row.present || []]),
          ...heldEpisodes("rating").map((row) => [epKey(row.season, row.episode), epCode(row.season, row.episode), row.rating, row.present || []]),
        ];
        body = `<div class="cw-mw-box">${rows.map(([key, label, value, refs]) => {
          const on = state.rmRatings.has(key);
          return `<button type="button" class="cw-mw-rm${on ? " on" : ""}" data-rm-rating="${esc(key)}" aria-pressed="${on}">${box(on)}<span class="cw-mw-rm-text"><b>${esc(label)}${value != null ? ` · ${esc(String(value))}/10` : ""}</b><small>${esc(T("library.quickAdd.flow.onAccounts", {names: refs.map(accName).join(", ")}))}</small></span>${logos(refs)}</button>`;
        }).join("")}</div>`;
      } else if (state.removeKind) {
        const refs = titlePresent(state.removeKind);
        body = `<div class="cw-mw-box"><div class="cw-mw-rm is-static"><span class="cw-mw-rm-text"><b>${esc(labels[state.removeKind])}</b><small>${esc(T("library.quickAdd.flow.onAccounts", {names: refs.map(accName).join(", ")}))}</small></span>${logos(refs)}</div></div>`;
      }
      return `${seg}${body}`;
    };
    const removeWhere = () => {
      const refs = rmAccounts();
      const entries = state.removeKind === "everything" ? rmEntries() : [];
      if (!refs.length) return `<p class="cw-mw-muted">${TH("library.quickAdd.flow.noRemoveAccounts")}</p>`;
      return `<div class="cw-mw-box is-accounts">${refs.map((ref) => {
        const on = rmIsOn(ref);
        const sub = [...new Set(entries.filter((entry) => providerKey(entry.ref) === providerKey(ref)).map((entry) => entry.line))].join(", ");
        return `<button type="button" class="cw-mw-acc${on ? " on" : ""}" data-rm-ref="${esc(providerKey(ref))}" role="switch" aria-checked="${on}"><span class="cw-mw-acc-logo">${logoHtml(ref.provider)}</span><span class="cw-mw-acc-text"><b>${esc(accName(ref))}</b>${sub ? `<small>${esc(sub)}</small>` : ""}</span><span class="cw-mw-switch" aria-hidden="true"></span></button>`;
      }).join("")}</div>`;
    };
    const removeCheck = () => {
      const groups = new Map();
      rmChosen().forEach((entry) => {
        const key = providerKey(entry.ref);
        if (!groups.has(key)) groups.set(key, { ref: entry.ref, lines: [] });
        if (!groups.get(key).lines.includes(entry.line)) groups.get(key).lines.push(entry.line);
        const wiped = !!rmTarget("history", entry.ref)?.first_watch_wipes && state.removeKind === "history" && !isShow() && (entry.all || (state.plays.get("")?.rows || []).filter((play) => (play.present || []).some((row) => providerKey(row) === key)).length === 1) && titlePresent("rating").some((row) => providerKey(row) === key);
        if (wiped && !groups.get(key).lines.includes(T("library.quickAdd.flow.rmRatingToo"))) groups.get(key).lines.push(T("library.quickAdd.flow.rmRatingToo"));
      });
      const feature = REMOVE_FEATURES[state.removeKind];
      const every = state.removeKind === "everything";
      const synced = every ? rmChosen().some((entry) => rmTarget(entry.feature, entry.ref)?.in_pair !== false) : [...groups.values()].some(({ ref }) => rmTarget(feature, ref)?.in_pair !== false);
      const trackers = [...new Set(rmChosen().map((entry) => entry.tracker).filter(Boolean))];
      const extra = every ? evNotes(trackers, new Set(groups.keys()), [...groups.values()].filter(({ ref }) => ref.provider !== "CROSSWATCH").map(({ ref }) => accName(ref))) : "";
      const note = synced ? `<p class="cw-mw-muted" data-rm-sync-note>${TH("library.quickAdd.flow.rmSyncNote")}</p>` : "";
      return `<div class="cw-mw-box">${[...groups.values()].map(({ ref, lines }) => `<div class="cw-mw-sum"><span class="cw-mw-acc-logo">${logoHtml(ref.provider)}</span><div class="cw-mw-sum-text"><b>${esc(accName(ref))}</b><ul>${lines.map((line) => `<li class="is-remove"><span class="material-symbols-rounded" aria-hidden="true">remove_circle</span>${esc(line)}</li>`).join("")}</ul></div></div>`).join("")}</div>${note}${extra}`;
    };
    const submitRemove = async () => {
      const entries = rmChosen();
      const ia = IA();
      if (!entries.length || !ia?.removeItems || state.saving) return;
      state.saving = true;
      render();
      if (state.removeKind === "everything") {
        const trackers = [...new Set(entries.map((entry) => entry.tracker).filter(Boolean))];
        const job = ia.removeEverything({
          item: baseTitle(),
          items: [baseTitle()],
          trackers: trackers.map((row) => ({ instance: row.ref.instance, name: accName(row.ref), total: row.total })),
          groups: ["ratings", "history", "watchlist"].map((feature) => ({ feature, entries: entries.filter((entry) => !entry.tracker && entry.feature === feature).map((entry) => ({ ref: entry.ref, item: entry.item, name: accName(entry.ref) })) })),
          onChanged: () => {
            window.dispatchEvent(new CustomEvent("cw:manual-watched-saved", { detail: { removed: "everything" } }));
            return props?.onSaved?.();
          },
        });
        closeModal();
        await job;
        return;
      }
      const feature = REMOVE_FEATURES[state.removeKind];
      const job = ia.removeItems({
        feature,
        item: baseTitle(),
        entries: entries.map((entry) => ({ ref: entry.ref, item: entry.item, name: accName(entry.ref), rating: entry.rating })),
        onChanged: () => {
          window.dispatchEvent(new CustomEvent("cw:manual-watched-saved", { detail: { removed: feature } }));
          return props?.onSaved?.();
        },
      });
      closeModal();
      await job;
    };

    const rowsMode = () => state.mode === "rows";
    const listMode = () => !!state.pl.ask;
    const RX_ICONS = { watchlist: "bookmark_add", history: "history", ratings: "star", progress: "resume", collection: "inventory_2" };
    const rxKind = () => String(state.rx.ctx?.state?.kind || "watchlist").toLowerCase();
    const rxKindLabel = () => ["watchlist", "history", "ratings", "progress", "collection"].includes(rxKind()) ? T(`editor.sendModal.kind.${rxKind()}`) : T("editor.sendModal.kind.data");
    const rxRows = (op = state.rx.op) => {
      const key = op === "remove" ? "remove" : "add";
      if (!state.rx.rows[key]) state.rx.rows[key] = [...((key === "remove" ? state.rx.ctx?.selectedRowsForSend?.("remove") : state.rx.ctx?.selectedRowsForSend?.()) || [])];
      return state.rx.rows[key];
    };
    const rxScoped = (url) => state.rx.ctx?.sendQuery ? `${url}${url.includes("?") ? "&" : "?"}${state.rx.ctx.sendQuery}` : url;
    const rxInScope = (row) => !state.rx.ctx?.sendScope || state.rx.ctx.sendScope.has(providerKey(row));
    const rxSourceKey = () => {
      const ctx = state.rx.ctx;
      const st = ctx?.state || {};
      if (ctx?.isProviderPickerSource?.() && st.snapshot) return providerKey({ provider: st.snapshot, instance: st.instance || "default" });
      if (st.source === "playlist") {
        const ep = ctx?.currentPlaylistEndpoint?.();
        if (ep?.provider) return providerKey({ provider: ep.provider, instance: ep.instance || "default" });
      }
      return "";
    };
    const rxRemovalScope = () => {
      const ctx = state.rx.ctx;
      const st = ctx?.state || {};
      const live = ctx?.liveCheck?.() || [];
      return { pair_id: st.mappingPair || "", source_provider: ctx?.isProviderPickerSource?.() ? st.snapshot : "", source_instance: st.instance || "default", ...(live.length ? { live_check: live } : {}) };
    };
    const rxRemembered = () => `cw.editorSend.${rxKind()}.providers`;
    const rxUnsupported = (row) => rxKind() === "ratings" && state.rx.op === "add"
      ? rxRows().filter((item) => !(row.rating_scale?.values || []).includes(Number(state.rx.ctx.rowToSendItem(item)?.rating)))
      : [];
    const rxName = (row) => row.display || row.label || PM?.label?.(row.provider) || row.provider;
    const rxLoad = async () => {
      const rx = state.rx;
      const op = rx.op;
      const gen = ++rx.gen;
      rx.loading = true;
      rx.providers = [];
      rx.error = "";
      rx.loadedFor = op;
      render();
      try {
        const kind = rxKind();
        const data = op === "remove"
          ? await rx.ctx.fetchJSON(rxScoped("/api/editor/send/preview"), { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ kind, items: rxRows().map(rx.ctx.rowToSendItem), ...rxRemovalScope() }) })
          : await rx.ctx.fetchJSON(rxScoped(`/api/editor/send/providers?kind=${encodeURIComponent(kind)}`));
        if (gen !== rx.gen) return;
        const cap = kind === "ratings" ? "ratings_enabled" : `${kind}_enabled`;
        if (op === "remove") {
          rx.providers = (Array.isArray(data.providers) ? data.providers : []).filter(rxInScope);
          rx.previewId = data.preview_id || "";
          rx.emptyReason = data.empty_reason || "";
          rx.selected = new Set(rx.providers.filter((row) => Number(row.matched) > 0).map(providerKey));
        } else {
          rx.providers = (Array.isArray(data.providers) ? data.providers : []).filter((row) => !!row?.[cap]).filter(rxInScope).filter((row) => providerKey(row) !== rxSourceKey());
          let saved = [];
          try { saved = JSON.parse(localStorage.getItem(rxRemembered()) || "[]"); } catch {}
          const asked = [].concat(rx.ctx.preselect || []).map(String).filter(Boolean);
          const gaps = rx.ctx.missingCount ? rx.providers.filter((row) => Number(rx.ctx.missingCount(row)) > 0).map(providerKey) : [];
          rx.selected = new Set(asked.length ? asked : rx.ctx.missingCount ? gaps : Array.isArray(saved) ? saved.map(String) : []);
          rx.selected = new Set([...rx.selected].filter((key) => rx.providers.some((row) => providerKey(row) === key && !rxNothingMissing(row))));
          if (!rx.selected.size && rx.providers.length === 1) rx.selected.add(providerKey(rx.providers[0]));
          for (const row of rx.providers) if (rxRows().length && rxUnsupported(row).length === rxRows().length) rx.selected.delete(providerKey(row));
        }
      } catch (err) {
        if (gen !== rx.gen) return;
        rx.error = String(err?.message || T("editor.sendModal.loadFailed"));
      }
      rx.loading = false;
      if (state.step === "where" && !rx.all && rxSoleRemoval()) state.step = "check";
      render();
    };
    const rxSoleRemoval = () => {
      const rx = state.rx;
      return rx.op === "remove" && rx.loadedFor === "remove" && !rx.loading && !rx.error && rx.providers.filter((row) => Number(row.matched) > 0).length === 1;
    };
    const rxChosen = () => state.rx.providers.filter((row) => state.rx.selected.has(providerKey(row)));
    const rxCopy = () => !!state.rx.ctx?.onlyMissing && state.rx.op === "add";
    const rxMissing = (row) => {
      const value = state.rx.ctx?.missingCount?.(row);
      return value == null ? null : Number(value) || 0;
    };
    const rxNothingMissing = (row) => rxCopy() && rxMissing(row) === 0;
    const rxDates = () => rxCopy() && rxKind() === "history" && !!state.rx.ctx?.dates;
    const rxWhen = () => {
      if (!rxDates()) return "";
      const rx = state.rx;
      const option = (name, label) => `<button type="button" class="${rx.when === name ? "on" : ""}" data-rx-when="${name}" role="radio" aria-checked="${rx.when === name}">${TH(label)}</button>`;
      return `<div class="cw-mw-block"><div class="cw-mw-q-label">${TH("library.quickAdd.flow.copyWhen")}</div><div class="cw-mw-seg" role="radiogroup">${option("same", "library.actions.sameDate")}${option("today", "library.quickAdd.today")}${option("custom", "library.quickAdd.chooseDateBtn")}</div>${rx.when === "custom" ? whenInputs("rx-date", "rx-time", rx.on, rx.at, "", todayLocal()) : ""}</div>`;
    };
    const rxItems = (target = null) => {
      const items = rxRows().map((row) => state.rx.ctx.rowToSendItem(row, target));
      if (!rxDates() || state.rx.when === "same") return items;
      const watched = state.rx.when === "custom" ? exactStamp(state.rx.on, state.rx.at) || `${state.rx.on}T12:00:00Z` : new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
      return items.map((item) => ({ ...item, watched_at: watched }));
    };
    const rxTitleBar = () => `<div class="cw-mw-top"><span class="cw-mw-opt-icon"><span class="material-symbols-rounded" aria-hidden="true">${RX_ICONS[rxKind()] || "send"}</span></span><div class="cw-mw-who"><b>${esc(T("editor.sendModal.selectedRows", {count: rxRows().length || rxRows("add").length || rxRows("remove").length, kind: rxKindLabel()}))}</b><small>${TH(state.rx.ctx?.source === "hub" ? "library.quickAdd.flow.fromHub" : "library.quickAdd.flow.fromEditor")}</small></div></div>`;
    const rxWhat = () => [["add", "send", T("editor.sendModal.addTo"), T("library.quickAdd.flow.rxAddHint", {kind: rxKindLabel()}), rxRows("add").length], ["remove", "delete", T("editor.sendModal.removeFrom"), T("library.quickAdd.flow.rxRemoveHint", {kind: rxKindLabel()}), rxRows("remove").length]]
      .map(([op, icon, label, hint, count]) => `<button type="button" class="cw-mw-opt${op === "remove" ? " is-remove" : ""}${state.rx.op === op ? " on" : ""}" data-rx-op="${op}" aria-pressed="${state.rx.op === op}"${count ? "" : " disabled"}><span class="cw-mw-opt-icon"><span class="material-symbols-rounded" aria-hidden="true">${icon}</span></span><span class="cw-mw-opt-text"><b>${esc(label)}</b><small>${esc(hint)}</small></span><span class="cw-mw-opt-tick"><span class="material-symbols-rounded" aria-hidden="true">check</span></span></button>`).join("");
    const rxCanAll = () => state.rx.op === "remove" && !!state.rx.ctx?.wholeTitles && !!IA()?.removeEverything && !state.rx.result && !state.saving;
    const rxScope = () => !rxCanAll() ? "" : `<div class="cw-mw-seg is-wrap" role="radiogroup">${[[false, T("library.quickAdd.flow.evOnly", {kind: rxKindLabel()})], [true, T("library.quickAdd.flow.evTracker")]].map(([all, label]) => `<button type="button" class="${state.rx.all === all ? "on" : ""}" data-rx-all="${all}" role="radio" aria-checked="${state.rx.all === all}">${esc(label)}</button>`).join("")}</div>`;
    const evHome = () => new Set(rxRows("remove").flatMap((row) => (row.present || []).map(providerKey)));
    const evIsOn = (row) => state.rx.selected.has(providerKey(row.ref)) !== evHome().has(providerKey(row.ref));
    const evShown = () => state.ev.trackers.filter((row) => rxInScope(row.ref));
    const evChosen = () => evShown().filter(evIsOn);
    const evSwitch = (all) => {
      const rx = state.rx;
      if (rx.all === all) return;
      rx.all = all;
      rx.selected = new Set();
      if (all) {
        state.step = "where";
        void evLoad(state.ev, rxRows("remove").map(rx.ctx.rowToSendItem), render);
      } else {
        state.step = "where";
        void rxLoad();
      }
      render();
    };
    const evWhere = () => {
      if (state.ev.loading || state.ev.error) return `<div class="cw-mw-eps-state">${esc(state.ev.error || T("library.quickAdd.checking"))}</div>`;
      if (!evShown().length) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.flow.evNone")}</div>`;
      return `<div class="cw-mw-box is-accounts">${evShown().map((row) => {
        const on = evIsOn(row);
        const sub = [T("library.quickAdd.flow.evTitles", {count: row.titles.length}), ...evCounts(row.counts)].join(", ");
        return `<button type="button" class="cw-mw-acc${on ? " on" : ""}" data-rx-ref="${esc(providerKey(row.ref))}" role="switch" aria-checked="${on}"><span class="cw-mw-acc-logo">${logoHtml("CROSSWATCH")}</span><span class="cw-mw-acc-text"><b>${esc(accName(row.ref))}</b><small>${esc(sub)}</small></span><span class="cw-mw-switch" aria-hidden="true"></span></button>`;
      }).join("")}</div>`;
    };
    const evCheck = () => `<div class="cw-mw-box">${evChosen().map((row) => {
      const lines = row.titles.map((title) => `<li class="is-remove"><span class="material-symbols-rounded" aria-hidden="true">remove_circle</span>${esc(`${title.title || T("library.quickAdd.untitled")}${title.year ? ` (${title.year})` : ""} · ${evCounts(title.counts).join(", ")}`)}</li>`);
      if (row.unmatched) lines.push(`<li class="skip"><span class="material-symbols-rounded" aria-hidden="true">remove</span>${esc(T("library.quickAdd.flow.evNotHere", {count: row.unmatched}))}</li>`);
      return `<div class="cw-mw-sum"><span class="cw-mw-acc-logo">${logoHtml("CROSSWATCH")}</span><div class="cw-mw-sum-text"><b>${esc(accName(row.ref))}</b><ul>${lines.join("")}</ul></div></div>`;
    }).join("")}</div>${evNotes(evChosen(), new Set(), [])}`;
    const evSubmit = async () => {
      const rx = state.rx;
      const trackers = evChosen();
      if (!trackers.length || state.saving) return;
      state.saving = true;
      render();
      const job = IA().removeEverything({
        items: rxRows("remove").map(rx.ctx.rowToSendItem),
        trackers: trackers.map((row) => ({ instance: row.ref.instance, name: accName(row.ref), total: row.total })),
        onChanged: () => {
          rx.ctx.clearSelection?.();
          return rx.ctx.loadState?.();
        },
      });
      closeModal();
      await job;
    };
    const rxWhere = () => `${rxScope()}${state.rx.all ? evWhere() : rxWhereRows()}`;
    const rxWhereRows = () => {
      const rx = state.rx;
      if (rx.loading) return `<div class="cw-mw-eps-state">${TH("editor.sendModal.loading")}</div>`;
      if (rx.error) return `<div class="cw-mw-eps-state">${esc(rx.error)}</div>`;
      if (!rx.providers.length) return `<div class="cw-mw-eps-state">${rx.op === "remove" ? TH(rx.emptyReason === "pair_baseline_unavailable" ? "editor.sendModal.noBaseline" : "editor.sendModal.noRemoval") : TH("editor.sendModal.noOther", {kind: rxKindLabel()})}</div>`;
      const total = rxRows().length;
      const rows = rx.providers.map((row) => {
        const key = providerKey(row);
        const on = rx.selected.has(key);
        const unsupported = rxUnsupported(row).length;
        const missing = rxCopy() ? rxMissing(row) : null;
        const blocked = total && unsupported === total || missing === 0;
        const instance = String(row.instance || "default");
        const gap = missing == null ? "" : missing ? T("library.quickAdd.flow.missingHere", {count: missing}) : T("library.quickAdd.flow.nothingMissing");
        const sub = [instance === "default" ? "" : row.instance_label || instance, gap, rx.op === "remove" ? T("editor.sendModal.matched", {matched: Number(row.matched) || 0, total}) : "", unsupported ? T("editor.sendModal.ratingNote", {supported: total - unsupported, count: unsupported}) : "", rx.ctx.sendNotes?.[key] || ""].filter(Boolean).join(" · ");
        return `<button type="button" class="cw-mw-acc${on ? " on" : ""}" data-rx-ref="${esc(key)}" role="switch" aria-checked="${on}"${blocked ? " disabled" : ""}><span class="cw-mw-acc-logo">${logoHtml(row.provider)}</span><span class="cw-mw-acc-text"><b>${esc(rxName(row))}</b>${sub ? `<small>${esc(sub)}</small>` : ""}</span><span class="cw-mw-switch" aria-hidden="true"></span></button>`;
      }).join("");
      const plex = rxKind() === "history" && rx.op === "add" && [...rx.selected].some((key) => key.startsWith("PLEX:"));
      return `${rxWhen()}<div class="cw-mw-box is-accounts">${rows}</div>${plex ? `<label class="cw-mw-check-line"><input type="checkbox" data-rx-discover${rx.discover ? " checked" : ""}><span><b>${TH("editor.sendModal.discover")}</b><small>${TH("editor.sendModal.discoverHelp")}</small></span></label><p class="cw-mw-muted" role="status" data-rx-cloud-warn${rx.discover ? "" : " hidden"}>${TH("pairs.cfg.cloudWarn")}</p>` : ""}${rxQueues()}`;
    };
    const queueTime = (seconds) => {
      const minutes = Math.max(1, Math.ceil(Number(seconds) / 60));
      const n = (value, digits) => new Intl.NumberFormat(I18N()?.locale || undefined, { maximumFractionDigits: digits }).format(value);
      return minutes < 60 ? T("connections.pairs.queueMinutes", {n: n(minutes, 0)}) : T("connections.pairs.queueHours", {n: n(minutes / 60, 1)});
    };
    const rxQueues = () => {
      if (rxKind() !== "history" || state.rx.op !== "add") return "";
      const accounts = state.rx.providers.filter((row) => row.provider === "PLEX");
      return accounts.filter((row) => Number(row.cloud_queue?.count) > 0).map((row) => {
        const text = T("connections.pairs.cloudQueued", {count: Number(row.cloud_queue.count), time: queueTime(row.cloud_queue.seconds)});
        return `<div class="cw-mw-cloud-queue"><span>${esc(accounts.length > 1 ? `${rxName(row)}: ${text}` : text)}</span><button type="button" class="cw-mw-link" data-rx-queue-cancel="${esc(String(row.instance || "default"))}">${TH("connections.pairs.cloudCancel")}</button></div>`;
      }).join("");
    };
    const rxCancelQueue = async (button) => {
      const instance = button.getAttribute("data-rx-queue-cancel") || "default";
      if (!(await (window.CW?.MobileUI?.ask || window.confirm)(T("editor.sendModal.queueCancelConfirm")))) return;
      button.disabled = true;
      try {
        const data = await state.rx.ctx.fetchJSON(rxScoped(`/api/editor/send/cloud-queue?instance=${encodeURIComponent(instance)}`), { method: "DELETE" });
        if (data?.ok !== true) throw new Error();
        state.rx.providers = state.rx.providers.map((row) => row.provider === "PLEX" && String(row.instance || "default") === instance ? { ...row, cloud_queue: null } : row);
        render();
      } catch {
        button.disabled = false;
        setStatus(T("connections.pairs.cloudCancelFailed"), "error");
      }
    };
    const rxCheck = () => {
      const rx = state.rx;
      if (rx.result) return rxResult(rx.result);
      if (rxCopy()) return rvBody();
      if (rx.all) return evCheck();
      const total = rxRows().length;
      return `${rxSoleRemoval() ? rxScope() : ""}<div class="cw-mw-box">${rxChosen().map((row) => {
        const lines = [];
        if (rx.op === "remove") lines.push({ cls: "is-remove", icon: "remove_circle", text: T("library.quickAdd.flow.rxRemoves", {count: Number(row.matched) || 0, kind: rxKindLabel()}) });
        else {
          const unsupported = rxUnsupported(row).length;
          lines.push({ cls: "", icon: "check", text: T("library.quickAdd.flow.rxAdds", {count: total - unsupported, kind: rxKindLabel()}) });
          if (unsupported) lines.push({ cls: "skip", icon: "remove", text: T("library.quickAdd.flow.rxSkipsScores", {count: unsupported}) });
        }
        return `<div class="cw-mw-sum"><span class="cw-mw-acc-logo">${logoHtml(row.provider)}</span><div class="cw-mw-sum-text"><b>${esc(rxName(row))}</b><ul>${lines.map((line) => `<li class="${line.cls}"><span class="material-symbols-rounded" aria-hidden="true">${line.icon}</span>${esc(line.text)}</li>`).join("")}</ul></div></div>`;
      }).join("")}</div>`;
    };
    const rxIssueTitle = (issue) => {
      const base = issue.series_title || issue.show_title || issue.title || T("editor.table.untitled");
      if (issue.season != null && issue.episode != null) return `${base} ${epCode(issue.season, issue.episode)}`;
      return issue.year ? `${base} (${issue.year})` : base;
    };
    const rxIssueText = (issue, name) => {
      const reason = String(issue.reason || "").toLowerCase();
      if (issue.status === "skipped") return T("library.quickAdd.review.issueHas", {name});
      if (issue.status === "excluded") return T(reason === "unknown_watch_date_unsupported" ? "library.actions.err.unknownDate" : reason === "unknown_rewatch_unsupported" ? "library.actions.err.unknownRewatch" : reason === "unsupported_type" ? "library.actions.err.unsupportedType" : reason === "already_watched" ? "library.actions.err.watchedTitle" : "library.actions.err.notUpdated", {name});
      return T(reason === "unsupported_type" ? "library.actions.err.unsupportedType" : reason.includes("not_found") ? "library.actions.err.notFound" : "library.actions.err.noMatch", {name});
    };
    const rxResult = (data) => {
      const removing = state.rx.op === "remove";
      const verb = T(removing ? "editor.sendModal.removed" : "editor.sendModal.sent");
      const rows = (Array.isArray(data?.results) ? data.results : []).map((row) => {
        const result = row?.result || {};
        const issues = Array.isArray(row?.issues) ? row.issues : [];
        const named = (...kinds) => issues.filter((issue) => kinds.includes(issue.status)).length;
        const lines = [
          ...(["live_check_failed", "provider_not_allowed"].includes(row?.error) ? [] : [{ ok: true, text: `${Number(result.confirmed || result.count || 0)} ${verb}` }]),
          ...(Number(result.queued || 0) ? [{ ok: true, icon: "schedule", text: T("editor.sendModal.queued", {count: Number(result.queued), time: queueTime(result.queue_seconds)}) }] : []),
          ...(Number(result.already_present || 0) ? [{ ok: true, text: T("editor.sendModal.alreadyThere", {n: Number(result.already_present)}) }] : []),
          ...(Number(row?.left_out || 0) ? [{ ok: true, icon: "remove", text: T("library.quickAdd.review.leftOut", {count: Number(row.left_out)}) }] : []),
          ...(Number(row?.duplicates_left || 0) ? [{ ok: true, icon: "remove", text: T("library.quickAdd.review.duplicatesLeftOut", {count: Number(row.duplicates_left)}) }] : []),
          ...(Number(row?.ignored_left || 0) ? [{ ok: true, icon: "block", text: T("common.ignored.count", {count: Number(row.ignored_left)}) }] : []),
          ...(Number(row?.not_sent || 0) ? [{ ok: false, text: T("library.quickAdd.review.notSent", {count: Number(row.not_sent)}) }] : []),
          ...(Number(row?.unconfirmed || 0) ? [{ ok: false, text: rxCopy() && rxKind() === "history" ? T("library.quickAdd.review.unconfirmed", {count: Number(row.unconfirmed)}) : T("editor.sendModal.copyUnconfirmed", {n: Number(row.unconfirmed)}) }] : []),
          ...(Number(row?.unsent || 0) ? [{ ok: false, text: T("editor.sendModal.copyStopped", {n: Number(row.unsent)}) }] : []),
          ...(Number(result.skipped || 0) > named("skipped", "excluded") ? [{ ok: false, text: T("editor.sendModal.nSkipped", {n: Number(result.skipped)}) }] : []),
          ...(Number(result.unresolved || 0) > named("unresolved") ? [{ ok: false, text: T("editor.sendModal.nUnresolved", {n: Number(result.unresolved)}) }] : []),
          ...(Number(result.errors || 0) ? [{ ok: false, text: T("editor.sendModal.nErrors", {n: Number(result.errors)}) }] : []),
          ...(removing && Number(result.still_watched || 0) ? [{ ok: false, text: T("editor.sendModal.stillWatched", {n: Number(result.still_watched)}) }] : []),
          ...(row?.error === "unsupported_rating" ? [{ ok: false, text: T("editor.sendModal.unsupportedScores") }] : row?.error === "live_check_failed" ? [{ ok: false, text: T("editor.sendModal.liveCheckFailed") }] : row?.error === "provider_not_allowed" ? [{ ok: false, text: T("editor.sendModal.accountNotAllowed") }] : row?.error ? [{ ok: false, text: String(row.error) }] : []),
          ...(row.rejected || []).map((item) => ({ ok: false, text: `${item.title || T("editor.table.untitled")}: ${T("editor.sendModal.ratingUnsupported", {rating: String(item.rating)})}` })),
          ...issues.map((issue) => ({ ok: false, text: `${rxIssueTitle(issue)}: ${rxIssueText(issue, rxName(row))}` })),
          ...(result.cloud_results || []).map((item) => ({ ok: true, text: `${item.title || item.key}: ${["dated", "present", "cached", "plex_discover_date_pending"].includes(item.outcome) ? T(`editor.sendModal.cloud.${item.outcome}`) : item.reason || item.outcome}` })),
        ];
        return `<div class="cw-mw-sum"><span class="cw-mw-acc-logo">${logoHtml(row.provider)}</span><div class="cw-mw-sum-text"><b>${esc(rxName(row))}</b><ul>${lines.map((line) => `<li class="${line.ok && !line.icon ? "" : "skip"}"><span class="material-symbols-rounded" aria-hidden="true">${line.icon || (line.ok ? "check" : "error")}</span>${esc(line.text)}</li>`).join("")}</ul></div></div>`;
      }).join("");
      const again = rxCopy() && data?.ok === false ? `<button type="button" class="cw-mw-link" data-rx-recheck>${TH("library.quickAdd.review.checkAgain")}</button>` : "";
      return `<div class="cw-mw-box">${rows}</div>${again}`;
    };
    const RV_PAGE = 50;
    const RV_ID_LABELS = { tmdb: "TMDb", imdb: "IMDb", tvdb: "TVDB", trakt: "Trakt" };
    const rvStamp = () => JSON.stringify([rxChosen().map(providerKey), rxDates() ? [state.rx.when, state.rx.on, state.rx.at] : null, rxRows().length]);
    const rvPost = (url, body) => state.rx.ctx.fetchJSON(rxScoped(url), { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    const rvAcc = () => state.rx.review.accounts.get(state.rx.review.active) || null;
    const rvClean = (item, drop) => {
      const ids = Object.fromEntries(Object.entries(item.ids || {}).filter(([key]) => !drop.includes(key)));
      const out = { ...item, ids };
      if (!Object.keys(ids).length) delete out.ids;
      return out;
    };
    const rvTickable = (acc, index) => acc.missing.has(index) && !acc.blocked.has(index);
    const rvFlagged = (acc, index) => acc.missing.has(index) && (acc.blocked.has(index) || !!acc.duplicates[index] || !!acc.cleaned[index]);
    const rvIn = (acc, index, filter) => filter === "there" ? !acc.missing.has(index) : filter === "needs" ? rvFlagged(acc, index) : acc.missing.has(index);
    const rvFilter = (acc) => state.rx.review.filter || (acc && [...acc.missing].some((index) => rvFlagged(acc, index)) ? "needs" : "add");
    const rvNorm = (text) => String(text || "").toLowerCase().replace(/[^\p{L}\p{N}]+/gu, " ").trim();
    const rvEpisode = (entry) => String(entry?.type || "").toLowerCase() === "episode";
    const rvTitle = (entry) => (rvEpisode(entry) ? entry.series_title || entry.show_title || entry.title : entry.title) || "";
    const rvGroupKey = (entry, index) => {
      if (!rvEpisode(entry)) return `i:${index}`;
      const ids = state.rx.review.items[index]?.show_ids || {};
      return `s:${ids.tmdb || ids.tvdb || ids.imdb || ids.trakt || ids.simkl || ""}:${rvNorm(rvTitle(entry))}`;
    };
    const rvGroups = (acc, filter) => {
      const query = rvNorm(state.rx.review.query);
      const groups = new Map();
      rxRows().forEach((entry, index) => {
        if (!rvIn(acc, index, filter) || (query && !rvNorm(rvTitle(entry)).includes(query))) return;
        const key = rvGroupKey(entry, index);
        if (!groups.has(key)) groups.set(key, { key, entry, members: [] });
        groups.get(key).members.push(index);
      });
      const rows = rxRows();
      const order = (a, b) => (Number(rows[a].season) - Number(rows[b].season)) || (Number(rows[a].episode) - Number(rows[b].episode));
      return [...groups.values()].map((group) => ({ ...group, members: group.members.sort(order) }));
    };
    const rvWhenOf = (index) => {
      const at = Date.parse(state.rx.review.items[index]?.watched_at || "");
      return Number.isFinite(at) ? (I18N()?.date?.(at) || "") : "";
    };
    const rvNotes = (acc, index) => {
      const dup = acc.duplicates[index];
      return [
        !acc.missing.has(index) ? T("library.quickAdd.review.there") : "",
        acc.blocked.has(index) ? T(acc.blocked.get(index)) : "",
        acc.ignored.has(index) ? T("common.ignored.ignored") : "",
        dup ? T("library.quickAdd.review.duplicate", {title: `${dup.title} ${epCode(dup.season, dup.episode)}`}) : "",
        acc.cleaned[index] ? T("library.quickAdd.review.cleaned", {ids: acc.cleaned[index].map((key) => RV_ID_LABELS[key] || key).join(", ")}) : "",
      ].filter(Boolean);
    };
    const rvTick = (on, mixed = false) => `<span class="cw-mw-box-tick${on ? " on" : ""}" aria-hidden="true"><span class="material-symbols-rounded">${mixed ? "remove" : "check"}</span></span>`;
    const rvItemHtml = (acc, index, tickable) => {
      const entry = rxRows()[index];
      const label = rvEpisode(entry) ? epCode(entry.season, entry.episode) : entry.title || T("editor.table.untitled");
      const sub = [rvWhenOf(index), ...rvNotes(acc, index)].filter(Boolean).join(" · ");
      const text = `<span class="cw-mw-rm-text"><b>${esc(label)}</b>${sub ? `<small>${esc(sub)}</small>` : ""}</span>`;
      if (!tickable || !rvTickable(acc, index)) return `<div class="cw-mw-rm is-static">${text}</div>`;
      const on = acc.picked.has(index);
      return `<button type="button" class="cw-mw-rm" data-rv-item="${index}" aria-pressed="${on}">${rvTick(on)}${text}</button>`;
    };
    const RV_UNSUPPORTED = "library.quickAdd.review.unsupportedType";
    const rvUnsupported = (acc, index) => acc.missing.has(index) && acc.blocked.get(index) === RV_UNSUPPORTED;
    const rvFixEntry = (acc, group) => rxRows()[group.members.find((at) => acc && rvFlagged(acc, at)) ?? group.members[0]];
    const rvGroupHtml = (acc, group, tickable) => {
      const rv = state.rx.review;
      const entry = group.entry;
      const episodes = group.key.startsWith("s:");
      const first = group.members[0];
      const picks = tickable ? group.members.filter((index) => rvTickable(acc, index)) : [];
      const on = picks.filter((index) => acc.picked.has(index)).length;
      const flagged = group.members.filter((index) => rvFlagged(acc, index)).length;
      const unsupported = flagged > 0 && group.members.every((index) => !rvFlagged(acc, index) || rvUnsupported(acc, index));
      const gk = esc(group.key);
      const title = episodes ? rvTitle(entry) || T("editor.table.untitled") : `${entry.title || T("editor.table.untitled")}${entry.year ? ` (${entry.year})` : ""}`;
      const sub = (episodes
        ? [T("library.quickAdd.review.episodes", {count: group.members.length}), flagged ? (unsupported ? T(RV_UNSUPPORTED) : T("library.quickAdd.review.needLook", {count: flagged})) : ""]
        : [rvWhenOf(first), ...rvNotes(acc, first)]).filter(Boolean).join(" · ");
      const text = `<span class="cw-mw-rm-text"><b>${esc(title)}</b>${sub ? `<small>${esc(sub)}</small>` : ""}</span>`;
      const head = picks.length
        ? `<button type="button" class="cw-mw-rm" data-rv-group="${gk}" aria-pressed="${on === picks.length}">${rvTick(on > 0, on > 0 && on < picks.length)}${text}</button>`
        : `<div class="cw-mw-rm is-static">${text}</div>`;
      const fixEntry = rvFixEntry(acc, group);
      const fix = state.rx.ctx?.fixMatch && tickable && !unsupported && (state.rx.ctx.canFixMatch?.(fixEntry) ?? true)
        ? `<button type="button" class="cw-mw-rm-open" data-rv-fix="${gk}" title="${TH("profile.media.fixMatch")}" aria-label="${TH("profile.media.fixMatch")}"><span class="material-symbols-rounded" aria-hidden="true">compare_arrows</span></button>`
        : "";
      const open = episodes && rv.open.has(group.key);
      const toggle = episodes
        ? `<button type="button" class="cw-mw-rm-open" data-rv-open="${gk}" aria-expanded="${open}" aria-label="${TH("library.quickAdd.review.showEpisodes")}"><span class="material-symbols-rounded" aria-hidden="true">${open ? "expand_less" : "expand_more"}</span></button>`
        : "";
      const body = open ? `<div class="cw-mw-rm-plays">${group.members.map((index) => rvItemHtml(acc, index, tickable)).join("")}</div>` : "";
      return `<div class="cw-mw-rm-group"><div class="cw-mw-rm-line">${head}${fix}${toggle}</div>${body}</div>`;
    };
    const rvBody = () => {
      const rv = state.rx.review;
      const chosen = rxChosen();
      const tabs = chosen.length > 1 ? `<div class="cw-mw-seg cw-mw-rv-tabs" role="tablist">${chosen.map((row) => {
        const key = providerKey(row);
        const acc = rv.accounts.get(key);
        const count = acc?.ok ? ` · ${acc.picked.size}` : "";
        return `<button type="button" class="${rv.active === key ? "on" : ""}" data-rv-acc="${esc(key)}" role="tab" aria-selected="${rv.active === key}"${acc ? "" : " disabled"}>${esc(rxName(row))}${esc(count)}</button>`;
      }).join("")}</div>` : "";
      const acc = rvAcc();
      if (!acc) return `${tabs}<div class="cw-mw-eps-state">${TH("library.quickAdd.review.loading")}</div>`;
      if (!acc.ok) return `${tabs}<div class="cw-mw-eps-state">${TH(acc.error === "provider_not_allowed" ? "editor.sendModal.accountNotAllowed" : "editor.sendModal.liveCheckFailed")}</div>${acc.error === "provider_not_allowed" ? "" : `<button type="button" class="cw-mw-link" data-rx-recheck>${TH("library.quickAdd.review.checkAgain")}</button>`}`;
      const total = rxRows().length;
      const needs = [...acc.missing].filter((index) => rvFlagged(acc, index)).length;
      const counts = { needs, add: acc.missing.size, there: total - acc.missing.size };
      const filter = rvFilter(acc);
      const chip = (name, label) => `<button type="button" class="${filter === name ? "on" : ""}" data-rv-filter="${name}" role="tab" aria-selected="${filter === name}">${esc(T(label, {count: counts[name]}))}</button>`;
      const filters = `<div class="cw-mw-seg cw-mw-rv-tabs" role="tablist">${chip("needs", "library.quickAdd.review.filterNeeds")}${chip("add", "library.quickAdd.review.filterAdd")}${chip("there", "library.quickAdd.review.filterThere")}</div>`;
      const unsupported = [...acc.missing].filter((index) => rvUnsupported(acc, index)).length;
      const ignored = [...acc.missing].filter((index) => acc.ignored.has(index)).length;
      const summary = `<p class="cw-mw-muted">${esc([T("library.quickAdd.review.summary", {add: acc.picked.size, cleaned: Object.keys(acc.cleaned).length, duplicates: Object.keys(acc.duplicates).length}), unsupported ? T("library.quickAdd.review.unsupportedCount", {count: unsupported}) : "", ignored ? T("common.ignored.count", {count: ignored}) : ""].filter(Boolean).join(" · "))}</p>`;
      const tickable = filter !== "there";
      const groups = rvGroups(acc, filter);
      const pages = Math.max(1, Math.ceil(groups.length / RV_PAGE));
      rv.page = Math.min(Math.max(0, rv.page), pages - 1);
      const shown = groups.slice(rv.page * RV_PAGE, (rv.page + 1) * RV_PAGE);
      const bulk = tickable && groups.length ? `<button type="button" class="cw-mw-link" data-rv-all="on">${TH("library.quickAdd.review.tickAll")}</button><button type="button" class="cw-mw-link" data-rv-all="off">${TH("library.quickAdd.review.untickAll")}</button>` : "";
      const tools = `<div class="cw-mw-rv-tools"><input type="search" class="cw-mw-input" data-rv-search value="${esc(rv.query)}" placeholder="${TH("library.quickAdd.review.search")}" aria-label="${TH("library.quickAdd.review.search")}">${bulk}</div>`;
      const empty = rv.query ? "library.quickAdd.review.noMatch" : filter === "needs" ? "library.quickAdd.review.nothingNeeds" : "library.quickAdd.review.empty";
      const list = shown.length ? `<div class="cw-mw-box">${shown.map((group) => rvGroupHtml(acc, group, tickable)).join("")}</div>` : `<div class="cw-mw-eps-state">${TH(empty)}</div>`;
      const pager = pages > 1 ? `<div class="cw-mw-rv-pager"><button type="button" data-rv-page="-1" aria-label="${TH("library.quickAdd.review.previous")}"${rv.page ? "" : " disabled"}><span class="material-symbols-rounded" aria-hidden="true">chevron_left</span></button><span>${esc(T("library.quickAdd.review.range", {from: rv.page * RV_PAGE + 1, to: Math.min(groups.length, (rv.page + 1) * RV_PAGE), total: groups.length}))}</span><button type="button" data-rv-page="1" aria-label="${TH("library.quickAdd.review.next")}"${rv.page < pages - 1 ? "" : " disabled"}><span class="material-symbols-rounded" aria-hidden="true">chevron_right</span></button></div>` : "";
      return `<div class="cw-mw-review">${tabs}${filters}${summary}${tools}${list}${pager}</div>`;
    };
    const rvRowKey = (index) => String(rxRows()[index]?.key || `#${index}`);
    const rvChoices = () => new Map([...state.rx.review.accounts].map(([key, acc]) => [key, new Map(acc.ok
      ? [...acc.missing].filter((index) => rvTickable(acc, index) && acc.picked.has(index) === !!(acc.duplicates[index] || acc.ignored.has(index))).map((index) => [rvRowKey(index), acc.picked.has(index)])
      : [])]));
    const rxReview = async (choices = rvChoices()) => {
      const rx = state.rx;
      const rv = rx.review;
      const gen = ++rv.gen;
      const chosen = rxChosen();
      const kind = rxKind();
      const keep = rv.accounts.size > 0;
      const active = keep && chosen.some((row) => providerKey(row) === rv.active) ? rv.active : chosen[0] ? providerKey(chosen[0]) : "";
      Object.assign(rv, { loading: true, stamp: rvStamp(), items: rxItems(), accounts: new Map(), active, ...(keep ? {} : { filter: "", page: 0, open: new Set() }) });
      for (const [at, row] of chosen.entries()) {
        setStatus(T("library.quickAdd.review.checking", {name: rxName(row), n: at + 1, total: chosen.length}));
        let res = null;
        const items = rxItems({ provider: row.provider, instance: row.instance || "default" });
        try {
          res = items.length ? (await rvPost("/api/editor/send/missing", { kind, items, providers: [{ provider: row.provider, instance: row.instance || "default" }], review: true }))?.results?.[0] || null : { ok: true, missing: [], present: 0 };
        } catch {}
        if (gen !== rv.gen) return;
        const blocked = new Map(rxUnsupported(row).map((item) => [rxRows().indexOf(item), "library.quickAdd.review.scale"]));
        if (res?.ok && Array.isArray(res.invalid)) res.invalid.map(Number).forEach((index) => blocked.set(index, "library.quickAdd.review.invalid"));
        if (res?.ok && Array.isArray(res.unsupported)) res.unsupported.map(Number).forEach((index) => blocked.set(index, "library.quickAdd.review.unsupportedType"));
        const missing = res?.ok ? [...new Set([...(Array.isArray(res.missing) ? res.missing : []), ...(Array.isArray(res.invalid) ? res.invalid : [])].map(Number))] : [];
        const duplicates = res?.ok && res.duplicates && typeof res.duplicates === "object" ? res.duplicates : {};
        const chose = choices.get(providerKey(row)) || new Map();
        const ignored = new Set(res?.ok && Array.isArray(res.ignored) ? res.ignored.map(Number) : []);
        rv.accounts.set(providerKey(row), {
          row, items, ok: !!res?.ok, error: res?.ok ? "" : res?.error === "provider_not_allowed" ? "provider_not_allowed" : "live_check_failed",
          missing: new Set(missing), cleaned: res?.ok && res.cleaned && typeof res.cleaned === "object" ? res.cleaned : {}, duplicates, blocked, ignored,
          picked: new Set(missing.filter((index) => !blocked.has(index) && (chose.get(rvRowKey(index)) ?? !(duplicates[index] || ignored.has(index))))),
        });
      }
      rv.loading = false;
      setStatus("");
    };
    const rvSetPicks = (acc, indices, on) => indices.filter((index) => rvTickable(acc, index)).forEach((index) => (on ? acc.picked.add(index) : acc.picked.delete(index)));
    const rvFix = (group) => {
      const rx = state.rx;
      const acc = rvAcc();
      const own = rvFixEntry(acc, group);
      const target = acc?.row ? { provider: acc.row.provider, instance: acc.row.instance || "default" } : null;
      const dupAt = acc ? group.members.find((index) => acc.duplicates[index]) : undefined;
      const dup = dupAt === undefined ? null : acc.duplicates[dupAt];
      const entry = dup ? { type: "episode", title: dup.title, series_title: dup.title, season: dup.season, episode: dup.episode, ids: dup.ids || {}, show_ids: dup.show_ids || {} } : own;
      if (!dup && target && own && rx.ctx.fixMissing) {
        const siblings = group.members.filter((index) => acc.missing.has(index) && !acc.duplicates[index]).map((index) => rxRows()[index]).filter((row) => row && row !== own);
        return rx.ctx.fixMissing(own, target, async () => {
          if (state.saving || rx.result) return;
          const choices = rvChoices();
          rx.review.stamp = "";
          if (state.step === "check") void rxReview(choices);
        }, siblings);
      }
      const refs = target ? [target] : [];
      if (!entry || !refs.length) return;
      rx.ctx.fixMatch?.(entry, refs, async () => {
        if (state.saving || rx.result) return;
        const choices = rvChoices();
        try {
          const fresh = await rx.ctx.refreshRows?.([own || entry]);
          if (Array.isArray(fresh)) rx.rows.add = fresh;
        } catch {}
        if (state.saving || rx.result) return;
        rx.review.stamp = "";
        if (state.step === "check") void rxReview(choices);
      });
    };
    const rvActivate = (target) => {
      const rv = state.rx.review;
      const acc = rvAcc();
      const pick = (selector) => target.closest(selector);
      const groupOf = (key) => acc ? rvGroups(acc, rvFilter(acc)).find((group) => group.key === key) : null;
      if (state.saving) return !!pick("[data-rx-recheck], [data-rv-acc], [data-rv-filter], [data-rv-page], [data-rv-open], [data-rv-item], [data-rv-group], [data-rv-all], [data-rv-fix]");
      let el = pick("[data-rx-recheck]");
      if (el) {
        const choices = rvChoices();
        if (rxKind() === "history") for (const [key, keys] of rv.sent) keys.forEach((row) => { if (!choices.has(key)) choices.set(key, new Map()); choices.get(key).set(row, false); });
        state.rx.result = null;
        void rxReview(choices);
        return true;
      }
      if ((el = pick("[data-rv-acc]"))) {
        Object.assign(rv, { active: el.getAttribute("data-rv-acc") || "", filter: "", page: 0, open: new Set() });
      } else if ((el = pick("[data-rv-filter]"))) {
        Object.assign(rv, { filter: el.getAttribute("data-rv-filter") || "", page: 0 });
      } else if ((el = pick("[data-rv-page]"))) {
        rv.page += Number(el.getAttribute("data-rv-page")) || 0;
        root.querySelector(".cw-mw-stage")?.scrollTo?.({top: 0});
      } else if ((el = pick("[data-rv-open]"))) {
        const key = el.getAttribute("data-rv-open") || "";
        if (rv.open.has(key)) rv.open.delete(key); else rv.open.add(key);
      } else if ((el = pick("[data-rv-item]"))) {
        const index = Number(el.getAttribute("data-rv-item"));
        if (acc && rvTickable(acc, index)) rvSetPicks(acc, [index], !acc.picked.has(index));
      } else if ((el = pick("[data-rv-group]"))) {
        const group = groupOf(el.getAttribute("data-rv-group") || "");
        if (acc && group) rvSetPicks(acc, group.members, !group.members.filter((index) => rvTickable(acc, index)).every((index) => acc.picked.has(index)));
      } else if ((el = pick("[data-rv-all]"))) {
        if (acc) rvSetPicks(acc, rvGroups(acc, rvFilter(acc)).flatMap((group) => group.members).filter((index) => !acc.ignored.has(index) || acc.picked.has(index)), el.getAttribute("data-rv-all") === "on");
      } else if ((el = pick("[data-rv-fix]"))) {
        const group = groupOf(el.getAttribute("data-rv-fix") || "");
        if (group) rvFix(group);
        return true;
      } else {
        return false;
      }
      render();
      return true;
    };
    const dlName = (server) => server?.label || server?.kind || "";
    const dlKey = (server) => `${String(server?.kind || "").toUpperCase()}:${String(server?.instance || "default")}`;
    const dlServer = (key) => state.dl.servers.find((server) => dlKey(server) === key);
    const dlOn = () => state.dl.on && !state.removing && !state.redating;
    const dlSolo = () => dlOn() && !selectedActionKeys().length;
    const dlInfo = (server) => {
      const row = state.dl.status.get(dlKey(server));
      return row ? IA()?.downloadState?.(row, !isShow()) || null : null;
    };
    const dlOnServer = (server) => !["", "not_requested", "unavailable"].includes(String(state.dl.status.get(dlKey(server))?.state || ""));
    const dlChosen = () => state.dl.servers.filter((server) => state.dl.selected.has(dlKey(server)));
    const dlFailed = () => !!state.dl.results && [...state.dl.results.values()].some((row) => !row.ok);
    const dlDue = () => dlChosen().filter((server) => !state.dl.results?.get(dlKey(server))?.ok);
    const dlMustPick = () => isShow() && dlChosen().some(dlOnServer);
    const dlPicking = () => isShow() && (state.dl.mode === "pick" || dlMustPick());
    const dlSeasonRows = () => {
      const known = dlChosen().find(dlOnServer);
      return known ? { rows: [...(state.dl.status.get(dlKey(known)).seasons || [])].sort((a, b) => (a.number === 0) - (b.number === 0) || a.number - b.number) } : state.dl.seasons.get(dlKey(dlChosen()[0]));
    };
    const dlSeasonDone = (row) => row.episodes > 0 && row.available >= row.episodes;
    const dlPicked = () => (dlSeasonRows()?.rows || []).filter((row) => state.dl.picked.has(row.number) && !dlSeasonDone(row)).map((row) => row.number);
    const dlNoServer = () => state.dl.failed ? T("library.downloads.bulk.notLoaded") : T("library.downloads.errors.notAllowed", {name: isShow() ? "Sonarr" : "Radarr"});
    const dlError = () => {
      if (!dlOn() || state.dl.results) return "";
      if (state.titleLoading || state.dl.loading) return T("library.quickAdd.checking");
      if (!state.dl.servers.length) return dlNoServer();
      if (!dlChosen().length) return T("library.downloads.chooseServer");
      if (!dlPicking()) return "";
      if (dlSeasonRows()?.loading) return T("library.quickAdd.checking");
      return dlPicked().length ? "" : T("library.downloads.pickSeason");
    };
    const dlReset = () => {
      state.dl = { ...state.dl, gen: state.dl.gen + 1, servers: [], failed: false, on: dlSearch, touched: false, loading: false, status: new Map(), selected: new Set(), mode: "default", seasons: new Map(), picked: new Set(), optionsOpen: false, options: new Map(), job: null, results: null };
    };
    const dlSettle = () => {
      const takes = (server) => !!dlInfo(server)?.can;
      const asked = state.dl.servers.filter((server) => dlKey(server) === props?.download);
      const wanted = state.dl.touched ? dlChosen() : asked.length ? asked : state.dl.servers.filter((server) => server.preselected);
      state.dl.selected = new Set(wanted.filter(takes).map(dlKey));
      if (dlPicking()) void dlLoadSeasons();
    };
    const dlLoadKinds = async () => {
      const profile = viewerProfile() ? `?user_profile=${encodeURIComponent(viewerProfile())}` : "";
      const data = await fjson(`/api/requests/servers${profile}`).catch(() => null);
      if (!data?.media_types?.length) return;
      state.dl.kinds = data.media_types;
      settleType();
      if (state.step === "search" && data.media_types.length < 2) render(root.querySelector("[data-role=query]") === document.activeElement);
    };
    const dlLoad = async () => {
      const item = state.selectedItem;
      if (!item?.tmdb || !state.dl.servers.length || state.dl.loading) return;
      const gen = ++state.dl.gen;
      state.dl.loading = true;
      render();
      const profile = viewerProfile() ? `&user_profile=${encodeURIComponent(viewerProfile())}` : "";
      const data = await fjson(`/api/requests/title?media_type=${isShow() ? "show" : "movie"}&tmdb=${encodeURIComponent(item.tmdb)}${profile}`).catch(() => null);
      if (gen !== state.dl.gen) return;
      state.dl.loading = false;
      state.dl.status = new Map(state.dl.servers.map((server) => [dlKey(server), (data?.servers || []).find((row) => dlKey(row) === dlKey(server)) || { ...server, state: "unavailable" }]));
      dlSettle();
      dlClearCheck();
      render();
    };
    const dlClearCheck = () => {
      if (state.status !== T("library.quickAdd.checking")) return;
      state.status = "";
      state.statusTone = "";
    };
    const dlLoadSeasons = async () => {
      const server = dlChosen()[0];
      const key = dlKey(server);
      if (!server || dlChosen().some(dlOnServer) || state.dl.seasons.has(key)) return;
      const gen = state.dl.gen;
      state.dl.seasons.set(key, { loading: true, rows: [] });
      const profile = viewerProfile() ? `&user_profile=${encodeURIComponent(viewerProfile())}` : "";
      const data = await fjson(`/api/requests/seasons?server=${encodeURIComponent(key)}&tmdb=${encodeURIComponent(state.selectedItem.tmdb)}${profile}`).catch((err) => ({ error: String(err?.message || "") }));
      if (gen !== state.dl.gen) return;
      state.dl.seasons.set(key, data.seasons ? { rows: data.seasons } : { rows: [], error: IA()?.downloadError?.(data.error, dlName(server)) || T("library.quickAdd.notLoaded") });
      dlClearCheck();
      render();
    };
    const dlOptionsServer = () => {
      const chosen = dlChosen();
      return state.dl.admin && chosen.length === 1 && !dlOnServer(chosen[0]) ? chosen[0] : null;
    };
    const dlLoadOptions = async (server) => {
      const key = dlKey(server);
      if (state.dl.options.has(key)) return;
      const gen = state.dl.gen;
      state.dl.options.set(key, { loading: true });
      const data = await fjson(`/api/requests/options?server=${encodeURIComponent(key)}`).catch((err) => ({ error: String(err?.message || "") }));
      if (gen !== state.dl.gen) return;
      if (data.options) {
        const keep = (field, values) => { if (!values.includes(data.chosen[field])) data.chosen[field] = values[0] || ""; };
        keep("root_folder", (data.options.root_folders || []).map((row) => row.path));
        keep("quality_profile_id", (data.options.quality_profiles || []).map((row) => row.id));
        state.dl.options.set(key, { lists: data.options, chosen: data.chosen });
      }
      else state.dl.options.set(key, { error: IA()?.downloadError?.(data.error, dlName(server)) || T("library.quickAdd.notLoaded") });
      render();
    };
    const dlSeasonsHtml = () => {
      if (!isShow() || !dlChosen().length) return "";
      const must = dlMustPick();
      const option = (mode, label) => `<button type="button" class="${state.dl.mode === mode ? "on" : ""}" data-dl-mode="${mode}" role="radio" aria-checked="${state.dl.mode === mode}">${TH(label)}</button>`;
      const head = `<div class="cw-mw-q-label">${TH("library.downloads.whichSeasons")}</div>${must ? "" : `<div class="cw-mw-seg" role="radiogroup">${option("default", "library.downloads.asSet")}${option("pick", "library.downloads.pickSeasons")}</div>`}`;
      if (!dlPicking()) return `<div class="cw-mw-block">${head}<p class="cw-mw-muted">${TH("library.downloads.asSetHint")}</p></div>`;
      const list = dlSeasonRows();
      if (!list || list.loading) return `<div class="cw-mw-block">${head}<div class="cw-mw-eps-state">${TH("library.downloads.loadingSeasons")}</div></div>`;
      if (list.error || !list.rows.length) return `<div class="cw-mw-block">${head}<div class="cw-mw-eps-state">${esc(list.error || T("library.quickAdd.noEpisodesList"))}</div></div>`;
      const chips = list.rows.map((row) => {
        const done = dlSeasonDone(row);
        const on = !done && state.dl.picked.has(row.number);
        const count = done ? '<span class="material-symbols-rounded" aria-hidden="true">check</span>' : row.available ? `${esc(row.available)}/${esc(row.episodes)}` : row.episodes ? esc(row.episodes) : "";
        return `<button type="button" class="cw-mw-season${on ? " active has-picks" : ""}" data-dl-season="${esc(row.number)}" aria-pressed="${on}"${done ? ` disabled title="${TH("library.downloads.available")}"` : ""}>${esc(seasonName(row.number))}${count ? `<em>${count}</em>` : ""}</button>`;
      }).join("");
      return `<div class="cw-mw-block">${head}<div class="cw-mw-dl-seasons">${chips}</div><div class="cw-mw-links"><span class="cw-mw-grow"></span><button type="button" class="cw-mw-link" data-dl-seasons="all">${TH("library.quickAdd.selectAll")}</button><button type="button" class="cw-mw-link" data-dl-seasons="none">${TH("library.quickAdd.clear")}</button></div></div>`;
    };
    const dlOptionsHtml = () => {
      const server = dlOptionsServer();
      if (!server) return "";
      const open = state.dl.optionsOpen;
      const toggle = `<button type="button" class="cw-mw-link" data-dl-options aria-expanded="${open}"><span class="material-symbols-rounded" aria-hidden="true">${open ? "expand_less" : "expand_more"}</span>${TH("library.downloads.options")}</button>`;
      const head = `<div class="cw-mw-links">${toggle}</div>`;
      if (!open) return head;
      const data = state.dl.options.get(dlKey(server));
      if (!data?.lists) return `${head}<div class="cw-mw-eps-state">${esc(data?.error || T("library.quickAdd.checking"))}</div>`;
      const pick = (role, label, rows, value) => `<label class="cw-mw-field"><span>${TH(label)}</span><select class="cw-mw-date" data-dl-field="${role}">${rows.map(([id, name]) => `<option value="${esc(id)}"${String(id) === String(value) ? " selected" : ""}>${esc(name)}</option>`).join("")}</select></label>`;
      const tags = data.lists.tags || [];
      return `${head}<div class="cw-mw-quick-pick">${pick("root_folder", "connections.requests.rootFolder", (data.lists.root_folders || []).map((row) => [row.path, row.path]), data.chosen.root_folder)}${pick("quality_profile_id", "connections.requests.qualityProfile", (data.lists.quality_profiles || []).map((row) => [row.id, row.name]), data.chosen.quality_profile_id)}</div>
        ${tags.length ? `<div class="cw-mw-block"><div class="cw-mw-q-label">${TH("connections.requests.tags")}</div><div class="cw-mw-dl-seasons">${tags.map((tag) => `<button type="button" class="cw-mw-season is-tag${data.chosen.tags.includes(tag.id) ? " active" : ""}" data-dl-tag="${esc(tag.id)}" aria-pressed="${data.chosen.tags.includes(tag.id)}">${esc(tag.name)}</button>`).join("")}</div></div>` : ""}
        <div class="cw-mw-box"><button type="button" class="cw-mw-acc${data.chosen.search ? " on" : ""}" data-dl-search role="switch" aria-checked="${!!data.chosen.search}"><span class="cw-mw-acc-text"><b>${TH("connections.requests.searchOnAdd")}</b></span><span class="cw-mw-switch" aria-hidden="true"></span></button></div>`;
    };
    const dlResultLine = (server, row) => {
      if (!row.ok) return `${IA()?.downloadError?.(row.reason, dlName(server)) || T("library.quickAdd.notSaved")}${row.message ? ` ${row.message}` : ""}`;
      const key = row.outcome === "already_there" ? (row.reason === "available" ? "alreadyDone" : row.reason === "not_released" ? "notReleased" : row.reason === "not_monitored" ? "alreadyUnmonitored" : "already")
        : row.searching ? "searching" : row.reason === "not_released" ? "notReleased" : row.outcome === "added" ? "added" : "monitored";
      const missing = (row.missing_seasons || []).map(seasonName).join(", ");
      return `${T(`library.downloads.result.${key}`)}${missing ? ` ${T("library.downloads.result.missingSeasons", {seasons: missing})}` : ""}`;
    };
    const dlRow = (server, lines) => `<div class="cw-mw-sum" data-dl-row="${esc(dlKey(server))}"><span class="cw-mw-acc-logo">${logoHtml(server.kind)}</span><div class="cw-mw-sum-text"><b>${esc(dlName(server))}</b><ul>${lines.map((line) => `<li class="${line.ok ? "" : "skip"}"><span class="material-symbols-rounded" aria-hidden="true">${line.ok ? "check" : line.icon || "error"}</span>${esc(line.text)}</li>`).join("")}</ul></div></div>`;
    const dlRows = () => {
      if (!dlOn()) return "";
      if (state.dl.results) return [...state.dl.results].map(([key, row]) => dlServer(key) ? dlRow(dlServer(key), [{ ok: row.ok, text: dlResultLine(dlServer(key), row) }]) : "").join("");
      const seasons = dlPicking() ? dlPicked().map(seasonName).join(", ") : "";
      return dlChosen().map((server) => dlRow(server, [{ ok: true, text: dlOnServer(server) ? (seasons ? T("library.downloads.searchesSeasons", {seasons}) : T("library.downloads.searches")) : seasons ? T("library.downloads.addsSeasons", {seasons}) : T("library.downloads.adds") }])).join("");
    };
    const dlBody = () => {
      if (state.dl.results) return `<div class="cw-mw-box">${dlRows()}</div>`;
      if (state.titleLoading) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.checking")}</div>`;
      if (!state.dl.servers.length) return `<div class="cw-mw-eps-state">${esc(dlNoServer())}</div>`;
      const rows = state.dl.servers.map((server) => {
        const key = dlKey(server);
        const info = dlInfo(server);
        const on = state.dl.selected.has(key);
        const uses = (server.uses || []).filter((use) => use !== "standard").map((use) => T(`connections.requests.uses.${server.kind}.${use}`));
        const sub = [...uses, info ? [info.text, info.problem].filter(Boolean).join(". ") : T("library.quickAdd.checking")].join(" · ");
        return `<button type="button" class="cw-mw-acc${on ? " on" : ""}" data-dl-server="${esc(key)}" role="switch" aria-checked="${on}"${info?.can ? "" : " disabled"}><span class="cw-mw-acc-logo">${logoHtml(server.kind)}</span><span class="cw-mw-acc-text"><b>${esc(dlName(server))}</b><small>${esc(sub)}</small></span>${info && !info.can ? "" : '<span class="cw-mw-switch" aria-hidden="true"></span>'}</button>`;
      }).join("");
      return `<div class="cw-mw-box is-accounts">${rows}</div>${dlSeasonsHtml()}${dlOptionsHtml()}`;
    };
    const dlSend = async () => {
      const targets = dlDue();
      const servers = targets.map((server) => {
        const key = dlKey(server);
        const seasons = dlPicking() ? { seasons: dlPicked() } : {};
        if (dlOnServer(server)) return { server: key, op: "search", ...seasons };
        const chosen = dlOptionsServer() === server && state.dl.optionsOpen ? state.dl.options.get(key)?.chosen : null;
        return { server: key, op: "add", ...seasons, ...(chosen ? { options: chosen } : {}) };
      });
      const item = state.selectedItem;
      const type = isShow() ? "show" : "movie";
      const accounts = targets.map((server) => ({ provider: String(server.kind).toUpperCase(), instance: server.instance }));
      const profile = viewerProfile() ? `?user_profile=${encodeURIComponent(viewerProfile())}` : "";
      const data = await runOnce(`/api/requests/add${profile}`, { media_type: type, tmdb: item.tmdb, title: item.title || "", year: item.year || null, servers }, { op: "download", title: item.title || "", accounts }, state.dl);
      const found = new Map((data?.results || []).map((row) => [providerKey(row), row]));
      const results = new Map(state.dl.results || []);
      accounts.forEach((ref) => results.set(providerKey(ref), found.get(providerKey(ref)) || { ...ref, ok: false, reason: "unconfirmed" }));
      state.dl.results = results;
      window.dispatchEvent(new CustomEvent("cw:downloads-changed", { detail: { type, tmdb: String(item.tmdb) } }));
      void window.CW?.ItemActions?.followSearch?.(data?.results, { title: item.title || "", type, tmdb: item.tmdb });
    };
    const dlSummary = () => T("library.downloads.sent", {count: [...state.dl.results.values()].filter((row) => row.ok).length});
    const dlActivate = (target) => {
      const server = target.closest("[data-dl-server]");
      const mode = target.closest("[data-dl-mode]");
      const season = target.closest("[data-dl-season]");
      const seasons = target.closest("[data-dl-seasons]");
      const tag = target.closest("[data-dl-tag]");
      const chosen = dlOptionsServer() ? state.dl.options.get(dlKey(dlOptionsServer()))?.chosen : null;
      if (target.closest("[data-dl-toggle]")) {
        state.dl.on = !dlOn();
        state.removing = false;
        state.redating = false;
        if (state.dl.on && !state.dl.status.size) void dlLoad();
      } else if (server) {
        const key = server.getAttribute("data-dl-server") || "";
        state.dl.touched = true;
        if (state.dl.selected.has(key)) state.dl.selected.delete(key); else state.dl.selected.add(key);
        if (dlPicking()) void dlLoadSeasons();
        if (state.dl.optionsOpen && dlOptionsServer()) void dlLoadOptions(dlOptionsServer());
      } else if (mode) {
        state.dl.mode = mode.getAttribute("data-dl-mode") === "pick" ? "pick" : "default";
        if (dlPicking()) void dlLoadSeasons();
      } else if (season) {
        const number = Number(season.getAttribute("data-dl-season"));
        if (state.dl.picked.has(number)) state.dl.picked.delete(number); else state.dl.picked.add(number);
      } else if (seasons) {
        state.dl.picked = seasons.getAttribute("data-dl-seasons") === "all" ? new Set((dlSeasonRows()?.rows || []).filter((row) => row.number > 0 && !dlSeasonDone(row)).map((row) => row.number)) : new Set();
      } else if (target.closest("[data-dl-options]")) {
        state.dl.optionsOpen = !state.dl.optionsOpen;
        if (state.dl.optionsOpen && dlOptionsServer()) void dlLoadOptions(dlOptionsServer());
      } else if (tag && chosen) {
        const id = Number(tag.getAttribute("data-dl-tag"));
        chosen.tags = chosen.tags.includes(id) ? chosen.tags.filter((value) => value !== id) : [...chosen.tags, id];
      } else if (target.closest("[data-dl-search]") && chosen) {
        chosen.search = !chosen.search;
      } else {
        return false;
      }
      state.status = "";
      state.statusTone = "";
      render();
      return true;
    };

    const jobRunning = () => state.saving && [state.job, state.dl.job].some((job) => job?.state === "running");
    const followJob = async (job, read = getJob, place = state) => {
      place.job = job;
      render();
      let misses = 0;
      while (job.state === "running") {
        await wait(state.closed ? JOB_AWAY_MS : JOB_POLL_MS);
        try {
          const data = await read(jobPath(job.id, state.closed ? "" : "follow"));
          if (data?.job) job = data.job;
          misses = 0;
        } catch (err) {
          if (Number(err?.status) === 404 || ++misses >= JOB_MISSES) {
            job = { ...job, state: "lost" };
            break;
          }
          continue;
        }
        place.job = job;
        render();
      }
      place.job = job;
      if (state.closed && job.state !== "lost") await getJob(jobPath(job.id, "away")).catch(() => null);
      refreshBell();
      return job;
    };
    const runOnce = async (url, body, meta, place = state) => {
      const started = await postOnce(url, { ...body, background: { ...meta, href: jobHref() } });
      if (!started?.job) return started;
      const job = await followJob(started.job, getJob, place);
      const result = job.result;
      if (job.state === "lost" || !result || typeof result !== "object" || Number(job.status) >= 500 || result.error === "still_saving") return null;
      return { ...result, ok: Number(job.status) < 400 && result.ok !== false };
    };
    const rxRun = async (url, body, meta) => {
      const fetchJSON = state.rx.ctx.fetchJSON;
      let started;
      try {
        started = await fetchJSON(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ ...body, background: { ...meta, href: jobHref() } }) });
      } catch (err) {
        throw Object.assign(err instanceof Error ? err : new Error(String(err || "")), { started: false });
      }
      if (!started?.job) return started;
      const job = await followJob(started.job, (path) => fetchJSON(path));
      if (job.state === "lost") throw Object.assign(new Error(T("library.quickAdd.job.lost")), { status: 0, lost: true, started: true });
      if (job.state === "failed") throw Object.assign(new Error(job.error || ""), { status: Number(job.status) || 500, started: true });
      return job.result || {};
    };
    const jobName = (acc) => {
      if (rowsMode()) {
        const row = state.rx.providers.find((item) => providerKey(item) === acc.key);
        return row ? rxName(row) : acc.label || acc.provider;
      }
      if (listMode()) return plPlace() || acc.label || acc.provider;
      return dlName(dlServer(acc.key)) || accName(acc) || acc.label || acc.provider;
    };
    const jobAccounts = () => [state.job, state.dl.job].flatMap((job) => (job?.accounts || []).map((acc) => ({ ...acc, job: job.id })));
    const jobLine = (acc) => {
      if (acc.state === "running") {
        const done = Number(acc.done) || 0, total = Number(acc.total) || 0;
        if (acc.phase === "check") return T("library.quickAdd.job.checking");
        if (acc.phase === "remove") return done > 0 && done < total ? T("library.quickAdd.job.removed", {done, total}) : T("library.quickAdd.job.removing", {count: total});
        if (acc.phase === "confirm") return T("library.quickAdd.job.confirming");
        return total > 0 ? T("library.quickAdd.job.sent", {done, total}) : T("library.quickAdd.job.working");
      }
      return T(`library.quickAdd.job.${["done", "issues", "failed"].includes(acc.state) ? acc.state : "waiting"}`);
    };
    const jobShare = (acc) => {
      if (["done", "issues", "failed"].includes(acc.state)) return 1;
      if (acc.state !== "running") return 0;
      const total = Number(acc.total) || 0, done = Math.min(Number(acc.done) || 0, total);
      if (acc.phase === "check") return 0.1;
      if (acc.phase === "remove") return 0.2 + (total ? 0.6 * done / total : 0);
      if (acc.phase === "confirm") return 0.85;
      return total ? done / total : null;
    };
    const jobPeaks = new Map();
    const jobBody = () => {
      const rows = jobAccounts().map((acc) => {
        const peak = `${acc.job || ""}:${acc.key || acc.provider}`;
        const raw = jobShare(acc);
        const share = raw == null ? null : Math.max(raw, jobPeaks.get(peak) || 0);
        if (share != null) jobPeaks.set(peak, share);
        const width = share == null ? 30 : Math.round(share * 100);
        return `<div class="cw-mw-sum cw-mw-job-row"><span class="cw-mw-acc-logo">${logoHtml(acc.provider)}</span><div class="cw-mw-job-main"><div class="cw-mw-job-head"><b>${esc(jobName(acc))}</b><span class="cw-mw-job is-${esc(acc.state)}"><span class="material-symbols-rounded" aria-hidden="true">${JOB_ICONS[acc.state] || "schedule"}</span>${esc(jobLine(acc))}</span></div><span class="cw-mw-job-bar is-${esc(acc.state)}${share == null ? " is-busy" : ""}" aria-hidden="true"><i style="width:${width}%"></i></span></div></div>`;
      }).join("");
      return `<div class="cw-mw-box">${rows}</div><p class="cw-mw-muted">${TH("library.quickAdd.job.leave")}</p>`;
    };
    const jobStatus = () => {
      const accounts = jobAccounts();
      return T("library.quickAdd.job.count", {done: accounts.filter((acc) => ["done", "issues", "failed"].includes(acc.state)).length, total: accounts.length});
    };
    const rxTargets = (rows) => rows.map((row) => ({ provider: row.provider, instance: row.instance || "default" }));
    const rxCopySubmit = async () => {
      const rx = state.rx;
      const chosen = rxChosen();
      if (!chosen.length || state.saving) return;
      state.saving = true;
      render();
      const kind = rxKind();
      const rv = rx.review;
      const total = rxRows().length;
      const picks = new Map();
      const accounts = chosen.map((row) => {
        const target = { provider: row.provider, instance: row.instance || "default" };
        const acc = rv.accounts.get(providerKey(row));
        if (!acc?.ok) return { ...target, error: acc?.error || "live_check_failed" };
        const picked = [...acc.picked].sort((a, b) => a - b);
        picks.set(providerKey(row), picked);
        const unpicked = [...acc.missing].filter((index) => rvTickable(acc, index) && !acc.picked.has(index));
        const ignoredLeft = unpicked.filter((index) => acc.ignored.has(index)).length;
        const leftOut = unpicked.filter((index) => !acc.duplicates[index] && !acc.ignored.has(index)).length;
        const reviewItems = acc.items || rv.items;
        return {
          ...target,
          left_out: leftOut,
          duplicates_left: unpicked.length - leftOut - ignoredLeft,
          ignored_left: ignoredLeft,
          not_sent: [...acc.missing].filter((index) => acc.blocked.has(index)).length,
          reviewed: total - acc.missing.size,
          items: picked.map((index) => (acc.cleaned[index] ? rvClean(reviewItems[index], acc.cleaned[index]) : reviewItems[index])),
        };
      });
      rv.sent = new Map();
      let data;
      try {
        data = await rxRun(rxScoped("/api/editor/send/copy"), { kind, accounts, plex_discover_fallback: kind === "history" && rx.discover === true, source: rx.ctx?.source === "hub" ? "hub" : "editor" },
          { op: "copy", feature: kind, count: total, accounts: rxTargets(chosen) });
        for (const row of Array.isArray(data?.results) ? data.results : []) {
          const picked = picks.get(providerKey(row)) || [];
          rv.sent.set(providerKey(row), new Set((Array.isArray(row.sent) ? row.sent : []).filter((index) => picked[index] != null).map((index) => rvRowKey(picked[index]))));
        }
      } catch (err) {
        const unsure = !!err?.lost || (!!err?.started && Number(err?.status) >= 500);
        if (unsure) for (const [key, picked] of picks) rv.sent.set(key, new Set(picked.map(rvRowKey)));
        const failed = String(err?.message || T("editor.sendModal.sendFailed"));
        data = { ok: false, results: accounts.map((acc) => acc.error
          ? { provider: acc.provider, instance: acc.instance, ok: false, error: acc.error }
          : unsure
            ? { provider: acc.provider, instance: acc.instance, ok: false, unconfirmed: acc.items.length, result: { confirmed: 0 } }
            : { provider: acc.provider, instance: acc.instance, ok: false, error: failed, result: { confirmed: 0 } }) };
      }
      window.dispatchEvent(new CustomEvent("cw:editor-send-complete", { detail: data }));
      if (data.ok) rx.ctx.clearSelection?.();
      rx.result = data;
      state.saving = false;
      setStatus(T(data.ok ? "editor.sendModal.sendComplete" : "editor.sendModal.sendIssues"), data.ok ? "success" : "error");
      await rx.ctx.loadState?.();
    };
    const rxSubmit = async () => {
      if (rxCopy()) return rxCopySubmit();
      if (state.rx.all) return evSubmit();
      const rx = state.rx;
      const targets = rxTargets(rxChosen());
      if (!targets.length || state.saving) return;
      state.saving = true;
      render();
      const kind = rxKind();
      try {
        const data = await rxRun(rxScoped("/api/editor/send"), { kind, operation: rx.op, providers: targets, items: rx.op === "add" ? rxItems() : rxRows().map(rx.ctx.rowToSendItem),
          plex_discover_fallback: kind === "history" && rx.op === "add" && rx.discover === true,
          ...(rx.op === "add" ? { source: rx.ctx?.source === "hub" ? "hub" : "editor" } : {}),
          ...(rx.op === "remove" ? { confirmed: true, preview_id: rx.previewId, ...rxRemovalScope() } : {}) },
          { op: rx.op === "remove" ? "remove" : "add", feature: kind, count: rxRows().length, accounts: targets });
        if (rx.op === "add" && !rx.ctx.preselect && !rx.ctx.onlyMissing) {
          try { localStorage.setItem(rxRemembered(), JSON.stringify([...rx.selected])); } catch {}
        }
        const parts = [`${Number(data.confirmed || 0)} ${T(rx.op === "remove" ? "editor.sendModal.removed" : "editor.sendModal.sent")}`];
        const queueSeconds = Math.max(0, ...(Array.isArray(data.results) ? data.results : []).map((row) => Number(row?.result?.queue_seconds) || 0));
        if (Number(data.queued || 0)) parts.push(T("editor.sendModal.queued", {count: Number(data.queued), time: queueTime(queueSeconds)}));
        if (Number(data.skipped || 0)) parts.push(T("editor.sendModal.nSkipped", {n: Number(data.skipped)}));
        if (Number(data.unresolved || 0)) parts.push(T("editor.sendModal.nUnresolved", {n: Number(data.unresolved)}));
        rx.ctx.setStatusSticky?.(parts.join(", "), 5000);
        window.dispatchEvent(new CustomEvent("cw:editor-send-complete", { detail: data }));
        if (data.ok !== false) rx.ctx.clearSelection?.();
        rx.result = data;
        state.saving = false;
        setStatus(data.ok === false ? T(rx.op === "remove" ? "editor.sendModal.removalIssues" : "editor.sendModal.sendIssues") : T(rx.op === "remove" ? "editor.sendModal.removalComplete" : "editor.sendModal.sendComplete"), data.ok === false ? "error" : "success");
        await rx.ctx.loadState?.();
      } catch (err) {
        state.saving = false;
        if (rx.op === "add" && kind === "history" && !(Number(err?.status) >= 400 && Number(err?.status) < 500)) {
          rx.result = { ok: false, results: [] };
          return setStatus(T("library.quickAdd.flow.notVerified"), "error");
        }
        setStatus(String(err?.message || T(rx.op === "remove" ? "editor.sendModal.removalFailed" : "editor.sendModal.sendFailed")), "error");
        if (rx.op === "remove" && !state.closed) {
          state.step = "where";
          void rxLoad();
        }
      }
    };

    const needsDetails = () => dated() || !!state.actions.rating || episodeChoice();
    const ratingRows = () => {
      if (!ratesEpisodes()) return [];
      const rows = pickedRows().map((row) => ({ season: row.season, episode: row.episode, rating: epScore(row.season, row.episode) }));
      return [...rows, ...[...state.seasonScores].map(([season, rating]) => ({ season, episode: null, rating }))];
    };
    const scoreGroups = (rows) => {
      const groups = new Map();
      rows.forEach((row) => groups.set(row.rating, [...(groups.get(row.rating) || []), row]));
      return [...groups].map(([value, list]) => `${codeList(list)} ${ratingLabel(value)}`).join(", ");
    };
    const pickedStep = () => listMode() ? "check" : dlSearch ? "download" : "what";
    const flowSteps = () => dlSearch ? ["search", "download"]
      : listMode() ? [...(state.canSearch ? ["search"] : []), "check"]
      : rowsMode() ? ["what", ...(!state.rx.all && rxSoleRemoval() ? [] : ["where"]), "check"]
      : state.redating ? [...(state.canSearch ? ["search"] : []), "what", "details", "when", "check"]
      : dlSolo() ? [...(state.canSearch ? ["search"] : []), "what", "download"]
      : [...(state.canSearch ? ["search"] : []), "what", ...(state.removing || needsDetails() ? ["details"] : []), ...((state.removing && rmOnlyOne()) || tracker ? [] : ["where"]), ...(dlOn() ? ["download"] : []), ...(tracker && !state.removing ? [] : ["check"])];
    const visibleSteps = () => flowSteps().filter((step) => step !== "search");
    const stepError = (step) => {
      if (step === "search") return state.selectedItem ? "" : T("library.quickAdd.selectItem");
      if (listMode()) return plError();
      if (rowsMode()) {
        if (step === "what") return state.rx.op ? "" : T("library.quickAdd.selectAction");
        if (state.rx.all) return state.ev.loading ? T("library.quickAdd.checking") : state.ev.error || (evChosen().length ? "" : T("library.quickAdd.selectProvider"));
        if (state.rx.loading) return T("library.quickAdd.checking");
        if (rxDates() && state.rx.when === "custom" && !state.rx.on) return T("library.quickAdd.chooseDate");
        if (rxDates() && state.rx.when === "custom" && futureAt(state.rx.on, state.rx.at)) return T("tracker.log.badDate");
        if (!rxChosen().length) return T("library.quickAdd.selectProvider");
        if (step === "check" && rxCopy() && !state.rx.result) {
          if (state.rx.review.loading || state.rx.review.stamp !== rvStamp()) return T("library.quickAdd.checking");
          if (![...state.rx.review.accounts.values()].some((acc) => acc.ok)) return T("library.quickAdd.review.checkFailed");
          if (![...state.rx.review.accounts.values()].some((acc) => acc.ok && acc.picked.size)) return T("library.quickAdd.review.nothingTicked");
        }
        return "";
      }
      if (state.redating) {
        if (step === "what") return "";
        if (state.redate.error) return state.redate.error;
        if (state.redate.loading || !state.redate.revision) return T("library.quickAdd.checking");
        if (!state.redate.picked.size) return T("library.quickAdd.pickEpisode");
        return step === "details" ? "" : redateDateError();
      }
      if (step === "what") {
        if (state.titleLoading) return T("library.quickAdd.checking");
        if (state.removing) return state.removeKind ? "" : T("library.quickAdd.selectAction");
        return selectedActionKeys().length || dlOn() ? "" : T("library.quickAdd.selectAction");
      }
      if (state.removing) {
        if (state.titleLoading) return T("library.quickAdd.checking");
        if (state.removeKind === "everything" && evState()) return evState();
        if (step === "details") return rmEntries().length ? "" : T("library.quickAdd.flow.pickRemove");
        if (step === "where" || step === "check") return rmChosen().length ? "" : T("library.quickAdd.selectProvider");
      }
      if (step === "download") return dlError();
      if (step === "details") {
        if ((state.mode === "rate" || direct) && state.titleLoading || sameWaiting()) return T("library.quickAdd.checking");
        if (dateError()) return dateError();
        if (pickError()) return pickError();
        if (usesSharedScore() && state.rating == null) return T("library.quickAdd.chooseRating");
        return "";
      }
      if (step === "where") {
        if (state.titleLoading) return T("library.quickAdd.checking");
        if (!selectedCompatibleTargets().length || untakenAction()) return T("library.quickAdd.selectProvider");
        if (pickingEpisodes() && state.listSource !== "tmdb") {
          const targets = selectedCompatibleTargets();
          if (targets.length !== 1 || providerKey(targets[0]) !== state.listSource) return T("library.quickAdd.listOnly", {name: sourceLabel()});
        }
        if (state.actions.rating && ratingScale().unavailable) return T("library.quickAdd.ratingUnavailable");
        if (state.actions.rating && !ratingScale().values.length) return T("library.quickAdd.noSharedShort");
        if (usesSharedScore() && !ratingScale().values.includes(Number(state.rating))) return T("library.quickAdd.chooseSupported");
        return "";
      }
      return validation();
    };
    const goStep = (direction) => {
      if (locked() || state.saving) return;
      const steps = flowSteps();
      const index = Math.max(0, steps.indexOf(state.step));
      if (direction > 0) {
        const err = stepError(state.step);
        if (err) return setStatus(err, "error");
      }
      const next = steps[Math.min(steps.length - 1, Math.max(0, index + direction))];
      if (next === "search" && !state.canSearch) return;
      if (rowsMode() && !state.rx.all && next === "where" && state.rx.loadedFor !== state.rx.op) void rxLoad();
      if (rowsMode() && state.rx.review.loading && next !== "check") Object.assign(state.rx.review, { gen: state.rx.review.gen + 1, loading: false, stamp: "" });
      state.step = next;
      state.status = "";
      state.statusTone = "";
      if (next === "download" && [...state.dl.status.values()].some((row) => row.state === "unavailable")) void dlLoad();
      render(next === "search");
      root.querySelector(".cw-mw-stage")?.scrollTo?.({top: 0});
      if (rowsMode() && rxCopy() && next === "check" && !state.rx.result && state.rx.review.stamp !== rvStamp()) void rxReview();
    };

    const stepTitle = (step) => {
      if (step === "what") return T("library.quickAdd.flow.whatTitle");
      if (state.redating && step === "details") return T("library.quickAdd.flow.episodesTitle");
      if (state.redating && step === "when") return T("library.quickAdd.flow.redateNewDate");
      if (rowsMode() && step === "where") return T(state.rx.op === "remove" ? "library.quickAdd.flow.removeWhereTitle" : "library.quickAdd.flow.whereTitle");
      if (rowsMode() && step === "check" && state.rx.result) return T("library.quickAdd.flow.doneTitle");
      if (rowsMode() && step === "check" && rxCopy()) return T("library.quickAdd.review.title");
      if (state.removing && step === "details") return T("library.quickAdd.flow.removeWhatTitle");
      if (state.removing && step === "where") return T("library.quickAdd.flow.removeWhereTitle");
      if (step === "details") return episodeChoice() && pickingEpisodes() && !oneScore() ? T("library.quickAdd.flow.episodesTitle") : dated() ? T("library.quickAdd.flow.whenTitle") : T("library.quickAdd.flow.scoreTitle");
      if (step === "where") return T("library.quickAdd.flow.whereTitle");
      if (step === "download") return state.dl.results ? T("library.quickAdd.flow.doneTitle") : T("library.downloads.stepTitle");
      return T(state.finished && state.report ? "library.quickAdd.flow.doneTitle" : "library.quickAdd.flow.checkTitle");
    };

    const dateField = () => !dated() ? "" : `<div class="cw-mw-block"><div class="cw-mw-q-label">${TH(isShow() && pickingEpisodes() ? "library.quickAdd.flow.whenEpisodes" : "library.quickAdd.flow.whenOne")}</div>
      <div class="cw-mw-seg" role="radiogroup">
        <button type="button" class="${dateModeNow() === "today" ? "on" : ""}" data-date-mode="today" role="radio" aria-checked="${dateModeNow() === "today"}">${TH("library.quickAdd.today")}</button>
        <button type="button" class="${dateModeNow() === "release" ? "on" : ""}" data-date-mode="release" role="radio" aria-checked="${dateModeNow() === "release"}">${TH("library.quickAdd.releaseDate")}</button>
        <button type="button" class="${dateModeNow() === "custom" ? "on" : ""}" data-date-mode="custom" role="radio" aria-checked="${dateModeNow() === "custom"}">${TH("library.quickAdd.chooseDateBtn")}</button>
        ${pickingEpisodes() && !quickKind() ? `<button type="button" class="${dateModeNow() === "range" ? "on" : ""}" data-date-mode="range" role="radio" aria-checked="${dateModeNow() === "range"}">${TH("library.quickAdd.dateRange")}</button>` : ""}
        ${canUndated() ? `<button type="button" class="${dateModeNow() === "none" ? "on" : ""}" data-date-mode="none" role="radio" aria-checked="${dateModeNow() === "none"}">${TH("library.quickAdd.flow.noDate")}</button>` : ""}
        ${canSame() ? `<button type="button" class="${dateModeNow() === "same" ? "on" : ""}" data-date-mode="same" role="radio" aria-checked="${dateModeNow() === "same"}">${TH("library.quickAdd.flow.sameAsWatch")}</button>` : ""}
      </div>
      ${dateModeNow() === "same" ? `<select class="cw-mw-date" data-role="same-play" aria-label="${TH("library.quickAdd.flow.sameAsWatch")}">${datedPlays().map((play, index) => `<option value="${index}"${index === state.samePlay ? " selected" : ""}>${esc(playWhen(play))}</option>`).join("")}</select>` : ""}
      ${dateModeNow() === "custom" ? whenInputs("custom-date", "custom-time", state.watchedOn, state.watchedTime) : ""}
      ${dateModeNow() === "range" ? `<div class="cw-mw-range">
        <label><span>${TH("library.quickAdd.rangeFrom")}</span><input type="date" class="cw-mw-date" data-role="custom-date" value="${esc(state.watchedOn || "")}"></label>
        <label><span>${TH("library.quickAdd.rangeTo")}</span><input type="date" class="cw-mw-date" data-role="range-end" value="${esc(state.watchedUntil || "")}"></label>
      </div><p class="cw-mw-muted">${TH("library.quickAdd.rangeNote")}</p>` : ""}${state.actions.history && pickingEpisodes() ? `<p class="cw-mw-muted">${TH("library.quickAdd.flow.dateHint")}</p>` : ""}</div>`;

    const ratingField = () => !state.actions.rating ? "" : `<div class="cw-mw-block"><div class="cw-mw-q-label">${TH("library.quickAdd.flow.score")}</div>${ratingChoices(state.mode === "rate" && canRemove() && heldRefs("rating").length ? removeRatingIcon("data-remove-rating") : "")}${ratesEpisodes() && !oneScore() ? `<p class="cw-mw-muted">${TH("library.quickAdd.flow.scoreHint")}</p>` : ""}</div>`;

    const whenText = (mode = dateModeNow(), on = state.watchedOn, at = state.watchedTime) => {
      if (mode === "release") return T("library.quickAdd.flow.whenRelease");
      if (mode === "custom") return T("library.quickAdd.flow.whenDate", {date: niceWhen(on, at)});
      if (mode === "range") return T("library.quickAdd.flow.whenRange", {from: niceDate(state.watchedOn), to: niceDate(state.watchedUntil)});
      if (mode === "none") return T("library.quickAdd.flow.whenNone");
      if (mode === "same") return T("library.quickAdd.flow.whenDate", {date: playWhen(datedPlays()[state.samePlay])});
      return T("library.quickAdd.flow.whenToday");
    };
    const ownWhen = (target) => target.dated_write !== false ? whenText()
      : target.undated_write ? T("library.quickAdd.flow.whenNone")
      : dateModeNow() === "today" ? whenText() : T("library.quickAdd.flow.whenNow");
    const whenGroups = (rows) => {
      const groups = new Map();
      rows.forEach((row) => {
        const key = epKey(row.season, row.episode);
        const text = whenText(rowMode(row), epDateMode(key) ? state.epDates.get(key).on : state.watchedOn, epDateMode(key) ? state.epDates.get(key).at : state.watchedTime);
        groups.set(text, [...(groups.get(text) || []), row]);
      });
      return [...groups];
    };
    const codeList = (rows) => {
      const seasons = new Set(rows.map((row) => row.season));
      const codes = rows.map((row) => seasons.size > 1 ? epCode(row.season, row.episode) : `E${pad2(row.episode)}`);
      if (codes.length <= 1) return codes.join("");
      if (codes.length > 6) return T("library.quickAdd.flow.episodeCount", {count: codes.length});
      return `${codes.slice(0, -1).join(", ")} ${T("library.actions.and")} ${codes[codes.length - 1]}`;
    };
    const checkLines = (target) => {
      const lines = [];
      const ok = (text) => lines.push({ok: true, text});
      const skip = (text) => lines.push({ok: false, text});
      const ref = (source) => (state.held?.[source]?.present || []).find((row) => providerKey(row) === providerKey(target));
      const rewatches = target.rewatch_write && dateModeNow() !== "none";
      const perEpisode = isShow() && pickingEpisodes();
      if (state.actions.history && !canTake(target, "history")) {
        skip(T("library.quickAdd.flow.noHistory"));
      } else if (state.actions.history && !perEpisode && dateModeNow() === "none" && !target.undated_write) {
        skip(T("library.quickAdd.flow.noUndated"));
      } else if (state.actions.history) {
        if (perEpisode) {
          const rows = pickedRows();
          const seen = new Set(watchedEpisodes(state.held, target, rows).map((row) => epKey(row.season, row.episode)));
          const isSeen = (row) => seen.has(epKey(row.season, row.episode));
          const undated = (row) => rowMode(row) === "none";
          const again = rows.filter((row) => isSeen(row) && target.rewatch_write && !undated(row));
          const already = rows.filter((row) => isSeen(row) && !again.includes(row));
          const refused = rows.filter((row) => !isSeen(row) && undated(row) && !target.undated_write);
          const marked = rows.filter((row) => !already.includes(row) && !refused.includes(row));
          if (target.dated_write === false && marked.length) ok(T("library.quickAdd.flow.marksEpisodes", {what: codeList(marked), when: ownWhen(target)}));
          else whenGroups(marked).forEach(([when, list]) => ok(T("library.quickAdd.flow.marksEpisodes", {what: codeList(list), when})));
          if (again.length) ok(T("library.quickAdd.flow.rewatchFor", {what: codeList(again)}));
          if (already.length) skip(T("library.quickAdd.flow.alreadyWatchedThere", {what: codeList(already)}));
          if (refused.length) skip(refused.length === rows.length ? T("library.quickAdd.flow.noUndated") : T("library.quickAdd.flow.noUndatedFor", {what: codeList(refused)}));
        } else if (isShow()) {
          ok(T("library.quickAdd.flow.marksShow", {when: ownWhen(target)}));
        } else if (ref("synced") && !rewatches) {
          skip(T(target.rewatch_write ? "library.quickAdd.flow.alreadyWatchedNoDate" : "library.quickAdd.flow.alreadyWatchedIt"));
        } else {
          ok(T(ref("synced") ? "library.quickAdd.flow.addsRewatch" : "library.quickAdd.flow.marksIt", {when: ownWhen(target)}));
        }
      }
      if (state.actions.rating) {
        const types = target.ratings_types || {};
        if (!target.ratings_enabled) skip(T("library.quickAdd.flow.noRatings"));
        else if (ratesEpisodes()) {
          const rows = ratingRows();
          const eps = rows.filter((row) => row.episode != null);
          const seasons = rows.filter((row) => row.episode == null);
          if (eps.length && types.episode !== false) ok(T("library.quickAdd.flow.ratesList", {list: scoreGroups(eps)}));
          if (eps.length && types.episode === false) skip(T("library.quickAdd.flow.noEpisodeRatings"));
          for (const row of seasons) {
            if (types.season === false) skip(T("library.quickAdd.flow.noSeasonRatings"));
            else ok(T("library.quickAdd.flow.ratesSeason", {season: seasonName(row.season), score: ratingLabel(row.rating)}));
          }
        } else if (isShow() && types.show === false) skip(T("library.quickAdd.flow.noShowRatings"));
        else {
          ok(T(isShow() ? "library.quickAdd.flow.ratesShow" : "library.quickAdd.flow.ratesIt", {score: ratingLabel(state.rating)}));
          if (!isShow() && target.rating_marks_watched && !state.actions.history && !ref("synced")) ok(T("library.quickAdd.flow.ratingMarksWatched"));
        }
      }
      for (const [key, source, adds, already] of [["watchlist", "watchlist", "addsWatchlist", "alreadyWatchlist"], ["collection", "collection", "addsCollection", "alreadyCollection"]]) {
        if (!state.actions[key]) continue;
        if (key === "watchlist" && supportsAction(target, key) && offWatchlist(target)) skip(T("library.quickAdd.flow.watchedOffWatchlist"));
        else if (!supportsAction(target, key)) skip(T(`library.quickAdd.flow.${key === "watchlist" ? "noWatchlist" : "noCollection"}`));
        else if (ref(source)) skip(T(`library.quickAdd.flow.${already}`));
        else ok(T(`library.quickAdd.flow.${adds}`));
      }
      return lines;
    };
    const reportBody = () => `<div class="cw-mw-box">${[...state.report].map(([key, row]) => {
      const failed = ACTIONS.filter(([name]) => row.outcome[name] === "failed").map(([, label]) => label);
      const saved = ACTIONS.filter(([name]) => row.outcome[name] === "saved").map(([, label]) => label);
      const lines = [
        ...(saved.length ? [{ok: true, text: T("library.quickAdd.flow.resultSaved", {what: saved.join(", ")})}] : []),
        ...(row.outcome.history === "unsure" ? [{ok: false, text: T("library.quickAdd.flow.resultUnsure")}] : []),
        ...(row.outcome.watchlist === "watched" ? [{ok: false, text: T("library.quickAdd.flow.watchedOffWatchlist")}] : []),
        ...(failed.length ? [{ok: false, text: T("library.quickAdd.flow.resultFailed", {what: failed.join(", ")})}] : []),
      ];
      return `<div class="cw-mw-sum" data-result="${esc(key)}"><span class="cw-mw-acc-logo">${logoHtml(row.ref.provider)}</span><div class="cw-mw-sum-text"><b>${esc(accName(row.ref))}</b><ul>${lines.map((line) => `<li class="${line.ok ? "" : "skip"}"><span class="material-symbols-rounded" aria-hidden="true">${line.ok ? "check" : "error"}</span>${esc(line.text)}</li>`).join("")}</ul></div></div>`;
    }).join("")}${dlRows()}</div>`;
    const checkBody = () => {
      if (state.report) return reportBody();
      const targets = selectedCompatibleTargets();
      const rows = targets.map((target) => {
        const instance = String(target.instance || "default");
        const account = instance === "default" ? "" : target.instance_label || instance;
        const lines = checkLines(target);
        return `<div class="cw-mw-sum">
          <span class="cw-mw-acc-logo">${logoHtml(target.provider)}</span>
          <div class="cw-mw-sum-text"><b>${esc(target.label || target.provider)}${account ? ` <small>${esc(account)}</small>` : ""}</b>
            <ul>${lines.map((line) => `<li class="${line.ok ? "" : "skip"}"><span class="material-symbols-rounded" aria-hidden="true">${line.ok ? "check" : "remove"}</span>${esc(line.text)}</li>`).join("")}</ul>
          </div>
        </div>`;
      }).join("");
      return `<div class="cw-mw-box">${rows}${dlRows()}</div>`;
    };

    const quickKind = () => tracker && ["rate", "watch"].includes(props?.quick) && !state.full && !state.removing && !state.redating && state.selectedItem ? props.quick : "";
    const trackerName = () => state.providers[0]?.display || state.providers[0]?.label || "CrossWatch";
    const nowIso = () => new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
    const dayStamp = (day) => {
      const noon = Date.parse(`${day}T12:00:00Z`);
      return new Date(Math.min(noon, Date.now())).toISOString().replace(/\.\d{3}Z$/, "Z");
    };

    const canRedate = () => !!tracker && isShow() && heldEpisodes("history").length > 0;
    const redateMode = () => ["today", "release", "custom", "range"].includes(state.dateMode) && !(state.dateMode === "range" && state.redate.picked.size < 2) ? state.dateMode : "today";
    const redateRows = () => {
      const rows = new Map();
      for (const play of state.redate.plays) {
        const season = Number(play.season), episode = Number(play.episode);
        const key = epKey(season, episode);
        const row = rows.get(key) || { season, episode, epochs: [] };
        const epoch = Date.parse(play.date);
        if (Number.isFinite(epoch)) row.epochs.push(epoch);
        rows.set(key, row);
      }
      return [...rows.values()].map((row) => ({ ...row, latest: Math.max(0, ...row.epochs) })).sort((a, b) => a.season - b.season || a.episode - b.episode);
    };
    const redatePicked = () => redateRows().filter((row) => state.redate.picked.has(epKey(row.season, row.episode)));
    const loadRedate = async () => {
      const r = state.redate;
      if (r.loading || r.revision) return;
      r.loading = true;
      r.error = "";
      render();
      try {
        const data = await fjson(`/api/tracker/watch-editor?provider_instance=${encodeURIComponent(tracker.instance)}&tmdb=${encodeURIComponent(tmdbKey())}`);
        r.plays = Array.isArray(data.plays) ? data.plays : [];
        r.revision = String(data.revision || "");
      } catch (err) {
        r.error = String(err?.message || T("library.quickAdd.notLoaded"));
      }
      r.loading = false;
      render();
    };
    const redateDateError = () => {
      const mode = redateMode();
      const today = todayLocal();
      if (mode === "custom") return !state.watchedOn ? T("library.quickAdd.chooseDate") : state.watchedOn > today || futureAt(state.watchedOn, state.watchedTime) ? T("tracker.log.badDate") : "";
      if (mode === "range") {
        if (!state.watchedOn || !state.watchedUntil) return T("library.quickAdd.chooseDate");
        if (state.watchedUntil < state.watchedOn) return T("library.quickAdd.rangeOrder");
        return state.watchedUntil > today ? T("tracker.log.badRange") : "";
      }
      return "";
    };
    const redateDetails = () => {
      const r = state.redate;
      if (r.error) return `<div class="cw-mw-eps-state">${esc(r.error)}</div>`;
      if (r.loading || !r.revision) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.checking")}</div>`;
      const rows = redateRows();
      if (!rows.length) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.flow.noPlays")}</div>`;
      const all = rows.every((row) => r.picked.has(epKey(row.season, row.episode)));
      return `<div class="cw-mw-links"><span class="cw-mw-grow"></span><button type="button" class="cw-mw-link" data-redate-all>${TH(all ? "library.quickAdd.clear" : "library.quickAdd.selectAll")}</button></div>
        <div class="cw-mw-box">${rows.map((row) => {
          const key = epKey(row.season, row.episode);
          const on = r.picked.has(key);
          const when = row.latest ? playWhen({ epoch: row.latest / 1000 }) : T("library.quickAdd.flow.noDate");
          const more = row.epochs.length > 1 ? ` · ${T("profile.media.count.play", {count: row.epochs.length})}` : "";
          return `<button type="button" class="cw-mw-rm${on ? " on" : ""}" data-redate-ep="${key}" aria-pressed="${on}">${box(on)}<span class="cw-mw-rm-text"><b>${esc(epCode(row.season, row.episode))}</b><small>${esc(when + more)}</small></span></button>`;
        }).join("")}</div>`;
    };
    const redateWhen = () => {
      const mode = redateMode();
      const option = (name, label) => `<button type="button" class="${mode === name ? "on" : ""}" data-date-mode="${name}" role="radio" aria-checked="${mode === name}">${TH(label)}</button>`;
      const scope = (name, label) => `<button type="button" class="${state.redate.scope === name ? "on" : ""}" data-redate-scope="${name}" role="radio" aria-checked="${state.redate.scope === name}">${TH(label)}</button>`;
      const several = redatePicked().some((row) => row.epochs.length > 1);
      return `<div class="cw-mw-block"><div class="cw-mw-seg" role="radiogroup">${option("today", "library.quickAdd.today")}${option("release", "library.quickAdd.releaseDate")}${option("custom", "library.quickAdd.chooseDateBtn")}${state.redate.picked.size > 1 ? option("range", "library.quickAdd.dateRange") : ""}</div>
        ${mode === "custom" ? whenInputs("custom-date", "custom-time", state.watchedOn, state.watchedTime, "", todayLocal()) : ""}
        ${mode === "range" ? `<div class="cw-mw-range"><label><span>${TH("library.quickAdd.rangeFrom")}</span><input type="date" class="cw-mw-date" data-role="custom-date" max="${todayLocal()}" value="${esc(state.watchedOn || "")}"></label><label><span>${TH("library.quickAdd.rangeTo")}</span><input type="date" class="cw-mw-date" data-role="range-end" max="${todayLocal()}" value="${esc(state.watchedUntil || "")}"></label></div><p class="cw-mw-muted">${TH("library.quickAdd.rangeNote")}</p>` : ""}</div>
        ${several ? `<div class="cw-mw-block"><div class="cw-mw-q-label">${TH("tracker.watchEditor.forRewatches")}</div><div class="cw-mw-seg" role="radiogroup">${scope("latest", "tracker.watchEditor.latestOnly")}${scope("all", "tracker.watchEditor.allWatches")}</div>${state.redate.scope === "all" ? `<p class="cw-mw-muted">${TH("tracker.watchEditor.datesShift")}</p>` : ""}</div>` : ""}`;
    };
    const redateCheck = () => {
      const rows = redatePicked();
      const all = state.redate.scope === "all" && rows.some((row) => row.epochs.length > 1);
      const line = T(all ? "library.quickAdd.flow.redateAll" : "library.quickAdd.flow.redateLatest", {what: codeList(rows), when: whenText(redateMode())});
      return `<div class="cw-mw-box"><div class="cw-mw-sum"><span class="cw-mw-acc-logo">${logoHtml("CROSSWATCH")}</span><div class="cw-mw-sum-text"><b>${esc(trackerName())}</b><ul><li><span class="material-symbols-rounded" aria-hidden="true">edit_calendar</span>${esc(line)}</li></ul></div></div></div>`;
    };
    const redateStamps = async (rows) => {
      const mode = redateMode();
      if (mode === "today") {
        const now = nowIso();
        return rows.map((row) => ({ season: row.season, episode: row.episode, watched_at: now }));
      }
      if (mode === "custom") return rows.map((row) => ({ season: row.season, episode: row.episode, watched_at: exactStamp(state.watchedOn, state.watchedTime) || dayStamp(state.watchedOn) }));
      if (mode === "range") {
        const begin = Date.parse(`${state.watchedOn}T12:00:00Z`), end = Math.min(Date.parse(`${state.watchedUntil}T12:00:00Z`), Date.now());
        return rows.map((row, index) => ({ season: row.season, episode: row.episode, watched_at: new Date(Math.min(begin + (end - begin) * index / Math.max(1, rows.length - 1), Date.now())).toISOString().replace(/\.\d{3}Z$/, "Z") }));
      }
      const base = `tmdb|${tmdbKey()}`;
      for (const season of new Set(rows.map((row) => row.season))) {
        if (Array.isArray(state.seasonEps.get(`${base}|${season}`)?.episodes)) continue;
        const data = await fjson(`/api/manual/episodes?tmdb=${encodeURIComponent(tmdbKey())}&source=tmdb&season=${encodeURIComponent(season)}`);
        state.seasonEps.set(`${base}|${season}`, { episodes: Array.isArray(data.episodes) ? data.episodes : [] });
      }
      return rows.map((row) => {
        const air = String((state.seasonEps.get(`${base}|${row.season}`)?.episodes || []).find((ep) => Number(ep.episode) === row.episode)?.air_date || "").slice(0, 10);
        if (!/^\d{4}-\d{2}-\d{2}$/.test(air)) throw new Error(`${epCode(row.season, row.episode)}: ${T("tracker.log.noRelease")}`);
        if (air > todayLocal()) throw new Error(`${epCode(row.season, row.episode)}: ${T("tracker.log.futureRelease")}`);
        return { season: row.season, episode: row.episode, watched_at: dayStamp(air) };
      });
    };
    const submitRedate = async () => {
      const rows = redatePicked();
      if (!rows.length || state.saving || state.finished) return;
      state.saving = true;
      render();
      try {
        const episodes = await redateStamps(rows);
        const res = await fetch("/api/tracker/history/bulk", {
          method: "POST",
          cache: "no-store",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            provider_instance: tracker.instance,
            show: { type: "show", title: state.selectedItem?.title || "", year: state.selectedItem?.year || "", ids: { tmdb: tmdbKey() } },
            revision: state.redate.revision,
            action: "dates",
            scope: state.redate.scope,
            episodes,
          }),
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data?.ok === false) {
          const code = String(data?.error || "");
          throw new Error(code === "changed_since" ? T("tracker.watchEditor.changedWhileOpen") : code === "duplicate_watch_times" ? T("tracker.watchEditor.timeTaken") : code === "invalid_date" ? T("tracker.log.badDate") : code || T("library.quickAdd.notSaved"));
        }
        state.saving = false;
        state.finished = true;
        window.dispatchEvent(new CustomEvent("cw:manual-watched-saved", { detail: { ok: true, title: state.selectedItem?.title || "", results: [{ provider: "CROSSWATCH", instance: tracker.instance, changes: data.batch ? [data.batch] : [] }] } }));
        try { await props?.onSaved?.(); } catch {}
        setStatus(T("library.quickAdd.savedTo", {count: 1}), "success");
        window.setTimeout(() => { if (root.isConnected !== false) closeModal(); }, 520);
      } catch (err) {
        state.saving = false;
        setStatus(String(err?.message || T("library.quickAdd.notSaved")), "error");
      }
    };

    const loadCommunity = async () => {
      if (state.community || !tmdbKey()) return;
      state.community = { loading: true };
      try {
        const data = await fjson("/api/metadata/resolve", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ entity: isShow() ? "show" : "movie", ids: { tmdb: tmdbKey() } }) });
        const meta = data.result || {};
        const votes = Number(meta.vote_count);
        const score = Number(meta.detail?.vote_average ?? Number(meta.score) / 10);
        state.community = Number.isFinite(score) && score >= 0 && score <= 10 && votes > 0 ? { score, votes } : { none: votes === 0 ? "votes" : "unavailable" };
      } catch {
        state.community = { none: "unavailable" };
      }
      if (quickKind() === "rate") render();
    };
    const communityHtml = () => {
      const c = state.community;
      if (!c || c.loading || contextSeason() != null) return "";
      if (c.none) return `<p class="cw-mw-muted">${TH(c.none === "votes" ? "tracker.rate.noVotes" : "tracker.rate.communityUnavailable")}</p>`;
      const score = c.score.toLocaleString(I18N()?.locale, { minimumFractionDigits: 1, maximumFractionDigits: 1 });
      return `<div class="cw-mw-community"><div class="cw-mw-community-ring" style="--mw-community:${(c.score * 10).toFixed(1)}%" aria-hidden="true"><b>${esc(score)}</b><small>/ 10</small></div><span>${TH("tracker.rate.community", {score, count: c.votes})}</span></div>`;
    };
    const quickRateBody = () => `${ratingChoices(heldRefs("rating").length ? removeRatingIcon("data-quick-unrate") : "")}${communityHtml()}`;

    const unlistable = () => !!tracker?.watchlistKey && !!state.actions.history && (heldPart("watchlist")?.present || []).length > 0;
    const ensureQuickPick = () => {
      if (quickKind() !== "watch" || !isShow()) return;
      const first = pickedRows()[0];
      if (first) {
        const air = (seasonState(first.season)?.episodes || []).find((row) => Number(row.episode) === first.episode)?.air_date;
        if (air && !first.air_date) state.picked.set(epKey(first.season, first.episode), { ...first, air_date: air });
        return;
      }
      const season = activeSeasonNumber();
      const episodes = seasonState(season)?.episodes;
      if (!Array.isArray(episodes) || !episodes.length) return;
      const ep = episodes.find((row) => !seenEpisode(season, row.episode)) || episodes[0];
      state.picked.set(epKey(season, ep.episode), { season, episode: ep.episode, air_date: ep.air_date || "" });
    };
    const quickEpisodePick = () => {
      const list = listState();
      if (!list || list.loading) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.loadingEpisodes")}</div>`;
      if (list.error) return `<div class="cw-mw-eps-state">${esc(list.error)}</div>`;
      const seasons = (list.seasons || []).filter((row) => Number(row.episode_count) > 0);
      if (!seasons.length) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.noEpisodesList")}</div>`;
      const pick = pickedRows()[0] || null;
      const season = pick?.season ?? activeSeasonNumber();
      const watchedIn = (number) => (state.held?.synced?.episodes || []).filter((row) => Number(row.season) === Number(number) && (row.present || []).length).length;
      const episodes = seasonState(season)?.episodes;
      const seasonSelect = `<label class="cw-mw-field"><span>${TH("common.media.season")}</span><select class="cw-mw-date" data-quick-season>${seasons.map((row) => `<option value="${row.season}"${row.season === season ? " selected" : ""}>${esc(`${row.name || seasonName(row.season)} · ${T("profile.media.ofWatched", {watched: String(watchedIn(row.season)), total: String(row.episode_count)})}`)}</option>`).join("")}</select></label>`;
      const episodeSelect = Array.isArray(episodes)
        ? `<label class="cw-mw-field"><span>${TH("common.media.episode")}</span><select class="cw-mw-date" data-quick-episode>${episodes.map((ep) => `<option value="${ep.episode}"${pick && Number(ep.episode) === pick.episode ? " selected" : ""}>${esc([epCode(season, ep.episode), ep.name || ""].filter(Boolean).join(" · ") + (seenEpisode(season, ep.episode) ? ` · ${T("library.quickAdd.flow.watchedShort")}` : ""))}</option>`).join("")}</select></label>`
        : `<div class="cw-mw-eps-state">${TH("library.quickAdd.loadingSeason", {name: seasonName(season)})}</div>`;
      return `<div class="cw-mw-quick-pick">${seasonSelect}${episodeSelect}</div>`;
    };
    const quickSeenNote = () => {
      const pick = pickedRows()[0];
      if (isShow() && !pick) return "";
      const seen = isShow() ? seenEpisode(pick.season, pick.episode) : (heldPart("history")?.present || []).length > 0;
      return `<p class="cw-mw-muted">${esc(seen ? `${T("profile.media.watchedOnce")} · ${T("library.quickAdd.flow.addsRewatchShort")}` : T("profile.media.notWatchedYet"))}</p>`;
    };
    const quickWatchBody = () => `${isShow() ? quickEpisodePick() : ""}${quickSeenNote()}${dateField()}${unlistable() ? `<label class="cw-mw-check-line"><input type="checkbox" data-quick-unlist${state.unlist ? " checked" : ""}><span><b>${TH("tracker.detail.removeWatchlist")}</b></span></label>` : ""}${isShow() ? `<button type="button" class="cw-mw-link" data-quick-full><span class="material-symbols-rounded" aria-hidden="true">tune</span>${TH("tracker.ui.manageEpisodes")}</button>` : ""}`;
    const unlistAfterSave = async (data) => {
      if (!unlistable() || !state.unlist) return;
      try {
        const res = await fjson("/api/tracker/delete", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ feature: "watchlist", provider_instance: tracker.instance, keys: [tracker.watchlistKey] }) });
        const row = (data?.results || []).find((entry) => entry.provider === "CROSSWATCH" && String(entry.instance || "default") === tracker.instance);
        if (row && res.batch) row.changes = [...(row.changes || []), res.batch];
      } catch {}
    };

    const plRemoving = () => state.pl.ask?.op === "remove";
    const plToken = (item) => `tmdb:${String(item?.tmdb || "")}#${item?.type === "show" ? "show" : "movie"}`;
    const plHas = (item) => listMode() && !!item?.tmdb && (state.pl.info?.present || []).includes(plToken(item));
    const takesType = (type) => {
      const kinds = listMode() ? state.pl.info?.kinds : state.dl.kinds;
      return !Array.isArray(kinds) || kinds.includes(type === "show" ? "show" : "movie");
    };
    const plName = () => state.pl.info?.endpoint?.name || "";
    const plPlace = () => {
      const ep = state.pl.info?.endpoint || {};
      return PM?.placeLabel?.(ep.provider, ep.instance) || PM?.label?.(ep.provider) || ep.provider || "";
    };
    const plNames = (lists) => [...new Set((lists || []).map((ref) => ref.hidden ? T("playlists.quick.otherList") : ref.name).filter(Boolean))].join(", ");
    const plBlocked = () => {
      const info = state.pl.info;
      if (info?.blocked === "mirror") return T("playlists.quick.blockedMirror", {lists: plNames(info.mirrored_by)});
      if (info?.blocked === "missing") return T("playlists.quick.blockedMissing");
      if (info?.blocked === "not_ready") return T("playlists.quick.blockedNotReady");
      return info?.blocked ? T("playlists.quick.blockedReadOnly") : "";
    };
    const plError = () => {
      const info = state.pl.info;
      if (!info) return state.pl.error || T("library.quickAdd.checking");
      if (state.finished) return "";
      if (info.blocked) return plBlocked();
      const item = state.selectedItem;
      if (plRemoving()) return info.can_remove ? "" : T("playlists.quick.blockedReadOnly");
      if (!info.can_add) return T("playlists.quick.blockedReadOnly");
      return takesType(item?.type) ? "" : T(item?.type === "show" ? "playlists.quick.noShows" : "playlists.quick.noMovies");
    };
    const plNote = (note) => {
      const lists = plNames(note.lists);
      if (note.code === "also_removed") return T("playlists.quick.alsoRemoved", {lists});
      if (note.code === "comes_back") return T("playlists.quick.comesBack", {lists});
      return T("playlists.quick.alsoAdded", {lists});
    };
    const plCheck = () => {
      const info = state.pl.info;
      if (!info) return state.pl.error ? `<p class="cw-mw-muted">${esc(state.pl.error)}</p>` : `<div class="cw-mw-eps-state">${TH("library.quickAdd.checking")}</div>`;
      const ep = info.endpoint || {};
      const remove = plRemoving();
      const err = plError();
      const line = err
        ? `<li class="skip"><span class="material-symbols-rounded" aria-hidden="true">remove</span>${esc(err)}</li>`
        : remove
          ? `<li class="is-remove"><span class="material-symbols-rounded" aria-hidden="true">remove_circle</span>${TH("playlists.quick.removeLine")}</li>`
          : `<li><span class="material-symbols-rounded" aria-hidden="true">check</span>${TH("playlists.quick.addLine")}</li>`;
      const notes = err ? [] : (info.notes?.[remove ? "remove" : "add"] || []).map(plNote);
      if (!err && !remove && notes.length && (info.excluded || []).includes(plToken(state.selectedItem))) notes.push(T("playlists.quick.excluded"));
      if (!err && remove && info.remove_warning) notes.push(info.remove_warning);
      return `<div class="cw-mw-box"><div class="cw-mw-sum"><span class="cw-mw-acc-logo">${logoHtml(ep.provider)}</span><div class="cw-mw-sum-text"><b>${esc(ep.name || "")} <small>${esc(plPlace())}</small></b><ul>${line}</ul></div></div></div>${notes.map((note) => `<p class="cw-mw-muted">${esc(note)}</p>`).join("")}`;
    };
    const settleType = () => {
      const other = state.type === "show" ? "movie" : "show";
      if (takesType(state.type) || !takesType(other)) return;
      state.type = other;
      state.results = [];
      if (state.query.trim().length >= 2) queueSearch();
    };
    const plLoad = async () => {
      try {
        state.pl.info = await fjson(`/api/playlists/endpoints/${encodeURIComponent(state.pl.ask.endpoint)}/write-info`);
        state.pl.error = "";
        settleType();
      } catch {
        state.pl.error = T("playlists.quick.loadFailed");
      }
      render(state.step === "search");
    };
    const plMark = (item, present) => {
      const info = state.pl.info;
      if (!info || !item?.tmdb) return;
      const token = plToken(item);
      info.present = present ? [...new Set([...(info.present || []), token])] : (info.present || []).filter((value) => value !== token);
    };
    const PL_REASONS = { read_only: "playlists.quick.blockedReadOnly", plan: "playlists.quick.needsPlan", auth: "playlists.quick.reconnect", permission: "playlists.quick.needsAdmin", gone: "playlists.quick.gone" };
    const plSubmit = async () => {
      if (state.saving || state.finished) return;
      const err = plError();
      if (err) return setStatus(err, "error");
      const item = state.selectedItem || {};
      const op = plRemoving() ? "remove" : "add";
      state.saving = true;
      render();
      const ep = state.pl.info?.endpoint || {};
      const data = await runOnce(`/api/playlists/endpoints/${encodeURIComponent(state.pl.ask.endpoint)}/items/${op}`, { item: { tmdb: String(item.tmdb || ""), imdb: String(item.imdb || item.ids?.imdb || ""), type: item.type === "show" ? "show" : "movie", title: item.title || "", year: item.year || "" } },
        { op: op === "remove" ? "list_remove" : "list_add", title: item.title || "", list: plName(), accounts: ep.provider ? [{ provider: ep.provider, instance: ep.instance || "default" }] : [] });
      state.saving = false;
      if (!data) return setStatus(T("playlists.quick.failed"), "error");
      if (data.endpoint) window.dispatchEvent(new CustomEvent("cw:playlist-items-changed", { detail: { endpoint: state.pl.ask.endpoint, op, outcome: data.outcome || "", tmdb: String(item.tmdb || ""), type: item.type === "show" ? "show" : "movie" } }));
      if (!data.ok) {
        if (data.code === "blocked" || data.code === "wrong_type") {
          void plLoad();
          return setStatus(T("playlists.quick.failed"), "error");
        }
        if (data.code === "unavailable") return setStatus(T(PL_REASONS[data.reason] || "playlists.quick.failed", {provider: plPlace()}), "error");
        return setStatus(data.code === "not_taken" ? T(data.library_only && op === "add" ? "playlists.quick.notInLibrary" : "playlists.quick.notTaken", {provider: plPlace()}) : T("playlists.quick.failed"), "error");
      }
      if (data.outcome === "present" || data.outcome === "absent") {
        plMark(item, data.outcome === "present");
        return setStatus(T(data.outcome === "present" ? "playlists.quick.present" : "playlists.quick.absent"), "");
      }
      plMark(item, op === "add");
      state.finished = true;
      setStatus(T(op === "remove" ? "playlists.quick.removed" : "playlists.quick.added", {list: plName()}), "success");
      try { await props?.onSaved?.(data); } catch {}
      window.setTimeout(() => { if (!state.closed && root.isConnected !== false) closeModal(); }, 520);
    };

    const stepBody = (step) => {
      if (step === "search") return searchStep();
      if (listMode()) return plCheck();
      if (rowsMode()) return step === "what" ? `<div class="cw-mw-opts">${rxWhat()}</div>` : step === "where" ? rxWhere() : rxCheck();
      if (step === "what") return `<div class="cw-mw-opts">${optionCards()}${downloadCard()}${canRedate() ? `<button type="button" class="cw-mw-opt${state.redating ? " on" : ""}" data-redate-mode aria-pressed="${state.redating}"><span class="cw-mw-opt-icon"><span class="material-symbols-rounded" aria-hidden="true">edit_calendar</span></span><span class="cw-mw-opt-text"><b>${TH("tracker.watchEditor.changeDates")}</b><small>${TH("tracker.watchEditor.changeDatesHint")}</small></span><span class="cw-mw-opt-tick"><span class="material-symbols-rounded" aria-hidden="true">check</span></span></button>` : ""}${canRemove() ? `<button type="button" class="cw-mw-opt is-remove${state.removing ? " on" : ""}" data-remove-mode aria-pressed="${state.removing}"><span class="cw-mw-opt-icon"><span class="material-symbols-rounded" aria-hidden="true">delete</span></span><span class="cw-mw-opt-text"><b>${TH("library.quickAdd.flow.removeOption")}</b><small>${TH("library.quickAdd.flow.removeHint")}</small></span><span class="cw-mw-opt-tick"><span class="material-symbols-rounded" aria-hidden="true">check</span></span></button>` : ""}</div>`;
      if ((state.titleLoading || sameWaiting()) && (state.removing || step === "where" || (direct && step === "check"))) return `<div class="cw-mw-eps-state">${TH("library.quickAdd.checking")}</div>`;
      if (state.redating) return step === "details" ? redateDetails() : step === "when" ? redateWhen() : redateCheck();
      if (state.removing) return step === "details" ? removeDetails() : step === "where" ? removeWhere() : removeCheck();
      if (step === "details" && oneScore()) return `${dateField()}${ratingField()}`;
      if (step === "details") return `${episodeChoice() ? scopeSwitch() : ""}${dateField()}${ratingField()}${episodeChoice() ? episodesCard() : ""}`;
      if (step === "where") return accountRows();
      if (step === "download") return dlBody();
      return checkBody();
    };

    const footHint = (step) => {
      if (rowsMode() && step === "check" && rxCopy() && !state.rx.result && !state.rx.review.loading && state.rx.review.accounts.size && ![...state.rx.review.accounts.values()].some((acc) => acc.ok)) return T("library.quickAdd.review.checkFailed");
      if (rowsMode() && step === "check" && rxCopy() && !state.rx.result && !state.rx.review.loading) return T("library.quickAdd.review.ticked", {count: [...state.rx.review.accounts.values()].reduce((sum, acc) => sum + (acc.ok ? acc.picked.size : 0), 0)});
      if (rowsMode()) return step === "where" ? T("library.quickAdd.flow.accountCount", {count: state.rx.all ? evChosen().length : rxChosen().length}) : "";
      if (state.redating) return step === "details" ? T("library.quickAdd.selected", {count: state.redate.picked.size}) : "";
      if (state.removing && step !== "what") return T("library.quickAdd.flow.accountCount", {count: rmChosen().length ? new Set(rmChosen().map((entry) => providerKey(entry.ref))).size : 0});
      if (step === "details" && pickingEpisodes() && !oneScore()) return T("library.quickAdd.selected", {count: state.picked.size});
      if (step === "where") return T("library.quickAdd.flow.accountCount", {count: selectedCompatibleTargets().length});
      if (step === "download" && !state.dl.results) return T("library.downloads.serverCount", {count: dlChosen().length});
      return "";
    };

    const dlOnly = () => (direct || dlSearch) && dlSolo();
    const modeTitle = () => listMode() ? TH(plRemoving() ? "playlists.quick.removeTitle" : "playlists.quick.addTitle") : rowsMode() ? TH(state.rx.op === "remove" ? "editor.sendModal.removeRecords" : rxCopy() ? "library.quickAdd.flow.copyTitle" : "editor.sendModal.sendRows") : state.mode === "rate" ? TH("profile.media.rate") : dlOnly() ? TH("library.downloads.action") : direct && !managing && !state.removing ? TH(state.actions.history ? "profile.cards.addWatch" : "library.quickAdd.title") : state.mode === "manage" ? TH("library.quickAdd.flow.manageTitle") : TH("library.quickAdd.title");
    const modeSub = () => listMode() ? esc(plName()) : rowsMode() ? "" : state.mode === "rate" ? TH("library.quickAdd.ratingHint") : dlOnly() ? TH((state.selectedItem ? isShow() : state.type === "show") ? "library.downloads.hintShow" : "library.downloads.hintMovie") : state.removing ? TH("library.quickAdd.flow.removeHint") : direct && !managing ? TH(state.actions.history ? "library.quickAdd.historyHint" : "library.quickAdd.subtitle") : state.mode === "manage" ? TH("library.quickAdd.flow.manageHint") : TH("library.quickAdd.subtitle");
    const modeIcon = () => listMode() ? (plRemoving() ? "playlist_remove" : "playlist_add") : rowsMode() ? (state.rx.op === "remove" ? "delete" : "send") : state.mode === "rate" ? "star" : dlOnly() ? "download" : state.mode === "manage" && (!direct || managing || state.removing) ? "history" : "add_circle";

    const render = (focusQuery = false) => {
      if (state.closed) return;
      normalizeActions();
      ensureQuickPick();
      const quick = quickKind();
      const steps = flowSteps();
      if (!steps.includes(state.step)) state.step = state.selectedItem ? "what" : "search";
      if (!state.selectedItem) state.step = "search";
      const step = state.step;
      const shown = visibleSteps();
      const index = shown.indexOf(step);
      const prevStage = root.querySelector(".cw-mw-stage");
      const keep = prevStage && root.querySelector(".cw-mw")?.dataset.step === step
        ? {
          stage: prevStage.scrollTop,
          list: state.resetListScroll ? 0 : (root.querySelector(".cw-mw-eplist")?.scrollTop || 0),
          seasons: root.querySelector(".cw-mw-seasons")?.scrollLeft || 0,
        }
        : null;
      state.resetListScroll = false;
      const err = step === "search" ? "" : quick ? validation() : stepError(step);
      const first = quick || steps.indexOf(step) <= 0 || (step === "what" && !state.canSearch);
      const last = quick === "watch" || (step !== "search" && step === steps[steps.length - 1]);
      const rxDone = (rowsMode() && !!state.rx.result) || (!state.saving && !dlFailed() && ((!!state.report && !state.retry?.size) || (dlSolo() && !!state.dl.results)));
      const removingNow = state.removing || (rowsMode() && state.rx.op === "remove") || (listMode() && plRemoving());
      const primary = quick === "rate" ? `<button type="button" class="cw-btn" data-role="close">${TH("library.quickAdd.close")}</button>` : rxDone ? `<button type="button" class="cw-btn primary" data-role="close">${TH("library.quickAdd.flow.done")}</button>` : last
        ? `<button type="button" class="cw-btn primary${removingNow ? " danger" : ""}" data-role="send" ${err || state.saving || state.finished ? "disabled" : ""}${state.saving ? ' aria-busy="true"' : ""}>${state.saving ? `<span class="material-symbols-rounded cw-mw-spin" aria-hidden="true">progress_activity</span>${TH(removingNow ? "library.quickAdd.flow.removing" : rowsMode() && rxCopy() ? "library.quickAdd.flow.copying" : "library.quickAdd.sending")}` : quick === "watch" ? `<span class="material-symbols-rounded" aria-hidden="true">check</span>${TH("profile.media.watched")}` : esc(locked() && !state.finished ? T("library.quickAdd.flow.tryAgain") : removingNow ? T("library.quickAdd.flow.removeConfirm") : dlSolo() ? T("library.downloads.action") : T("library.quickAdd.flow.confirm"))}</button>`
        : step === "search" ? "" : `<button type="button" class="cw-btn primary" data-role="next">${TH("library.quickAdd.flow.next")}</button>`;
      root.innerHTML = `<div class="cw-mw cw-mw-compact cw-mw-flow" data-step="${step}">
        <header class="cw-tool-head">
          <span class="cw-tool-icon"><span class="material-symbols-rounded" aria-hidden="true">${modeIcon()}</span></span>
          <span class="cw-tool-titles"><h2>${modeTitle()}</h2>${modeSub() ? `<p>${modeSub()}</p>` : ""}</span>
          <button type="button" class="cw-tool-close" data-role="close" aria-label="${TH("library.quickAdd.close")}" title="${TH("library.quickAdd.close")}"><span class="material-symbols-rounded" aria-hidden="true">close</span></button>
        </header>
        <div class="cw-mw-body">
          <main class="cw-mw-main"><section class="cw-mw-stage"><div class="cw-mw-stage-shell">
            ${rowsMode() ? rxTitleBar() : state.selectedItem && step !== "search" ? titleBar() : ""}
            ${step === "search" || quick || listMode() ? "" : dlSearch ? `<div class="cw-mw-q"><h2>${esc(stepTitle(step))}</h2></div>` : `<div class="cw-mw-progress" aria-hidden="true">${shown.map((_, i) => `<i class="${i <= index ? "on" : ""}"></i>`).join("")}</div>
            <div class="cw-mw-q"><span>${TH("library.quickAdd.flow.stepOf", {n: index + 1, total: shown.length})}</span><h2>${esc(stepTitle(step))}</h2></div>`}
            <div class="cw-mw-form">${jobRunning() ? jobBody() : quick === "rate" ? quickRateBody() : quick === "watch" ? quickWatchBody() : stepBody(step)}</div>
          </div></section></main>
        </div>
        <footer class="cw-tool-foot">
          <div class="cw-tool-foot-start cw-mw-status ${jobRunning() ? "" : state.statusTone}">${esc(jobRunning() ? jobStatus() : state.status || footHint(step))}</div>
          <div class="cw-tool-foot-end">
            ${first || rxDone || locked() || state.saving ? "" : `<button type="button" class="cw-btn" data-role="prev">${TH("library.quickAdd.flow.back")}</button>`}
            ${primary}
          </div>
        </footer>
      </div>`;
      if (keep) {
        const stage = root.querySelector(".cw-mw-stage");
        const list = root.querySelector(".cw-mw-eplist");
        const seasons = root.querySelector(".cw-mw-seasons");
        if (stage) stage.scrollTop = keep.stage;
        if (list) list.scrollTop = keep.list;
        if (seasons) seasons.scrollLeft = keep.seasons;
      }
      if (focusQuery) {
        const q = root.querySelector("[data-role=query]");
        q?.focus?.({ preventScroll: true });
        try { q?.setSelectionRange?.(q.value.length, q.value.length); } catch {}
      }
      if (!rowsMode() && state.selectedItem && pickingEpisodes() && (step === "details" || quick === "watch")) void loadEpisodeData();
      if (quick === "rate" && !state.titleLoading) void loadCommunity();
      if (step === "search" && !state.query.trim()) void loadSuggestions(state.type);
      if (step === "search") syncPickNav();
    };

    const syncFooter = () => {
      const status = root.querySelector(".cw-mw-status");
      if (status) {
        status.className = `cw-tool-foot-start cw-mw-status ${jobRunning() ? "" : state.statusTone}`.trim();
        status.textContent = jobRunning() ? jobStatus() : state.status || footHint(state.step);
      }
    };

    const syncDates = () => {
      syncFooter();
      const plan = rangePlan();
      root.querySelectorAll("[data-ep-when]").forEach((chip) => {
        const key = chip.getAttribute("data-ep-when") || "";
        const [season, episode] = key.split(":").map(Number);
        const text = epDateLabel(key, state.picked.get(key)?.air_date || "", plan);
        const label = chip.querySelector("[data-ep-when-label]");
        if (label) label.textContent = text;
        chip.setAttribute("aria-label", `${T("library.quickAdd.flow.episodeDate", {code: epCode(season, episode)})}: ${text}`);
      });
      const send = root.querySelector("[data-role=send]");
      if (send) send.disabled = !!(validation() || state.saving);
    };

    const syncSearchDom = (focusQuery = false) => {
      if (state.selectedItem || !root.querySelector(".cw-mw-results")) return render(focusQuery);
      const results = root.querySelector(".cw-mw-results");
      const searchBtn = root.querySelector("[data-role=search]");
      if (results) results.innerHTML = resultsHtml();
      const suggest = root.querySelector(".cw-mw-suggest");
      if (suggest) suggest.innerHTML = state.query.trim() ? "" : suggestionsHtml();
      syncPickNav();
      if (searchBtn) {
        searchBtn.disabled = !!state.searching;
        searchBtn.setAttribute("aria-busy", state.searching ? "true" : "false");
      }
      syncFooter();
      if (focusQuery) {
        const q = root.querySelector("[data-role=query]");
        q?.focus?.({ preventScroll: true });
        try { q?.setSelectionRange?.(q.value.length, q.value.length); } catch {}
      }
    };

    let searchSeq = 0;
    const search = async () => {
      const q = state.query.trim();
      if (q.length < 2) {
        searchSeq += 1;
        state.results = [];
        state.searching = false;
        syncSearchDom(true);
        return;
      }
      const seq = ++searchSeq;
      state.searching = true;
      syncSearchDom(root.querySelector("[data-role=query]") === document.activeElement);
      try {
        const data = await fjson(`/api/metadata/search?q=${encodeURIComponent(q)}&typ=${encodeURIComponent(state.type)}&limit=12`);
        if (seq !== searchSeq || q !== state.query.trim()) return;
        if (data?.ok === false) throw new Error(data.error || T("library.quickAdd.searchFailed"));
        state.results = Array.isArray(data.results) ? data.results : [];
        await Promise.race([loadMarks(state.type, state.results), wait(MARKS_WAIT_MS)]);
        if (seq !== searchSeq) return;
        state.status = "";
        state.statusTone = "";
      } catch (err) {
        if (seq !== searchSeq) return;
        state.results = [];
        state.status = String(err?.message || T("library.quickAdd.searchFailed"));
        state.statusTone = "error";
      } finally {
        if (seq !== searchSeq) return;
        state.searching = false;
        syncSearchDom(false);
      }
    };

    let searchTimer = 0;
    const queueSearch = () => {
      window.clearTimeout(searchTimer);
      searchTimer = window.setTimeout(search, 260);
    };

    const episodeError = (code) => ({
      tmdb_unavailable: T("library.quickAdd.tmdbMissing"),
      episode_list_not_found: T("library.quickAdd.noList"),
      episode_list_not_available: T("library.quickAdd.cannotList"),
    }[code] || T("library.quickAdd.episodesFailed"));

    const loadEpisodeData = async () => {
      const tmdb = state.selectedItem?.tmdb;
      const source = state.listSource;
      const key = listKey();
      if (!tmdb) return;
      const base = `/api/manual/episodes?tmdb=${encodeURIComponent(tmdb)}&source=${encodeURIComponent(source)}`;
      if (!state.lists.has(key)) {
        state.lists.set(key, { loading: true });
        let next;
        try {
          const data = await fjson(base);
          if (data?.ok === false) throw new Error(data.error || "");
          next = { seasons: Array.isArray(data.seasons) ? data.seasons : [] };
          next.seasons.forEach((row) => {
            if (Array.isArray(row.episodes)) state.seasonEps.set(`${key}|${row.season}`, { episodes: row.episodes });
          });
        } catch (err) {
          next = { error: episodeError(String(err?.message || "")) };
        }
        state.lists.set(key, next);
        applySeasonPick();
        render();
        return;
      }
      if (!listState()?.seasons?.length) return;
      const season = activeSeasonNumber();
      state.activeSeason = season;
      const seasonKey = `${key}|${season}`;
      if (state.seasonEps.has(seasonKey)) return;
      state.seasonEps.set(seasonKey, { loading: true });
      let next;
      try {
        const data = await fjson(`${base}&season=${encodeURIComponent(season)}`);
        if (data?.ok === false) throw new Error(data.error || "");
        next = { episodes: Array.isArray(data.episodes) ? data.episodes : [] };
      } catch (err) {
        next = { error: episodeError(String(err?.message || "")) };
      }
      state.seasonEps.set(seasonKey, next);
      applySeasonPick();
      render();
    };

    const addExtra = () => {
      const season = Number.parseInt(state.extraSeason, 10);
      const episode = Number.parseInt(state.extraEpisode, 10);
      if (!(season >= 0) || !(episode >= 1)) {
        setStatus(T("library.quickAdd.enterNumbers"), "error");
        return;
      }
      state.picked.set(epKey(season, episode), { season, episode, air_date: "" });
      state.extraEpisode = "";
      state.status = "";
      state.statusTone = "";
      render();
      root.querySelector("[data-role=extra-episode]")?.focus?.({ preventScroll: true });
    };

    const sortProviders = (rows) => [...rows]
      .sort((a, b) => String(a.display || a.label || a.provider).localeCompare(String(b.display || b.label || b.provider), undefined, { sensitivity: "base", numeric: true }));

    const viewerProfile = () => window.CW?.ProfileViewAs?.id || (document.documentElement?.dataset?.cwPage === "profile" ? "" : window.CW?.OverviewProfile?.id) || "";

    const providersUrl = (item = null) => {
      const params = new URLSearchParams();
      if (viewerProfile()) params.set("user_profile", viewerProfile());
      if (item) {
        params.set("media_type", String(item.type || "movie"));
        params.set("tmdb", String(item.tmdb));
      }
      const query = params.toString();
      return `/api/manual/providers${query ? `?${query}` : ""}`;
    };

    const loadProviders = async () => {
      try {
        const data = await fjson(providersUrl());
        state.providers = sortProviders((Array.isArray(data.providers) ? data.providers : []).filter(allowedRow));
        state.bootId = data.boot_id || state.bootId;
        state.remembered = opened ? [] : loadRemembered();
        const allowed = new Set(state.providers.map(providerKey));
        const preset = askedAccounts.length ? askedAccounts : itemAccounts;
        state.selectedProviders = new Set((preset.length ? preset : state.remembered).filter((key) => allowed.has(key)));
        state.accountsTouched = state.accountsTouched || preset.length > 0 || !!props?.pickAccounts;
        normalizeActions();
      } catch (err) {
        state.providers = [];
        state.selectedProviders = new Set();
        if (!dlSearch) {
          state.status = String(err?.message || T("library.quickAdd.providersFailed"));
          state.statusTone = "error";
        }
      }
      if (!state.selectedItem && root.querySelector(".cw-mw-results")) {
        syncSearchDom(root.querySelector("[data-role=query]") === document.activeElement);
      } else {
        render();
      }
    };

    const requestBody = () => {
      const providers = selectedCompatibleTargets().map((item) => ({ provider: item.provider, instance: item.instance }));
      const canRewatch = state.actions.history && (!isShow() || pickingEpisodes());
      const picked = pickedForHeld();
      const rewatch = canRewatch
        ? watchedTargets(state.held, selectedCompatibleTargets(), picked).map((target) => (picked ? { target: providerKey(target), episodes: watchedEpisodes(state.held, target, picked) } : providerKey(target)))
        : [];
      return {
        request_id: newRequestId(),
        boot_id: state.bootId,
        item: state.selectedItem,
        date_mode: dated() ? dateModeNow() : "today",
        watched_on: dated() && ["custom", "range"].includes(dateModeNow()) ? state.watchedOn : null,
        watched_until: dated() && dateModeNow() === "range" ? state.watchedUntil : undefined,
        watched_at: dated() && dateModeNow() === "same" ? new Date(Number(datedPlays()[state.samePlay]?.epoch || 0) * 1000).toISOString().replace(/\.\d{3}Z$/, "Z") : dated() && dateModeNow() === "custom" ? exactStamp(state.watchedOn, state.watchedTime) || undefined : undefined,
        actions: {
          history: !!state.actions.history,
          watchlist: !!state.actions.watchlist,
          rating: !!state.actions.rating,
          collection: !!state.actions.collection,
        },
        rating: state.actions.rating && !ratesEpisodes() ? state.rating : null,
        ratings: ratesEpisodes() ? ratingRows() : undefined,
        providers,
        episodes: pickingEpisodes() && state.actions.history ? pickedRows().map((row) => {
          const key = epKey(row.season, row.episode);
          const mode = epDateMode(key);
          return { season: row.season, episode: row.episode, air_date: row.air_date || null, ...(mode ? { date_mode: mode, watched_on: mode === "custom" ? state.epDates.get(key).on : null, watched_at: mode === "custom" ? exactStamp(state.epDates.get(key).on, state.epDates.get(key).at) || undefined : undefined } : {}) };
        }) : undefined,
        episode_source: pickingEpisodes() && state.actions.history ? state.listSource : undefined,
        rewatch,
        user_profile: viewerProfile() || undefined,
      };
    };
    const retryBody = () => ({
      ...state.sentBody,
      retry: undefined,
      retry_age: undefined,
      request_id: newRequestId(),
      providers: [...state.retry].map(([key, actions]) => ({ ...state.report.get(key).ref, actions })),
    });
    const unverifiedRows = (body) => body.providers.map((ref) => ({
      provider: ref.provider,
      instance: ref.instance,
      outcome: Object.fromEntries(selectedActionKeys().filter((key) => !ref.actions || ref.actions.includes(key)).map((key) => [key, key === "history" ? "unsure" : "failed"])),
    }));
    const addReport = (rows) => {
      state.report = new Map(state.report || []);
      rows.forEach((row) => {
        const key = providerKey(row);
        const before = state.report.get(key)?.outcome || {};
        const outcome = { ...before, ...row.outcome };
        if (before.history && before.history !== "failed") outcome.history = before.history;
        state.report.set(key, { ref: { provider: row.provider, instance: row.instance || "default" }, outcome });
      });
      state.retry = new Map([...state.report].map(([key, row]) => [key, ACTIONS.map(([name]) => name).filter((name) => row.outcome[name] === "failed")]).filter(([, actions]) => actions.length));
      return [...state.report.values()].every((row) => Object.values(row.outcome).every((value) => value === "saved"));
    };
    const submit = async () => {
      if (listMode()) return plSubmit();
      if (rowsMode()) return rxSubmit();
      if (state.redating) return submitRedate();
      if (state.removing) return submitRemove();
      const downloading = dlOn() && dlDue().length > 0;
      const saves = selectedActionKeys().length > 0 && !(state.report && !state.retry?.size && !state.pending);
      if (state.saving || state.finished || (!saves && !downloading)) return;
      const err = validation();
      if (err) return setStatus(err, "error");
      state.saving = true;
      state.job = null;
      state.dl.job = null;
      const download = downloading ? dlSend() : null;
      if (!saves) {
        render();
        await download;
        state.saving = false;
        state.finished = !dlFailed();
        return setStatus(state.finished ? dlSummary() : T("library.quickAdd.flow.partlySaved"), state.finished ? "success" : "error");
      }
      const body = state.pending ? { ...state.pending, retry: true, retry_age: Math.max(0, (Date.now() - state.pendingSince) / 1000) } : state.retry ? retryBody() : requestBody();
      state.saving = true;
      render();
      const startedAt = Date.now();
      const data = await runOnce("/api/manual/watched", body, { op: "quick", title: state.selectedItem?.title || "", accounts: body.providers });
      await download;
      state.saving = false;
      if (!data) {
        if (!state.pending) {
          state.pending = body;
          state.pendingSince = startedAt;
        }
        return setStatus(T("library.quickAdd.flow.noAnswer"), "error");
      }
      const rows = data.error === "not_verified" ? unverifiedRows(body) : (Array.isArray(data.results) ? data.results : []).filter((row) => row.outcome);
      if (!data.ok && !rows.length) {
        const invalid = (data.results || []).filter((row) => row.rating?.error === "unsupported_rating");
        return setStatus(invalid.length ? T("library.quickAdd.ratingNotSaved", {names: invalid.map((row) => row.provider).join(", ")}) : String(data.error || T("library.quickAdd.notSaved")), "error");
      }
      state.pending = null;
      state.sentBody = body;
      const unaired = Array.isArray(data.skipped_unaired) ? data.skipped_unaired.length : 0;
      const reported = state.dl.results && data.ok && !rows.length ? body.providers.map((ref) => ({ ...ref, outcome: Object.fromEntries((ref.actions || selectedActionKeys()).map((key) => [key, "saved"])) })) : rows;
      const clean = data.ok && !state.report && !state.dl.results ? true : addReport(reported);
      if (clean && tracker) await unlistAfterSave(data);
      state.finished = clean && !dlFailed();
      if (state.mode !== "rate" && !direct) {
        if (state.accountsTouched && !opened) saveSelection();
        saveActionMemory(state.actions, state.dateMode);
      }
      if (clean && dlFailed()) setStatus(T("library.quickAdd.flow.partlySaved"), "error");
      else if (clean) setStatus(`${T("library.quickAdd.savedTo", {count: state.report?.size || body.providers.length})}${unaired ? ` ${T("library.quickAdd.flow.unairedSkipped", {count: unaired})}` : ""}${state.dl.results ? ` ${dlSummary()}` : ""}`, "success");
      else setStatus(T(state.retry.size ? "library.quickAdd.flow.partlySaved" : data.error === "not_verified" ? "library.quickAdd.flow.notVerified" : "library.quickAdd.flow.partlyDone"), "error");
      window.dispatchEvent(new CustomEvent("cw:manual-watched-saved", { detail: { ...data, title: state.selectedItem?.title || "" } }));
      try { await props?.onSaved?.(); } catch {}
      if (clean && !unaired && !state.dl.results) window.setTimeout(() => { if (!state.closed && root.isConnected !== false) closeModal(); }, 520);
    };

    const rvSearch = (input) => {
      Object.assign(state.rx.review, { query: input.value || "", page: 0 });
      const caret = input.selectionStart ?? state.rx.review.query.length;
      render();
      const box = root.querySelector("[data-rv-search]");
      box?.focus?.({ preventScroll: true });
      try { box?.setSelectionRange?.(caret, caret); } catch {}
    };
    root.addEventListener("compositionend", (e) => {
      if (e.target?.matches?.("[data-rv-search]")) rvSearch(e.target);
    });
    root.addEventListener("input", (e) => {
      if (e.target.matches("[data-rv-search]")) {
        if (!e.isComposing) rvSearch(e.target);
        return;
      }
      if (e.target.matches("[data-role=query]")) {
        state.query = e.target.value || "";
        queueSearch();
      } else if (e.target.matches("[data-role=custom-date]")) {
        state.watchedOn = e.target.value || "";
        syncDates();
      } else if (e.target.matches("[data-role=custom-time]")) {
        state.watchedTime = e.target.value || "";
        syncDates();
      } else if (e.target.matches("[data-role=range-end]")) {
        state.watchedUntil = e.target.value || "";
        syncDates();
      } else if (e.target.matches("[data-role=ep-date]")) {
        const key = e.target.getAttribute("data-key") || state.dateFor;
        state.epDates.set(key, { ...state.epDates.get(key), mode: "custom", on: e.target.value || "" });
        syncDates();
      } else if (e.target.matches("[data-role=ep-time]")) {
        const key = e.target.getAttribute("data-key") || state.dateFor;
        state.epDates.set(key, { ...state.epDates.get(key), mode: "custom", at: e.target.value || "" });
        syncDates();
      } else if (e.target.matches("[data-role=extra-season]")) {
        state.extraSeason = e.target.value || "";
      } else if (e.target.matches("[data-role=extra-episode]")) {
        state.extraEpisode = e.target.value || "";
      }
    });

    root.addEventListener("keydown", (e) => {
      const rating = e.target.closest("[data-rating]");
      if (rating && ["ArrowLeft", "ArrowDown", "ArrowRight", "ArrowUp", "Home", "End"].includes(e.key)) {
        e.preventDefault();
        const values = ratingScale().values;
        const index = values.indexOf(Number(rating.getAttribute("data-rating")));
        const next = e.key === "Home" ? 0 : e.key === "End" ? values.length - 1 : Math.max(0, Math.min(values.length - 1, index + (["ArrowLeft", "ArrowDown"].includes(e.key) ? -1 : 1)));
        root.querySelector(`[data-rating="${values[next]}"]`)?.focus();
      } else if (e.key === "Enter" && e.target.matches("[data-role=query]")) {
        e.preventDefault();
        search();
      } else if (e.key === "Enter" && e.target.matches("[data-role=extra-season],[data-role=extra-episode]")) {
        e.preventDefault();
        addExtra();
      }
    });

    root.addEventListener("pointerover", (e) => {
      const button = e.target.closest(".cw-mw-star");
      if (button && !button.disabled && e.pointerType !== "touch") previewRating(Number(button.getAttribute("data-rating")));
    });
    root.addEventListener("pointerout", (e) => {
      if (e.target.closest(".cw-mw-stars") && !e.relatedTarget?.closest?.(".cw-mw-stars")) previewRating(state.rating);
    });
    root.addEventListener("focusin", (e) => {
      const button = e.target.closest(".cw-mw-star");
      if (button && !button.disabled) previewRating(Number(button.getAttribute("data-rating")));
    });
    root.addEventListener("focusout", (e) => {
      if (e.target.closest(".cw-mw-stars") && !e.relatedTarget?.closest?.(".cw-mw-stars")) previewRating(state.rating);
    });

    root.addEventListener("change", (e) => {
      if (e.target.matches("[data-rx-discover]")) {
        state.rx.discover = !!e.target.checked;
        const warn = root.querySelector("[data-rx-cloud-warn]");
        if (warn) warn.hidden = !state.rx.discover;
        return;
      }
      if (e.target.matches('[data-role="rx-date"]')) {
        state.rx.on = e.target.value || "";
        return;
      }
      if (e.target.matches('[data-role="rx-time"]')) {
        state.rx.at = e.target.value || "";
        return;
      }
      if (e.target.matches("[data-quick-unlist]")) {
        state.unlist = !!e.target.checked;
        return;
      }
      if (e.target.matches("[data-quick-season]")) {
        state.activeSeason = Number(e.target.value);
        state.picked = new Map();
        render();
        return;
      }
      if (e.target.matches("[data-quick-episode]")) {
        const season = pickedRows()[0]?.season ?? activeSeasonNumber();
        const episode = Number(e.target.value);
        const ep = (seasonState(season)?.episodes || []).find((row) => Number(row.episode) === episode);
        state.picked = new Map([[epKey(season, episode), { season, episode, air_date: ep?.air_date || "" }]]);
        render();
        return;
      }
      if (e.target.matches("[data-role=same-play]")) {
        state.samePlay = Number(e.target.value) || 0;
        syncDates();
        return;
      }
      if (e.target.matches("[data-dl-field]")) {
        const chosen = dlOptionsServer() ? state.dl.options.get(dlKey(dlOptionsServer()))?.chosen : null;
        const field = e.target.getAttribute("data-dl-field");
        if (chosen) chosen[field] = field === "quality_profile_id" ? Number(e.target.value) : e.target.value;
        return;
      }
      if (!e.target.matches("[data-role=episode-source]")) return;
      state.listSource = e.target.value || "tmdb";
      clearPicks();
      state.activeSeason = null;
      if (state.listSource !== "tmdb") {
        state.accountsTouched = true;
        state.selectedProviders = new Set([state.listSource]);
      }
      render();
    });

    const pruneRow = (row) => onlyKey && row && typeof row === "object" && Array.isArray(row.present) ? { ...row, present: row.present.filter(allowedRow) } : row;
    const pruneHeld = (held) => {
      if (!onlyKey || !held || typeof held !== "object") return held;
      return Object.fromEntries(Object.entries(held).map(([name, part]) => {
        if (!part || typeof part !== "object" || Array.isArray(part)) return [name, part];
        const next = pruneRow(part);
        return [name, {
          ...next,
          ...(part.whole ? { whole: pruneRow(part.whole) } : {}),
          ...(Array.isArray(part.episodes) ? { episodes: part.episodes.map(pruneRow) } : {}),
          ...(Array.isArray(part.seasons) ? { seasons: part.seasons.map(pruneRow) } : {}),
        }];
      }));
    };

    const loadTitle = async () => {
      const item = state.selectedItem;
      state.held = null;
      state.titleLoading = !!item?.tmdb;
      if (!item?.tmdb) return;
      const profile = viewerProfile() ? `&user_profile=${encodeURIComponent(viewerProfile())}` : "";
      const heldUrl = `/api/profile/title?type=${isShow() ? "show" : "movie"}&tmdb=${encodeURIComponent(item.tmdb)}${profile}`;
      const settle = (url) => fjson(url, { signal: AbortSignal.timeout(8000) }).catch(() => null);
      const [held, targets] = await Promise.all([dlSearch ? null : settle(heldUrl), settle(providersUrl(item))]);
      if (state.selectedItem !== item) return;
      state.titleLoading = false;
      if (state.status === T("library.quickAdd.checking")) {
        state.status = "";
        state.statusTone = "";
      }
      state.held = pruneHeld(held);
      if (state.mode === "rate" && !state.rated && Number(savedScore()) > 0) setScore(Number(savedScore()));
      if (Array.isArray(targets?.providers)) state.providers = sortProviders(targets.providers.filter(allowedRow));
      state.dl.servers = !tracker && state.mode !== "rate" && !state.removing && Array.isArray(targets?.downloads) ? targets.downloads : [];
      state.dl.admin = targets?.download_options === true;
      state.dl.failed = !targets;
      if (!state.dl.servers.length) state.dl.on = dlSearch;
      if (state.dl.on) void dlLoad();
      if (singleKey() !== null && (isShow() ? heldEpisodes("history").length : titlePresent("history").length)) void loadPlays(singleKey());
      if (state.removing) {
        ACTIONS.forEach(([key]) => { state.actions[key] = false; });
        void loadRemoveTargets();
        if (!state.removeKind) {
          const kinds = removeKinds();
          pickRemoveKind(kinds.includes(props?.removeKind) ? props.removeKind : kinds[0] || "");
          if (state.removeKind === "rating" && contextSeason() != null) state.rmRatings = new Set([ratedKey()]);
        }
        if (!canRemove()) {
          state.removing = false;
          state.step = "what";
        }
      }
      if (managing && isShow() && state.activeSeason == null) {
        const watched = heldEpisodes("history").map((row) => Number(row.season)).filter((season) => season > 0);
        if (watched.length) state.activeSeason = Math.max(...watched);
      }
      settleSame();
      landDirect();
      render();
    };

    const selectResult = (resultBtn) => {
      const tmdb = String(resultBtn.getAttribute("data-result-tmdb") || "");
      const previous = state.selectedItem;
      state.selectedItem = state.results.find((item) => String(item.tmdb) === tmdb) || null;
      if (String(previous?.tmdb || "") !== String(state.selectedItem?.tmdb || "") || previous?.type !== state.selectedItem?.type) resetEpisodes();
      if (state.selectedItem) state.step = pickedStep();
      if (!listMode()) void loadTitle();
      render();
    };

    const tapTargetSelector = [
      "[data-role=close]",
      "[data-role=cancel]",
      "[data-role=send]",
      "[data-role=next]",
      "[data-role=prev]",
      "[data-role=search]",
      "[data-role=change]",
      "[data-type]",
      "[data-result-tmdb]",
      "[data-pick]",
      "[data-picks-nav]",
      "[data-action]",
      "[data-date-mode]",
      "[data-rating]",
      "[data-provider-key]",
      "[data-role=more-accounts]",
      "[data-role=select-all]",
      "[data-role=clear-providers]",
      "[data-scope]",
      "[data-season-tab]",
      "[data-ep]",
      "[data-ep-score]",
      "[data-ep-when]",
      "[data-ep-when-mode]",
      "[data-ep-when-reset]",
      "[data-remove-mode]",
      "[data-remove-rating]",
      "[data-remove-watch]",
      "[data-rx-op]",
      "[data-rx-ref]",
      "[data-rx-all]",
      "[data-rx-when]",
      "[data-rx-recheck]",
      "[data-rx-queue-cancel]",
      "[data-rv-acc]",
      "[data-rv-filter]",
      "[data-rv-page]",
      "[data-rv-open]",
      "[data-rv-item]",
      "[data-rv-group]",
      "[data-rv-all]",
      "[data-rv-fix]",
      "[data-remove-kind]",
      "[data-rm-play]",
      "[data-rm-whole]",
      "[data-rm-season]",
      "[data-rm-ep]",
      "[data-rm-open]",
      "[data-rm-rating]",
      "[data-rm-ref]",
      "[data-ep-pick]",
      "[data-ep-reset]",
      "[data-season-score]",
      "[data-season-pick]",
      "[data-season-clear]",
      "[data-role=eps-clear]",
      "[data-role=eps-season-all]",
      "[data-role=extra-add]",
      "[data-remove-ep]",
      "[data-redate-mode]",
      "[data-redate-ep]",
      "[data-redate-all]",
      "[data-redate-scope]",
      "[data-quick-full]",
      "[data-quick-unrate]",
      "[data-dl-toggle]",
      "[data-dl-server]",
      "[data-dl-mode]",
      "[data-dl-season]",
      "[data-dl-seasons]",
      "[data-dl-options]",
      "[data-dl-tag]",
      "[data-dl-search]",
    ].join(",");
    const tapTarget = (target) => target?.closest?.(tapTargetSelector);
    let pointerTap = null;
    let suppressClickUntil = 0;

    const activate = (target) => {
      if (!target) return false;
      if (target.closest("button:disabled")) return true;
      if (target.closest("[data-role=close],[data-role=cancel]")) { closeModalAfterTap(); return true; }
      if (target.closest("[data-role=send]")) { submit(); return true; }
      if (target.closest("[data-role=next]")) { goStep(1); return true; }
      if (target.closest("[data-role=prev]")) { goStep(-1); return true; }
      if (target.closest("[data-role=search]")) { search(); return true; }
      if (rowsMode() && rvActivate(target)) return true;
      if (state.dl.servers.length && dlActivate(target)) return true;
      if (target.closest("[data-role=change]")) {
        state.selectedItem = null;
        state.step = "search";
        state.status = "";
        state.statusTone = "";
        resetEpisodes();
        render(true);
        return true;
      }
      const typeBtn = target.closest("[data-type]");
      if (typeBtn) {
        state.type = typeBtn.getAttribute("data-type") || "movie";
        state.selectedItem = null;
        state.results = [];
        resetEpisodes();
        if (state.query.trim().length >= 2) queueSearch();
        render(true);
        return true;
      }
      const resultBtn = target.closest("[data-result-tmdb]");
      if (resultBtn) { selectResult(resultBtn); return true; }
      const navBtn = target.closest("[data-picks-nav]");
      if (navBtn) {
        const [key, dir] = String(navBtn.getAttribute("data-picks-nav") || "").split(":");
        const row = root.querySelector(`[data-picks-row="${key}"]`);
        const still = window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches;
        row?.scrollBy?.({ left: Number(dir) * Math.max(120, row.clientWidth - 60), behavior: still ? "auto" : "smooth" });
        return true;
      }
      const pickBtn = target.closest("[data-pick]");
      if (pickBtn) {
        const [list, index] = String(pickBtn.getAttribute("data-pick") || "").split(":");
        const item = state.suggest.get(state.type)?.[list]?.[Number(index)];
        if (!item) return true;
        state.selectedItem = { ...item };
        resetEpisodes();
        state.step = pickedStep();
        if (!listMode()) void loadTitle();
        render();
        return true;
      }
      const rxQueue = target.closest("[data-rx-queue-cancel]");
      if (rxQueue) {
        void rxCancelQueue(rxQueue);
        return true;
      }
      const rxOp = target.closest("[data-rx-op]");
      if (rxOp) {
        state.rx.op = rxOp.getAttribute("data-rx-op") || "";
        state.rx.all = false;
        state.rx.selected = new Set();
        state.rx.previewId = "";
        state.rx.loadedFor = "";
        render();
        return true;
      }
      const rxWhenPick = target.closest("[data-rx-when]");
      if (rxWhenPick) {
        state.rx.when = rxWhenPick.getAttribute("data-rx-when") || "same";
        render();
        return true;
      }
      const rxAll = target.closest("[data-rx-all]");
      if (rxAll) {
        evSwitch(rxAll.getAttribute("data-rx-all") === "true");
        return true;
      }
      const rxRef = target.closest("[data-rx-ref]");
      if (rxRef) {
        const key = rxRef.getAttribute("data-rx-ref") || "";
        if (state.rx.selected.has(key)) state.rx.selected.delete(key); else state.rx.selected.add(key);
        render();
        return true;
      }
      if (target.closest("[data-redate-mode]")) {
        state.redating = !state.redating;
        if (state.redating) {
          state.removing = false;
          ACTIONS.forEach(([key]) => { state.actions[key] = false; });
          void loadRedate();
        }
        render();
        return true;
      }
      const redateEp = target.closest("[data-redate-ep]");
      if (redateEp) {
        const key = redateEp.getAttribute("data-redate-ep") || "";
        if (state.redate.picked.has(key)) state.redate.picked.delete(key); else state.redate.picked.add(key);
        render();
        return true;
      }
      if (target.closest("[data-redate-all]")) {
        const keys = redateRows().map((row) => epKey(row.season, row.episode));
        state.redate.picked = keys.every((key) => state.redate.picked.has(key)) ? new Set() : new Set(keys);
        render();
        return true;
      }
      const redateScope = target.closest("[data-redate-scope]");
      if (redateScope) {
        state.redate.scope = redateScope.getAttribute("data-redate-scope") === "all" ? "all" : "latest";
        render();
        return true;
      }
      if (target.closest("[data-quick-full]")) {
        state.full = true;
        state.step = "details";
        render();
        return true;
      }
      if (target.closest("[data-quick-unrate]")) {
        state.removing = true;
        ACTIONS.forEach(([key]) => { state.actions[key] = false; });
        pickRemoveKind("rating");
        state.rmRatings = new Set([ratedKey()]);
        state.saving = true;
        render();
        void loadRemoveTargets().then(() => {
          state.saving = false;
          if (rmChosen().length) return submitRemove();
          state.removing = false;
          state.actions.rating = true;
          setStatus(T("library.quickAdd.notSaved"), "error");
        });
        return true;
      }
      if (target.closest("[data-remove-mode]")) {
        state.redating = false;
        state.removing = !state.removing;
        if (state.removing) {
          ACTIONS.forEach(([key]) => { state.actions[key] = false; });
          void loadRemoveTargets();
          if (!state.removeKind || !removeKinds().includes(state.removeKind)) pickRemoveKind(removeKinds()[0] || "");
        }
        render();
        return true;
      }
      if (target.closest("[data-remove-watch]")) {
        state.removing = true;
        state.step = "details";
        ACTIONS.forEach(([key]) => { state.actions[key] = false; });
        pickRemoveKind("history");
        void loadRemoveTargets();
        render();
        return true;
      }
      if (target.closest("[data-remove-rating]")) {
        state.removing = true;
        ACTIONS.forEach(([key]) => { state.actions[key] = false; });
        pickRemoveKind("rating");
        state.rmRatings = new Set([ratedKey()]);
        void loadRemoveTargets();
        render();
        return true;
      }
      const kindBtn = target.closest("[data-remove-kind]");
      if (kindBtn) { pickRemoveKind(kindBtn.getAttribute("data-remove-kind") || ""); render(); return true; }
      const rmPlay = target.closest("[data-rm-play]");
      if (rmPlay) {
        const id = rmPlay.getAttribute("data-rm-play") || "";
        if (state.rmPlays.has(id)) state.rmPlays.delete(id); else state.rmPlays.add(id);
        state.rmEpisodes.delete(id.split("|")[0]);
        state.rmWhole = false;
        state.rmSeasons.delete(id.split(":")[0]);
        render();
        return true;
      }
      if (target.closest("[data-rm-whole]")) {
        state.rmWhole = !state.rmWhole;
        state.rmSeasons = new Set();
        state.rmPlays = new Set();
        state.rmEpisodes = new Set();
        render();
        return true;
      }
      const rmSeason = target.closest("[data-rm-season]");
      if (rmSeason) {
        const season = rmSeason.getAttribute("data-rm-season") || "";
        const outside = (key) => key.split(":")[0] !== season;
        state.rmWhole = false;
        if (state.rmSeasons.has(season)) state.rmSeasons.delete(season); else state.rmSeasons.add(season);
        state.rmPlays = new Set([...state.rmPlays].filter(outside));
        state.rmEpisodes = new Set([...state.rmEpisodes].filter(outside));
        render();
        return true;
      }
      const rmEp = target.closest("[data-rm-ep]");
      if (rmEp) {
        state.rmWhole = false;
        const key = rmEp.getAttribute("data-rm-ep") || "";
        state.rmSeasons.delete(key.split(":")[0]);
        if (state.rmEpisodes.has(key)) state.rmEpisodes.delete(key);
        else {
          state.rmEpisodes.add(key);
          state.rmPlays = new Set([...state.rmPlays].filter((id) => id.split("|")[0] !== key));
        }
        render();
        return true;
      }
      const rmOpen = target.closest("[data-rm-open]");
      if (rmOpen) {
        const key = rmOpen.getAttribute("data-rm-open") || "";
        state.rmOpen = state.rmOpen === key ? "" : key;
        if (state.rmOpen) void loadPlays(key);
        render();
        return true;
      }
      const rmRating = target.closest("[data-rm-rating]");
      if (rmRating) {
        const key = rmRating.getAttribute("data-rm-rating") || "";
        if (state.rmRatings.has(key)) state.rmRatings.delete(key); else state.rmRatings.add(key);
        render();
        return true;
      }
      const rmRef = target.closest("[data-rm-ref]");
      if (rmRef) {
        const key = rmRef.getAttribute("data-rm-ref") || "";
        if (state.removeKind === "everything") rmAccounts().filter((ref) => providerKey(ref) === key).forEach((ref) => state.rmPick.set(key, !rmIsOn(ref)));
        else if (state.rmOff.has(key)) state.rmOff.delete(key); else state.rmOff.add(key);
        render();
        return true;
      }
      const actionBtn = target.closest("[data-action]");
      if (actionBtn) {
        state.removing = false;
        state.redating = false;
        const key = actionBtn.getAttribute("data-action") || "";
        state.actions[key] = !state.actions[key];
        if (key === "rating" && state.actions[key] && !state.rating) state.rating = 8;
        normalizeActions();
        render();
        return true;
      }
      const scoreBtn = target.closest("[data-rating]");
      if (scoreBtn) {
        const value = Number(scoreBtn.getAttribute("data-rating"));
        if (!ratingScale().values.includes(value)) return;
        setScore(value);
        state.rated = true;
        state.ratingUnset = false;
        if (quickKind() === "rate") {
          submit();
          return true;
        }
        render();
        root.querySelector(`[data-rating="${value}"]`)?.focus({preventScroll: true});
        return true;
      }
      const modeBtn = target.closest("[data-date-mode]");
      if (modeBtn) {
        state.dateMode = modeBtn.getAttribute("data-date-mode") || "today";
        render();
        return true;
      }
      const providerBtn = target.closest("[data-provider-key]");
      if (providerBtn) {
        const key = providerBtn.getAttribute("data-provider-key") || "";
        state.accountsTouched = true;
        if (state.selectedProviders.has(key)) state.selectedProviders.delete(key);
        else state.selectedProviders.add(key);
        normalizeActions();
        render();
        return true;
      }
      if (target.closest("[data-role=more-accounts]")) {
        state.otherAccounts = true;
        render();
        return true;
      }
      if (target.closest("[data-role=select-all]")) {
        const groups = providerGroups();
        state.accountsTouched = true;
        state.selectedProviders = new Set([...groups.main, ...(groups.open ? groups.other : [])].map(providerKey));
        render();
        return true;
      }
      if (target.closest("[data-role=clear-providers]")) {
        state.accountsTouched = true;
        state.selectedProviders = new Set();
        render();
        return true;
      }
      const scopeBtn = target.closest("[data-scope]");
      if (scopeBtn) {
        state.scope = scopeBtn.getAttribute("data-scope") === "episodes" ? "episodes" : "show";
        render();
        return true;
      }
      const seasonBtn = target.closest("[data-season-tab]");
      if (seasonBtn) {
        state.activeSeason = Number(seasonBtn.getAttribute("data-season-tab"));
        state.resetListScroll = true;
        render();
        return true;
      }
      const epScoreBtn = target.closest("[data-ep-score]");
      if (epScoreBtn) {
        const key = epScoreBtn.getAttribute("data-ep-score") || "";
        state.scoreFor = state.scoreFor === key ? "" : key;
        state.dateFor = "";
        render();
        return true;
      }
      const epPick = target.closest("[data-ep-pick]");
      if (epPick) {
        state.epScores.set(state.scoreFor, Number(epPick.getAttribute("data-ep-pick")));
        state.scoreFor = "";
        render();
        return true;
      }
      const epReset = target.closest("[data-ep-reset]");
      if (epReset) {
        state.epScores.delete(epReset.getAttribute("data-ep-reset") || "");
        state.scoreFor = "";
        render();
        return true;
      }
      const whenBtn = target.closest("[data-ep-when]");
      if (whenBtn) {
        const key = whenBtn.getAttribute("data-ep-when") || "";
        state.dateFor = state.dateFor === key ? "" : key;
        state.scoreFor = "";
        render();
        return true;
      }
      const whenMode = target.closest("[data-ep-when-mode]");
      if (whenMode) {
        const mode = whenMode.getAttribute("data-ep-when-mode") || "today";
        state.epDates.set(state.dateFor, { ...state.epDates.get(state.dateFor), mode, on: state.epDates.get(state.dateFor)?.on || state.watchedOn || todayLocal() });
        if (mode !== "custom") state.dateFor = "";
        render();
        return true;
      }
      const whenReset = target.closest("[data-ep-when-reset]");
      if (whenReset) {
        state.epDates.delete(whenReset.getAttribute("data-ep-when-reset") || "");
        state.dateFor = "";
        render();
        return true;
      }
      const seasonScore = target.closest("[data-season-score]");
      if (seasonScore) {
        const key = `season:${seasonScore.getAttribute("data-season-score")}`;
        state.scoreFor = state.scoreFor === key ? "" : key;
        state.dateFor = "";
        render();
        return true;
      }
      const seasonPick = target.closest("[data-season-pick]");
      if (seasonPick) {
        state.seasonScores.set(Number(state.scoreFor.split(":")[1]), Number(seasonPick.getAttribute("data-season-pick")));
        state.scoreFor = "";
        render();
        return true;
      }
      const seasonClear = target.closest("[data-season-clear]");
      if (seasonClear) {
        state.seasonScores.delete(Number(seasonClear.getAttribute("data-season-clear")));
        state.scoreFor = "";
        render();
        return true;
      }
      const epBtn = target.closest("[data-ep]");
      if (epBtn) {
        const [season, episode] = String(epBtn.getAttribute("data-ep") || "").split(":").map(Number);
        const key = epKey(season, episode);
        if (state.picked.has(key)) state.picked.delete(key);
        else {
          const ep = (seasonState(season)?.episodes || []).find((row) => row.episode === episode);
          state.picked.set(key, { season, episode, air_date: ep?.air_date || "" });
        }
        render();
        return true;
      }
      if (target.closest("[data-role=eps-season-all]")) {
        const season = activeSeasonNumber();
        const episodes = seasonState(season)?.episodes || [];
        const today = todayLocal();
        const aired = episodes.filter((ep) => !ep.air_date || String(ep.air_date) <= today);
        const all = aired.every((ep) => state.picked.has(epKey(season, ep.episode)));
        (all ? episodes : aired).forEach((ep) => {
          if (all) state.picked.delete(epKey(season, ep.episode));
          else state.picked.set(epKey(season, ep.episode), { season, episode: ep.episode, air_date: ep.air_date || "" });
        });
        render();
        return true;
      }
      if (target.closest("[data-role=eps-clear]")) {
        state.picked = new Map();
        render();
        return true;
      }
      if (target.closest("[data-role=extra-add]")) {
        addExtra();
        return true;
      }
      const removeBtn = target.closest("[data-remove-ep]");
      if (removeBtn) {
        state.picked.delete(String(removeBtn.getAttribute("data-remove-ep") || ""));
        render();
        return true;
      }
      return false;
    };

    root.addEventListener("pointerdown", (e) => {
      const target = e.target;
      const query = target.closest?.("[data-role=query]");
      if (query) {
        query.focus?.({ preventScroll: true });
        return;
      }
      const activator = tapTarget(target);
      pointerTap = activator ? { target: activator, x: e.clientX, y: e.clientY, id: e.pointerId } : null;
      const searchBtn = target.closest?.("[data-role=search]");
      if (searchBtn) {
        e.preventDefault();
        const q = root.querySelector("[data-role=query]");
        q?.focus?.({ preventScroll: true });
        try { q?.setSelectionRange?.(q.value.length, q.value.length); } catch {}
        return;
      }
    }, true);

    root.addEventListener("pointerup", (e) => {
      if (!pointerTap || (pointerTap.id != null && e.pointerId !== pointerTap.id)) return;
      const dx = Math.abs(e.clientX - pointerTap.x);
      const dy = Math.abs(e.clientY - pointerTap.y);
      const activator = tapTarget(e.target) || pointerTap.target;
      pointerTap = null;
      if (dx > 12 || dy > 12 || !activator) return;
      if (e.pointerType === "touch" || e.pointerType === "pen" || window.matchMedia?.("(pointer: coarse)")?.matches) {
        e.preventDefault();
        suppressClickUntil = Date.now() + 700;
        activate(activator);
      }
    }, true);

    root.addEventListener("click", (e) => {
      const target = e.target;
      const info = target.closest?.("[data-result-info]");
      if (info) {
        if (!info.matches("a")) openInfo(info);
        return;
      }
      if (Date.now() < suppressClickUntil) {
        e.preventDefault();
        return;
      }
      if (activate(target)) e.preventDefault();
    });

    if (rowsMode()) {
      const asked = state.rx.ctx?.operation || "";
      state.rx.op = asked && rxRows(asked).length ? asked : rxRows("add").length ? "add" : rxRows("remove").length ? "remove" : "";
      if (asked && state.rx.op === asked) {
        state.step = "where";
        void rxLoad().then(() => { if (state.rx.ctx?.skipWhere && state.step === "where" && rxChosen().length) goStep(1); });
      }
      render();
      return;
    }
    if (listMode()) {
      render();
      await plLoad();
      return;
    }
    if (direct && state.mode !== "rate" && !state.removing) state.step = managing || !askedAccounts.length || tracker ? flowSteps()[flowSteps().indexOf("what") + 1] || "what" : "check";
    render();
    if (dlSearch) {
      void loadProviders();
      void dlLoadKinds();
      if (!window.CW?.MobileUI?.mobile?.()) window.setTimeout(() => root.querySelector("[data-role=query]")?.focus?.({ preventScroll: true }), 0);
      return;
    }
    await loadProviders();
    if (state.selectedItem) await loadTitle();
    else if (state.query.length >= 2) await search();
  },
  unmount() {
    activeCleanup?.();
    activeCleanup = null;
  },
};
