/* assets/js/modals/manual-watched/index.js */
/* Manual watched item modal */

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const STORAGE_KEY = "cw.manualWatched.providers";
const ACTIONS_KEY = "cw.manualWatched.actions";
const MEDIA_SERVER_PROVIDERS = new Set(["PLEX", "JELLYFIN", "EMBY", "SILO", "TOFA"]);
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

const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (m) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[m]));
const providerKey = (item) => `${String(item?.provider || "").toUpperCase()}:${String(item?.instance || "default")}`;
const mediaLabel = (type) => String(type || "").toLowerCase() === "show" ? T("library.quickAdd.show") : T("library.quickAdd.movie");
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
const NOUN_KEYS = { history: "history", watchlist: "watchlist", rating: "ratings", ratings: "ratings", collection: "collection" };
const noun = (key) => T(`library.actions.noun.${NOUN_KEYS[key] || key}`);

const ONE_OFF_NOUNS = { history: "history", watchlist: "watchlist", rating: "ratings", collection: "collection" };

const oneOffNote = (actions) => T("library.quickAdd.oneOff", {nouns: actions.map((key) => noun(ONE_OFF_NOUNS[key])).join(` ${T("library.actions.and")} `)});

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

const heldNotes = (held, actions, targets, { show = false, picked = null } = {}) => actions.flatMap((action) => {
  if (action === "history") {
    if (show && !picked) {
      const names = watchedTargets(held, targets, null).map(targetName).join(", ");
      return names ? [T("library.quickAdd.hasWatched", {names})] : [];
    }
    const watched = watchedTargets(held, targets, picked);
    const again = watched.filter((target) => target.rewatch_write).map(targetName).join(", ");
    const once = watched.filter((target) => !target.rewatch_write).map(targetName).join(", ");
    return [
      ...(again ? [T("library.quickAdd.addsRewatch", {names: again})] : []),
      ...(once ? [picked
        ? T("library.quickAdd.keepsOneEpisodes", {names: once})
        : T("library.quickAdd.keepsOneHistory", {names: once})] : []),
    ];
  }
  const refs = held?.[HELD_SOURCES[action]]?.present;
  if (!Array.isArray(refs)) return [];
  const names = targets.flatMap((target) => {
    const ref = refs.find((row) => providerKey(row) === providerKey(target));
    if (!ref) return [];
    return [action === "rating" && ref.rating != null ? `${targetName(target)} (${ref.rating}/10)` : targetName(target)];
  }).join(", ");
  if (!names) return [];
  if (action === "rating") return [T("library.quickAdd.alreadyRated", {names})];
  return [T("library.quickAdd.alreadyIn", {noun: noun(action), names})];
});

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
    };

    const state = {
      type: props?.item?.type === "show" ? "show" : "movie",
      only: Array.isArray(props?.only) ? new Set(props.only) : null,
      providers: [],
      selectedProviders: new Set(),
      remembered: [],
      query: "",
      results: [],
      searching: false,
      selectedItem: props?.item?.tmdb ? { ...props.item } : null,
      held: null,
      titleLoading: !!props?.item?.tmdb,
      dateMode: "today",
      watchedOn: todayLocal(),
      watchedUntil: todayLocal(),
      actions: { history: true, watchlist: false, rating: false, collection: false },
      rating: 8,
      ratingUnset: false,
      scope: props?.item?.type === "show" && Number.isInteger(props?.season) ? "episodes" : "show",
      listSource: "tmdb",
      lists: new Map(),
      seasonEps: new Map(),
      activeSeason: Number.isInteger(props?.season) ? props.season : null,
      pickSeason: props?.item?.type === "show" && Number.isInteger(props?.season) ? props.season : null,
      picked: new Map(),
      extraSeason: "",
      extraEpisode: "",
      resetListScroll: false,
      saving: false,
      status: "",
      statusTone: "",
    };
    const askedAction = ACTIONS.some(([key]) => key === props?.action) ? props.action : "";
    const recalled = state.only ? null : loadActionMemory();
    if (recalled && (!askedAction || recalled.actions[askedAction])) {
      state.actions = { ...recalled.actions };
      state.dateMode = recalled.dateMode;
      if (state.actions.rating) {
        state.rating = null;
        state.ratingUnset = true;
      }
    } else if (askedAction) {
      state.actions = { history: false, watchlist: false, rating: false, collection: false, [askedAction]: true };
    }

    const PM = window.CW?.ProviderMeta;
    const logoHtml = (p) => {
      const src = PM?.logLogoPath?.(p) || PM?.logoPath?.(p) || "";
      const label = PM?.label?.(p) || p;
      return src ? `<img class="cw-mw-provider-logo" src="${esc(src)}" alt="">` : `<span>${esc(String(label).slice(0, 2).toUpperCase())}</span>`;
    };
    const loadRemembered = () => {
      try {
        const raw = JSON.parse(localStorage.getItem(STORAGE_KEY) || "[]");
        return Array.isArray(raw) ? raw.map((v) => String(v || "")) : [];
      } catch {
        return [];
      }
    };
    const scoped = (rows) => (state.only ? rows.filter((row) => state.only.has(providerKey(row))) : rows);
    const saveSelection = () => {
      if (state.only) return;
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
    const actionScope = () => selectedTargets().length ? selectedTargets() : state.providers;
    const availableActions = () => ACTIONS.filter(([key]) => actionScope().some((p) => supportsAction(p, key)));
    const providerCompatible = (item) => selectedActionKeys().every((key) => supportsAction(item, key))
      && (!state.actions.history || historyFits(item, isShow(), pickingEpisodes()));
    const compatibleProviders = () => state.providers.filter(providerCompatible);
    const selectedCompatibleTargets = () => selectedTargets().filter(providerCompatible);
    const ratingScale = () => {
      const empty = {values: [], max: 10, display_factor: 1};
      const targets = selectedCompatibleTargets().filter(item => item.ratings_enabled);
      if (targets.some(item => !Array.isArray(item.rating_scale?.values))) return {...empty, unavailable: true};
      const scales = targets.map(item => item.rating_scale);
      const first = scales[0] || empty;
      const display = scale => JSON.stringify([scale.max, scale.display_factor, scale.labels || null]);
      const sharedDisplay = scales.every(scale => display(scale) === display(first));
      return {...(sharedDisplay ? first : empty), values: first.values.filter(value => scales.every(scale => scale.values.includes(value)))};
    };
    const ratingLabel = value => {
      const scale = ratingScale();
      return value == null ? T("library.quickAdd.chooseRating") : scale.labels?.[value] || `${value * scale.display_factor}/${scale.max}`;
    };
    const ratingChoices = () => {
      const scale = ratingScale();
      if (scale.unavailable) return `<span class="cw-mw-muted">${TH("library.quickAdd.ratingUnavailable")}</span>`;
      if (scale.labels) return `<div class="cw-mw-chips" role="group" aria-label="${TH("library.quickAdd.rating")}">${scale.values.map(score => `<button type="button" class="cw-mw-chip cw-mw-reaction ${score === state.rating ? "active" : ""}" data-rating="${score}" aria-pressed="${score === state.rating}" aria-label="${TH("library.quickAdd.rate", {value: String(ratingLabel(score))})}">${esc(scale.labels[score])}</button>`).join("")}</div>`;
      if (!scale.values.length) return `<span class="cw-mw-muted">${TH("library.quickAdd.noShared")}</span>`;
      const half = scale.values.some(value => !Number.isInteger(value * scale.display_factor));
      const count = scale.max * (half ? 2 : 1);
      const slots = Array.from({length: count}, (_, i) => (i + 1) / (half ? 2 : 1) / scale.display_factor);
      return `<div class="cw-mw-rating"><div class="cw-mw-rating-summary"><strong data-rating-value>${esc(ratingLabel(state.rating))}</strong><span>${TH("library.quickAdd.yourRating")}</span></div><div class="cw-mw-stars${half ? " is-half" : ""}" style="--mw-rating-slots:${count}" role="group" aria-label="${TH("library.quickAdd.rating")}">${slots.map(score => `<button type="button" class="cw-mw-star${half && Number.isInteger(score * scale.display_factor) ? " is-right" : ""}${score <= state.rating ? " is-lit" : ""}" data-rating="${score}" aria-pressed="${score === state.rating}" aria-label="${TH("library.quickAdd.rate", {value: String(ratingLabel(score))})}"${scale.values.includes(score) && !state.saving ? "" : " disabled"}><span class="material-symbols-rounded" aria-hidden="true">star</span></button>`).join("")}</div></div>`;
    };
    const previewRating = value => {
      const summary = root.querySelector("[data-rating-value]");
      if (summary) summary.textContent = ratingLabel(value);
      root.querySelectorAll(".cw-mw-star").forEach(button => {
        button.classList.toggle("is-lit", Number(button.getAttribute("data-rating")) <= value);
      });
    };
    const normalizeActions = () => {
      if (!state.only && state.providers.length) {
        const allowed = new Set(availableActions().map(([key]) => key));
        ACTIONS.forEach(([key]) => { if (!allowed.has(key)) state.actions[key] = false; });
        if (!selectedActionKeys().length && allowed.size) state.actions[[...allowed][0]] = true;
      }
      for (const key of [...state.selectedProviders]) {
        const item = state.providers.find((p) => providerKey(p) === key);
        if (!item || !providerCompatible(item)) state.selectedProviders.delete(key);
      }
      if (!state.actions.rating) {
        state.rating = 8;
        state.ratingUnset = false;
      } else if (!state.ratingUnset) {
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
      if (state.providers.length && !listSources().some((row) => row.key === state.listSource)) {
        state.listSource = "tmdb";
        state.picked = new Map();
        state.activeSeason = null;
      }
    };
    const pad2 = (n) => String(n).padStart(2, "0");
    const epKey = (season, episode) => `${season}:${episode}`;
    const epCode = (season, episode) => `S${pad2(season)}E${pad2(episode)}`;
    const seasonName = (season) => Number(season) === 0 ? T("profile.media.specials") : T("profile.media.seasonN", {n: String(season)});
    const isShow = () => String(state.selectedItem?.type || "").toLowerCase() === "show";
    const episodeChoice = () => isShow() && !!state.actions.history;
    const dated = () => !!(state.actions.history || state.actions.collection);
    const pickingEpisodes = () => episodeChoice() && state.scope === "episodes";
    const dateModeNow = () => state.dateMode === "range" && !pickingEpisodes() ? "custom" : state.dateMode;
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
      episodes.filter((ep) => !ep.air_date || String(ep.air_date) <= today).forEach((ep) => state.picked.set(epKey(season, ep.episode), { season, episode: ep.episode, air_date: ep.air_date || "" }));
      state.pickSeason = null;
    };
    const rangePlan = () => {
      if (dateModeNow() !== "range" || !state.watchedOn || !state.watchedUntil || state.watchedUntil < state.watchedOn) return new Map();
      const begin = Date.parse(`${state.watchedOn}T12:00:00Z`);
      const end = Date.parse(`${state.watchedUntil}T12:00:00Z`);
      if (!Number.isFinite(begin) || !Number.isFinite(end)) return new Map();
      const rows = pickedRows();
      const step = (end - begin) / Math.max(1, rows.length - 1);
      const now = Date.now();
      return new Map(rows.map((row, index) => [epKey(row.season, row.episode), new Date(Math.min(begin + step * index, now)).toISOString().slice(0, 10)]));
    };
    const epDateHtml = (planned, airDate) => planned
      ? `<span class="material-symbols-rounded" aria-hidden="true">history</span>${esc(T("library.quickAdd.watchedOnDate", {date: planned}))}`
      : esc(airDate || "");
    const resetEpisodes = () => {
      state.scope = "show";
      state.listSource = "tmdb";
      state.activeSeason = null;
      state.picked = new Map();
      state.extraSeason = "";
      state.extraEpisode = "";
    };
    const validation = () => {
      if (!state.selectedItem) return T("library.quickAdd.selectItem");
      if (state.titleLoading) return T("library.quickAdd.checking");
      if (!selectedActionKeys().length) return T("library.quickAdd.selectAction");
      if (!selectedCompatibleTargets().length) return T("library.quickAdd.selectProvider");
      if (dated() && ["custom", "range"].includes(dateModeNow()) && !state.watchedOn) return T("library.quickAdd.chooseDate");
      if (dated() && dateModeNow() === "range" && !state.watchedUntil) return T("library.quickAdd.chooseDate");
      if (dated() && dateModeNow() === "range" && state.watchedUntil < state.watchedOn) return T("library.quickAdd.rangeOrder");
      if (pickingEpisodes() && !state.picked.size) return T("library.quickAdd.pickEpisode");
      if (pickingEpisodes() && state.listSource !== "tmdb") {
        const targets = selectedCompatibleTargets();
        if (targets.length !== 1 || providerKey(targets[0]) !== state.listSource) return T("library.quickAdd.listOnly", {name: sourceLabel()});
      }
      if (state.actions.rating && ratingScale().unavailable) return T("library.quickAdd.ratingUnavailable");
      if (state.actions.rating && !ratingScale().values.length) return T("library.quickAdd.noSharedShort");
      if (state.actions.rating && state.rating == null) return T("library.quickAdd.chooseRating");
      if (state.actions.rating && !ratingScale().values.includes(Number(state.rating))) return T("library.quickAdd.chooseSupported");
      return "";
    };
    const setStatus = (text = "", tone = "") => {
      state.status = text;
      state.statusTone = tone;
      render();
    };
    const sendLabel = () => {
      if (state.saving) return T("library.quickAdd.sending");
      const keys = selectedActionKeys();
      const verb = keys.length === 1 && !(keys[0] === "rating" && state.rating == null)
        ? { history: T("library.quickAdd.markWatched"), watchlist: T("library.quickAdd.addWatchlist"), rating: T("library.quickAdd.rate", {value: String(ratingLabel(state.rating))}), collection: T("library.quickAdd.addCollection") }[keys[0]]
        : T("library.quickAdd.save");
      const count = selectedCompatibleTargets().length;
      return count ? T("library.quickAdd.verbOn", {verb, count}) : verb;
    };

    const selectedItemHtml = () => `
      <div class="cw-mw-selected">
        ${renderPoster(state.selectedItem)}
        <div class="cw-mw-selected-title">
          <span>${esc(state.selectedItem.title || T("library.quickAdd.untitled"))}</span>
          <span class="cw-mw-badge">${esc(mediaLabel(state.selectedItem.type))}</span>
          ${state.selectedItem.year ? `<span class="cw-mw-badge">${esc(state.selectedItem.year)}</span>` : ""}
        </div>
        ${state.only ? "" : `<button type="button" class="cw-mw-chip" data-role="change">${TH("library.quickAdd.change")}</button>`}
      </div>
    `;

    const searchStep = () => `
      <div class="cw-mw-form">
        <div class="cw-mw-searchbar">
          <div class="cw-mw-media-toggle">
            <button type="button" class="cw-mw-chip ${state.type === "movie" ? "active" : ""}" data-type="movie">${TH("library.quickAdd.movies")}</button>
            <button type="button" class="cw-mw-chip ${state.type === "show" ? "active" : ""}" data-type="show">${TH("library.quickAdd.shows")}</button>
          </div>
          <div class="cw-mw-search">
            <input class="cw-mw-input" data-role="query" type="search" placeholder="${TH("library.quickAdd.searchTitle")}" autocomplete="off" autocapitalize="none" spellcheck="false" inputmode="search" enterkeyhint="search" value="${esc(state.query)}">
            <button type="button" class="cw-mw-btn primary" data-role="search" aria-label="${TH("library.quickAdd.search")}"><span class="material-symbols-rounded">search</span></button>
          </div>
        </div>
        <div class="cw-mw-results">${resultsHtml()}</div>
      </div>
    `;

    const resultsHtml = () => {
      if (state.searching) return `<div class="cw-mw-empty">${TH("library.quickAdd.searching")}</div>`;
      if (!state.query.trim()) return "";
      if (!state.results.length) return `<div class="cw-mw-empty">${TH("library.quickAdd.noResults")}</div>`;
      return state.results.map((item) => {
        const active = state.selectedItem && String(state.selectedItem.tmdb) === String(item.tmdb) && state.selectedItem.type === item.type;
        return `<button type="button" class="cw-mw-result ${active ? "active" : ""}" data-result-tmdb="${esc(item.tmdb)}">
          ${renderPoster(item)}
          <div>
            <div class="cw-mw-result-title"><span>${esc(item.title || T("library.quickAdd.untitled"))}</span>${item.year ? `<span class="cw-mw-meta">${esc(item.year)}</span>` : ""}</div>
            ${item.overview ? `<div class="cw-mw-overview">${esc(item.overview)}</div>` : ""}
          </div>
        </button>`;
      }).join("");
    };

    const actionChips = () => availableActions().map(([key, label, icon, note]) => `
      <button type="button" class="cw-mw-chip ${state.actions[key] ? "active" : ""}" data-action="${esc(key)}" aria-pressed="${state.actions[key] ? "true" : "false"}" title="${esc(note)}">
        <span class="material-symbols-rounded" aria-hidden="true">${esc(icon)}</span><span>${esc(key === "history" ? T("library.quickAdd.watched") : label)}</span>
      </button>`).join("") || `<span class="cw-mw-muted">${TH("library.quickAdd.noProvider")}</span>`;

    const providerGroups = () => {
      const providers = compatibleProviders();
      const isServer = (item) => MEDIA_SERVER_PROVIDERS.has(String(item.provider || "").toUpperCase());
      const ordered = [...providers.filter((item) => !isServer(item)), ...providers.filter(isServer)];
      const main = ordered.filter((item) => String(item.instance || "default") === "default");
      const other = ordered.filter((item) => String(item.instance || "default") !== "default");
      if (!main.length) return { main: other, other: [], open: true };
      return { main, other, open: state.otherAccounts || other.some((item) => state.selectedProviders.has(providerKey(item))) };
    };

    const providerChips = () => {
      const groups = providerGroups();
      const chip = (item) => {
        const key = providerKey(item);
        const active = state.selectedProviders.has(key);
        const instance = String(item.instance || "default");
        const account = instance === "default" ? "" : item.instance_label || instance;
        return `<button type="button" class="cw-mw-chip cw-mw-provider-chip ${active ? "active" : ""}" data-provider-key="${esc(key)}" aria-pressed="${active ? "true" : "false"}" title="${esc(item.display || item.label || item.provider)}">
          ${logoHtml(item.provider)}<span class="cw-mw-provider-names"><span>${esc(item.label || item.provider)}</span>${account ? `<small>${esc(account)}</small>` : ""}</span>
        </button>`;
      };
      if (!groups.main.length) return `<span class="cw-mw-muted">${TH("library.quickAdd.noCombination")}</span>`;
      const more = !groups.other.length ? "" : groups.open
        ? `<div class="cw-mw-provider-sub">${TH("library.quickAdd.otherAccountsTitle")}</div><div class="cw-mw-provider-grid">${groups.other.map(chip).join("")}</div>`
        : "";
      return `<div class="cw-mw-provider-grid">${groups.main.map(chip).join("")}</div>${more}
        <div class="cw-mw-provider-links">
          ${groups.other.length && !groups.open ? `<button type="button" class="cw-mw-link" data-role="more-accounts">${TH("library.quickAdd.otherAccounts", {count: groups.other.length})}</button>` : ""}
          <button type="button" class="cw-mw-link" data-role="select-all">${TH("library.quickAdd.selectAll")}</button>
          <button type="button" class="cw-mw-link" data-role="clear-providers">${TH("library.quickAdd.clear")}</button>
        </div>`;
    };

    const episodeRow = (season, ep, plan) => {
      const on = state.picked.has(epKey(season, ep.episode));
      const planned = on ? plan.get(epKey(season, ep.episode)) || "" : "";
      return `<button type="button" class="cw-mw-ep ${on ? "active" : ""}" data-ep="${season}:${ep.episode}" aria-pressed="${on ? "true" : "false"}">
        <span class="cw-mw-ep-check material-symbols-rounded" aria-hidden="true">check</span>
        <span class="cw-mw-ep-num">E${pad2(ep.episode)}</span>
        <span class="cw-mw-ep-name">${esc(ep.name || T("profile.media.episodeN", {n: String(ep.episode)}))}</span>
        <span class="cw-mw-ep-date${planned ? " is-planned" : ""}" data-air-date="${esc(ep.air_date || "")}">${epDateHtml(planned, ep.air_date)}</span>
      </button>`;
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
      return `<div class="cw-mw-seasons">${tabs}</div>
        <div class="cw-mw-eps-season-head"><b>${esc(active.name || seasonName(active.season))}</b><span class="cw-mw-muted">${TH("profile.media.count.episode", {count: Number(active.episode_count) || 0})}</span>${toggle}</div>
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
        <div class="cw-mw-eps-bar">${sourceSelect}<span class="cw-mw-eps-count">${TH("library.quickAdd.selected", {count})}</span>${count ? `<button type="button" class="cw-mw-link" data-role="eps-clear">${TH("library.quickAdd.clear")}</button>` : ""}</div>
        ${note}
        ${seasonBlock()}
        ${extraBlock()}` : "";
      return `<div class="cw-mw-card cw-mw-eps">
        <div class="cw-mw-eps-head">
          <label class="cw-mw-label">${TH("library.quickAdd.whatWatched")}</label>
          <div class="cw-mw-row">
            <button type="button" class="cw-mw-chip ${state.scope === "show" ? "active" : ""}" data-scope="show">${TH("library.quickAdd.wholeShow")}</button>
            <button type="button" class="cw-mw-chip ${state.scope === "episodes" ? "active" : ""}" data-scope="episodes">${TH("library.quickAdd.pickEpisodes")}</button>
          </div>
        </div>
        ${picker}
      </div>`;
    };

    const pickedForHeld = () => (pickingEpisodes() ? pickedRows() : null);

    const heldHtml = () => heldNotes(state.held, selectedActionKeys(), selectedCompatibleTargets(), { show: isShow(), picked: pickedForHeld() })
      .map((note) => `<p class="cw-mw-muted">${esc(note)}</p>`).join("");

    const chooseView = () => `
      <div class="cw-mw-form">
        ${selectedItemHtml()}
        ${state.only ? `<p class="cw-mw-muted">${esc(oneOffNote(selectedActionKeys()))}</p>` : `<div class="cw-mw-field"><span class="cw-mw-label">${TH("library.quickAdd.what")}</span><div class="cw-mw-chips">${actionChips()}</div></div>`}
        <div class="cw-mw-field"><span class="cw-mw-label">${TH("library.quickAdd.where")}</span><div class="cw-mw-where">${providerChips()}<div class="cw-mw-held">${heldHtml()}</div></div></div>
        ${dated() ? `<div class="cw-mw-field"><span class="cw-mw-label">${TH("library.quickAdd.when")}</span><div class="cw-mw-when"><div class="cw-mw-chips">
          <button type="button" class="cw-mw-chip ${dateModeNow() === "today" ? "active" : ""}" data-date-mode="today">${TH("library.quickAdd.today")}</button>
          <button type="button" class="cw-mw-chip ${dateModeNow() === "release" ? "active" : ""}" data-date-mode="release">${TH("library.quickAdd.releaseDate")}</button>
          <button type="button" class="cw-mw-chip ${dateModeNow() === "custom" ? "active" : ""}" data-date-mode="custom">${TH("library.quickAdd.chooseDateBtn")}</button>
          ${pickingEpisodes() ? `<button type="button" class="cw-mw-chip ${dateModeNow() === "range" ? "active" : ""}" data-date-mode="range">${TH("library.quickAdd.dateRange")}</button>` : ""}
          ${dateModeNow() === "custom" ? `<input type="date" class="cw-mw-date" data-role="custom-date" value="${esc(state.watchedOn || "")}">` : ""}
        </div>${dateModeNow() === "range" ? `<div class="cw-mw-chips">
          <label class="cw-mw-range-part"><span class="cw-mw-label">${TH("library.quickAdd.rangeFrom")}</span><input type="date" class="cw-mw-date" data-role="custom-date" value="${esc(state.watchedOn || "")}"></label>
          <label class="cw-mw-range-part"><span class="cw-mw-label">${TH("library.quickAdd.rangeTo")}</span><input type="date" class="cw-mw-date" data-role="range-end" value="${esc(state.watchedUntil || "")}"></label>
        </div><p class="cw-mw-muted">${TH("library.quickAdd.rangeNote")}</p>` : ""}</div></div>` : ""}
        ${state.actions.rating ? `<div class="cw-mw-field"><span class="cw-mw-label">${isShow() && pickingEpisodes() ? TH("library.quickAdd.showRating", {title: state.selectedItem?.title || ""}) : TH("library.quickAdd.rating")}</span>${ratingChoices()}</div>` : ""}
        ${episodeChoice() ? episodesCard() : ""}
      </div>
    `;

    const render = (focusQuery = false) => {
      normalizeActions();
      const picked = !!state.selectedItem;
      const view = picked ? "4" : "0";
      const err = validation();
      const prevStage = root.querySelector(".cw-mw-stage");
      const keep = prevStage && root.querySelector(".cw-mw")?.dataset.step === view
        ? {
          stage: prevStage.scrollTop,
          list: state.resetListScroll ? 0 : (root.querySelector(".cw-mw-eplist")?.scrollTop || 0),
          seasons: root.querySelector(".cw-mw-seasons")?.scrollLeft || 0,
        }
        : null;
      state.resetListScroll = false;
      root.innerHTML = `<div class="cw-mw cw-mw-compact" data-step="${view}">
        <div class="cx-head">
          <div class="cw-mw-head">
            <span class="cw-mw-head-icon"><span class="material-symbols-rounded">add_circle</span></span>
            <div><div class="cw-mw-title">${TH("library.quickAdd.title")}</div></div>
          </div>
          <button type="button" class="cw-mw-close" data-role="close" aria-label="${TH("library.quickAdd.close")}"><span class="material-symbols-rounded">close</span></button>
        </div>
        <div class="cw-mw-body">
          <main class="cw-mw-main"><section class="cw-mw-stage"><div class="cw-mw-stage-shell">${picked ? chooseView() : searchStep()}</div></section></main>
        </div>
        <footer class="cw-mw-foot">
          <div class="cw-mw-status ${state.statusTone}">${esc(state.status || (picked ? err : ""))}</div>
          <div class="cw-mw-foot-actions">
            <button type="button" class="cw-mw-btn" data-role="cancel">${TH("library.quickAdd.cancel")}</button>
            ${picked ? `<button type="button" class="cw-mw-btn primary" data-role="send" ${err || state.saving ? "disabled" : ""}>${esc(sendLabel())}</button>` : ""}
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
      if (picked && pickingEpisodes()) void loadEpisodeData();
    };

    const syncFooter = () => {
      const status = root.querySelector(".cw-mw-status");
      if (status) {
        status.className = `cw-mw-status ${state.statusTone}`.trim();
        status.textContent = state.status || (state.selectedItem ? validation() : "");
      }
    };

    const syncDates = () => {
      syncFooter();
      const plan = rangePlan();
      root.querySelectorAll(".cw-mw-ep[data-ep]").forEach((row) => {
        const date = row.querySelector(".cw-mw-ep-date");
        if (!date) return;
        const planned = row.classList.contains("active") ? plan.get(row.getAttribute("data-ep") || "") || "" : "";
        date.classList.toggle("is-planned", !!planned);
        date.innerHTML = epDateHtml(planned, date.getAttribute("data-air-date"));
      });
      const send = root.querySelector("[data-role=send]");
      if (send) {
        send.disabled = !!(validation() || state.saving);
        send.textContent = sendLabel();
      }
    };

    const syncSearchDom = (focusQuery = false) => {
      if (state.selectedItem || !root.querySelector(".cw-mw-results")) return render(focusQuery);
      const results = root.querySelector(".cw-mw-results");
      const searchBtn = root.querySelector("[data-role=search]");
      if (results) results.innerHTML = resultsHtml();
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
        state.providers = sortProviders(scoped(Array.isArray(data.providers) ? data.providers : []));
        state.remembered = state.only ? [] : loadRemembered();
        const allowed = new Set(state.providers.map(providerKey));
        state.selectedProviders = new Set(state.remembered.filter((key) => allowed.has(key)));
        if (state.only && state.providers.length === 1) state.selectedProviders.add(providerKey(state.providers[0]));
        normalizeActions();
      } catch (err) {
        state.providers = [];
        state.selectedProviders = new Set();
        state.status = String(err?.message || T("library.quickAdd.providersFailed"));
        state.statusTone = "error";
      }
      if (!state.selectedItem && root.querySelector(".cw-mw-results")) {
        syncSearchDom(root.querySelector("[data-role=query]") === document.activeElement);
      } else {
        render();
      }
    };

    const submit = async () => {
      const err = validation();
      if (err || state.saving) return setStatus(err, "error");
      state.saving = true;
      render();
      const providers = selectedCompatibleTargets().map((item) => ({ provider: item.provider, instance: item.instance }));
      const canRewatch = state.actions.history && (!isShow() || pickingEpisodes());
      const picked = pickedForHeld();
      const rewatch = canRewatch
        ? watchedTargets(state.held, selectedCompatibleTargets(), picked).map((target) => (picked ? { target: providerKey(target), episodes: watchedEpisodes(state.held, target, picked) } : providerKey(target)))
        : [];
      try {
        const data = await fjson("/api/manual/watched", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            item: state.selectedItem,
            date_mode: dated() ? dateModeNow() : "today",
            watched_on: dated() && ["custom", "range"].includes(dateModeNow()) ? state.watchedOn : null,
            watched_until: dated() && dateModeNow() === "range" ? state.watchedUntil : undefined,
            actions: {
              history: !!state.actions.history,
              watchlist: !!state.actions.watchlist,
              rating: !!state.actions.rating,
              collection: !!state.actions.collection,
            },
            rating: state.actions.rating ? state.rating : null,
            providers,
            episodes: pickingEpisodes() ? pickedRows().map((row) => ({ season: row.season, episode: row.episode, air_date: row.air_date || null })) : undefined,
            episode_source: pickingEpisodes() ? state.listSource : undefined,
            rewatch,
            user_profile: viewerProfile() || undefined,
          }),
        });
        saveSelection();
        if (!state.only) saveActionMemory(state.actions, state.dateMode);
        state.saving = false;
        setStatus(T("library.quickAdd.savedTo", {count: providers.length}), "success");
        window.dispatchEvent(new CustomEvent("cw:manual-watched-saved", { detail: data }));
        window.setTimeout(closeModal, 520);
      } catch (err2) {
        state.saving = false;
        setStatus(String(err2?.message || T("library.quickAdd.saveFailed")), "error");
      }
    };

    root.addEventListener("input", (e) => {
      if (e.target.matches("[data-role=query]")) {
        state.query = e.target.value || "";
        queueSearch();
      } else if (e.target.matches("[data-role=custom-date]")) {
        state.watchedOn = e.target.value || "";
        syncDates();
      } else if (e.target.matches("[data-role=range-end]")) {
        state.watchedUntil = e.target.value || "";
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
      if (!e.target.matches("[data-role=episode-source]")) return;
      state.listSource = e.target.value || "tmdb";
      state.picked = new Map();
      state.activeSeason = null;
      if (state.listSource !== "tmdb") state.selectedProviders = new Set([state.listSource]);
      render();
    });

    const loadTitle = async () => {
      const item = state.selectedItem;
      state.held = null;
      state.titleLoading = !!item?.tmdb;
      if (!item?.tmdb) return;
      const profile = viewerProfile() ? `&user_profile=${encodeURIComponent(viewerProfile())}` : "";
      const heldUrl = `/api/profile/title?type=${isShow() ? "show" : "movie"}&tmdb=${encodeURIComponent(item.tmdb)}${profile}`;
      const settle = (url) => fjson(url, { signal: AbortSignal.timeout(8000) }).catch(() => null);
      const [held, targets] = await Promise.all([settle(heldUrl), settle(providersUrl(item))]);
      if (state.selectedItem !== item) return;
      state.titleLoading = false;
      state.held = held;
      if (Array.isArray(targets?.providers)) state.providers = sortProviders(scoped(targets.providers));
      render();
    };

    const selectResult = (resultBtn) => {
      const tmdb = String(resultBtn.getAttribute("data-result-tmdb") || "");
      const previous = state.selectedItem;
      state.selectedItem = state.results.find((item) => String(item.tmdb) === tmdb) || null;
      if (String(previous?.tmdb || "") !== String(state.selectedItem?.tmdb || "") || previous?.type !== state.selectedItem?.type) resetEpisodes();
      void loadTitle();
      render();
    };

    const tapTargetSelector = [
      "[data-role=close]",
      "[data-role=cancel]",
      "[data-role=send]",
      "[data-role=search]",
      "[data-role=change]",
      "[data-type]",
      "[data-result-tmdb]",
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
      "[data-role=eps-clear]",
      "[data-role=eps-season-all]",
      "[data-role=extra-add]",
      "[data-remove-ep]",
    ].join(",");
    const tapTarget = (target) => target?.closest?.(tapTargetSelector);
    let pointerTap = null;
    let suppressClickUntil = 0;

    const activate = (target) => {
      if (!target) return false;
      if (target.closest("button:disabled")) return true;
      if (target.closest("[data-role=close],[data-role=cancel]")) { closeModalAfterTap(); return true; }
      if (target.closest("[data-role=send]")) { submit(); return true; }
      if (target.closest("[data-role=search]")) { search(); return true; }
      if (target.closest("[data-role=change]")) {
        state.selectedItem = null;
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
      const actionBtn = target.closest("[data-action]");
      if (actionBtn) {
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
        state.rating = value;
        state.ratingUnset = false;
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
        state.selectedProviders = new Set([...groups.main, ...(groups.open ? groups.other : [])].map(providerKey));
        render();
        return true;
      }
      if (target.closest("[data-role=clear-providers]")) {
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
        const all = episodes.every((ep) => state.picked.has(epKey(season, ep.episode)));
        episodes.forEach((ep) => {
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
      if (Date.now() < suppressClickUntil) {
        e.preventDefault();
        return;
      }
      if (activate(target)) e.preventDefault();
    });

    render();
    await loadProviders();
    if (state.selectedItem) await loadTitle();
  },
  unmount() {
    activeCleanup?.();
    activeCleanup = null;
  },
};
