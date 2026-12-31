/* assets/js/profile-media-modal.js */
/* CrossWatch - media details modal for the profile page */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const PLURAL_KEYS = { Season: "season", Episode: "episode", season: "season", episode: "episode", year: "year", month: "month", week: "week", day: "day", hour: "hour", minute: "minute", time: "time", "watched episode": "watchedEpisode", "older play": "olderPlay", film: "film" };
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  const numberFmt = new Intl.NumberFormat((window.CW?.I18n || window.__cwI18n)?.locale || window.__CW_LOCALE || undefined);
  const compactFmt = new Intl.NumberFormat((window.CW?.I18n || window.__cwI18n)?.locale || window.__CW_LOCALE || undefined, { notation: "compact", maximumFractionDigits: 1 });
  const dateFmt = { format: (date, options = {}) => window.CW.ProfileDateTime.format(date, { day: "numeric", month: "short", year: "numeric", ...options }) };
  const TABS = [["overview", T("profile.media.tab.overview")], ["episodes", T("profile.media.tab.episodes")], ["downloads", T("library.downloads.title")], ["cast", T("profile.media.tab.cast")], ["media", T("profile.media.tab.media")], ["similar", T("profile.media.tab.similar")]];
  const LIVES = [
    ["watchlist", "bookmark", T("profile.media.lives.watchlist")],
    ["synced", "history", T("profile.media.lives.history")],
    ["ratings", "star", T("profile.media.lives.ratings")],
    ["collection", "video_library", T("profile.media.lives.collection")],
    ["scrobble", "sensors", T("profile.media.lives.scrobbled")],
  ];
  const HUB_ROUTES = { synced: "history/synced", scrobble: "history/scrobbles", watchlist: "watchlist", ratings: "ratings", collection: "collection" };
  const state = { item: null, meta: null, presence: null, progress: undefined, loading: false, presenceLoading: false, tab: "overview", seq: 0, seasons: new Map(), season: null, episode: null, seasonView: null, trail: [], trailAt: -1, stepLayers: [], lastFocus: null, tracker: null, host: null, stacked: false, over: false };
  let root = null;
  const extraMetadata = new Map();
  let personView = null;
  let collectionView = null;
  let pendingRender = null;
  const renderedAttributes = new WeakMap();

  const kindOf = (item) => (String(item?.type || item?.media_type || "").toLowerCase() === "movie" ? "movie" : "show");
  const tmdbOf = (item) => String(window.CW?.Meta?.tmdbId?.(item) || item?.tmdb || item?.ids?.tmdb || "").trim();
  const artType = (item) => (kindOf(item) === "movie" ? "movie" : "tv");
  const isMovie = () => kindOf(state.item) === "movie";
  const tmdbImage = (path, size) => (path ? `/art/tmdb/image?fallback=2&path=${encodeURIComponent(path)}&size=${encodeURIComponent(size)}` : "");
  const artChoice = (item) => window.CW?.ArtChoice?.param?.(artType(item), tmdbOf(item)) || "";
  const posterUrl = (item) => `/art/tmdb/${artType(item)}/${encodeURIComponent(tmdbOf(item))}?fallback=2&size=w500${artChoice(item)}`;
  const backdropUrl = (item) => `/art/tmdb/${artType(item)}/${encodeURIComponent(tmdbOf(item))}?fallback=2&kind=backdrop&av=${document.documentElement.dataset.cwArt || "t"}&size=w1280${artChoice(item)}`;
  const stillUrl = (season, episode) => `/art/tmdb/tv/${encodeURIComponent(tmdbOf(state.item))}?fallback=2&kind=still&season=${encodeURIComponent(season)}&episode=${encodeURIComponent(episode)}&size=w300`;
  const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
  const plural = (count, word) => T(`profile.media.count.${PLURAL_KEYS[word] || word}`, {count: Number(count) || 0});
  const placeholder = "this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'";
  const assetVersion = String(window.APP_VERSION || "") || (() => { try { return new URL(document.currentScript?.src || location.href).searchParams.get("v") || ""; } catch { return ""; } })();
  const canChangeArt = () => document.documentElement.dataset.cwRole !== "user" && document.documentElement.dataset.cwViewAs !== "1";
  const canEditShelf = () => document.documentElement.dataset.cwViewAs !== "1" && (document.documentElement.dataset.cwRole !== "user" || document.documentElement.dataset.cwPermWrite === "on");
  const lazyScripts = new Map();
  const whole = (value, min) => (value === null || value === undefined || value === "" || !Number.isInteger(Number(value)) || Number(value) < min ? null : Number(value));
  const childType = (item) => {
    const type = String(item?.type || item?.media_type || "").toLowerCase();
    return type === "episode" || type === "season" ? type : "";
  };
  const writeAllowed = () => document.documentElement.dataset.cwViewAs !== "1" && window.CW?.AuthState?.read?.()?.permissions?.write !== false;

  function viewOf(item, view = null) {
    if (kindOf(item) === "movie") return null;
    const type = childType(item);
    const source = view || (type ? item : null);
    const season = whole(source?.season, 0);
    if (season == null) return null;
    const wantsEpisode = view ? view.episode != null : type === "episode";
    if (!wantsEpisode) return { season };
    const episode = whole(source.episode, 1);
    return episode == null ? null : { season, episode };
  }

  function titleItem(item) {
    if (!childType(item)) return item;
    const tmdb = tmdbOf(item);
    return { type: "show", tmdb, ids: { tmdb }, title: item.series_title || item.show_title || item.show?.title || item.grandparent_title || item.title || "", year: item.series_year || item.show?.year || item.year || "" };
  }

  function fmtIso(value) {
    const raw = String(value || "").trim();
    if (!raw) return "";
    const parsed = Date.parse(raw.length <= 10 ? `${raw}T00:00:00Z` : raw);
    return Number.isFinite(parsed) ? dateFmt.format(new Date(parsed), raw.length <= 10 ? { timeZone: "UTC" } : {}) : "";
  }

  function relTime(epoch) {
    const seconds = Math.floor(Date.now() / 1000) - (Number(epoch) || 0);
    if (!epoch || seconds < 0) return "";
    const steps = [[31536000, "year"], [2592000, "month"], [604800, "week"], [86400, "day"], [3600, "hour"], [60, "minute"]];
    for (const [size, unit] of steps) {
      if (seconds >= size) return T("profile.media.ago", {time: plural(Math.floor(seconds / size), unit)});
    }
    return T("profile.media.justNow");
  }

  function runtimeLabel(minutes) {
    const total = Number(minutes) || 0;
    if (total <= 0) return "";
    const hours = Math.floor(total / 60);
    return hours ? T("profile.media.hoursMinutes", {h: hours, m: total % 60}) : T("profile.media.minutes", {m: total});
  }

  function chipParts(ref, missing = false) {
    const provider = String(ref?.provider || "");
    const instance = String(ref?.instance || "default");
    const name = window.CW?.ProviderMeta?.label?.(provider) || provider;
    const logo = window.CW?.ProviderMeta?.logoPath?.(provider) || "";
    const title = `${window.CW?.ProviderMeta?.placeLabel?.(provider, instance) || name}${missing ? " · missing" : ""}`;
    const mark = missing ? "" : ref?.rating != null ? `<em>${esc(ref.rating)}</em>` : `<span class="cw-mm-provider-mark material-symbols-rounded" aria-hidden="true">check</span>`;
    return { provider, instance, title, inner: `${logo ? `<img src="${esc(logo)}" alt="" loading="lazy">` : `<b>${esc(name.slice(0, 2))}</b>`}${mark}` };
  }

  function providerChip(ref, missing = false, action = false, episode = null) {
    const { provider, instance, title, inner } = chipParts(ref, missing);
    if (episode) {
      const label = T("profile.media.openEpisode", {title, episode: episodeCode(episode)});
      return `<button type="button" class="cw-mm-provider${missing ? " is-missing" : ""}" data-mm-episode="${esc(episode.season)}:${esc(episode.episode)}" title="${esc(label)}" aria-label="${esc(label)}">${inner}</button>`;
    }
    if (action) return `<button type="button" class="cw-mm-provider${missing ? " is-missing" : ""}" data-ia-chip data-ia-ref="${esc(`${provider.toUpperCase()}:${instance}`)}" title="${esc(title)}" aria-label="${esc(title)}" aria-haspopup="dialog">${inner}</button>`;
    return `<span class="cw-mm-provider${missing ? " is-missing" : ""}" title="${esc(title)}">${inner}</span>`;
  }

  const LIVE_FEATURES = { watchlist: "watchlist", synced: "history", ratings: "ratings", collection: "collection" };
  const itemActions = () => (!state.stacked && window.CW?.ItemActions?.canWrite?.() ? window.CW.ItemActions : null);
  const liveFeature = (key) => {
    if (!itemActions()) return "";
    if (key === "scrobble") return isMovie() ? "history" : "";
    return isMovie() || key === "watchlist" ? LIVE_FEATURES[key] || "" : "";
  };
  const refId = (ref) => `${String(ref?.provider || "").toUpperCase()}:${String(ref?.instance || "default")}`;

  function missingRefs(key) {
    const present = new Set((state.presence?.[key]?.present || []).map(refId));
    return (state.actionTargets?.[LIVE_FEATURES[key]] || []).filter((row) => !present.has(refId(row))).map((row) => ({ provider: row.provider, instance: row.instance || "default" }));
  }

  function otherRefs(key) {
    const present = new Set((state.presence?.[key]?.present || []).map(refId));
    return (state.actionOthers?.[LIVE_FEATURES[key]] || []).filter((row) => !present.has(refId(row)));
  }

  async function loadActionTargets(seq) {
    const actions = itemActions();
    if (!actions?.targets) return;
    const query = actions.targetQuery ? actions.targetQuery(actionItem(null)) : {};
    const keys = Object.keys(LIVE_FEATURES).filter((key) => liveFeature(key));
    const results = await Promise.all(keys.map((key) => actions.targets(LIVE_FEATURES[key], query)));
    if (seq !== state.seq || root.hidden) return;
    state.actionTargets = Object.fromEntries(keys.map((key, index) => [LIVE_FEATURES[key], results[index]?.rows || []]));
    state.actionOthers = Object.fromEntries(keys.map((key, index) => [LIVE_FEATURES[key], results[index]?.others || []]));
    state.actionPairless = new Set(keys.filter((key, index) => results[index]?.hasPair === false).map((key) => LIVE_FEATURES[key]));
    if (!personView) void scheduleRender();
  }

  function actionItem(entry) {
    const imdb = state.meta?.ids?.imdb || state.item?.ids?.imdb || "";
    const base = {
      type: kindOf(state.item),
      title: state.meta?.title || state.item?.title || "",
      year: state.meta?.year || state.item?.year || "",
      ids: { tmdb: tmdbOf(state.item), ...(imdb ? { imdb } : {}) },
    };
    const found = entry?.entry;
    return found ? { ...base, ...found, ids: { ...base.ids, ...(found.ids || {}) } } : base;
  }

  async function refreshPresence() {
    const seq = state.seq;
    const presence = await loadPresence(state.item);
    if (seq !== state.seq || root.hidden || personView) return;
    if (presence) state.presence = presence;
    await scheduleRender();
  }

  const releaseDate = () => String(state.meta?.release?.date || state.meta?.detail?.release_date || "").slice(0, 10) || null;

  function openPlays() {
    const actions = itemActions();
    if (!actions || !isMovie()) return;
    actions.openHistory({
      start: "details",
      item: actionItem(state.presence?.synced),
      itemAccounts: state.presence?.synced?.present || [],
      releaseDate: releaseDate(),
      poster: posterUrl(state.item),
      onChanged: refreshPresence,
    });
  }

  function openProgressActions(node) {
    const actions = itemActions();
    const rows = state.progress || [];
    if (!actions || !rows.length) return;
    const movie = isMovie();
    const progressRows = rows.filter((row) => row.record).map((row) => {
      const who = providerDisplay(row);
      return {
        rid: row.rid,
        provider: row.provider.toUpperCase(),
        instance: row.instance,
        provider_label: who.full,
        label: movie ? who.full : `${episodeCode(row)} on ${who.full}`,
        record: row.record,
      };
    });
    const seq = state.seq;
    void actions.openMenu({
      anchor: node,
      feature: "progress",
      item: actionItem(null),
      progressRows,
      focusRow: node.dataset.iaPlay ?? null,
      scope: () => [root?.querySelector("[data-mm-progress]")],
      onChanged: async () => {
        if (seq !== state.seq) return;
        await Promise.all([loadProgress(state.item, seq), refreshPresence()]);
      },
    });
  }

  function openEverything(node) {
    const actions = itemActions();
    if (!actions) return;
    const keys = isMovie() ? ["watchlist", "synced", "ratings", "collection"] : ["watchlist"];
    const groups = keys.map((key) => {
      const entry = state.presence?.[key];
      const { key: _recordKey, ...titleItem } = actionItem(entry);
      return {
        feature: LIVE_FEATURES[key],
        present: Array.isArray(entry?.present) ? entry.present : [],
        item: key === "synced" ? titleItem : actionItem(entry),
        scope: () => [root?.querySelector(`[data-mm-live="${key}"]`)],
      };
    }).filter((group) => group.present.length);
    if (!groups.length) return;
    void actions.openMenu({ anchor: node, mode: "everything", item: actionItem(null), groups, onChanged: refreshPresence });
  }

  async function openItemActions(node) {
    const actions = itemActions();
    if (node.closest("[data-mm-progress]")) {
      openProgressActions(node);
      return;
    }
    if (node.closest("[data-mm-ep-live]")) {
      openEpisodeActions(node);
      return;
    }
    const key = node.closest("[data-mm-live]")?.dataset.mmLive || "";
    const feature = liveFeature(key);
    if (!actions || !feature) return;
    const stateKey = key === "scrobble" ? "synced" : key;
    const entry = state.presence?.[stateKey] || null;
    const present = Array.isArray(entry?.present) ? entry.present : [];
    const [provider, ...instance] = String(node.dataset.iaRef || "").split(":");
    void actions.openMenu({
      anchor: node,
      feature,
      item: actionItem(entry),
      refs: { present, missing: missingRefs(stateKey) },
      add: node.dataset.iaMore != null,
      focus: node.dataset.iaRef ? { provider, instance: instance.join(":") || "default" } : null,
      rating: entry?.rating ?? null,
      epoch: feature === "history" ? Number(state.presence?.[key]?.last_epoch) || Number(entry?.last_epoch) || 0 : 0,
      releaseDate: feature === "history" ? releaseDate() : null,
      scope: () => [...new Set([key, stateKey])].map((name) => root?.querySelector(`[data-mm-live="${name}"]`)),
      onChanged: refreshPresence,
      openHistory: feature === "history" ? openPlays : null,
    });
  }

  function episodeItem(season, episode) {
    const imdb = state.meta?.ids?.imdb || state.item?.ids?.imdb || "";
    return {
      type: "episode",
      title: state.meta?.title || state.item?.title || "",
      season,
      episode,
      show_ids: { tmdb: tmdbOf(state.item), ...(imdb ? { imdb } : {}) },
    };
  }

  function seasonItem(season) {
    const { episode: _episode, ...item } = episodeItem(season, 0);
    return { ...item, type: "season" };
  }

  const showTitle = () => state.meta?.title || state.item?.title || "";
  const seasonLabel = (season) => (Number(season) === 0 ? T("profile.media.specials") : T("profile.media.seasonN", { n: String(season) }));
  const episodeData = (season, episode) => state.seasons.get(String(season))?.episodes?.find((row) => Number(row.episode) === Number(episode)) || null;
  const rateKey = (target) => (target.type === "season" ? `season:${target.season}` : target.type === "episode" ? `episode:${target.season}:${target.episode}` : "title");
  const sameTarget = (row, target) => Number(row?.season) === target.season && (target.type === "season" || Number(row?.episode) === target.episode);

  function rateTargetOf(key) {
    const [type, season, episode] = String(key || "").split(":");
    if (type === "season") return { type, season: Number(season) };
    if (type === "episode") return { type, season: Number(season), episode: Number(episode) };
    return { type: "title" };
  }

  function ratingEntry(target) {
    const ratings = state.presence?.ratings;
    if (target.type === "title") return ratings || null;
    return ((target.type === "season" ? ratings?.seasons : ratings?.episodes) || []).find((row) => sameTarget(row, target)) || null;
  }

  const savedRating = (target) => ratingEntry(target)?.rating ?? null;

  function ratingItem(target) {
    if (target.type === "episode") return episodeItem(target.season, target.episode);
    if (target.type === "season") return seasonItem(target.season);
    return actionItem(state.presence?.ratings);
  }

  function episodeCommunity(target) {
    const row = target.type === "episode" ? episodeData(target.season, target.episode) : target.type === "season" ? state.seasons.get(String(target.season)) : null;
    const score = Number(row?.vote_average);
    const votes = Number(row?.vote_count);
    return Number.isFinite(score) && score > 0 ? { score, votes: Number.isFinite(votes) ? votes : 0 } : null;
  }

  function openRating(node) {
    const target = rateTargetOf(node.dataset.mmRate);
    const actions = itemActions();
    if (!actions) return;
    const entry = ratingEntry(target);
    const [provider, ...instance] = String(node.dataset.mmRateRef || "").split(":");
    void actions.openMenu({
      anchor: node,
      feature: "ratings",
      item: ratingItem(target),
      refs: { present: entry?.present || [], missing: [] },
      focus: node.dataset.mmRateRef ? { provider, instance: instance.join(":") || "default" } : null,
      rating: entry?.rating ?? null,
      scope: () => [node],
      onChanged: refreshPresence,
    });
  }

  function ratingScore(target, small = "") {
    const value = savedRating(target);
    const score = Number(value);
    if (value == null || !Number.isFinite(score)) return "";
    return `<span class="cw-mm-score" title="${TH("profile.media.yourRating")}">${ring(value, score * 10, "amber")}<span><strong>${TH("profile.media.yourRating")}</strong><small>${esc(small || T("profile.media.outOfTen"))}</small></span></span>`;
  }

  function rateLabel(target) {
    const value = savedRating(target);
    return value != null ? T("profile.media.changeRating", { rating: String(value) }) : T("profile.media.rate");
  }

  const barButton = (attr, symbol, label, cls = "", hint = label) => `<button type="button" class="cw-mm-btn is-icon${cls ? ` ${cls}` : ""}" ${attr} aria-haspopup="dialog" title="${esc(hint)}" aria-label="${esc(label)}">${icon(symbol)}</button>`;

  function titleTools() {
    const tmdb = tmdbOf(state.item);
    const out = [];
    if (tmdb && canChangeArt()) out.push(barButton("data-mm-artwork", "image", T("profile.media.artwork"), "", T("profile.media.artworkHint")));
    const onShelf = tmdb ? window.CW?.Shelf?.peek?.(artType(state.item), tmdb) : null;
    if (tmdb && canEditShelf() && !onShelf && !collectionAdds()) out.push(barButton("data-mm-shelf", "shelves", T("profile.media.addShelf"), "", T("profile.media.copiesHint")));
    if (removable()) out.push(barButton("data-mm-clear-all", "delete", T("profile.media.removeAll"), "is-danger"));
    return out.join("");
  }

  function watchBar(target) {
    const tools = target.type === "title" ? titleTools() : "";
    const downloads = downloadButton(target);
    if (!itemActions()) return downloads || tools ? `<div class="cw-mm-trk-actions">${downloads}${tools}</div>` : "";
    const button = (attr, symbol, label, primary = false) => barButton(attr, symbol, label, primary ? "is-primary" : "");
    const movie = target.type === "title" && isMovie();
    const plays = movie ? state.presence?.plays || [] : target.type === "episode" ? childPlays(target.season, target.episode) : [];
    const watch = movie || target.type === "episode"
      ? button(`data-mm-watch-add="${movie ? "title" : `${esc(target.season)}:${esc(target.episode)}`}"`, "add_circle", T(plays.length ? "profile.media.addRewatch" : "profile.media.markWatched"), true)
      : button(`data-mm-watch-manage="${esc(target.type === "season" ? `season:${target.season}` : "title")}"`, "add_circle", T("profile.media.manageWatches"), true);
    const rate = button(`data-mm-rate="${esc(rateKey(target))}"`, savedRating(target) != null ? "star" : "star_outline", rateLabel(target));
    return `<div class="cw-mm-trk-actions">${watch}${rate}${downloads}${tools}</div>`;
  }

  function watchAccounts(season = null, episode = null) {
    const synced = state.presence?.synced;
    if (season == null) return isMovie() ? synced?.present || [] : [];
    return synced?.episodes?.find((row) => Number(row.season) === Number(season) && Number(row.episode) === Number(episode))?.present || [];
  }

  const canRemovePlay = (play) => !!itemActions() && Number(play.epoch) > 0 && watchAccounts(play.season ?? null, play.episode ?? null).length > 0;

  function removePlay(node) {
    const actions = itemActions();
    if (!actions) return;
    const [season, episode, epoch] = String(node.dataset.mmPlayRemove || "").split(":");
    actions.openHistory({
      mode: "remove",
      removeKind: "history",
      removeEpoch: Number(epoch),
      item: season !== "" ? episodeItem(Number(season), Number(episode)) : actionItem(state.presence?.synced),
      onChanged: refreshPresence,
    });
  }

  function communityScore(target) {
    const found = episodeCommunity(target);
    if (!found) return "";
    const title = found.votes ? T("profile.media.tmdbScoreVotes", { votes: Number(found.votes) }) : T("profile.media.tmdbScore");
    return `<span class="cw-mm-score" title="${esc(title)}">${ring(found.score.toFixed(1), found.score * 10, "blue")}<span><strong>TMDB</strong><small>${found.votes ? TH("profile.media.votes", { votes: compactFmt.format(found.votes) }) : T("profile.media.score")}</small></span></span>`;
  }

  function ratingChipList(target) {
    const refs = ratingEntry(target)?.present || [];
    const editable = !!itemActions();
    return refs.map((ref) => {
      const { title, inner } = chipParts(ref);
      const label = ref.rating != null ? `${title} · ${ref.rating}` : title;
      return editable
        ? `<button type="button" class="cw-mm-provider" data-mm-rate="${esc(rateKey(target))}" data-mm-rate-ref="${esc(refId(ref))}" title="${esc(label)}" aria-label="${esc(label)}" aria-haspopup="dialog">${inner}</button>`
        : `<span class="cw-mm-provider" title="${esc(label)}">${inner}</span>`;
    }).join("");
  }

  function manageWatches(node) {
    const [kind, season, episode] = String(node.dataset.mmWatchManage || "").split(":");
    if (!itemActions() || isMovie()) return;
    window.openManualWatchedModal?.({
      mode: "manage",
      action: "history",
      direct: true,
      start: "details",
      item: { tmdb: tmdbOf(state.item), type: "show", title: showTitle(), year: state.meta?.year || state.item?.year || "" },
      ...(kind === "season" || kind === "episode" ? { season: Number(season) } : {}),
      ...(kind === "episode" ? { episode: Number(episode) } : {}),
      onSaved: refreshPresence,
    });
  }

  function addWatch(node) {
    const [season, episode] = String(node.dataset.mmWatchAdd || "").split(":").map(Number);
    const movie = node.dataset.mmWatchAdd === "title";
    itemActions()?.openHistory({
      action: "history",
      direct: true,
      item: movie ? actionItem(state.presence?.synced) : episodeItem(season, episode),
      itemAccounts: movie ? watchAccounts() : watchAccounts(season, episode),
      onChanged: refreshPresence,
    });
  }

  function openEpisodeActions(node) {
    const actions = itemActions();
    if (!actions || !state.episode) return;
    const { season, episode } = state.episode;
    const find = (key) => state.presence?.[key]?.episodes?.find((row) => Number(row.season) === season && Number(row.episode) === episode);
    const history = find("synced");
    const clicked = node.closest("[data-mm-ep-live]")?.dataset.mmEpLive === "scrobble" ? find("scrobble") : history;
    const [provider, ...instance] = String(node.dataset.iaRef || "").split(":");
    void actions.openMenu({
      anchor: node,
      feature: "history",
      item: episodeItem(season, episode),
      refs: { present: history?.present || [], missing: [] },
      focus: node.dataset.iaRef ? { provider, instance: instance.join(":") || "default" } : null,
      epoch: Number(clicked?.epoch || history?.epoch) || 0,
      releaseDate: String(state.seasons.get(String(season))?.episodes?.find((row) => Number(row.episode) === episode)?.air_date || "").slice(0, 10) || null,
      scope: () => [...(root?.querySelectorAll("[data-mm-ep-live]") || [])],
      onChanged: refreshPresence,
    });
  }

  function ensure() {
    if (root) return root;
    root = document.createElement("div");
    root.id = "cw-media-modal";
    root.className = "cw-mm cw-page-media-modal";
    root.hidden = true;
    root.innerHTML = `<div class="cw-mm-backdrop" data-mm-close></div>
      <section class="cw-mm-card" role="dialog" aria-modal="true" aria-labelledby="cw-mm-title" tabindex="-1">
        <div class="cw-mm-hero" aria-hidden="true"><div class="cw-mm-hero-art"></div></div>
        <button class="cw-mm-close" type="button" data-mm-close aria-label="${TH("profile.media.close")}">${icon("close")}</button>
        <div class="cw-mm-body"></div>
      </section>`;
    document.body.appendChild(root);
    root.addEventListener("click", onClick);
    root.addEventListener("keydown", (event) => {
      const headNode = (event.key === "Enter" || event.key === " ") && event.target?.closest?.(".cw-mm-live-head[role=button]");
      if (!headNode) return;
      event.preventDefault();
      if (headNode.dataset.mmHub) void showInHub(headNode.dataset.mmHub);
      else void openDownloads(headNode.dataset.mmDownloads);
    });
    root.addEventListener("change", (event) => {
      if (!event.target.matches?.("[data-mm-season-picker]")) return;
      state.overviewSeason = Number(event.target.value);
      state.overviewChosenSeason = state.overviewSeason;
      state.seasonEpisodesExpanded = false;
      renderPanel();
      void loadSeason(state.overviewSeason);
    });
    root.addEventListener("toggle", (event) => {
      if (!event.target.matches?.("[data-mm-collection]") || !event.target.isConnected) return;
      if (collectionView) collectionView.open = event.target.open;
      if (event.target.open) void loadCollection();
    }, true);
    document.addEventListener("keydown", (event) => {
      if (state.over && event.key === "Tab") keepFocus(event);
      if (!root.hidden && event.altKey && (event.key === "ArrowLeft" || event.key === "ArrowRight") && root.contains(event.target) && !event.target?.closest?.("input,select,textarea")) {
        event.preventDefault();
        void step(event.key === "ArrowLeft" ? -1 : 1);
        return;
      }
      if (root.hidden || event.key !== "Escape" || document.querySelector(".cw-page-confirm[open]")) return;
      const overlay = ["ArtworkPicker", "ShelfEditor"].map((name) => window.CW?.[name]).find((tool) => tool?.isOpen?.());
      if (overlay) {
        event.preventDefault();
        event.stopImmediatePropagation();
        overlay.close();
        return;
      }
      if (document.getElementById("cw-trailer")?.classList.contains("show")) return;
      const statusMenu = root.querySelector("[data-mm-status-picker][open]");
      if (statusMenu) {
        event.preventDefault();
        event.stopImmediatePropagation();
        statusMenu.open = false;
        statusMenu.querySelector("summary")?.focus();
        return;
      }
      const menu = document.querySelector(".cw-card-action-menu");
      if (menu) {
        event.preventDefault();
        event.stopImmediatePropagation();
        menu.hidePopover();
        return;
      }
      if (!state.stacked && document.querySelector(`.cw-ia-pop:not([hidden]),.cw-ia-sheet-wrap:not([hidden])${state.over ? "" : ",.cx-backdrop"}`)) return;
      event.preventDefault();
      if (state.stacked || state.over) event.stopImmediatePropagation();
      close();
    }, true);
    window.addEventListener("cw:manual-watched-saved", () => {
      if (!root.hidden && !personView) void refreshPresence();
    });
    window.addEventListener("cw:downloads-changed", (event) => {
      if (root.hidden || event.detail?.read || !state.item || String(event.detail?.tmdb || "") !== tmdbOf(state.item) || event.detail?.type !== kindOf(state.item)) return;
      void loadDownloads(state.item, state.seq, DOWNLOAD_CHECKS);
    });
    window.addEventListener("cw:playlist-items-changed", (event) => {
      const detail = event.detail || {};
      if (root.hidden || !state.list || detail.endpoint !== state.list.endpoint || detail.op !== "remove") return;
      if (!["removed", "absent"].includes(detail.outcome) || detail.tmdb !== state.list.tmdb) return;
      state.list = null;
      void scheduleRender();
    });
    window.addEventListener("cw:shelf-changed", (event) => {
      if (root.hidden || personView || !state.item) return;
      if (event.detail?.loaded || event.detail?.id) void loadCollectionInfo(state.item, state.seq);
      void scheduleRender();
    });
    window.addEventListener("cw:shelf-cases", () => {
      if (!root.hidden && !personView && state.item) void scheduleRender();
    });
    return root;
  }

  function keepFocus(event) {
    const card = root.querySelector(".cw-mm-card");
    if (event.target?.closest?.("[role=dialog]") !== card) return;
    const items = [...card.querySelectorAll("a[href],button,select,input,textarea,summary,[tabindex='0']")].filter((node) => !node.disabled && node.getClientRects().length);
    const at = items.indexOf(document.activeElement);
    if (event.shiftKey ? at > 0 : at < items.length - 1) return;
    event.preventDefault();
    items.at(event.shiftKey ? -1 : 0)?.focus();
  }

  async function loadPresence(item) {
    try {
      const res = await fetch((window.CW?.ProfileViewAs?.scope || String)(`/api/profile/title?type=${kindOf(item)}&tmdb=${encodeURIComponent(tmdbOf(item))}`), { credentials: "same-origin", cache: "no-store" });
      const data = await res.json().catch(() => null);
      return res.ok && data?.ok ? data : null;
    } catch {
      return null;
    }
  }

  async function loadMeta(item) {
    try {
      return await window.CW?.Meta?.get?.(item, "media", { seriesInfo: true }) || null;
    } catch {
      return null;
    }
  }

  let progressPoll = 0;
  let progressRequest = 0;

  async function loadProgress(item, seq) {
    const request = ++progressRequest;
    let rows = [];
    let loading = false;
    if (document.documentElement?.dataset?.cwPermPlayback !== "off") {
      try {
        const tmdb = tmdbOf(item);
        const movie = kindOf(item) === "movie";
        let query = movie ? `tmdb=${encodeURIComponent(tmdb)}&page=1&page_size=50` : `show_tmdb=${encodeURIComponent(tmdb)}&page=1&page_size=250`;
        const res = await fetch((window.CW?.ProfileViewAs?.scope || String)(`/api/playback_progress/items?${query}`), { credentials: "same-origin", cache: "no-store" });
        const data = await res.json().catch(() => null);
        loading = !!data?.loading?.length;
        const items = Array.isArray(data?.items) ? data.items : [];
        const matches = movie
          ? items.filter((entry) => {
            if (String(entry?.media_type || "").toLowerCase() !== "movie") return false;
            const records = Array.isArray(entry.records) && entry.records.length ? entry.records : [entry];
            return records.some((record) => String(record?.ids?.tmdb || "") === tmdb);
          }).slice(0, 1)
          : items;
        const records = matches.flatMap((match) => (Array.isArray(match.records) && match.records.length ? match.records : [match]));
        rows = records.map((record, index) => ({
          rid: String(index),
          provider: String(record.provider || ""),
          instance: String(record.instance_id || "default"),
          label: record.provider_label || record.provider || "",
          instanceLabel: record.instance_label || "",
          pct: Number(record.progress_percent) || 0,
          remaining: Number(record.remaining_seconds) || 0,
          updated: record.updated_at || record.progress_at || "",
          season: record.season ?? null,
          episode: record.episode ?? null,
          episodeTitle: String(record.episode_title || ""),
          record,
        }));
        if (!movie) rows.sort((a, b) => (Date.parse(String(b.updated || "")) || 0) - (Date.parse(String(a.updated || "")) || 0));
      } catch {
        rows = [];
      }
    }
    if (seq !== state.seq || request !== progressRequest) return;
    state.progress = rows;
    if (state.tab === "overview") await scheduleRender(true);
    if (progressPoll) clearTimeout(progressPoll);
    progressPoll = 0;
    if (!loading) return;
    const poll = () => {
      if (seq !== state.seq || root.hidden) return;
      if (document.hidden) progressPoll = setTimeout(poll, 1500);
      else void loadProgress(item, seq);
    };
    progressPoll = setTimeout(poll, 1500);
  }

  const DOWNLOAD_POLL_MS = 15000;
  const DOWNLOAD_CHECKS = 4;
  let downloadPoll = 0;
  let downloadKinds = [];
  let downloadRequest = 0;
  const downloadsFit = () => !!tmdbOf(state.item) && downloadKinds.includes(kindOf(state.item));
  const stopDownloadPoll = () => {
    if (downloadPoll) clearTimeout(downloadPoll);
    downloadPoll = 0;
  };

  async function loadDownloads(item, seq, checks = 0) {
    stopDownloadPoll();
    const current = () => seq === state.seq && !root.hidden;
    const types = await (window.CW?.ItemActions?.downloadTypes?.() || []);
    if (!current()) return;
    const known = downloadsFit();
    downloadKinds = types;
    if (!downloadsFit()) return;
    if (!known && !personView) void scheduleRender();
    const request = ++downloadRequest;
    const full = state.tab === "downloads";
    const read = async (extra) => {
      try {
        const res = await fetch((window.CW?.ProfileViewAs?.scope || String)(`/api/requests/title?media_type=${kindOf(item)}&tmdb=${encodeURIComponent(tmdbOf(item))}${extra}`), { credentials: "same-origin", cache: "no-store" });
        const data = await res.json().catch(() => null);
        return res.ok && data?.ok ? data : null;
      } catch {
        return null;
      }
    };
    if (!state.downloads && state.downloadSaved == null) {
      state.downloadSaved = "";
      void read("&saved=1").then((data) => {
        if (!current() || state.downloads || !data?.saved) return;
        state.downloadSaved = data.saved;
        if (!personView) void scheduleRender();
      });
    }
    const rows = (await read(full ? "&full=1" : ""))?.servers || null;
    if (!current() || request !== downloadRequest) return;
    const changed = rows ? JSON.stringify(rows) !== JSON.stringify(state.downloads) : !state.downloads;
    if (rows) state.downloads = rows;
    state.downloadPanel?.update(state.downloads, !rows);
    if (changed && !personView) void scheduleRender();
    const busy = (state.downloads || []).some((row) => row.state === "downloading" || (full && row.downloads?.length));
    if (!busy && checks <= 0) return;
    const poll = () => {
      if (!current()) return;
      if (document.hidden) downloadPoll = setTimeout(poll, DOWNLOAD_POLL_MS);
      else void loadDownloads(item, seq, checks - 1);
    };
    stopDownloadPoll();
    downloadPoll = setTimeout(poll, DOWNLOAD_POLL_MS);
  }

  function downloadPanel() {
    if (state.downloadPanel) return state.downloadPanel;
    if (!window.CW?.DownloadsPanel) {
      const seq = state.seq;
      if (!state.downloadPanelFailed) void lazyScript("downloads-panel.js", "DownloadsPanel").catch(() => { state.downloadPanelFailed = true; }).then(() => { if (seq === state.seq) void scheduleRender(true); });
      return null;
    }
    const { item, seq } = state;
    state.downloadPanel = window.CW.DownloadsPanel.create({
      type: kindOf(item),
      tmdb: tmdbOf(item),
      item: () => actionItem(null),
      date: fmtIso,
      render: () => (seq === state.seq && state.tab === "downloads" && !personView ? scheduleRender(true).then(showDownloadFocus) : null),
      admin: canChangeArt() && !!itemActions(),
      canRequest: !!itemActions(),
      openDialog: openDownload,
      refresh: () => (seq === state.seq && !root.hidden ? loadDownloads(item, seq, DOWNLOAD_CHECKS) : null),
      art: { cover: downloadCover, still: downloadStill, backdrop: () => backdropUrl(item) },
      focus: state.downloadFocus,
    });
    if (state.downloads) state.downloadPanel.update(state.downloads);
    return state.downloadPanel;
  }

  function downloadCover(number) {
    const path = (state.meta?.detail?.seasons || []).find((row) => Number(row.season) === number)?.poster_path;
    return path ? tmdbImage(path, "w342") : posterUrl(state.item);
  }

  function downloadStill(season, entry) {
    const data = state.seasons.get(String(season));
    if (!data) void loadSeason(season);
    const rows = data?.episodes || [];
    const days = (value) => Math.abs(Date.parse(`${String(value || "").slice(0, 10)}T00:00:00Z`) - Date.parse(`${entry.date}T00:00:00Z`)) / 86400000;
    const same = rows.find((row) => Number(row.episode) === entry.number);
    const found = same && !(days(same.air_date) > 2) ? same : rows.find((row) => days(row.air_date) === 0);
    return found?.has_still ? stillUrl(season, found.episode) : "";
  }

  function closeDownloadPanel() {
    state.downloadPanel?.close();
    state.downloadPanel = null;
  }

  function showDownloadFocus() {
    if (state.tab !== "downloads" || root.hidden) return;
    if (state.downloadScroll && state.downloads) {
      state.downloadScroll = false;
      if (!root.querySelector(".cw-mm-body")?.scrollTop) scrollToTabs();
    }
    if (!state.downloadFocus) return;
    const node = root.querySelector(state.downloadFocus.episode != null ? ".cw-dlp-episode.is-focus" : ".cw-dlp-season.is-open");
    if (!node?.scrollIntoView) return;
    state.downloadFocus = null;
    node.scrollIntoView({ block: "center" });
  }

  async function openDownloads(where) {
    const [season, episode] = String(where || "").split(":").filter(Boolean).map(Number);
    if (Number.isInteger(season)) await go({ view: null, tab: "downloads", focus: { season, ...(Number.isInteger(episode) ? { episode } : {}) } });
    else {
      state.tab = "downloads";
      renderPanel();
      void loadDownloads(state.item, state.seq);
    }
    scrollToTabs();
    showDownloadFocus();
  }

  const scrollToTabs = () => root.querySelector(".cw-mm-tabs")?.scrollIntoView?.({ block: "start" });

  const DOWNLOAD_ICONS = { available: "download_done", partly_available: "incomplete_circle", downloading: "downloading", requested: "cloud_download", waiting: "schedule", not_monitored: "search_off", not_requested: "download", unavailable: "cloud_off" };

  function downloadLook(target) {
    const say = (key, vars) => T(`library.downloads.${key}`, vars);
    const saved = { available: "available", partly_available: "partly", requested: "missing", waiting: "waiting", not_monitored: "notMonitored", not_requested: "notAdded" };
    const read = window.CW?.ItemActions?.downloadState;
    if (!state.downloads?.length || !read) {
      const known = target.type === "title" ? state.downloadSaved : "";
      return known in saved ? { state: known, text: say(saved[known]) } : { state: "", text: "" };
    }
    const looks = state.downloads.map((row) => {
      const season = target.type === "title" ? null : (row.seasons || []).find((entry) => entry.number === Number(target.season));
      if (!season || !row.item_id) return read(row, isMovie());
      const text = say("episodes", { done: season.available, count: season.episodes });
      if (season.available && season.available >= season.episodes) return { state: "available", text: say("available") };
      if ((row.downloads || []).some((entry) => (entry.seasons || []).includes(season.number))) return { state: target.type === "episode" ? "" : "downloading", text: target.type === "episode" ? "" : say("panel.downloading") };
      if (season.available) return target.type === "episode" ? { state: "", text: "" } : { state: "partly_available", text };
      return season.monitored && row.monitored ? { state: "requested", text: say("missing") } : { state: "not_monitored", text: say("notMonitored") };
    });
    const best = looks.sort((a, b) => DOWNLOAD_LOOKS.indexOf(a.state) - DOWNLOAD_LOOKS.indexOf(b.state))[0];
    return best.state === "requested" && target.type === "title" && isMovie() && state.downloads.every((row) => row.released === false || row.state !== "requested") ? { ...best, state: "waiting" } : best;
  }
  const DOWNLOAD_LOOKS = ["available", "partly_available", "", "downloading", "requested", "waiting", "not_monitored", "not_requested", "unavailable"];

  function downloadButton(target) {
    if (!downloadsFit()) return "";
    const look = downloadLook(target);
    const label = [T("library.downloads.title"), look.text].filter(Boolean).join(": ");
    const where = target.type === "title" ? "title" : target.type === "season" ? `${target.season}` : `${target.season}:${target.episode}`;
    return `<button type="button" class="cw-mm-btn is-icon" data-mm-downloads="${esc(where)}" title="${esc(label)}" aria-label="${esc(label)}">${icon(DOWNLOAD_ICONS[look.state] || "download")}</button>`;
  }

  let compactMediaCard = document.documentElement.dataset.cwMediaCard === "compact";

  function setMediaCardStyle(value) {
    compactMediaCard = value === "compact";
    document.querySelectorAll("select[data-cw-media-card]").forEach((control) => {
      control.value = compactMediaCard ? "compact" : "full";
      window.CW?.IconSelect?.enhance?.(control, { className: "cw-plain-select" });
    });
  }

  function canOpen(item) {
    return !compactMediaCard && !!tmdbOf(item);
  }

  async function open(item, options = {}) {
    if (!canOpen(item)) return false;
    ensure();
    window.CW?.ArtworkPicker?.close?.();
    window.CW?.ShelfEditor?.close?.();
    void window.CW?.Shelf?.load?.();
    const host = options.host || document.body;
    if (root.parentNode !== host) host.appendChild(root);
    state.host = options.host || null;
    state.stacked = !!(options.stacked || options.host);
    root.classList.toggle("is-stacked", state.stacked);
    state.over = !!options.over;
    document.documentElement.classList[state.over ? "add" : "remove"]("cw-mm-over");
    if (root.hidden) state.lastFocus = document.activeElement;
    const first = state.stepLayers[0];
    state.stepLayers = [];
    void first?.dismiss();
    state.cw = options.cw || null;
    state.list = options.list?.endpoint ? { endpoint: String(options.list.endpoint), name: String(options.list.name || ""), tmdb: tmdbOf(item), kind: kindOf(item) } : null;
    const downloads = options.downloads || null;
    state.trail = [{ item: titleItem(item), view: downloads ? null : viewOf(item, options.view || null), person: null, tab: downloads ? "downloads" : "overview", scroll: 0, ...(downloads?.season != null ? { focus: downloads } : {}) }];
    state.trailAt = 0;
    root.querySelectorAll("details[open]").forEach((details) => { details.open = false; });
    root.hidden = false;
    if (window.CW?.MobileUI?.mobile() && !root.mobileLayer) root.mobileLayer = window.CW.MobileUI.overlay(root, close);
    document.documentElement.classList.add("cw-mm-open");
    const shown = show(state.trail[0], true);
    state.downloadScroll = !!downloads;
    return shown;
  }

  const sameTitleAs = (item) => !!state.item && tmdbOf(state.item) === tmdbOf(item) && kindOf(state.item) === kindOf(item);
  const currentView = () => (state.episode ? { ...state.episode } : state.seasonView != null ? { season: state.seasonView } : null);

  function applyView(entry) {
    const view = entry.view || null;
    state.episode = view?.episode != null ? { season: view.season, episode: view.episode } : null;
    state.seasonView = view && view.episode == null ? view.season : null;
    state.tab = entry.tab || "overview";
    if (state.tab !== "downloads" || entry.focus) closeDownloadPanel();
    state.downloadFocus = entry.focus || null;
    state.downloadScroll = false;
    if (entry.overviewSeason !== undefined) state.overviewSeason = entry.overviewSeason;
    if (entry.season !== undefined) state.season = entry.season;
    personView = entry.person != null ? { id: entry.person, loading: true } : null;
    const season = state.episode?.season ?? state.seasonView;
    if (season != null && state.item) void loadSeason(season);
    return personView ? loadPerson(personView) : null;
  }

  function afterView(entry) {
    const body = root.querySelector(".cw-mm-body");
    if (body) body.scrollTop = entry.scroll || 0;
    (root.querySelector("#cw-mm-title[tabindex]") || root.querySelector(".cw-mm-card"))?.focus({ preventScroll: true });
  }

  async function show(entry, fresh = false) {
    if (!fresh && sameTitleAs(entry.item)) {
      const pending = applyView(entry);
      render();
      afterView(entry);
      if (state.tab === "downloads") void loadDownloads(state.item, state.seq);
      await pending;
      if (pending && state.trail[state.trailAt] === entry) {
        const body = root.querySelector(".cw-mm-body");
        if (body) body.scrollTop = entry.scroll || 0;
      }
      return true;
    }
    return loadTitle(entry);
  }

  function remember() {
    const entry = state.trail[state.trailAt];
    if (!entry || !root) return;
    Object.assign(entry, { scroll: root.querySelector(".cw-mm-body")?.scrollTop || 0, tab: state.tab, overviewSeason: state.overviewSeason, season: state.season });
  }

  function pushStepLayer() {
    if (!window.CW?.MobileUI?.mobile() || !root?.mobileLayer) return;
    const layer = window.CW.MobileUI.layer(() => {}, () => {
      const index = state.stepLayers.indexOf(layer);
      if (index >= 0) state.stepLayers.splice(index, 1);
      if (!root.hidden) void move(-1);
    });
    state.stepLayers.push(layer);
  }

  function move(delta) {
    const at = state.trailAt + delta;
    if (!root || root.hidden || at < 0 || at >= state.trail.length) return false;
    remember();
    state.trailAt = at;
    return show(state.trail[at]);
  }

  function step(delta) {
    const at = state.trailAt + delta;
    if (!root || root.hidden || at < 0 || at >= state.trail.length) return false;
    if (delta < 0) void state.stepLayers.pop()?.dismiss();
    else pushStepLayer();
    return move(delta);
  }

  function go(entry) {
    if (!root || root.hidden) return false;
    remember();
    const next = { item: state.item, view: null, person: null, tab: "overview", scroll: 0, ...entry };
    state.trail = [...state.trail.slice(0, state.trailAt + 1), next];
    state.trailAt = state.trail.length - 1;
    pushStepLayer();
    return show(next);
  }

  async function loadTitle(entry) {
    const item = entry.item;
    const seq = ++state.seq;
    personView = null;
    collectionView = null;
    closeDownloadPanel();
    const sameTitle = sameTitleAs(item);
    Object.assign(state, {
      item,
      meta: window.CW?.Meta?.peek?.(item) || null,
      presence: null,
      loading: true,
      presenceLoading: true,
      actionTargets: null,
      actionOthers: null,
      actionPairless: null,
      tab: "overview",
      historyExpanded: false,
      statusBusy: false,
      seasons: sameTitle ? new Map([...state.seasons].filter(([, data]) => !data.loading && !data.error)) : new Map(),
      season: null,
      overviewSeason: null,
      overviewChosenSeason: null,
      seasonPickerOpen: false,
      seasonEpisodesExpanded: false,
      episode: null,
      seasonView: null,
      progress: null,
      downloads: null,
      downloadSaved: null,
      downloadPanelFailed: false,
      collection: null,
      collectionCopy: 0,
    });
    const person = applyView(entry);
    render();
    afterView(entry);
    void loadProgress(item, seq);
    void loadCwNote(item, seq);
    void loadDownloads(item, seq);
    if (itemActions()) void loadActionTargets(seq);
    await Promise.all([
      person,
      loadMeta(item).then((meta) => {
        if (seq !== state.seq || root.hidden) return;
        state.meta = meta || state.meta;
        state.loading = false;
        void scheduleRender();
      }),
      loadPresence(item).then((presence) => {
        if (seq !== state.seq || root.hidden) return;
        state.presence = presence;
        state.presenceLoading = false;
        void (window.CW?.Shelf?.load?.() || Promise.resolve()).then(() => loadCollectionInfo(item, seq));
        if (!isMovie()) {
          const latest = watchedEpisodes().sort((a, b) => Number(b.season) - Number(a.season) || Number(b.episode) - Number(a.episode))[0];
          if (latest) void loadSeason(latest.season);
        }
        void scheduleRender();
      }),
    ]);
    if (seq === state.seq && !root.hidden) await scheduleRender();
    if (seq === state.seq && !root.hidden && entry.scroll && state.trail[state.trailAt] === entry) {
      const body = root.querySelector(".cw-mm-body");
      if (body) body.scrollTop = entry.scroll;
    }
    return true;
  }

  const navigate = (item) => go({ item: titleItem(item), view: viewOf(item) });

  function close() {
    window.CW?.ArtworkPicker?.close?.();
    window.CW?.ShelfEditor?.close?.();
    if (!root || root.hidden) return;
    closeDownloadPanel();
    const layer = root.mobileLayer;
    root.mobileLayer = null;
    void layer?.dismiss();
    state.stepLayers = [];
    state.trail = [];
    state.trailAt = -1;
    state.seq += 1;
    root.hidden = true;
    state.cw = null;
    state.cwNote = null;
    state.list = null;
    if (root.parentNode !== document.body) document.body.appendChild(root);
    state.over = false;
    document.documentElement.classList.remove("cw-mm-open", "cw-mm-over");
    const focus = state.lastFocus;
    state.lastFocus = null;
    if (focus && typeof focus.focus === "function") focus.focus({ preventScroll: true });
  }

  function scheduleRender(panelOnly = false) {
    if (pendingRender?.seq === state.seq) {
      pendingRender.panelOnly &&= panelOnly;
      return pendingRender.promise;
    }
    const update = { seq: state.seq, panelOnly };
    pendingRender = update;
    update.promise = new Promise((resolve) => {
      window.requestAnimationFrame(() => {
        if (pendingRender === update) pendingRender = null;
        if (update.seq === state.seq && root && !root.hidden) {
          if (update.panelOnly) renderPanel();
          else render();
        }
        resolve();
      });
    });
    return update.promise;
  }

  function renderKey(node) {
    if (node.nodeType !== 1) return node.nodeName;
    const attrs = renderedAttributes.get(node) || new Map([...node.attributes].map(({ name, value }) => [name, value]));
    const identity = attrs.get("id") || attrs.get("data-mm-key") || [...attrs].filter(([name]) => /^data-(mm-|ia-)/.test(name)).map(([name, value]) => `${name}:${value}`).join("|") || attrs.get("data-src") || attrs.get("src") || attrs.get("href") || (attrs.get("class") || "").split(" ")[0];
    return `${node.nodeName}:${identity}`;
  }

  function patchChildren(host, source) {
    const available = new Map();
    for (const child of host.childNodes) {
      const key = renderKey(child);
      if (!available.has(key)) available.set(key, []);
      available.get(key).push(child);
    }
    let cursor = host.firstChild;
    for (const next of [...source.childNodes]) {
      const current = available.get(renderKey(next))?.shift() || next.cloneNode(false);
      if (current !== cursor) host.insertBefore(current, cursor);
      if (current.nodeType === 1) {
        const previous = renderedAttributes.get(current) || new Map([...current.attributes].map(({ name, value }) => [name, value]));
        const attributes = new Map([...next.attributes].map(({ name, value }) => [name, value]));
        for (const [name] of previous) if (!attributes.has(name)) current.removeAttribute(name);
        for (const [name, value] of attributes) if (previous.get(name) !== value) current.setAttribute(name, value);
        if (current.tagName === "OPTION" && previous.has("selected") !== attributes.has("selected")) current.selected = attributes.has("selected");
        renderedAttributes.set(current, attributes);
        patchChildren(current, next);
      } else if (current.nodeValue !== next.nodeValue) current.nodeValue = next.nodeValue;
      cursor = current.nextSibling;
    }
    for (const children of available.values()) for (const child of children) child.remove();
  }

  function patchContent(host, html) {
    const template = document.createElement("template");
    template.innerHTML = html;
    const body = root?.querySelector(".cw-mm-body");
    const scroll = body?.scrollTop;
    const focused = document.activeElement;
    patchChildren(host, template.content);
    if (focused?.isConnected && document.activeElement !== focused) focused.focus({ preventScroll: true });
    if (body && body.scrollTop !== scroll) body.scrollTop = scroll;
  }

  let heroSrc = "";

  function syncHero() {
    const art = root?.querySelector(".cw-mm-hero-art");
    if (!art?.style || !state.item) return;
    const ep = state.episode ? episodeData(state.episode.season, state.episode.episode) : null;
    const src = ep?.has_still ? stillUrl(state.episode.season, state.episode.episode).replace("size=w300", "size=w780") : backdropUrl(state.item);
    if (src === heroSrc) return;
    heroSrc = src;
    art.style.backgroundImage = `url("${src}")`;
  }

  function render() {
    const body = root?.querySelector(".cw-mm-body");
    if (!body) return;
    syncHero();
    if (personView) { patchContent(body, personPanel()); return; }
    if (state.episode) {
      patchContent(body, episodeDetail());
      return;
    }
    if (state.seasonView != null) {
      patchContent(body, seasonDetail());
      return;
    }
    patchContent(body, `${navBar()}${tagline()}${top()}${livesCard()}${collectionSection()}${tabs()}<div class="cw-mm-panel" role="tabpanel">${panel()}</div>`);
    const logo = body.querySelector(".cw-mm-title-logo");
    const label = body.querySelector(".cw-mm-title-text");
    if (logo && label && logo.getAttribute("src") !== logo.dataset.src) {
      label.hidden = false;
      logo.onload = () => { logo.hidden = false; label.hidden = true; };
      logo.onerror = () => { logo.hidden = true; label.hidden = false; };
      logo.src = logo.dataset.src;
    }
  }

  function renderPanel() {
    if (state.episode || personView || state.seasonView != null) { render(); return; }
    const host = root?.querySelector(".cw-mm-panel");
    if (host) patchContent(host, panel());
    root?.querySelectorAll("[data-mm-tab]").forEach((btn) => {
      const active = btn.dataset.mmTab === state.tab;
      if (btn.classList.contains("active") !== active) btn.classList.toggle("active", active);
      if (btn.getAttribute("aria-selected") !== String(active)) btn.setAttribute("aria-selected", String(active));
    });
  }

  function tagline() {
    const text = state.meta?.tagline;
    return text ? `<p class="cw-mm-tagline">${esc(text)}</p>` : "";
  }

  function top() {
    const { item, meta } = state;
    const movie = isMovie();
    const detail = meta?.detail || {};
    const title = meta?.title || item?.title || T("profile.media.untitled");
    const year = meta?.year || item?.year || "";
    const seasons = Number(detail.number_of_seasons) || 0;
    const episodes = Number(detail.number_of_episodes) || 0;
    const chips = [
      meta?.certification || "",
      movie ? runtimeLabel(meta?.runtime_minutes) : (seasons ? plural(seasons, "season") : ""),
      !movie && episodes ? plural(episodes, "episode") : "",
      !movie ? detail.status || "" : "",
    ].filter(Boolean);
    const genres = Array.isArray(meta?.genres) ? meta.genres.slice(0, 3) : [];
    const overview = meta?.overview || (state.loading ? T("profile.media.loadingDetails") : T("profile.media.noDescription"));
    const tmdb = tmdbOf(item);
    return `<div class="cw-mm-top">
      <img class="cw-mm-poster" src="${esc(posterUrl(item))}" alt="" decoding="async" onerror="${placeholder}">
      <div class="cw-mm-heading">
        <h2 id="cw-mm-title" aria-label="${esc(title)}"><span class="cw-mm-title-text">${esc(title)}</span>${tmdb ? `<img class="cw-mm-title-logo" data-src="/art/tmdb/${artType(item)}/${encodeURIComponent(tmdb)}?kind=logo&av=${document.documentElement.dataset.cwArt || "t"}&size=w500${artChoice(item)}" alt="" hidden>` : ""}</h2>
        <p class="cw-mm-sub">${esc([year, movie ? T("profile.media.movie") : T("profile.media.tvSeries")].filter(Boolean).join(" • "))}</p>
        <div class="cw-mm-chips">${chips.map((chip) => `<span class="cw-mm-chip">${esc(chip)}</span>`).join("")}${genres.map((genre) => `<span class="cw-mm-chip is-genre">${esc(genre)}</span>`).join("")}</div>
        <div class="cw-mm-actions">${actions()}</div>
        <p class="cw-mm-overview">${esc(overview)}</p>
      </div>
    </div>`;
  }

  function listItemShown() {
    return !!state.list && !!state.item && tmdbOf(state.item) === state.list.tmdb && kindOf(state.item) === state.list.kind;
  }

  function removeFromList() {
    if (!listItemShown() || typeof window.openManualWatchedModal !== "function") return;
    const item = state.item;
    const meta = state.meta || {};
    void window.openManualWatchedModal({
      playlist: { endpoint: state.list.endpoint, op: "remove" },
      item: { tmdb: tmdbOf(item), type: kindOf(item), title: meta.title || item.title || "", year: meta.year || item.year || "", imdb: meta.ids?.imdb || item.ids?.imdb || "" },
    });
  }

  function actions() {
    const { item, meta } = state;
    const tmdb = tmdbOf(item);
    const imdb = meta?.ids?.imdb || item?.ids?.imdb || "";
    const out = [];
    if (window.CW?.Trailer?.has?.(meta)) out.push(`<button class="cw-mm-btn" type="button" data-mm-trailer aria-label="${TH("profile.media.watchTrailer")}">${icon("play_arrow")}<span class="cw-mm-btn-label">${TH("profile.media.watchTrailer")}</span></button>`);
    if (listItemShown()) out.push(`<button class="cw-mm-btn" type="button" data-mm-list-remove aria-label="${TH("playlists.quick.removeTitle")}">${icon("playlist_remove")}<span class="cw-mm-btn-label">${TH("playlists.quick.removeTitle")}</span></button>`);
    out.push(`<a class="cw-mm-btn" href="https://www.themoviedb.org/${artType(item)}/${encodeURIComponent(tmdb)}" target="_blank" rel="noopener">TMDB</a>`);
    if (imdb) out.push(`<a class="cw-mm-btn" href="https://www.imdb.com/title/${encodeURIComponent(imdb)}/" target="_blank" rel="noopener">IMDb</a>`);
    const score = Number(meta?.detail?.vote_average) || (Number(meta?.score) || 0) / 10;
    if (score > 0) {
      const votes = Number(meta?.vote_count) || 0;
      out.push(`<span class="cw-mm-score" title="${votes ? TH("profile.media.tmdbScoreVotes", {votes: Number(votes)}) : TH("profile.media.tmdbScore")}">${ring(score.toFixed(1), score * 10, "blue")}<span><strong>TMDB</strong><small>${votes ? TH("profile.media.votes", {votes: compactFmt.format(votes)}) : T("profile.media.score")}</small></span></span>`);
    }
    const rating = state.presence?.ratings;
    const hint = rating?.rating == null ? "" : rating.agree === false ? T("profile.media.scoresDiffer") : rating.rating_adjusted ? T("profile.media.equivalent") : T("profile.media.same");
    out.push(ratingScore({ type: "title" }, hint));
    return out.join("");
  }

  const ring = (value, pct, tone) => `<span class="cw-mm-ring" style="--p:${Math.max(0, Math.min(100, Math.round(pct)))};--tone:var(--mm-${tone})"><b>${esc(value)}</b></span>`;

  function liveSummary(key, entry) {
    const have = entry.present.length;
    const total = have + (entry.missing?.length || 0);
    if (key === "ratings" && entry.rating != null) return `★ ${entry.rating}`;
    if (key === "scrobble") return plural(entry.count, "scrobble");
    if (key === "collection") return plural(have, "service");
    if (key === "synced" && !isMovie() && Array.isArray(entry.episodes)) return plural(entry.episodes.length, "episode");
    if (key === "synced") return plural(entry.count, "play");
    return T("dashboard.syncbar.progressOf", { done: have, total });
  }

  const COLL_PACKAGING = { keep_case: T("profile.media.pack.keepCase"), steelbook: "Steelbook", digipak: "Digipak", mediabook: "Mediabook", slipcover: "Slipcover", box_set: "Box set", other: T("profile.media.pack.other") };
  const COLL_CONDITIONS = { mint: T("profile.media.cond.mint"), like_new: T("profile.media.cond.likeNew"), good: T("profile.media.cond.good"), fair: T("profile.media.cond.fair"), poor: T("profile.media.cond.poor") };
  const COLL_RES = { uhd_4k: "4K", hd_1080p: "1080p", hd_1080i: "1080i", hd_720p: "720p", sd_576p: "576p", sd_576i: "576i", sd_480p: "480p", sd_480i: "480i" };
  const COLL_HDR = { dolby_vision: "Dolby Vision", hdr10_plus: "HDR10+", hdr10: "HDR10", hlg: "HLG" };
  const COLL_AUDIO = { dolby_atmos: "Dolby Atmos", dolby_digital_plus_atmos: "Dolby Digital Plus Atmos", dolby_truehd: "Dolby TrueHD", dolby_digital_plus: "Dolby Digital Plus", dolby_digital: "Dolby Digital", dts_x: "DTS:X", dts_ma: "DTS-HD MA", dts_hr: "DTS-HD HRA", dts: "DTS", lpcm: "LPCM", flac: "FLAC", aac: "AAC" };

  function inCollection() {
    return (state.presence?.collection?.present || []).length > 0;
  }

  function collectionAdds() {
    const info = state.collection;
    return Boolean(info && (info.entry || info.synced) && info.canEdit && canEditShelf());
  }

  async function loadCollectionInfo(item, seq) {
    const tmdb = tmdbOf(item);
    const onShelf = tmdb ? window.CW?.Shelf?.peek?.(artType(item), tmdb) : null;
    if (!tmdb || (!onShelf && !inCollection())) {
      state.collection = null;
      return;
    }
    try {
      const res = await fetch(`/api/profile/shelf/${artType(item)}/${encodeURIComponent(tmdb)}`, { credentials: "same-origin", cache: "no-store" });
      const data = await res.json().catch(() => null);
      if (seq !== state.seq || state.item !== item) return;
      state.collection = res.ok && data?.ok ? { entry: data.entry || null, synced: data.synced || null, canEdit: data.can_edit === true } : null;
    } catch {
      if (seq !== state.seq) return;
      state.collection = null;
    }
    void scheduleRender();
  }

  function collectionRows(rows) {
    const shown = rows.filter(([, value]) => value !== "" && value != null);
    return shown.length ? shown.map(([label, value]) => `<div class="cw-mm-coll-row"><dt>${esc(label)}</dt><dd>${esc(value)}</dd></div>`).join("") : "";
  }

  function collectionDate(value) {
    const parts = String(value || "").split("-").map(Number);
    if (parts.length !== 3 || parts.some((n) => !Number.isFinite(n))) return "";
    return dateFmt.format(new Date(parts[0], parts[1] - 1, parts[2]));
  }

  function collectionSection() {
    const info = state.collection;
    if (!info || (!info.entry && !info.synced)) return "";
    const copies = info.entry?.copies || [];
    const index = Math.min(Math.max(0, Number(state.collectionCopy) || 0), Math.max(0, copies.length - 1));
    const copy = copies[index] || null;
    const media = info.synced?.media_info || {};
    const format = copy?.format || info.synced?.format || "";
    const shelf = window.CW?.Shelf || {};
    const tmdb = tmdbOf(state.item);
    const disc = shelf.discUrl?.(artType(state.item), tmdb, format) || "";
    const caseKind = shelf.caseKind?.(format, copy?.packaging || "") || "plain";
    const cover = shelf.caseHtml?.({ format, packaging: copy?.packaging || "", poster: posterUrl(state.item) }) || `<span class="cw-case" data-case="plain"><img class="cw-case-art" src="${esc(posterUrl(state.item))}" alt=""></span>`;
    const status = info.entry ? shelf.statuses?.[info.entry.status] || T("profile.media.owned") : T("profile.media.inCollection");
    const statusLine = [status, copies.length ? T("profile.media.copies", {count: copies.length}) : ""].filter(Boolean).join(" · ");
    const pill = shelf.pill?.({ format, media, service: copy?.service }) || "";
    const tabs = copies.length > 1 ? `<div class="cw-mm-coll-tabs" role="tablist" aria-label="${TH("profile.media.copiesLabel")}">${copies.map((row, i) => `<button type="button" role="tab" aria-selected="${i === index}" class="cw-mm-coll-tab${i === index ? " is-active" : ""}" data-mm-coll-copy="${i}">${esc([shelf.formats?.[row.format] || row.format, row.edition || COLL_PACKAGING[row.packaging]].filter(Boolean).join(" · "))}</button>`).join("")}</div>` : "";
    const scope = state.item && !isMovie() ? [[T("profile.media.season"), copy?.season != null ? T("profile.media.seasonN", {n: String(copy.season)}) : ""], [T("profile.media.volume"), copy?.volume || ""]] : [];
    const groups = [
      [T("profile.media.pictureSound"), collectionRows([[T("profile.media.format"), shelf.formats?.[format] || ""], [T("profile.media.resolution"), COLL_RES[media.resolution] || ""], ["HDR", COLL_HDR[media.hdr] || ""], [T("profile.media.audio"), [COLL_AUDIO[media.audio], media.audio_channels].filter(Boolean).join(" ")]])],
      [T("profile.media.edition"), copy ? collectionRows([[T("profile.media.edition"), copy.edition || ""], [T("profile.media.packaging"), COLL_PACKAGING[copy.packaging] || ""], [T("profile.media.region"), copy.region || ""], [T("profile.media.discs"), copy.discs || ""], ...scope]) : ""],
      [T("profile.media.purchase"), copy ? collectionRows([[T("profile.media.acquired"), collectionDate(copy.purchased)], [T("profile.media.store"), copy.store || ""], [T("profile.media.price"), copy.price != null ? shelf.money?.(copy.price) || String(copy.price) : ""], [T("profile.media.service"), copy.service?.name || ""]]) : ""],
      [T("profile.media.shelf"), copy ? collectionRows([[T("profile.media.location"), copy.shelf || ""], [T("profile.media.condition"), COLL_CONDITIONS[copy.condition] || ""], [T("profile.media.lentTo"), copy.lent_to || ""]]) : ""],
    ].filter(([, rows]) => rows);
    const actions = collectionAdds()
      ? `${copy ? `<button type="button" class="cw-mm-btn" data-mm-coll-edit="${index}">${icon("edit")}${TH("profile.media.editCopy")}</button>` : ""}<button type="button" class="cw-mm-btn" data-mm-coll-add>${icon("add")}${info.entry ? T("profile.media.addCopy") : T("profile.media.addShelf")}</button>`
      : "";
    return `<section class="cw-mm-coll" aria-label="${TH("profile.media.lives.collection")}">
      <div class="cw-mm-coll-art${disc ? " has-disc" : ""}${info.entry?.status === "wishlist" ? " is-wishlist" : ""}" data-case="${esc(caseKind)}" aria-hidden="true">
        ${shelf.sceneHtml?.({ cover, disc }) || cover}
      </div>
      <div class="cw-mm-coll-main">
        <div class="cw-mm-coll-head"><h3>${TH("profile.media.lives.collection")}</h3><span>${esc(statusLine)}</span>${pill}</div>
        ${tabs}
        ${groups.length ? `<div class="cw-mm-coll-grid">${groups.map(([title, rows]) => `<dl class="cw-mm-coll-group"><span>${esc(title)}</span>${rows}</dl>`).join("")}</div>` : ""}
        ${actions ? `<div class="cw-mm-coll-actions">${actions}</div>` : ""}
      </div>
    </section>`;
  }

  function hubHash(key) {
    const route = HUB_ROUTES[key];
    const title = String(state.item?.title || state.meta?.title || "").trim();
    if (!route || !title) return "";
    const type = isMovie() ? "movie" : key === "synced" || key === "scrobble" ? "show" : "";
    return `${route}?q=${encodeURIComponent(title)}${type ? `&type=${type}` : ""}`;
  }

  async function showInHub(key) {
    const hash = hubHash(key);
    if (!hash) return;
    const layer = root.mobileLayer;
    const over = state.over;
    root.mobileLayer = null;
    close();
    await layer?.dismiss();
    if (over) await window.cxCloseModal?.();
    if (window.location.pathname === "/hub") window.location.hash = hash;
    else window.location.href = `/hub#${hash}`;
  }

  function livesSection(content) {
    return `<section class="cw-mm-lives"><h3>${TH("profile.media.providers")}</h3>${content}</section>`;
  }

  const DOWNLOAD_ORDER = ["downloading", "available", "partly_available", "requested", "not_monitored", "not_requested", "unavailable"];

  function downloadsTile() {
    const read = window.CW?.ItemActions?.downloadState;
    if (!read || !state.downloads?.length) return "";
    const rows = state.downloads.map((row) => ({ row, info: read(row, isMovie()) })).sort((a, b) => DOWNLOAD_ORDER.indexOf(a.info.state) - DOWNLOAD_ORDER.indexOf(b.info.state));
    const lead = rows[0].info;
    const chips = rows.map(({ row, info }) => {
      const label = [`${row.label}: ${info.text}`, info.note].filter(Boolean).join(". ");
      const logo = window.CW?.ProviderMeta?.logoPath?.(row.kind) || "";
      const sign = info.stuck ? "priority_high" : info.state === "downloading" ? "arrow_downward" : info.on ? "check" : "";
      const mark = sign ? `<span class="cw-mm-provider-mark material-symbols-rounded" aria-hidden="true">${sign}</span>` : "";
      const inner = `${logo ? `<img src="${esc(logo)}" alt="" loading="lazy">` : `<b>${esc(String(row.label).slice(0, 2))}</b>`}${mark}`;
      const look = `cw-mm-provider${info.on || info.stuck ? "" : " is-missing"}`;
      return `<span class="${look}" title="${esc([label, info.problem].filter(Boolean).join(". "))}">${inner}</span>`;
    }).join("");
    return `<div class="cw-mm-live cw-mm-downloads${lead.on ? " is-on" : ""}" data-mm-live="downloads">
      <div class="cw-mm-live-head" role="button" tabindex="0" data-mm-downloads="title">${icon("download")}<strong>${TH("library.downloads.title")}</strong><span title="${esc(lead.problem || lead.note || "")}">${esc(lead.text)}</span></div>
      <div class="cw-mm-live-chips">${chips}</div>
    </div>`;
  }

  function openDownload(ref) {
    itemActions()?.openHistory({ item: actionItem(null), action: "download", direct: true, download: ref });
  }

  function livesCard() {
    const presence = state.presence;
    if (!presence) {
      const tile = downloadsTile();
      return livesSection(`<p class="cw-mm-muted">${TH(state.presenceLoading ? "profile.media.checkingProviders" : "profile.media.syncUnavailable")}</p>${tile ? `<div class="cw-mm-live-grid">${tile}</div>` : ""}`);
    }
    const tiles = LIVES.filter(([key]) => key in presence).map(([key, symbol, label]) => {
      const entry = presence[key];
      const present = entry?.present || [];
      const synced = present.length > 0;
      const feature = liveFeature(key);
      const missing = feature && key !== "scrobble" ? missingRefs(key) : (synced ? entry.missing || [] : []);
      const latest = key === "scrobble" && !isMovie() && itemActions()
        ? (entry?.episodes || []).reduce((best, row) => (!best || Number(row.epoch) > Number(best.epoch) ? row : best), null)
        : null;
      const chipList = [...present.map((ref) => providerChip(ref, false, !!feature, latest)), ...missing.map((ref) => providerChip(ref, true, !!feature, latest))];
      if (feature && key !== "scrobble" && otherRefs(key).length) chipList.push(`<button type="button" class="cw-mm-provider is-more" data-ia-chip data-ia-more title="${TH("profile.media.addAnother")}" aria-label="${TH("profile.media.addAnother")}" aria-haspopup="dialog">${icon("add")}</button>`);
      const chips = chipList.length ? `<div class="cw-mm-live-chips">${chipList.join("")}</div>` : "";
      const empty = feature && key !== "scrobble" && state.actionPairless?.has(feature) ? T("profile.media.noPair") : T("profile.media.notSynced");
      const hub = synced && hubHash(key) ? ` role="button" tabindex="0" data-mm-hub="${esc(key)}" title="${TH("profile.media.showInHub")}"` : "";
      return `<div class="cw-mm-live${synced ? " is-on" : ""}${feature ? " has-actions" : ""}" data-mm-live="${esc(key)}">
        <div class="cw-mm-live-head"${hub}>${icon(symbol)}<strong>${esc(label)}</strong><span>${esc(synced ? liveSummary(key, entry) : empty)}</span></div>
        ${chips}
      </div>`;
    }).join("");
    return livesSection(`<div class="cw-mm-live-grid">${tiles}${downloadsTile()}</div>`);
  }

  function removable() {
    const presence = state.presence;
    return !!presence && !!itemActions() && (isMovie() ? ["watchlist", "synced", "ratings", "collection"] : ["watchlist"]).some((key) => (presence[key]?.present || []).length);
  }

  function tabs() {
    const movie = isMovie();
    return `<nav class="cw-mm-tabs" role="tablist">${TABS.filter(([key]) => !(movie && key === "episodes") && (key !== "downloads" || downloadsFit())).map(([key, label]) => `<button type="button" role="tab" class="${state.tab === key ? "active" : ""}" aria-selected="${state.tab === key}" data-mm-tab="${key}">${esc(label)}</button>`).join("")}</nav>`;
  }

  function panel() {
    if (state.tab === "episodes") return episodesTab();
    if (state.tab === "cast") return castTab();
    if (state.tab === "media") return mediaTab();
    if (state.tab === "similar") return similarTab();
    if (state.tab === "downloads") return downloadPanel()?.html() || empty(T(state.downloadPanelFailed ? "library.downloads.panel.failed" : "library.downloads.panel.checking"));
    return overviewTab() + collectionPanel();
  }

  const empty = (text) => `<div class="cw-mm-empty">${esc(text)}</div>`;

  const watchReady = () => !state.presenceLoading && !!state.presence;

  function watchedEpisodes() {
    const episodes = new Map();
    for (const entry of [state.presence?.synced, state.presence?.scrobble]) {
      for (const row of entry?.episodes || []) {
        const key = `${row.season}:${row.episode}`;
        const previous = episodes.get(key);
        if (!previous || Number(row.epoch) > Number(previous.epoch)) episodes.set(key, row);
      }
    }
    return [...episodes.values()];
  }

  const watchedMap = () => new Map(watchedEpisodes().map((row) => [`${row.season}:${row.episode}`, row.epoch]));

  function matchedEpisodes() {
    const seasons = seasonList({ specials: true });
    return watchedEpisodes().filter(row => seasons.some(season => Number(season.season) === Number(row.season) && Number(row.episode) > 0 && Number(row.episode) <= Number(season.episode_count)));
  }

  function unmatchedEpisodes() {
    const matched = new Set(matchedEpisodes().map(row => `${row.season}:${row.episode}`));
    return watchedEpisodes().filter(row => !matched.has(`${row.season}:${row.episode}`));
  }

  function stepEpisode(pos) {
    const seasons = seasonList();
    const index = seasons.findIndex((row) => Number(row.season) === Number(pos.season));
    if (index < 0) return null;
    if (Number(pos.episode) < Number(seasons[index].episode_count)) return { season: Number(pos.season), episode: Number(pos.episode) + 1 };
    const next = seasons[index + 1];
    return next ? { season: Number(next.season), episode: 1 } : null;
  }

  function upNext() {
    const seasons = seasonList();
    if (!watchReady() || !seasons.length) return { first: null, label: "", second: null };
    if (unmatchedEpisodes().length) return { first: null, label: "", second: null };
    const known = new Set(seasons.map((row) => Number(row.season)));
    const watched = matchedEpisodes()
      .map((row) => ({ season: Number(row.season), episode: Number(row.episode) }))
      .filter((row) => known.has(row.season))
      .sort((x, y) => x.season - y.season || x.episode - y.episode);
    if (!watched.length) {
      const first = { season: Number(seasons[0].season), episode: 1 };
      return { first, label: T("profile.media.startWatching"), second: stepEpisode(first) };
    }
    const last = watched[watched.length - 1];
    const next = stepEpisode(last);
    if (!next) return { first: last, label: T("profile.media.lastWatched"), second: null };
    return { first: next, label: T("profile.media.continueWatching"), second: stepEpisode(next) };
  }

  function episodeSlot(label, pos, fallback = null) {
    let ep = fallback;
    if (!ep) {
      const data = state.seasons.get(String(pos.season));
      if (!data) void loadSeason(pos.season);
      if (!data || data.loading) {
        return `<div class="cw-mm-ep is-loading"><h5>${esc(label)}</h5><span class="cw-mm-ep-still"></span><span><strong>S${esc(pos.season)}.E${esc(pos.episode)}</strong><small>${TH("profile.media.loadingEpisode")}</small></span></div>`;
      }
      ep = (data.episodes || []).find((row) => Number(row.episode) === Number(pos.episode));
      if (!ep) return "";
    }
    const watched = watchedMap().get(`${pos.season}:${pos.episode}`);
    const airs = Date.parse(String(ep.air_date || ""));
    const badge = watched
      ? `<span class="cw-mm-watched">${icon("check_circle")}${TH("profile.media.watched")}</span>`
      : Number.isFinite(airs) && airs > Date.now() ? `<span class="cw-mm-soon">${icon("event_upcoming")}${TH("profile.media.airs", {date: fmtIso(ep.air_date)})}</span>` : "";
    return `<button type="button" class="cw-mm-ep" data-mm-episode="${esc(pos.season)}:${esc(pos.episode)}">
      <h5>${esc(label)}${badge}</h5>
      <span class="cw-mm-ep-still"><img src="${esc(stillUrl(pos.season, pos.episode))}" alt="" loading="lazy" onerror="${placeholder}">${ep.runtime ? `<em>${esc(runtimeLabel(ep.runtime))}</em>` : ""}</span>
      <span><strong>S${esc(pos.season)}.E${esc(pos.episode)} – ${esc(ep.name || T("profile.media.episode"))}</strong><small>${esc(fmtIso(ep.air_date))}</small><p>${esc(ep.overview || "")}</p></span>
    </button>`;
  }

  function detailTiles() {
    const { meta } = state;
    if (!meta) return empty(state.loading ? T("profile.media.loadingDetails") : T("profile.media.noDetails"));
    const movie = isMovie();
    const detail = meta.detail || {};
    const leads = (meta.credits?.crew || []).filter((person) => person.job === (movie ? T("profile.media.director") : T("profile.media.creator"))).map((person) => person.name).slice(0, 2);
    const seasons = Number(detail.number_of_seasons) || 0;
    const tiles = movie
      ? [
        ["event", T("profile.media.released"), fmtIso(meta.release?.date || detail.release_date)],
        ["verified_user", T("profile.media.ageRating"), meta.certification || ""],
        ["schedule", T("profile.media.runtime"), runtimeLabel(meta.runtime_minutes)],
        ["movie", T("profile.media.director"), leads.join(", ")],
      ]
      : [
        ["event", T("profile.media.firstAired"), fmtIso(detail.first_air_date)],
        ["update", T("profile.media.lastAired"), fmtIso(detail.last_episode_to_air?.air_date)],
        ["verified_user", T("profile.media.ageRating"), meta.certification || ""],
        ["timer", T("profile.media.episodeLength"), runtimeLabel(meta.runtime_minutes)],
        ["stacks", T("profile.media.seasons"), seasons ? plural(seasons, "season") : ""],
        ["live_tv", T("profile.media.status"), detail.status || ""],
      ];
    return tileList(tiles);
  }

  function tileList(tiles) {
    const shown = tiles.filter(([, , value]) => value);
    if (!shown.length) return empty(T("profile.media.noDetails"));
    return `<div class="cw-mm-tiles">${shown.map(([symbol, label, value]) => `<div class="cw-mm-tile" title="${esc(value)}">${icon(symbol)}<span><small>${esc(label)}</small><strong>${esc(value)}</strong></span></div>`).join("")}</div>`;
  }

  const providerDisplay = (row) => {
    const name = window.CW?.ProviderMeta?.label?.(row.provider) || row.label || row.provider;
    const profile = String(row.instanceLabel || "").trim() || row.instance || "default";
    const prefixed = profile.toLowerCase() === name.toLowerCase() || profile.toLowerCase().startsWith(`${name.toLowerCase()} `);
    return { name, profile, full: prefixed ? profile : `${name} · ${profile}` };
  };
  const episodeCode = (row) => (row.season != null && row.episode != null ? `S${row.season}E${row.episode}` : T("profile.media.episode"));

  function progressRowsHtml(records, episodes = false) {
    const editable = !!itemActions() && records.some((row) => row.record?.can_mark_watched || row.record?.can_remove_progress);
    const list = records.map((row) => {
      const logo = window.CW?.ProviderMeta?.logoPath?.(row.provider) || "";
      const who = providerDisplay(row);
      const updated = Date.parse(String(row.updated || ""));
      const meta = [row.remaining ? T("profile.media.left", {time: runtimeLabel(Math.round(row.remaining / 60))}) : "", Number.isFinite(updated) ? T("profile.media.pausedAgo", {time: relTime(Math.floor(updated / 1000))}) : ""].filter(Boolean).join(" · ");
      const heading = who.full;
      const value = Math.round(row.pct);
      const mark = logo ? `<img src="${esc(logo)}" alt="" loading="lazy">` : `<b>${esc(who.name.slice(0, 2))}</b>`;
      const label = episodes ? T("profile.media.resumePointEpisode", {episode: episodeCode(row), who: who.full}) : T("profile.media.resumePoint", {who: who.full});
      const logoHtml = editable
        ? `<button type="button" class="cw-mm-progress-logo" data-ia-chip data-ia-ref="${esc(refId(row))}" data-ia-play="${esc(row.rid)}" title="${esc(label)}" aria-label="${esc(label)}" aria-haspopup="dialog">${mark}</button>`
        : `<span class="cw-mm-progress-logo">${mark}</span>`;
      return `<div class="cw-mm-progress-row" data-mm-key="${esc(`progress:${refId(row)}:${row.season ?? ""}:${row.episode ?? ""}`)}">
        ${logoHtml}
        <span class="cw-mm-progress-copy"><strong>${esc(heading)}</strong><small>${esc(meta)}</small></span>
        <span class="cw-mm-progress-mini" role="progressbar" aria-label="${esc(`${episodes ? `${episodeCode(row)} · ` : ""}${who.full}`)}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${value}"><i style="width:${value}%"></i></span>
        <b>${value}%</b>
      </div>`;
    }).join("");
    if (!list) return "";
    return `<div class="cw-mm-progress-rows"${episodes ? "" : " data-mm-progress"}>${list}</div>`;
  }

  function showResumePoints(season = null, episode = null) {
    const rows = (state.progress || []).filter((row) => (season == null || Number(row.season) === season) && (episode == null || Number(row.episode) === episode));
    if (!rows.length) return "";
    const groups = new Map();
    rows.forEach((row) => {
      const key = row.season != null && row.episode != null ? `${row.season}:${row.episode}` : `unknown:${refId(row)}:${row.rid}`;
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(row);
    });
    const cards = [...groups].map(([key, records]) => {
      const code = episodeCode(records[0]);
      const title = records.map(row => String(row.episodeTitle || "").trim()).find(title => title && !/^s\s*\d+\s*e\s*\d+$/i.test(title));
      return `<section class="cw-mm-resume-episode" data-mm-key="${esc(`resume:${key}`)}"><h6><span>${esc(code)}</span>${title ? `<strong>${esc(title)}</strong>` : ""}</h6>${progressRowsHtml(records, true)}</section>`;
    }).join("");
    return `<div class="cw-mm-seasons-progress cw-mm-resume"><h5>${TH("profile.media.resumePoints")}</h5><div class="cw-mm-resume-list" data-mm-progress>${cards}</div></div>`;
  }

  function movieProgressBox() {
    const history = state.presence?.synced;
    const scrobble = state.presence?.scrobble;
    const rows = state.progress;
    const records = Array.isArray(rows) ? [...rows].sort((a, b) => b.pct - a.pct) : [];
    const best = records[0] || null;
    const watched = Math.max(Number(history?.count) || 0, Number(scrobble?.count) || 0);
    const pct = best ? Math.round(best.pct) : watched ? 100 : 0;
    const watchStatus = state.presenceLoading ? T("profile.media.checkingStatus") : !state.presence ? T("profile.media.statusUnavailable") : "";
    const summary = best ? `<b>${pct}%</b>` : watched ? "<b>" + TH("profile.media.watched") + "</b>" : watchStatus || (rows === null ? T("profile.media.checking") : T("profile.media.notStarted"));
    const lastEpoch = Math.max(Number(history?.last_epoch) || 0, Number(scrobble?.last_epoch) || 0);
    const lastSeen = lastEpoch ? [T("profile.media.lastWatchedAgo", {time: relTime(lastEpoch)}), dateFmt.format(new Date(lastEpoch * 1000))] : [];
    const historyDetail = watchStatus || (watched
      ? lastSeen.join(" · ") || (history?.count ? T("profile.media.inHistory") : T("profile.media.lives.scrobbled"))
      : T("profile.media.noHistory"));
    const watchline = `<div class="cw-mm-watch-summary cw-mm-watch-history"><div><h4>${TH("profile.media.watchHistory")}</h4><p>${esc(historyDetail)}</p></div>${watchStatus ? "" : `<div class="cw-mm-watch-stats"><strong class="cw-mm-watch-result${watched ? " is-watched" : ""}">${watched ? icon("check_circle") : ""}${esc(watched ? watched === 1 ? T("profile.media.watchedOnce") : T("profile.media.watchedTimes", {count: watched}) : T("profile.media.notWatchedYet"))}</strong></div>`}</div>`;
    return `<div class="cw-mm-box"><h4>${TH("profile.media.watchProgressTitle")} <small>${summary}</small></h4>
      <div class="cw-mm-progress${!best && watched ? " is-done" : ""}"><i style="width:${pct}%"></i></div>
      ${progressRowsHtml(records)}
      ${watchline}${castStrip()}</div>`;
  }

  function overviewTab() {
    const { meta } = state;
    const detail = meta?.detail || {};
    let main;
    if (isMovie()) {
      main = movieProgressBox();
    } else if (!watchReady()) {
      main = `<div class="cw-mm-box"><h4>${TH("profile.media.watchProgressTitle")}</h4>${empty(state.presenceLoading ? T("profile.media.checkingStatus") : T("profile.media.statusUnavailable"))}</div>`;
    } else if (!meta) {
      main = `<div class="cw-mm-box"><h4>${TH("profile.media.watchProgressTitle")} <small>${TH("profile.media.episodesWatched", {count: watchedEpisodes().length})}</small></h4>${empty(state.loading ? T("profile.media.loadingEpisodeDetails") : T("profile.media.noEpisodeInfo"))}</div>`;
    } else {
      const total = Number(detail.number_of_episodes) || 0;
      const sizes = airedSizes();
      const aired = airedThrough(detail) ? [...sizes.entries()].reduce((sum, [season, count]) => sum + (season > 0 ? count : 0), 0) : total;
      const watched = matchedEpisodes().filter(row => Number(row.season) > 0 && Number(row.episode) <= (sizes.get(Number(row.season)) || 0)).length;
      const pct = aired ? Math.min(100, Math.round((watched / aired) * 100)) : 0;
      const next = upNext();
      const first = next.first ? episodeSlot(next.label, next.first) : "";
      let second = next.second ? episodeSlot(T("profile.media.nextEpisode"), next.second) : "";
      const upcoming = detail.next_episode_to_air;
      if (!second && next.label === T("profile.media.lastWatched") && upcoming?.season_number != null && upcoming?.episode_number != null && Date.parse(upcoming.air_date || "") > Date.now() && !watchedMap().has(`${upcoming.season_number}:${upcoming.episode_number}`)) {
        second = episodeSlot(T("profile.media.upcoming"), { season: upcoming.season_number, episode: upcoming.episode_number }, upcoming);
      }
      const pair = `${first}${second}`;
      const seasonCount = Number(detail.number_of_seasons) || seasonList().length;
      const summary = [total ? plural(total, "episode") : "", seasonCount ? plural(seasonCount, "season") : ""].filter(Boolean).join(" · ");
      main = `<div class="cw-mm-box"><div class="cw-mm-watch-summary"><div><h4>${TH("profile.media.watchProgressTitle")}</h4>${summary ? `<p>${esc(summary)}</p>` : ""}</div><div class="cw-mm-watch-stats"><strong>${aired ? TH("profile.media.ofWatched", {watched: numberFmt.format(watched), total: numberFmt.format(aired)}) : TH("profile.media.episodesWatched", {count: watched})}</strong>${aired ? `<div class="cw-mm-watch-meter" role="progressbar" aria-label="${TH("profile.media.episodesWatchedLabel")}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${pct}" aria-valuetext="${TH("profile.media.watchedOutOf", {count: watched, total: numberFmt.format(aired)})}"><span><i style="width:${pct}%"></i></span><small>${pct}%</small></div>` : ""}</div></div>
        ${unmatchedEpisodes().length ? `<p class="cw-mm-muted">${TH("profile.media.unmatched", {count: unmatchedEpisodes().length})}</p>` : pair ? `<div class="cw-mm-episodes-pair">${pair}</div>` : empty(T("profile.media.noEpisodeInfo"))}${seasonProgress()}${showResumePoints()}</div>`;
    }
    return `<div class="cw-mm-grid-2">${main}<div class="cw-mm-stack"><div class="cw-mm-box">${watchBar({ type: "title" })}${watchHistory(state.presence?.plays)}</div>${cwBox()}
      <div class="cw-mm-box"><h4>${TH("profile.media.details")}</h4>${detailTiles()}${trackerNotes()}</div>

    </div></div>`;
  }

  const TRACKER_STATUS = { watching: T("profile.media.st.watching"), planned: T("profile.media.st.planned"), completed: T("profile.media.st.completed"), on_hold: T("profile.media.st.onHold"), dropped: T("profile.media.st.dropped") };
  const TRACKER_STATUS_ICONS = { watching: "play_circle", planned: "schedule", completed: "task_alt", on_hold: "pause_circle", dropped: "do_not_disturb_on" };

  function trackerStatus(data) {
    const current = data.note?.status || "";
    const label = TRACKER_STATUS[current] || T("profile.media.setStatus");
    const disabled = !data.note_key || state.statusBusy || !state.cw?.canWrite || window.CW?.AuthState?.read?.()?.permissions?.write === false;
    const symbol = (name, extra = "") => `<span class="material-symbol ${extra}" aria-hidden="true">${name}</span>`;
    const choices = [...Object.entries(TRACKER_STATUS), ["", T("profile.media.noStatus")]].map(([value, text]) => `<button type="button" class="trk-status-item${value === current ? " is-current" : ""}" data-mm-trk-status="${value}" data-status="${value}" aria-pressed="${value === current}"${disabled ? " disabled" : ""}>${symbol(TRACKER_STATUS_ICONS[value] || "remove")}<span>${text}</span>${value === current ? symbol("check", "trk-status-check") : ""}</button>`).join("");
    return `<details class="trk-status-pick" data-mm-status-picker><summary class="trk-status-btn${current ? "" : " is-empty"}" data-status="${esc(current)}" aria-label="${TH("profile.media.watchStatusLabel", {label})}">${symbol(TRACKER_STATUS_ICONS[current] || "flag")}<span>${label}</span>${symbol("expand_more", "trk-status-caret")}</summary><div class="trk-status-menu" role="group" aria-label="${TH("profile.media.watchStatus")}">${choices}</div></details>`;
  }

  const cwKey = (item = state.item) => (state.cw && tmdbOf(item) ? `${kindOf(item)}:tmdb:${tmdbOf(item)}` : "");
  const cwReady = () => !!state.cw && !!state.cwNote?.loaded;
  const cwRef = () => ({ key: state.cwNote.key, title: String(state.meta?.detail?.title || state.meta?.detail?.name || state.item?.title || ""), year: Number(state.item?.year) || null, status: state.cwNote.note?.status || "" });

  async function loadCwNote(item, seq) {
    const key = cwKey(item);
    state.cwNote = key ? { key, note: null, loaded: false } : null;
    if (!key) return;
    try {
      const response = await fetch(`/api/tracker/note?${new URLSearchParams({ key, provider_instance: state.cw.instance })}`, { credentials: "same-origin", cache: "no-store" });
      const data = await response.json().catch(() => ({}));
      if (seq !== state.seq || root.hidden || state.cwNote?.key !== key) return;
      state.cwNote = { key, note: response.ok && data.ok !== false ? data.note || null : null, loaded: response.ok && data.ok !== false };
    } catch {
      if (seq !== state.seq || state.cwNote?.key !== key) return;
      state.cwNote = null;
    }
    void scheduleRender();
  }

  function cwBox() {
    if (!cwReady()) return "";
    const data = { note_key: state.cwNote.key, note: state.cwNote.note };
    const notes = trackerNotes(data);
    return `<div class="cw-mm-box cw-mm-trk cw-mm-cw"><div class="cw-mm-trk-header">${trackerStatus(data)}<small class="cw-mm-muted"><img class="cw-cw-mark" src="/assets/img/CROSSWATCH.svg" alt="" aria-hidden="true">${TH("tracker.tools.brand")}</small></div>${notes}</div>`;
  }

  function trackerNotes(data) {
    if (!data?.note_key) return "";
    const writable = !!state.cw?.canWrite;
    const note = data.note;
    const tags = (note?.tags || []).slice(0, 8).map((tag) => `<span class="cw-mm-trk-tag">${esc(tag)}</span>`).join("");
    const noteDates = [note?.started ? T("profile.media.startedOn", {date: note.started}) : "", note?.finished ? T("profile.media.finishedOn", {date: note.finished}) : ""].filter(Boolean).join(" · ");
    const hasNotes = !!(tags || note?.notes || noteDates || Object.keys(note?.fields || {}).length);
    if (!hasNotes) return writable ? `<div class="cw-mm-trk-notes"><button type="button" class="cw-mm-notes-action" data-mm-trk="notes">${icon("add")}<span>${TH("profile.media.addNotes")}</span></button></div>` : "";
    return `<div class="cw-mm-trk-notes"><h4>${TH("profile.media.myNotes")}${writable ? `<button type="button" class="cw-mm-notes-action is-icon" data-mm-trk="notes" title="${TH("profile.media.editNotes")}" aria-label="${TH("profile.media.editNotes")}">${icon("edit_note")}</button>` : ""}</h4>${noteDates ? `<p class="cw-mm-muted">${esc(noteDates)}</p>` : ""}${tags ? `<div class="cw-mm-trk-note">${tags}</div>` : ""}${note?.notes ? `<p class="cw-mm-trk-note-text">${esc(note.notes)}</p>` : ""}</div>`;
  }

  function watchHistory(plays, options = {}) {
    const show = options.episodes ?? !isMovie();
    const epochOf = play => Number(play.epoch) || 0;
    const sorted = [...(plays || [])].sort((a, b) => epochOf(b) - epochOf(a));
    const when = (play, time = false) => {
      const epoch = epochOf(play);
      if (!epoch) return "";
      const date = new Date(epoch * 1000);
      return time ? window.CW.ProfileDateTime.html(date, { hour: "2-digit", minute: "2-digit" }) : esc(dateFmt.format(date));
    };
    const removable = sorted.some(canRemovePlay);
    const rows = (state.historyExpanded ? sorted : sorted.slice(0, 5)).map((play) => `<li class="cw-mm-trk-play" data-mm-key="${esc(play.key || `${epochOf(play)}:${play.season ?? ""}:${play.episode ?? ""}`)}">${show ? `<b>${play.season != null ? esc(`S${play.season} E${play.episode}`) : ""}</b>` : ""}<span>${when(play)}</span><span>${when(play, true)}</span>${removable && canRemovePlay(play) ? `<button type="button" class="cw-mm-trk-icon is-danger" data-mm-play-remove="${esc(`${play.season ?? ""}:${play.episode ?? ""}:${play.epoch}`)}" aria-haspopup="dialog" title="${TH("profile.media.removePlay")}" aria-label="${play.season != null ? TH("profile.media.removePlayEpisode", {episode: episodeCode(play)}) : TH("profile.media.removePlay")}">${icon("delete")}</button>` : ""}</li>`).join("");
    const more = sorted.length > 5 ? `<button type="button" class="cw-mm-btn cw-mm-history-more" data-mm-history-more aria-expanded="${!!state.historyExpanded}">${state.historyExpanded ? T("profile.media.showLess") : TH("profile.media.showOlder", {count: sorted.length - 5})}</button>` : "";
    const message = state.presenceLoading ? T("profile.media.loadingHistory") : !Array.isArray(plays) ? T("profile.media.historyUnavailable") : T("profile.media.noHistoryYet");
    const heading = `<h4>${TH("profile.media.watchHistory")}</h4>`;
    return `${heading}${rows ? `<ul class="cw-mm-trk-plays${show ? "" : " is-movie"}${removable ? " is-removable" : " is-readonly"}">${rows}</ul>${more}` : `<p class="cw-mm-muted">${message}</p>`}`;
  }

  const initialsOf = (name) => String(name || "?").split(/\s+/).map((part) => part[0] || "").join("").slice(0, 2).toUpperCase();

  function seasonProgress() {
    const sizes = airedSizes();
    const seasons = seasonList({ specials: true, newestFirst: true })
      .map((row) => ({ ...row, episode_count: sizes.get(Number(row.season)) || 0 }))
      .filter((row) => row.episode_count > 0);
    if (!watchReady() || !seasons.length) return "";
    const counts = new Map();
    for (const row of matchedEpisodes()) {
      if (Number(row.episode) <= (sizes.get(Number(row.season)) || 0)) counts.set(Number(row.season), (counts.get(Number(row.season)) || 0) + 1);
    }
    const watchedEpisodes = watchedMap();
    const progress = state.progress || [];
    const shown = seasons.filter((row, index) => index < 3 || Number(row.season) === state.overviewChosenSeason);
    const rows = shown.map((row) => {
      const number = Number(row.season);
      const total = Number(row.episode_count) || 0;
      const watched = Math.min(total, counts.get(number) || 0);
      const pct = total ? Math.round((watched / total) * 100) : 0;
      const done = total > 0 && watched >= total;
      const resume = progress.filter((entry) => Number(entry.season) === number && Number(entry.episode) > 0 && Number(entry.episode) <= total && entry.pct > 0 && entry.pct < 100);
      const started = watched > 0 || resume.length > 0;
      const expanded = state.overviewSeason === number;
      const name = number === 0 ? T("profile.media.specials") : T("profile.media.seasonN", {n: String(number)});
      const year = /^\d{4}/.exec(String(row.air_date || ""))?.[0];
      const segments = total <= 24 ? Array.from({ length: total }, (_, index) => {
        const part = resume.find((entry) => Number(entry.episode) === index + 1);
        const value = watchedEpisodes.has(`${number}:${index + 1}`) ? 100 : part ? Math.min(100, Math.max(0, part.pct)) : 0;
        return `<span><i style="width:${value}%"></i></span>`;
      }).join("") : `<span><i style="width:${pct}%"></i></span>`;
      return `<div class="cw-mm-season-item" data-mm-key="season:${number}"><button type="button" class="cw-mm-season-row${done ? " is-done" : started ? " is-started" : ""}" data-mm-season-toggle="${esc(number)}" aria-expanded="${expanded}" aria-controls="cw-mm-season-detail-${number}">
        <span class="cw-mm-season-number">${number === 0 ? "SP" : numberFmt.format(number)}</span>
        <span class="cw-mm-season-copy"><span class="cw-mm-season-name">${esc(name)}</span><span class="cw-mm-season-meta">${esc([year, plural(total, "episode")].filter(Boolean).join(" · "))}</span></span>
        <span class="cw-mm-season-stats"><span class="cw-mm-season-count">${numberFmt.format(watched)}/${numberFmt.format(total)}<span class="cw-mm-season-watched-label"> ${TH("profile.media.watchedLower")}</span></span><span class="cw-mm-season-status">${done ? T("profile.media.st.completed") : started ? T("profile.media.inProgress") : T("profile.media.notStarted")}</span><span class="cw-mm-season-track" aria-hidden="true">${segments}</span></span>
        ${icon(expanded ? "expand_more" : "chevron_right")}
      </button><div class="cw-mm-season-detail" id="cw-mm-season-detail-${number}"${expanded ? "" : " hidden"}>${expanded ? seasonEpisodes(number, watchedEpisodes, resume) : ""}</div></div>`;
    }).join("");
    const more = seasons.length > 3 ? `<button type="button" data-mm-seasons-all aria-expanded="${!!state.seasonPickerOpen}" aria-controls="cw-mm-season-picker">${TH("profile.media.allSeasons", {count: seasons.length})}</button>` : "";
    const picker = state.seasonPickerOpen ? `<div class="cw-mm-season-picker" id="cw-mm-season-picker"><label for="cw-mm-season-select">${TH("profile.media.jumpSeason")}</label><select id="cw-mm-season-select" data-mm-season-picker><option value="" disabled${state.overviewSeason == null ? " selected" : ""}>${TH("profile.media.chooseSeason")}</option>${seasons.map((row) => `<option value="${esc(row.season)}"${Number(row.season) === state.overviewSeason ? " selected" : ""}>${esc(Number(row.season) === 0 ? T("profile.media.specials") : T("profile.media.seasonN", {n: String(row.season)}))}</option>`).join("")}</select></div>` : '<div id="cw-mm-season-picker" hidden></div>';
    return `<div class="cw-mm-seasons-progress"><h5>${TH("profile.media.seasons")}${more}</h5><p class="cw-mm-season-order">${TH("profile.media.newestFirst")}</p>${picker}${rows}</div>`;
  }

  function seasonEpisodes(number, watched, progress) {
    const data = state.seasons.get(String(number));
    if (!data || data.loading) return '<p class="cw-mm-muted" role="status">' + TH("profile.media.loadingEpisodes") + '</p>';
    if (data.error) return `<p class="cw-mm-muted">${TH("profile.media.episodeDetailsUnavailable")}</p><button type="button" class="cw-mm-btn" data-mm-season-retry="${number}">${TH("profile.media.tryAgain")}</button>`;
    const episodes = data.episodes || [];
    if (!episodes.length) return '<p class="cw-mm-muted">' + TH("profile.media.noEpisodesSeason") + '</p>';
    const resumeIndex = episodes.findIndex((ep) => progress.some((row) => Number(row.episode) === Number(ep.episode)));
    const nextIndex = episodes.findIndex((ep) => !watched.has(`${number}:${ep.episode}`));
    const previewStart = Math.max(0, resumeIndex >= 0 ? resumeIndex : nextIndex);
    const start = state.seasonEpisodesExpanded ? 0 : previewStart;
    const shown = state.seasonEpisodesExpanded ? episodes : episodes.slice(start, start + 3);
    const rows = shown.map((ep) => {
      const resume = progress.find((row) => Number(row.episode) === Number(ep.episode));
      const done = watched.has(`${number}:${ep.episode}`);
      const upcoming = Date.parse(String(ep.air_date || "")) > Date.now();
      const status = resume ? T("profile.media.percentWatched", {percent: `${Math.round(resume.pct)}%`}) : done ? T("profile.media.watched") : upcoming ? T("profile.media.upcoming") : T("profile.media.unwatched");
      const details = [resume?.remaining ? T("profile.media.left", {time: runtimeLabel(Math.round(resume.remaining / 60))}) : runtimeLabel(ep.runtime), fmtIso(ep.air_date)].filter(Boolean).join(" · ");
      return `<button type="button" class="cw-mm-season-episode${resume ? " is-started" : done ? " is-done" : ""}" data-mm-episode="${number}:${esc(ep.episode)}"><span class="cw-mm-season-episode-number">${esc(String(ep.episode).padStart(2, "0"))}</span><span class="cw-mm-season-copy"><strong>${esc(ep.name || T("profile.media.episodeN", {n: String(ep.episode)}))}</strong>${details ? `<small>${esc(details)}</small>` : ""}</span><span class="cw-mm-season-episode-status">${esc(status)}</span></button>`;
    }).join("");
    const more = episodes.length > 3 || previewStart > 0 ? `<button type="button" class="cw-mm-season-more" data-mm-season-more aria-expanded="${!!state.seasonEpisodesExpanded}">${state.seasonEpisodesExpanded ? T("profile.media.showLess") : TH("profile.media.showAllEpisodes", {count: episodes.length})}</button>` : "";
    const opener = `<button type="button" class="cw-mm-season-more" data-mm-season-open="${esc(number)}">${TH("profile.media.openSeason", {name: seasonLabel(number)})}</button>`;
    return `<p class="cw-mm-season-detail-label">${resumeIndex >= 0 && !state.seasonEpisodesExpanded ? TH("profile.media.leftOff") : T("profile.media.tab.episodes")}</p>${rows}${more}${opener}`;
  }

  function castStrip() {
    const cast = (state.meta?.credits?.cast || []).slice(0, 7);
    if (!cast.length) return "";
    const faces = cast.map((person) => `<button type="button" class="cw-mm-cast-face" ${person.id ? `data-mm-person="${esc(person.id)}"` : 'data-mm-goto="cast"'} title="${esc(`${person.name}${person.character ? ` as ${person.character}` : ""}`)}">
        ${person.profile_path ? `<img src="${esc(tmdbImage(person.profile_path, "w185"))}" alt="" loading="lazy">` : `<span class="cw-mm-initials">${esc(initialsOf(person.name))}</span>`}
        <small>${esc(person.name)}</small>
      </button>`).join("");
    return `<div class="cw-mm-cast-strip"><h5>${TH("profile.media.topCast")}<button type="button" data-mm-goto="cast">${TH("profile.media.seeAll")}</button></h5><div>${faces}</div></div>`;
  }

  function seasonList({ specials = false, newestFirst = false } = {}) {
    const seasons = (state.meta?.detail?.seasons || []).filter((row) => Number(row?.episode_count) > 0)
      .sort((a, b) => (newestFirst ? -1 : 1) * (Number(a.season) - Number(b.season)));
    const regular = seasons.filter((row) => Number(row.season) > 0);
    if (!regular.length) return seasons;
    return specials ? [...regular, ...seasons.filter((row) => Number(row.season) === 0)] : regular;
  }

  function airedThrough(detail, watched = []) {
    if (!detail || !("last_episode_to_air" in detail)) return null;
    const now = new Date();
    const today = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, "0")}-${String(now.getDate()).padStart(2, "0")}`;
    const upcoming = detail.next_episode_to_air;
    const day = String(upcoming?.air_date || "").slice(0, 10);
    const found = [detail.last_episode_to_air, day && day <= today ? upcoming : null]
      .filter((row) => row && row.season_number != null && row.episode_number != null)
      .map((row) => [Number(row.season_number), Number(row.episode_number)]);
    const regular = found.filter(([season]) => season > 0);
    if (found.length && !regular.length) return null;
    const seen = watched.map((row) => [Number(row.season), Number(row.episode)]).filter(([season, episode]) => season > 0 && episode > 0);
    const all = [...regular, ...seen].sort((a, b) => a[0] - b[0] || a[1] - b[1]);
    return all.length ? all[all.length - 1] : [0, 0];
  }

  function airedSizes() {
    const limit = airedThrough(state.meta?.detail, matchedEpisodes());
    return new Map(seasonList({ specials: true }).map((row) => {
      const season = Number(row.season);
      const count = Number(row.episode_count) || 0;
      return [season, !limit || season < limit[0] ? count : season === limit[0] ? Math.min(count, limit[1]) : 0];
    }));
  }

  async function loadSeason(number) {
    const key = String(number);
    if (state.seasons.has(key)) return;
    state.seasons.set(key, { loading: true });
    const seq = state.seq;
    let result;
    try {
      const res = await fetch(`/api/metadata/tmdb/season?tmdb=${encodeURIComponent(tmdbOf(state.item))}&season=${encodeURIComponent(number)}`, { credentials: "same-origin" });
      const data = await res.json().catch(() => null);
      result = data?.ok ? data : { error: true };
    } catch {
      result = { error: true };
    }
    if (seq !== state.seq) return;
    state.seasons.set(key, result);
    if (state.episode || state.seasonView != null || state.tab === "overview" || state.tab === "downloads" || (state.tab === "episodes" && String(state.season) === key)) await scheduleRender(true);
  }

  function episodesTab() {
    if (!state.meta) return empty(state.loading ? T("profile.media.loadingSeasons") : T("profile.media.noSeasonInfo"));
    const seasons = seasonList({ specials: true, newestFirst: true });
    if (!seasons.length) return empty(T("profile.media.noSeasonInfo"));
    const watched = watchedMap();
    if (state.season == null) {
      const lastWatched = [...watched.keys()].map((key) => Number(key.split(":")[0])).filter((value) => seasons.some((row) => Number(row.season) === value));
      state.season = lastWatched.length ? Math.max(...lastWatched) : seasons[0].season;
    }
    const current = String(state.season);
    const data = state.seasons.get(current);
    if (!data) void loadSeason(state.season);
    const picker = `<div class="cw-mm-seasons">${seasons.map((row) => `<button type="button" class="${String(row.season) === current ? "active" : ""}" data-mm-season="${esc(row.season)}">${esc(row.name || T("profile.media.seasonN", {n: String(row.season)}))}</button>`).join("")}</div>`;
    if (!data || data.loading) return `${picker}${empty(T("profile.media.loadingEpisodes"))}`;
    if (data.error || !data.episodes?.length) return `${picker}${empty(T("profile.media.noEpisodesSeason"))}`;
    const rows = data.episodes.map((ep) => episodeRow(state.season, ep, watched)).join("");
    const opener = `<div class="cw-mm-season-open"><button type="button" class="cw-mm-btn" data-mm-season-open="${esc(state.season)}">${icon("arrow_forward")}<span class="cw-mm-btn-label">${TH("profile.media.openSeason", {name: seasonLabel(state.season)})}</span></button></div>`;
    return `${picker}${opener}<div class="cw-mm-eplist">${rows}</div>`;
  }

  function episodeRow(season, ep, watched, current = false) {
    const epoch = watched.get(`${season}:${ep.episode}`);
    const open = current ? `<div class="cw-mm-eprow is-current${epoch ? " is-watched" : ""}" aria-current="true">` : `<button type="button" class="cw-mm-eprow${epoch ? " is-watched" : ""}" data-mm-episode="${esc(season)}:${esc(ep.episode)}">`;
    return `${open}
        <span class="cw-mm-ep-still">${ep.has_still ? `<img src="${esc(stillUrl(season, ep.episode))}" alt="" loading="lazy" onerror="${placeholder}">` : ""}${ep.runtime ? `<em>${esc(runtimeLabel(ep.runtime))}</em>` : ""}</span>
        <span><strong>S${esc(season)}.E${esc(ep.episode)} – ${esc(ep.name || T("profile.media.episode"))}</strong><small>${esc(fmtIso(ep.air_date))}</small><p>${esc(ep.overview || "")}</p></span>
        ${epoch ? `<span class="cw-mm-watched" title="${esc(fmtIso(new Date(epoch * 1000).toISOString()))}">${icon("check_circle")}${TH("profile.media.watched")}</span>` : "<span></span>"}
      ${current ? "</div>" : "</button>"}`;
  }

  function viewCrumbs() {
    const season = state.episode?.season ?? state.seasonView;
    if (personView || season == null || isMovie()) return [];
    const crumbs = [`<li><button type="button" class="cw-mm-crumb" data-mm-crumb="title">${esc(showTitle() || T("profile.media.untitled"))}</button></li>`];
    crumbs.push(state.episode
      ? `<li><button type="button" class="cw-mm-crumb" data-mm-crumb="season">${esc(seasonLabel(season))}</button></li>`
      : `<li aria-current="page"><span>${esc(seasonLabel(season))}</span></li>`);
    if (state.episode) crumbs.push(`<li aria-current="page"><span>${esc(T("profile.media.episodeN", { n: String(state.episode.episode) }))}</span></li>`);
    return crumbs;
  }

  function navBar() {
    const crumbs = viewCrumbs();
    const back = state.trailAt > 0;
    const forward = state.trailAt >= 0 && state.trailAt < state.trail.length - 1;
    if (!crumbs.length && !back && !forward) return "";
    const arrow = (dir, symbol, key, on) => `<button type="button" class="cw-mm-nav-step" data-mm-nav="${dir}" title="${TH(key)}" aria-label="${TH(key)}"${on ? "" : " disabled"}>${icon(symbol)}</button>`;
    return `<nav class="cw-mm-nav" aria-label="${TH("profile.media.nav.label")}">${arrow("back", "arrow_back", "profile.media.nav.back", back)}${arrow("forward", "arrow_forward", "profile.media.nav.forward", forward)}${crumbs.length ? `<ol class="cw-mm-crumbs">${crumbs.join("")}</ol>` : ""}</nav>`;
  }

  function neighbour(pos, delta) {
    const seasons = Number(pos.season) === 0 ? seasonList({ specials: true }).filter((row) => Number(row.season) === 0) : seasonList();
    const index = seasons.findIndex((row) => Number(row.season) === Number(pos.season));
    if (index < 0) return null;
    const episode = Number(pos.episode) + delta;
    if (episode >= 1 && episode <= Number(seasons[index].episode_count)) return { season: Number(pos.season), episode };
    const next = seasons[index + delta];
    return next ? { season: Number(next.season), episode: delta > 0 ? 1 : Number(next.episode_count) } : null;
  }

  function childTop({ art, still = false, cover = false, title, sub = "", chips = [], target, overview = "" }) {
    const path = target.type === "episode" ? `season/${target.season}/episode/${target.episode}` : `season/${target.season}`;
    const actions = `<a class="cw-mm-btn" href="https://www.themoviedb.org/tv/${encodeURIComponent(tmdbOf(state.item))}/${path}" target="_blank" rel="noopener">TMDB</a>${communityScore(target)}${ratingScore(target)}`;
    const name = showTitle() || T("profile.media.untitled");
    const coverHtml = cover ? `<button type="button" class="cw-mm-show-cover" data-mm-crumb="title" title="${esc(name)}" aria-label="${esc(name)}"><img src="${esc(posterUrl(state.item))}" alt="" decoding="async" onerror="${placeholder}"></button>` : "";
    return `<div class="cw-mm-top${still ? " is-still" : ""}">
      <div class="cw-mm-hero-cover${cover ? " has-cover" : ""}"><img class="cw-mm-poster" src="${esc(art)}" alt="" decoding="async" onerror="${placeholder}">${coverHtml}</div>
      <div class="cw-mm-heading">
        <button type="button" class="cw-mm-kicker" data-mm-crumb="title">${esc(name)}</button>
        <h2 id="cw-mm-title" tabindex="-1">${esc(title)}</h2>
        ${sub ? `<p class="cw-mm-sub">${esc(sub)}</p>` : ""}
        ${chips.length ? `<div class="cw-mm-chips">${chips.map((chip) => `<span class="cw-mm-chip">${esc(chip)}</span>`).join("")}</div>` : ""}
        <div class="cw-mm-actions">${actions}</div>
        ${overview ? `<p class="cw-mm-overview">${esc(overview)}</p>` : ""}
      </div>
    </div>`;
  }

  function childPlays(season, episode = null) {
    return (state.presence?.plays || []).filter((play) => Number(play.season) === season && (episode == null || Number(play.episode) === episode));
  }

  function episodeWatches(season, episode) {
    const plays = childPlays(season, episode);
    return `<div class="cw-mm-box cw-ep-watches">${watchBar({ type: "episode", season, episode })}${watchHistory(plays, { episodes: true })}</div>`;
  }

  function childLives(target) {
    if (!state.presence) return livesSection(`<p class="cw-mm-muted">${TH(state.presenceLoading ? "profile.media.checkingProviders" : "profile.media.syncUnavailable")}</p>`);
    const episode = target.type === "episode";
    const tile = (symbol, label, summary, chips, attr = "") => `<div class="cw-mm-live${chips ? " is-on" : ""}"${attr}><div class="cw-mm-live-head">${icon(symbol)}<strong>${esc(label)}</strong><span>${esc(summary)}</span></div>${chips ? `<div class="cw-mm-live-chips">${chips}</div>` : ""}</div>`;
    const watched = (key, symbol, label) => {
      const rows = (state.presence?.[key]?.episodes || []).filter((row) => Number(row.season) === target.season && (!episode || Number(row.episode) === target.episode));
      const refs = [...new Map(rows.flatMap((row) => row.present || []).map((ref) => [refId(ref), ref])).values()];
      const last = Math.max(0, ...rows.map((row) => Number(row.epoch) || 0));
      const summary = !refs.length ? T("profile.media.notSynced") : !episode ? plural(rows.length, "episode") : last ? dateFmt.format(new Date(last * 1000)) : T("profile.media.watched");
      const chips = refs.map((ref) => providerChip(ref, false, episode && !!itemActions())).join("");
      return tile(symbol, label, summary, chips, episode ? ` data-mm-ep-live="${key}"` : "");
    };
    const rating = ratingEntry(target);
    const rated = (rating?.present || []).length > 0;
    return livesSection(`<div class="cw-mm-live-grid">${[
      watched("synced", "history", T("profile.media.lives.history")),
      tile("star", T("profile.media.lives.ratings"), rated && rating.rating != null ? `★ ${rating.rating}` : T("profile.media.notSynced"), rated ? ratingChipList(target) : ""),
      watched("scrobble", "sensors", T("profile.media.lives.scrobbled")),
    ].join("")}</div>`);
  }

  function seasonStrip(season, current) {
    const episodes = state.seasons.get(String(season))?.episodes || [];
    if (episodes.length < 2) return "";
    const watched = watchedMap();
    const at = Math.max(0, episodes.findIndex((ep) => Number(ep.episode) === current));
    const start = Math.max(0, Math.min(at - 2, episodes.length - 5));
    const rows = episodes.slice(start, start + 5).map((ep) => episodeRow(season, ep, watched, Number(ep.episode) === current)).join("");
    return `<div class="cw-mm-seasons-progress cw-mm-season-strip"><h5>${TH("profile.media.moreInSeason", { name: seasonLabel(season) })}<button type="button" data-mm-season-open="${esc(season)}">${TH("profile.media.seeAll")}</button></h5><div class="cw-mm-eplist">${rows}</div></div>`;
  }

  function episodeProgressBox(season, episode) {
    const records = (state.progress || []).filter((row) => Number(row.season) === season && Number(row.episode) === episode).sort((a, b) => b.pct - a.pct);
    const best = records[0] || null;
    const last = watchedMap().get(`${season}:${episode}`);
    const watched = childPlays(season, episode).length || (last ? 1 : 0);
    const pct = best ? Math.round(best.pct) : watched ? 100 : 0;
    const ready = watchReady();
    const summary = !ready ? esc(state.presenceLoading ? T("profile.media.checkingStatus") : T("profile.media.statusUnavailable")) : best ? `<b>${pct}%</b>` : watched ? `<b>${TH("profile.media.watched")}</b>` : TH("profile.media.notStarted");
    const detail = last ? [T("profile.media.lastWatchedAgo", { time: relTime(last) }), dateFmt.format(new Date(last * 1000))].join(" · ") : T("profile.media.noHistory");
    const result = `<strong class="cw-mm-watch-result${watched ? " is-watched" : ""}">${watched ? icon("check_circle") : ""}${esc(watched ? watched === 1 ? T("profile.media.watchedOnce") : T("profile.media.watchedTimes", { count: watched }) : T("profile.media.notWatchedYet"))}</strong>`;
    const prev = neighbour({ season, episode }, -1);
    const next = neighbour({ season, episode }, 1);
    const pair = `${prev ? episodeSlot(T("profile.media.previousEpisode"), prev) : ""}${next ? episodeSlot(T("profile.media.nextEpisode"), next) : ""}`;
    return `<div class="cw-mm-box"><h4>${TH("profile.media.watchProgressTitle")} <small>${summary}</small></h4>
      <div class="cw-mm-progress${!best && watched ? " is-done" : ""}"><i style="width:${pct}%"></i></div>
      ${ready ? `<div class="cw-mm-watch-summary cw-mm-watch-history"><p>${esc(detail)}</p><div class="cw-mm-watch-stats">${result}</div></div>` : ""}
      ${pair ? `<div class="cw-mm-episodes-pair">${pair}</div>` : ""}
      ${seasonStrip(season, episode)}${showResumePoints(season, episode)}</div>`;
  }

  function seasonDetail() {
    const season = state.seasonView;
    const data = state.seasons.get(String(season));
    if (!data) void loadSeason(season);
    const info = seasonList({ specials: true }).find((row) => Number(row.season) === Number(season));
    const episodes = data?.episodes || [];
    const total = Number(info?.episode_count) || episodes.length;
    const watched = watchedMap();
    const done = Math.min(total, episodes.length ? episodes.filter((ep) => watched.has(`${season}:${ep.episode}`)).length : matchedEpisodes().filter((row) => Number(row.season) === Number(season)).length);
    const aired = episodes.map((ep) => String(ep.air_date || "")).filter((date) => date && Date.parse(date) <= Date.now()).sort();
    const first = aired[0] || data?.air_date || info?.air_date || "";
    const count = total ? plural(total, "episode") : "";
    const target = { type: "season", season };
    const top = childTop({
      art: data?.poster_path ? tmdbImage(data.poster_path, "w500") : posterUrl(state.item),
      title: data?.name || info?.name || seasonLabel(season),
      sub: [/^\d{4}/.exec(first)?.[0] || "", count].filter(Boolean).join(" • "),
      target,
      overview: data?.overview || "",
    });
    const pct = total ? Math.min(100, Math.round((done / total) * 100)) : 0;
    const stats = !watchReady()
      ? `<p class="cw-mm-muted">${esc(state.presenceLoading ? T("profile.media.checkingStatus") : T("profile.media.statusUnavailable"))}</p>`
      : `<div class="cw-mm-watch-stats"><strong>${total ? TH("profile.media.ofWatched", { watched: numberFmt.format(done), total: numberFmt.format(total) }) : TH("profile.media.episodesWatched", { count: done })}</strong>${total ? `<div class="cw-mm-watch-meter" role="progressbar" aria-label="${TH("profile.media.episodesWatchedLabel")}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${pct}" aria-valuetext="${TH("profile.media.watchedOutOf", { count: done, total: numberFmt.format(total) })}"><span><i style="width:${pct}%"></i></span><small>${pct}%</small></div>` : ""}</div>`;
    const list = !data || data.loading
      ? empty(T("profile.media.loadingEpisodes"))
      : data.error
        ? `${empty(T("profile.media.episodeDetailsUnavailable"))}<button type="button" class="cw-mm-btn" data-mm-season-retry="${esc(season)}">${TH("profile.media.tryAgain")}</button>`
        : episodes.length ? `<div class="cw-mm-eplist">${episodes.map((ep) => episodeRow(season, ep, watched)).join("")}</div>` : empty(T("profile.media.noEpisodesSeason"));
    const main = `<div class="cw-mm-box"><div class="cw-mm-watch-summary"><div><h4>${TH("profile.media.watchProgressTitle")}</h4>${count ? `<p>${esc(count)}</p>` : ""}</div>${stats}</div><div class="cw-mm-seasons-progress cw-mm-season-list"><h5>${TH("profile.media.tab.episodes")}</h5></div>${list}${showResumePoints(season)}</div>`;
    const history = `<div class="cw-mm-box">${watchBar(target)}${watchHistory(childPlays(season), { episodes: true })}</div>`;
    const tiles = tileList([
      ["event", T("profile.media.firstAired"), fmtIso(first)],
      ["update", T("profile.media.lastAired"), aired.length > 1 ? fmtIso(aired[aired.length - 1]) : ""],
      ["video_library", T("profile.media.tab.episodes"), count],
    ]);
    return `<div class="cw-mm-child">${navBar()}${top}${childLives(target)}<div class="cw-mm-grid-2">${main}<div class="cw-mm-stack">${history}<div class="cw-mm-box"><h4>${TH("profile.media.details")}</h4>${tiles}</div></div></div></div>`;
  }

  function episodeDetail() {
    const { season, episode } = state.episode;
    const data = state.seasons.get(String(season));
    if (!data) void loadSeason(season);
    const ep = episodeData(season, episode);
    const target = { type: "episode", season, episode };
    const code = T("profile.media.seasonEpisode", { season: String(season), episode: String(episode) });
    const name = ep?.name || T("profile.media.episodeN", { n: String(episode) });
    if (!ep) {
      return `<div class="cw-mm-child">${navBar()}${childTop({ art: posterUrl(state.item), title: name, sub: code, target, overview: !data || data.loading ? T("profile.media.loadingEpisode") : T("profile.media.episodeDetailsUnavailable") })}</div>`;
    }
    const top = childTop({
      art: ep.has_still ? stillUrl(season, episode).replace("size=w300", "size=w780") : posterUrl(state.item),
      still: !!ep.has_still,
      cover: !!ep.has_still,
      title: name,
      sub: code,
      chips: [fmtIso(ep.air_date), runtimeLabel(ep.runtime)].filter(Boolean),
      target,
      overview: ep.overview || T("profile.media.noSynopsis"),
    });
    const names = (match) => [...new Set((ep.crew || []).filter(match).map((person) => person.name))].slice(0, 3).join(", ");
    const tiles = tileList([
      ["event", T("profile.media.aired"), fmtIso(ep.air_date)],
      ["timer", T("profile.media.runtime"), runtimeLabel(ep.runtime)],
      ["stacks", T("profile.media.season"), seasonLabel(season)],
      ["tag", T("profile.media.episode"), numberFmt.format(episode)],
      ["movie", T("profile.media.director"), names((person) => person.job === "Director")],
      ["edit", T("profile.media.writtenBy"), names((person) => person.job !== "Director")],
    ]);
    return `<div class="cw-mm-child">${navBar()}${top}${childLives(target)}<div class="cw-mm-grid-2">${episodeProgressBox(season, episode)}<div class="cw-mm-stack">${episodeWatches(season, episode)}<div class="cw-mm-box"><h4>${TH("profile.media.details")}</h4>${tiles}</div></div></div></div>`;
  }

  function castTab() {
    const credits = state.meta?.credits;
    if (!credits) return empty(state.loading ? T("profile.media.loadingCast") : T("profile.media.noCast"));
    const people = (credits.cast || []).map((person) => `<button type="button" class="cw-mm-person" ${person.id ? `data-mm-person="${esc(person.id)}"` : "disabled"}>
        ${person.profile_path ? `<img src="${esc(tmdbImage(person.profile_path, "w185"))}" alt="" loading="lazy">` : `<span class="cw-mm-initials">${esc(initialsOf(person.name))}</span>`}
        <strong>${esc(person.name)}</strong><small>${esc(person.character)}</small>
      </button>`).join("");
    const crew = (credits.crew || []).map((person) => `<span>${esc(person.name)}<small>${esc(person.job)}</small></span>`).join("");
    if (!people && !crew) return empty(T("profile.media.noCast"));
    return `${people ? `<div class="cw-mm-people">${people}</div>` : ""}${crew ? `<div class="cw-mm-crew">${crew}</div>` : ""}`;
  }

  function videoUrl(video) {
    const key = encodeURIComponent(video?.key || "");
    const site = String(video?.site || "").toLowerCase();
    if (site === "youtube") return `https://www.youtube-nocookie.com/embed/${key}?autoplay=1&rel=0`;
    if (site === "vimeo") return `https://player.vimeo.com/video/${key}?autoplay=1`;
    return "";
  }

  function mediaTab() {
    const meta = state.meta;
    if (!meta) return empty(state.loading ? T("profile.media.loadingMedia") : T("profile.media.noMedia"));
    const videos = (meta.videos || []).filter((video) => videoUrl(video)).slice(0, 12);
    const backdrops = (meta.images?.backdrop || [])
      .map((image) => (String(image?.url || "").match(/\/t\/p\/[^/]+(\/[A-Za-z0-9_-]+\.(?:jpg|jpeg|png))$/i) || [])[1])
      .filter(Boolean)
      .slice(0, 8);
    if (!videos.length && !backdrops.length) return empty(T("profile.media.noTrailers"));
    const list = videos.map((video, index) => `<button class="cw-mm-video" type="button" data-mm-video="${index}">${icon("play_arrow")}<span><strong>${esc(video.name || video.type || T("profile.media.video"))}</strong><small>${esc([video.type, fmtIso(video.published_at)].filter(Boolean).join(" · "))}</small></span></button>`).join("");
    const gallery = backdrops.map((path) => `<img src="${esc(tmdbImage(path, "w780"))}" alt="" loading="lazy">`).join("");
    return `${list ? `<div class="cw-mm-videos">${list}</div>` : ""}${gallery ? `<div class="cw-mm-gallery">${gallery}</div>` : ""}`;
  }

  function similarTab() {
    const recs = state.meta?.recommendations;
    if (!recs) return empty(state.loading ? T("profile.media.loadingSimilar") : T("profile.media.noSimilar"));
    if (!recs.length) return empty(T("profile.media.noSimilar"));
    return `<div class="cw-mm-similar">${recs.map((rec, index) => `<button class="cw-mm-rec" type="button" data-mm-similar="${index}">
        <img src="${esc(tmdbImage(rec.poster_path, "w342") || "/assets/img/placeholder_poster.svg?v=2")}" alt="" loading="lazy" onerror="${placeholder}">
        <strong>${esc(rec.title)}</strong><small>${esc([rec.year, rec.type === "movie" ? T("profile.media.movie") : "TV", rec.vote_average ? `★ ${Number(rec.vote_average).toFixed(1)}` : ""].filter(Boolean).join(" · "))}</small>
      </button>`).join("")}</div>`;
  }

  async function fetchExtra(kind, id) {
    const key = `${kind}:${id}`;
    if (extraMetadata.has(key)) return extraMetadata.get(key);
    const pending = (async () => {
      try {
        const res = await fetch(`/api/metadata/tmdb/${kind}?${kind}=${encodeURIComponent(id)}`, { credentials: "same-origin" });
        const data = await res.json();
        if (!res.ok || !data?.ok) throw new Error("metadata_unavailable");
        return data;
      } catch {
        extraMetadata.delete(key);
        return null;
      }
    })();
    extraMetadata.set(key, pending);
    if (extraMetadata.size > 32) extraMetadata.delete(extraMetadata.keys().next().value);
    return pending;
  }

  function collectionPanel() {
    const info = isMovie() ? state.meta?.detail?.belongs_to_collection : null;
    if (!info?.id) return "";
    const view = collectionView;
    const rows = view?.data?.parts || [];
    const known = rows.length && rows.every(row => typeof view.watched?.[row.id] === "boolean");
    const count = rows.filter(row => view?.watched?.[row.id] === true).length;
    const summary = known ? T("profile.media.ofWatched", {watched: String(count), total: String(rows.length)}) : rows.length ? plural(rows.length, "film") : T("profile.media.exploreFilms");
    const contents = view?.loading ? empty(T("profile.media.loadingCollection")) : view?.error ? `${empty(T("profile.media.collectionUnavailable"))}<button type="button" class="cw-mm-btn" data-mm-collection-retry>${TH("profile.media.tryAgain")}</button>` : rows.length ? rows.map(row => {
      const watched = view.watched?.[row.id];
      const current = String(row.id) === tmdbOf(state.item);
      const status = watched === true ? T("profile.media.watched") : watched === false ? T("profile.media.notWatched") : T("profile.media.statusUnavailableShort");
      return `<button type="button" data-mm-collection-movie="${esc(row.id)}" class="${current ? "is-current" : ""}"><img class="cw-collection-thumb" src="${esc(tmdbImage(row.poster_path, "w92") || "/assets/img/placeholder_poster.svg?v=2")}" alt="" loading="lazy" onerror="${placeholder}"><span class="cw-collection-title"><strong>${esc(row.title)}</strong><small>${esc([String(row.release_date || "").slice(0, 4), current ? T("profile.media.viewingNow") : ""].filter(Boolean).join(" · "))}</small></span><span class="cw-collection-status${watched === true ? " is-watched" : ""}">${icon(watched === true ? "check_circle" : "radio_button_unchecked")}<span>${status}</span></span>${icon("chevron_right")}</button>`;
    }).join("") : empty(T("profile.media.noFilms"));
    return `<details class="cw-collection-list" data-mm-collection ${view?.open ? "open" : ""}><summary><span><small>${TH("profile.media.movieCollectionKicker")}</small><strong>${esc(info.name || T("profile.media.movieCollection"))}</strong></span><span class="cw-collection-summary">${esc(summary)}${icon("expand_more")}</span></summary><div class="cw-collection-rows">${contents}</div></details>`;
  }

  async function loadCollection(retry = false) {
    const id = state.meta?.detail?.belongs_to_collection?.id;
    if (!id || (!retry && collectionView)) return;
    const view = collectionView = { open: true, loading: true, watched: {} };
    const seq = state.seq;
    renderPanel();
    const data = await fetchExtra("collection", id);
    if (seq !== state.seq || collectionView !== view) return;
    if (data?.parts?.length) {
      try {
        const ids = data.parts.map(row => row.id).join(",");
        const url = (window.CW?.ProfileViewAs?.scope || String)(`/api/profile/movie-watch-status?tmdb=${encodeURIComponent(ids)}`);
        const res = await fetch(url, { credentials: "same-origin", cache: "no-store" });
        const result = await res.json();
        if (res.ok && result.ok) view.watched = result.watched || {};
      } catch {}
    }
    if (seq !== state.seq || collectionView !== view) return;
    Object.assign(view, { data, loading: false, error: !data });
    await scheduleRender(true);
  }

  async function loadPerson(view) {
    const seq = state.seq;
    view.loading = true;
    const data = await fetchExtra("person", view.id);
    if (seq !== state.seq || personView !== view) return;
    Object.assign(view, { loading: false, data });
    await scheduleRender();
    root.querySelector("#cw-mm-title")?.focus({ preventScroll: true });
  }

  function personPanel() {
    const view = personView;
    const back = state.trailAt > 0 ? navBar() : `<button type="button" class="cw-mm-btn" data-mm-person-back>${icon("arrow_back")}${TH("profile.media.backTo", {name: state.episode ? T("profile.media.episodeLower") : state.meta?.title || state.item?.title || T("profile.media.titleLower")})}</button>`;
    if (view.loading) return `<section class="cw-person-view">${back}<h2 id="cw-mm-title">${TH("profile.media.castDetails")}</h2>${empty(T("profile.media.loadingFilmography"))}</section>`;
    const person = view.data;
    if (!person) return `<section class="cw-person-view">${back}<h2 id="cw-mm-title">${TH("profile.media.castDetails")}</h2>${empty(T("profile.media.personUnavailable"))}<button type="button" class="cw-mm-btn" data-mm-person-retry>${TH("profile.media.tryAgain")}</button></section>`;
    return `<section class="cw-person-view">${back}<div class="cw-person-heading">${person.profile_path ? `<img src="${esc(tmdbImage(person.profile_path, "w185"))}" alt="">` : `<span class="cw-mm-initials">${esc(initialsOf(person.name))}</span>`}<div><small>${TH("profile.media.castKicker")}</small><h2 id="cw-mm-title" tabindex="-1">${esc(person.name)}</h2></div></div>${person.biography ? `<details class="cw-person-bio"><summary>${TH("profile.media.about", {name: person.name})}</summary><p>${esc(person.biography)}</p></details>` : ""}<h3>${TH("profile.media.alsoIn")}</h3><div class="cw-person-films">${(person.credits || []).filter(row => String(row.id) !== tmdbOf(state.item) || row.type !== kindOf(state.item)).map(row => `<button type="button" data-mm-credit="${esc(row.type)}:${esc(row.id)}"><img src="${esc(tmdbImage(row.poster_path, "w92") || "/assets/img/placeholder_poster.svg?v=2")}" alt="" loading="lazy" onerror="${placeholder}"><span><strong>${esc(row.title)}</strong><small>${esc([String(row.date || "").slice(0, 4), row.type === "movie" ? T("profile.media.movie") : T("profile.media.series"), row.character].filter(Boolean).join(" · "))}</small></span>${icon("chevron_right")}</button>`).join("") || empty(T("profile.media.noCredits"))}</div></section>`;
  }

  function lazyScript(file, name) {
    if (window.CW?.[name]) return Promise.resolve(window.CW[name]);
    if (!lazyScripts.has(file)) {
      lazyScripts.set(file, new Promise((resolve, reject) => {
        const script = document.createElement("script");
        script.src = `/assets/js/${file}${assetVersion ? `?v=${encodeURIComponent(assetVersion)}` : ""}`;
        script.onload = () => (window.CW?.[name] ? resolve(window.CW[name]) : reject(new Error("missing")));
        script.onerror = () => { lazyScripts.delete(file); reject(new Error("load failed")); };
        document.head.appendChild(script);
      }));
    }
    return lazyScripts.get(file);
  }

  const loadArtPicker = () => lazyScript("artwork-picker.js", "ArtworkPicker");

  async function openShelf(start = null) {
    const item = state.item;
    const tmdb = tmdbOf(item);
    if (!tmdb) return;
    try {
      const editor = await lazyScript("shelf-editor.js", "ShelfEditor");
      if (root.hidden || state.item !== item) return;
      const ids = { ...(item?.ids || {}), ...(state.meta?.ids || {}), tmdb };
      editor.open({ type: artType(item), id: tmdb, title: state.meta?.title || item?.title || "", year: state.meta?.year || item?.year || "", ids, canEdit: canEditShelf(), host: root, start });
    } catch {}
  }

  async function openArtwork() {
    const item = state.item;
    const tmdb = tmdbOf(item);
    if (!tmdb) return;
    try {
      const picker = await loadArtPicker();
      if (root.hidden || state.item !== item) return;
      picker.open({ type: artType(item), id: tmdb, title: state.meta?.title || item?.title || "", host: root });
    } catch {}
  }

  function onClick(event) {
    const target = event.target;
    const actionNode = target?.closest?.("[data-ia-chip]");
    if (actionNode) {
      void openItemActions(actionNode);
      return;
    }
    const panelNode = target?.closest?.("[data-dl-act]");
    if (panelNode) {
      state.downloadPanel?.click(panelNode);
      return;
    }
    const downloadNode = target?.closest?.("[data-mm-downloads]");
    if (downloadNode) {
      void openDownloads(downloadNode.dataset.mmDownloads);
      return;
    }
    const hubNode = target?.closest?.("[data-mm-hub]");
    if (hubNode) {
      void showInHub(hubNode.dataset.mmHub);
      return;
    }
    const clearAll = target?.closest?.("[data-mm-clear-all]");
    if (clearAll) {
      openEverything(clearAll);
      return;
    }
    if (target?.closest?.("[data-mm-artwork]")) {
      void openArtwork();
      return;
    }
    if (target?.closest?.("[data-mm-shelf]")) {
      void openShelf();
      return;
    }
    const collTab = target?.closest?.("[data-mm-coll-copy]");
    if (collTab) {
      state.collectionCopy = Number(collTab.dataset.mmCollCopy) || 0;
      void scheduleRender();
      return;
    }
    const collEdit = target?.closest?.("[data-mm-coll-edit]");
    if (collEdit) {
      void openShelf(Number(collEdit.dataset.mmCollEdit));
      return;
    }
    if (target?.closest?.("[data-mm-coll-add]")) {
      void openShelf("new");
      return;
    }
    if (target?.closest?.("[data-mm-person-back]")) {
      if (state.trailAt > 0) void step(-1);
      else { personView = null; render(); }
      return;
    }
    if (target?.closest?.("[data-mm-person-retry]")) {
      if (personView) { personView.loading = true; render(); void loadPerson(personView); }
      return;
    }
    if (target?.closest?.("[data-mm-collection-retry]")) { void loadCollection(true); return; }
    const person = target?.closest?.("[data-mm-person]");
    if (person) { void go({ person: person.dataset.mmPerson, view: currentView() }); return; }
    const nav = target?.closest?.("[data-mm-nav]");
    if (nav) { if (!nav.disabled) void step(nav.dataset.mmNav === "forward" ? 1 : -1); return; }
    const crumb = target?.closest?.("[data-mm-crumb]");
    if (crumb) {
      const season = state.episode?.season ?? state.seasonView;
      void go({ view: crumb.dataset.mmCrumb === "season" && season != null ? { season } : null });
      return;
    }
    const rate = target?.closest?.("[data-mm-rate]");
    if (rate) { openRating(rate); return; }
    const manage = target?.closest?.("[data-mm-watch-manage]");
    if (manage) { manageWatches(manage); return; }
    const addPlay = target?.closest?.("[data-mm-watch-add]");
    if (addPlay) { addWatch(addPlay); return; }
    const playRemove = target?.closest?.("[data-mm-play-remove]");
    if (playRemove) { removePlay(playRemove); return; }
    const seasonOpen = target?.closest?.("[data-mm-season-open]");
    if (seasonOpen) { void go({ view: { season: Number(seasonOpen.dataset.mmSeasonOpen) } }); return; }
    const collectionMovie = target?.closest?.("[data-mm-collection-movie]");
    if (collectionMovie) {
      const row = collectionView?.data?.parts?.find(row => String(row.id) === collectionMovie.dataset.mmCollectionMovie);
      if (row) void navigate({ type: "movie", tmdb: String(row.id), title: row.title, year: String(row.release_date || "").slice(0, 4) });
      return;
    }
    const credit = target?.closest?.("[data-mm-credit]");
    if (credit) {
      const row = personView?.data?.credits?.find(row => `${row.type}:${row.id}` === credit.dataset.mmCredit);
      if (row) void navigate({ type: row.type, tmdb: String(row.id), title: row.title, year: String(row.date || "").slice(0, 4) });
      return;
    }

    if (target?.closest?.("[data-mm-close]")) {
      close();
      return;
    }
    if (target?.closest?.("[data-mm-history-more]")) {
      state.historyExpanded = !state.historyExpanded;
      renderPanel();
      root.querySelector("[data-mm-history-more]")?.focus({ preventScroll: true });
      return;
    }
    const statusChoice = target?.closest?.("[data-mm-trk-status]");
    if (statusChoice && !statusChoice.disabled && !state.statusBusy && cwReady()) {
      const seq = state.seq;
      state.statusBusy = true;
      const statusPicker = root.querySelector("[data-mm-status-picker]");
      if (statusPicker) statusPicker.open = false;
      renderPanel();
      root.querySelector("[data-mm-status-picker] summary")?.focus({ preventScroll: true });
      const choice = statusChoice.dataset.mmTrkStatus;
      const saving = Promise.resolve(state.cw.setStatus(cwRef(), choice)).then(() => loadCwNote(state.item, seq));
      Promise.resolve(saving).finally(() => {
        if (seq !== state.seq || root.hidden) return;
        const restoreFocus = root.querySelector("[data-mm-status-picker]")?.contains(document.activeElement);
        state.statusBusy = false;
        renderPanel();
        if (restoreFocus) root.querySelector("[data-mm-status-picker] summary")?.focus({ preventScroll: true });
      });
      return;
    }
    const picker = root.querySelector("[data-mm-status-picker][open]");
    if (picker && !picker.contains(target)) picker.open = false;
    const trk = target?.closest?.("[data-mm-trk]");
    if (trk?.dataset.mmTrk === "notes" && cwReady()) {
      const seq = state.seq;
      state.cw.editNotes(cwRef(), () => loadCwNote(state.item, seq));
      return;
    }
    const episode = target?.closest?.("[data-mm-episode]");
    if (episode) {
      const [season, number] = episode.dataset.mmEpisode.split(":").map(Number);
      void go({ view: { season, episode: number } });
      return;
    }
    const tab = target?.closest?.("[data-mm-tab]");
    if (tab) {
      state.tab = tab.dataset.mmTab || "overview";
      renderPanel();
      if (state.tab === "downloads") void loadDownloads(state.item, state.seq);
      return;
    }
    if (target?.closest?.("[data-mm-trailer]")) {
      void window.CW?.Trailer?.openFor?.(state.item, state.meta);
      return;
    }
    if (target?.closest?.("[data-mm-list-remove]")) {
      removeFromList();
      return;
    }
    if (target?.closest?.("[data-mm-seasons-all]")) {
      state.seasonPickerOpen = !state.seasonPickerOpen;
      renderPanel();
      return;
    }
    const seasonToggle = target?.closest?.("[data-mm-season-toggle]");
    if (seasonToggle) {
      const number = Number(seasonToggle.dataset.mmSeasonToggle);
      state.overviewSeason = state.overviewSeason === number ? null : number;
      state.seasonEpisodesExpanded = false;
      renderPanel();
      if (state.overviewSeason != null) void loadSeason(number);
      return;
    }
    if (target?.closest?.("[data-mm-season-more]")) {
      state.seasonEpisodesExpanded = !state.seasonEpisodesExpanded;
      renderPanel();
      return;
    }
    const seasonRetry = target?.closest?.("[data-mm-season-retry]");
    if (seasonRetry) {
      const number = Number(seasonRetry.dataset.mmSeasonRetry);
      state.seasons.delete(String(number));
      void loadSeason(number);
      renderPanel();
      return;
    }
    const goto = target?.closest?.("[data-mm-goto]");
    if (goto) {
      state.tab = goto.dataset.mmGoto || "overview";
      renderPanel();
      return;
    }
    const season = target?.closest?.("[data-mm-season]");
    if (season) {
      state.season = Number(season.dataset.mmSeason);
      renderPanel();
      return;
    }
    const video = target?.closest?.("[data-mm-video]");
    if (video) {
      const entry = (state.meta?.videos || []).filter((row) => videoUrl(row))[Number(video.dataset.mmVideo)];
      if (entry) window.CW?.Trailer?.open?.(videoUrl(entry), entry.name || T("profile.media.trailer"));
      return;
    }
    const similar = target?.closest?.("[data-mm-similar]");
    if (similar) {
      const rec = (state.meta?.recommendations || [])[Number(similar.dataset.mmSimilar)];
      if (!rec?.id) return;
      const type = rec.type === "movie" ? "movie" : "show";
      void navigate({ type, media_type: rec.type, tmdb: String(rec.id), ids: { tmdb: String(rec.id) }, title: rec.title, year: rec.year });
    }
  }

  (window.CW ||= {}).ProfileMediaModal = { open, close, canOpen, back: () => step(-1), forward: () => step(1), isOpen: () => !!root && !root.hidden, isOver: () => state.over, setStyle: setMediaCardStyle };
})();
