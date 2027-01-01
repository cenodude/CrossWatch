/* assets/js/hub-side.js */
/* CrossWatch - Hub side block with account overview and title details */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
  const num = (value) => Number(value || 0).toLocaleString((window.CW?.I18n || window.__cwI18n)?.locale);
  const PREFS_KEY = "cw.hub.side";
  const TITLE_TTL_MS = 5 * 60 * 1000;
  const TITLE_MAX = 40;
  const DWELL_MS = 150;
  const PLAY_LIMIT = 4;
  const SEASON_LIMIT = 3;
  const SEASON_CACHE_MAX = 40;
  const CARD_KEYS = ["timelineKey", "playbackKey", "collectionKey", "compareKey"];
  const CARDS = ["timeline", "playback", "collection", "compare"].map((name) => `article[data-${name}-key]`).join(",");
  const LIVES = [
    { key: "synced", feature: "history", icon: "history", label: "profile.media.lives.history" },
    { key: "ratings", feature: "ratings", icon: "star", label: "profile.media.lives.ratings" },
    { key: "watchlist", feature: "watchlist", icon: "bookmark", label: "profile.media.lives.watchlist" },
    { key: "collection", feature: "collection", icon: "video_library", label: "profile.media.lives.collection" },
  ];
  const wide = window.matchMedia("(min-width:1321px)");
  const tabs = new Map();
  const titles = new Map();
  const selected = new Map();
  const versions = new Map();
  const seasonEpisodes = new Map();
  const prefs = readPrefs();
  const state = { open: prefs.open !== false, syncOpen: prefs.sync !== false, closed: new Set(Array.isArray(prefs.closed) ? prefs.closed : []), tab: "", playsOpen: false, seasonsOpen: false, dwell: 0, seq: 0, html: "", drawer: false, pushed: false, opener: null, token: "" };
  const SWIPE_OPEN = 64;
  const GRAB_KEY = "cw.hub.side_grab.v1";
  const HINT_KEY = "cw.hub.side_hint.v1";
  const HINT_MS = 3200;
  const HINT_REACH = 56;
  const SLIDE_MS = 260;
  const SLIDE_EASE = "cubic-bezier(.2,.8,.2,1)";
  const coarse = window.matchMedia("(pointer:coarse)");
  const still = window.matchMedia("(prefers-reduced-motion:reduce)");
  const hint = { timer: 0, moves: null, card: null, edge: 0, leaving: false, played: false, blocked: "", seen: saved(HINT_KEY, "1") === "1" };
  let settling = 0;
  let deps = null;
  let host = null;
  let backdrop = null;
  let grab = null;

  function saved(key, fallback = "") {
    try { return window.localStorage.getItem(key) || ""; } catch { return fallback; }
  }

  function keep(key, value) {
    try { window.localStorage.setItem(key, value); } catch {}
  }

  function readPrefs() {
    try {
      const saved = JSON.parse(window.localStorage?.getItem(PREFS_KEY) || "{}");
      return saved && typeof saved === "object" ? saved : {};
    } catch {
      return {};
    }
  }

  function saveOpen() {
    try { window.localStorage?.setItem(PREFS_KEY, JSON.stringify({ open: state.open, sync: state.syncOpen, closed: [...state.closed] })); } catch {}
  }

  const visible = () => !!host && tabs.has(state.tab) && (wide.matches ? state.open : state.drawer);
  const refId = (ref) => `${String(ref?.provider || "").toUpperCase()}:${String(ref?.instance || "default")}`;
  const cardKey = (card) => CARD_KEYS.map((name) => card?.dataset?.[name]).find(Boolean) || "";
  const panelOf = (tab = state.tab) => document.getElementById(`profile-panel-${tab}`);
  const cards = () => [...(panelOf()?.querySelectorAll(CARDS) || [])];
  const isMovie = (item) => item?.type === "movie";
  const actions = () => (deps.canWrite() && window.CW?.ItemActions?.canWrite?.() ? window.CW.ItemActions : null);
  const code = (season, episode) => `S${String(season).padStart(2, "0")}E${String(episode).padStart(2, "0")}`;
  const titleOf = (pick) => pick.meta?.title || pick.item.title;

  function entryFor(item) {
    if (!item?.tmdb) return null;
    const key = `${deps.scope()}|${item.type}:${item.tmdb}`;
    let entry = titles.get(key);
    if (entry) titles.delete(key);
    else entry = { data: null, time: 0, stale: false, pending: null, failed: false, plays: null, progress: null, progressTime: 0 };
    titles.set(key, entry);
    while (titles.size > TITLE_MAX) titles.delete(titles.keys().next().value);
    return entry;
  }

  const fresh = (entry) => !!entry.data && !entry.stale && Date.now() - entry.time < TITLE_TTL_MS;

  function markStale() {
    for (const entry of titles.values()) {
      entry.stale = true;
      entry.progressTime = 0;
    }
  }

  async function fetchJson(url) {
    try {
      const res = await fetch(deps.scopeUrl(url), { credentials: "same-origin", cache: "no-store" });
      const data = await res.json().catch(() => null);
      return res.ok && data && data.ok !== false ? data : null;
    } catch {
      return null;
    }
  }

  async function readTitle(item, entry) {
    entry.stale = false;
    const type = isMovie(item) ? "movie" : "show";
    void actions()?.downloadHeld?.({ type, tmdb: item.tmdb }).then((held) => {
      if (held?.state === entry.held?.state) return;
      entry.held = held;
      if (current()?.item.tmdb === item.tmdb) render();
    });
    const data = await fetchJson(`/api/profile/title?type=${type}&tmdb=${encodeURIComponent(item.tmdb)}`);
    entry.failed = !data;
    if (!data) {
      entry.stale = true;
      return;
    }
    const shared = isMovie(item) && (data.synced?.present || []).length > 1;
    entry.plays = shared ? await fetchJson(`/api/profile/title/plays?tmdb=${encodeURIComponent(item.tmdb)}`) : null;
    entry.data = data;
    entry.time = Date.now();
  }

  async function loadTitle(item, entry) {
    if (entry.pending) await entry.pending;
    if (fresh(entry)) return;
    entry.pending = readTitle(item, entry).finally(() => { entry.pending = null; });
    await entry.pending;
  }

  async function loadProgress(item, entry) {
    if (document.documentElement.dataset.cwPermPlayback === "off" || Date.now() - entry.progressTime < TITLE_TTL_MS) return;
    const query = isMovie(item) ? `tmdb=${encodeURIComponent(item.tmdb)}&page=1&page_size=50` : `show_tmdb=${encodeURIComponent(item.tmdb)}&page=1&page_size=250`;
    entry.progressTime = Date.now();
    const data = await fetchJson(`/api/playback_progress/items?${query}`);
    if (!data || data.loading?.length) entry.progressTime = 0;
    if (!data) return;
    entry.progress = (Array.isArray(data.items) ? data.items : [])
      .filter((row) => (String(row?.media_type || "").toLowerCase() === "movie") === isMovie(item))
      .flatMap((row) => (Array.isArray(row.records) && row.records.length ? row.records : [row]));
  }

  function current() {
    const pick = selected.get(state.tab);
    return pick && pick.scope === deps.scope() ? pick : null;
  }

  function request(pick) {
    const entry = entryFor(pick.item);
    const seq = ++state.seq;
    clearTimeout(state.dwell);
    if (!entry) return;
    const alive = () => seq === state.seq && current() === pick && visible();
    const run = async () => {
      if (!alive()) return;
      const meta = Promise.resolve(window.CW?.Meta?.get?.(pick.item, "detail", { seriesInfo: true })).catch(() => null);
      void meta.then((value) => {
        if (value) pick.meta = value;
        if (value && alive()) render();
      });
      await loadTitle(pick.item, entry);
      if (!alive()) return;
      render();
      await loadProgress(pick.item, entry);
      if (alive()) render();
    };
    state.dwell = setTimeout(() => void run(), fresh(entry) ? 0 : DWELL_MS);
  }

  function titleItem(raw) {
    const type = raw.type === "movie" ? "movie" : "show";
    const tmdb = String(raw.tmdb || "");
    return { type, media_type: type === "movie" ? "movie" : "tv", tmdb, ids: tmdb ? { tmdb } : {}, title: raw.title || "", year: raw.year || "" };
  }

  function readPick(card) {
    const key = cardKey(card);
    const panel = card?.closest(".cw-profile-panel.active");
    if (!key || !panel || panel !== panelOf()) return null;
    const raw = deps.posterItem(card.querySelector("[data-profile-poster-key]")?.dataset.profilePosterKey || "");
    if (!raw) return null;
    const item = titleItem(raw);
    return { key, scope: deps.scope(), raw, item, meta: item.tmdb ? window.CW?.Meta?.peek?.(item) || null : null };
  }

  function pick(node) {
    if (!visible()) return false;
    const next = readPick(node?.closest?.(CARDS));
    if (!next) return false;
    state.playsOpen = false;
    state.seasonsOpen = false;
    selected.set(state.tab, next);
    mark();
    render();
    request(next);
    return true;
  }

  function clear() {
    const key = current()?.key;
    selected.delete(state.tab);
    state.seq += 1;
    clearTimeout(state.dwell);
    mark();
    render();
    if (state.drawer) return void host.querySelector("[data-side-close]")?.focus({ preventScroll: true });
    cards().find((card) => key && cardKey(card) === key)?.querySelector("[data-profile-poster-key]")?.focus({ preventScroll: true });
  }

  function mark() {
    const now = visible() ? current() : null;
    const key = now?.key || "";
    deps.selected(now?.raw || null);
    for (const card of cards()) {
      const on = !!key && cardKey(card) === key;
      card.classList.toggle("is-side-selected", on);
      const button = card.querySelector("[data-profile-poster-key]");
      if (on) button?.setAttribute("aria-current", "true");
      else button?.removeAttribute("aria-current");
    }
  }

  function listChanged(tab, version = "", source = "") {
    if (!host) return;
    const slot = `${deps.scope()}|${tab}|${source}`;
    if (version) {
      if (versions.has(slot) && versions.get(slot) !== version) markStale();
      versions.set(slot, version);
    }
    if (tab !== state.tab) return;
    const now = current();
    const card = now && cards().find((node) => cardKey(node) === now.key);
    const next = card ? readPick(card) : null;
    if (next) now.raw = next.raw;
    mark();
    render();
    if (now && visible() && !fresh(entryFor(now.item) || {})) request(now);
    if (!hint.moves || !hint.card?.isConnected) restartHint();
  }

  function section(title, body, extra = "") {
    return body ? `<section class="cw-side-section"><h3><span>${esc(title)}</span>${extra}</h3>${body}</section>` : "";
  }

  function foldable(id, title, body) {
    return body ? `<details class="cw-side-section cw-side-sync" data-side-fold="${id}"${state.closed.has(id) ? "" : " open"}><summary><h3><span>${esc(title)}</span>${icon("expand_more")}</h3></summary><div class="cw-side-sync-body">${body}</div></details>` : "";
  }

  function sub(title, body) {
    return body ? `<div class="cw-side-sub"><h4>${esc(title)}</h4>${body}</div>` : "";
  }

  function syncBlock(body) {
    if (!body) return "";
    return `<details class="cw-side-section cw-side-sync" data-side-sync${state.syncOpen ? " open" : ""}><summary><h3><span>${TH("profile.side.whereSaved")}</span>${icon("expand_more")}</h3></summary><div class="cw-side-sync-body">${body}</div></details>`;
  }

  function names(refs) {
    const list = refs.map(deps.accountName);
    return list.length > 3 ? T("profile.side.namesMore", { names: list.slice(0, 2).join(", "), count: list.length - 2 }) : list.join(", ");
  }

  function posterHtml(now) {
    const item = now.item;
    const kind = isMovie(item) ? "movie" : "tv";
    const src = item.tmdb
      ? `/art/tmdb/${kind}/${encodeURIComponent(item.tmdb)}?fallback=2&size=w342${window.CW?.ArtChoice?.param?.(kind, item.tmdb) || ""}`
      : now.raw.poster_url || "/assets/img/placeholder_poster.svg?v=2";
    return `<button type="button" class="cw-side-poster" data-side-act="details" data-side-from="poster" title="${TH("profile.cards.viewDetails")}" aria-label="${TH("profile.cards.viewDetails")}"><img src="${esc(src)}" alt="" loading="lazy" onerror="this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'"></button>`;
  }

  function accounts(data) {
    const rows = new Map();
    for (const live of LIVES) {
      for (const ref of [...(data[live.key]?.present || []), ...(data[live.key]?.missing || [])]) {
        if (ref?.provider && !rows.has(refId(ref))) rows.set(refId(ref), { provider: String(ref.provider).toUpperCase(), instance: String(ref.instance || "default") });
      }
    }
    return [...rows.values()].sort((a, b) => deps.accountName(a).localeCompare(deps.accountName(b)));
  }

  function episodeCounts(data) {
    const counts = new Map();
    const episodes = data.synced?.episodes || [];
    for (const row of episodes) for (const ref of row.present || []) counts.set(refId(ref), (counts.get(refId(ref)) || 0) + 1);
    return { counts, total: episodes.length };
  }

  const canChange = (now, live) => !!actions() && (isMovie(now.item) || live.key !== "collection");

  function cellState(now, data, ref, live, episodes) {
    const entry = data[live.key];
    const found = (entry?.present || []).find((row) => refId(row) === refId(ref));
    const missing = !found && (entry?.missing || []).some((row) => refId(row) === refId(ref));
    if (live.key === "synced" && !isMovie(now.item)) {
      if (!found && !missing) return ["none", ""];
      const watched = episodes.counts.get(refId(ref)) || 0;
      const text = episodes.total ? `${num(watched)}/${num(episodes.total)}` : "";
      return [watched && watched >= episodes.total ? "on" : watched || found ? "part" : "off", text];
    }
    if (found) return ["on", found.rating != null ? String(found.rating) : ""];
    return [missing ? "off" : "none", ""];
  }

  function cellHtml(now, data, ref, live, episodes) {
    const [mode, text] = cellState(now, data, ref, live, episodes);
    if (mode === "none") return "";
    const label = `${deps.accountName(ref)} · ${T(live.label)}: ${mode === "off" ? T("profile.side.notOn") : text || T("profile.side.on")}`;
    const chip = deps.chip({ provider: ref.provider, instance: ref.instance || "default" }, mode === "off" ? "missing" : "present", { rating: text || null, title: label });
    return canChange(now, live)
      ? `<button type="button" class="cw-side-chip-btn is-${mode}" data-side-cell="${esc(live.key)}" data-side-ref="${esc(refId(ref))}" title="${esc(label)}" aria-label="${esc(label)}" aria-haspopup="dialog">${chip}</button>`
      : chip;
  }

  function accountTable(now, data, rows) {
    const shown = LIVES.filter((live) => data[live.key]?.present?.length || data[live.key]?.missing?.length);
    if (!shown.length) return "";
    const episodes = episodeCounts(data);
    const lines = shown.map((live) => {
      const chips = rows.map((ref) => cellHtml(now, data, ref, live, episodes)).join("");
      return chips ? `<div class="cw-side-feature"><span class="cw-side-feature-label">${icon(live.icon)}<span>${TH(live.label)}</span></span><span class="cw-hist-providers">${chips}</span></div>` : "";
    }).join("");
    return lines ? sub(T("profile.side.accounts"), `<div class="cw-side-features">${lines}</div>`) : "";
  }

  function differences(now, data) {
    const rows = [];
    const add = (symbol, text, label, act) => rows.push({ symbol, text, label, act });
    const history = data.synced;
    if (isMovie(now.item)) {
      if (history?.present?.length && history.missing?.length) add("history", T("profile.side.notWatchedOn", { names: names(history.missing) }), T("profile.side.add"), "diff:synced");
    } else {
      const episodes = episodeCounts(data);
      const behind = [...(history?.present || []), ...(history?.missing || [])].filter((ref) => (episodes.counts.get(refId(ref)) || 0) < episodes.total);
      if (episodes.total && behind.length) {
        const text = behind.length === 1
          ? T("profile.side.episodesOn", { name: deps.accountName(behind[0]), watched: num(episodes.counts.get(refId(behind[0])) || 0), total: num(episodes.total) })
          : T("profile.side.episodesMissing", { names: names(behind) });
        add("history", text, T("profile.side.manage"), "manage");
      }
    }
    const ratings = data.ratings;
    if (ratings?.present?.length && ratings.agree === false) {
      const scores = ratings.present.filter((ref) => ref.rating != null).map((ref) => `${deps.accountName(ref)} ${ref.rating}`).join(", ");
      add("star", `${T("profile.records.coverageMismatch")}: ${scores}`, T("profile.side.setScore"), "rate");
    } else if (ratings?.present?.length && ratings.missing?.length) {
      add("star", T("profile.side.notRatedOn", { names: names(ratings.missing) }), T("profile.side.add"), "diff:ratings");
    }
    const list = data.watchlist;
    if (list?.present?.length && list.missing?.length) add("bookmark", T("profile.side.notListedOn", { names: names(list.missing) }), T("profile.side.add"), "diff:watchlist");
    const writable = !!actions();
    const html = rows.map((row) => `<li class="cw-side-diff">${icon(row.symbol)}<span>${esc(row.text)}</span>${writable ? `<button type="button" class="cw-btn" data-side-act="${esc(row.act)}" data-side-from="diff" aria-haspopup="dialog">${esc(row.label)}</button>` : ""}</li>`).join("");
    return sub(T("profile.side.differences"), html ? `<ul class="cw-side-list">${html}</ul>` : "");
  }

  const moreButton = (act, open, count) => (count > 0 ? `<button type="button" class="cw-btn cw-side-more" data-side-act="${act}" aria-expanded="${open}">${open ? TH("tracker.ui.showLess") : TH("profile.side.showMore", { count })}</button>` : "");

  function playRemovable(now, data, play) {
    if (!actions() || !now.item.tmdb || !(Number(play.epoch) > 0)) return false;
    if (isMovie(now.item)) return (data.synced?.present || []).length > 0;
    return (data.synced?.episodes || []).some((row) => Number(row.season) === Number(play.season) && Number(row.episode) === Number(play.episode) && (row.present || []).length);
  }

  function removePlay(now, value) {
    const [season, episode, epoch] = String(value || "").split(":");
    const part = season !== "" ? { type: "episode", season: Number(season), episode: Number(episode), show_ids: now.item.ids } : {};
    actions()?.openHistory({ mode: "remove", removeKind: "history", removeEpoch: Number(epoch), item: { ...actionItem(now, null), ...part }, onChanged: changed });
  }

  function watchList(now, entry) {
    const detailed = isMovie(now.item) ? entry.plays?.plays : null;
    const plays = (detailed?.length ? detailed : entry.data.plays || []).slice(0, 50);
    const rows = (state.playsOpen ? plays : plays.slice(0, PLAY_LIMIT)).map((play) => {
      const refs = (play.present || []).map((ref) => `<span title="${esc(deps.accountName(ref))}">${deps.providerIcon(ref.provider)}</span>`).join("");
      const label = play.season != null && play.episode != null ? code(play.season, play.episode) : "";
      const episode = label ? `<b>${esc(label)}</b>` : "";
      const name = label ? T("profile.media.removePlayEpisode", { episode: label }) : T("profile.media.removePlay");
      const remove = playRemovable(now, entry.data, play) ? `<button type="button" class="cw-side-icon is-danger" data-side-play="${esc(`${play.season ?? ""}:${play.episode ?? ""}:${play.epoch}`)}" title="${TH("profile.media.removePlay")}" aria-label="${esc(name)}" aria-haspopup="dialog">${icon("delete")}</button>` : "";
      return `<li><span>${Number(play.epoch) > 0 ? deps.dateTimeHtml(play.epoch) : esc(T("profile.records.noDate"))}</span>${episode}${refs ? `<span class="cw-side-icons">${refs}</span>` : ""}${remove}</li>`;
    }).join("");
    return section(T(isMovie(now.item) ? "tracker.ui.plays" : "tracker.ui.recentPlays"), rows ? `<ul class="cw-side-list cw-side-plays">${rows}</ul>${moreButton("plays", state.playsOpen, plays.length - PLAY_LIMIT)}` : "");
  }

  function watchedEpisodes(data) {
    const found = new Map();
    for (const row of [...(data.synced?.episodes || []), ...(data.scrobble?.episodes || [])]) found.set(`${row.season}:${row.episode}`, row);
    return [...found.values()];
  }

  const seasonRows = (now) => (now.meta?.detail?.seasons || []).filter((row) => Number(row?.episode_count) > 0 && Number(row.season) > 0);

  function upNext(now, data) {
    const list = seasonRows(now).map((row) => [Number(row.season), Number(row.episode_count)]).sort((a, b) => a[0] - b[0]);
    const order = list.flatMap(([season, size]) => Array.from({ length: size }, (_, index) => ({ season, episode: index + 1 })));
    const sizes = new Map(list);
    const watched = watchedEpisodes(data).map((row) => [Number(row.season), Number(row.episode)]).filter(([season]) => season > 0);
    if (!order.length || watched.some(([season, episode]) => !(episode >= 1 && episode <= (sizes.get(season) || 0)))) return { started: false, rows: [] };
    const last = order.findLastIndex((row) => watched.some(([season, episode]) => season === row.season && episode === row.episode));
    return { started: last >= 0, rows: order.slice(last + 1, last + 3) };
  }

  async function loadSeason(now, season) {
    const key = `${now.item.tmdb}:${season}`;
    if (seasonEpisodes.has(key)) return;
    seasonEpisodes.set(key, null);
    while (seasonEpisodes.size > SEASON_CACHE_MAX) seasonEpisodes.delete(seasonEpisodes.keys().next().value);
    const data = await fetchJson(`/api/metadata/tmdb/season?tmdb=${encodeURIComponent(now.item.tmdb)}&season=${encodeURIComponent(season)}`);
    if (data) seasonEpisodes.set(key, data.episodes || []);
    else {
      seasonEpisodes.set(key, []);
      setTimeout(() => seasonEpisodes.delete(key), TITLE_TTL_MS);
    }
    if (visible() && String(current()?.item.tmdb) === String(now.item.tmdb)) render();
  }

  function airDay(value) {
    const parts = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(value || ""));
    return parts ? new Date(Number(parts[1]), Number(parts[2]) - 1, Number(parts[3])) : null;
  }

  function episodeCards(now, data) {
    if (isMovie(now.item) || !now.item.tmdb) return "";
    const next = upNext(now, data);
    const cards = next.rows.map((pos, index) => {
      const key = `${now.item.tmdb}:${pos.season}`;
      if (!seasonEpisodes.has(key)) void loadSeason(now, pos.season);
      const ep = seasonEpisodes.get(key)?.find((row) => Number(row.episode) === pos.episode);
      if (!ep) return "";
      const air = airDay(ep.air_date);
      const future = !!air && air.getTime() > Date.now();
      const airOptions = { timeZone: "UTC", year: "numeric", month: "short", day: "numeric" };
      const airUtc = air ? new Date(Date.UTC(air.getFullYear(), air.getMonth(), air.getDate())) : null;
      const day = airUtc ? (window.CW?.ProfileDateTime?.format?.(airUtc, airOptions) ?? airUtc.toLocaleDateString((window.CW?.I18n || window.__cwI18n)?.locale, airOptions)) : "";
      const label = TH(index ? "tracker.detail.nextEpisode" : future ? "tracker.detail.upcomingEpisode" : next.started ? "profile.overview.continueWatching" : "tracker.detail.startWatching");
      const facts = [day ? (future ? T("tracker.detail.airs", { date: day }) : day) : "", Number(ep.runtime) > 0 ? T("tracker.detail.runtime", { count: Number(ep.runtime) }) : ""].filter(Boolean).join(" · ");
      const art = `/art/tmdb/tv/${encodeURIComponent(now.item.tmdb)}?fallback=2&kind=still&season=${encodeURIComponent(pos.season)}&episode=${encodeURIComponent(pos.episode)}&size=w300`;
      return `<article class="trk-episode-preview"><strong class="trk-episode-heading">${label}</strong><img class="trk-episode-backdrop" src="${esc(art)}" alt="" loading="lazy" decoding="async"><div class="trk-episode-copy"><strong>${esc(code(pos.season, pos.episode))}${ep.name ? ` · ${esc(ep.name)}` : ""}</strong>${facts ? `<small>${esc(facts)}</small>` : ""}${ep.overview ? `<p>${esc(ep.overview)}</p>` : ""}</div></article>`;
    }).join("");
    return cards ? `<div class="trk-episode-previews">${cards}</div>` : "";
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

  function airedCount(season, count, limit) {
    if (!limit || season < limit[0]) return count;
    return season === limit[0] ? Math.min(count, limit[1]) : 0;
  }

  function seasons(now, data) {
    if (isMovie(now.item)) return "";
    const full = new Map(seasonRows(now).map((row) => [Number(row.season), Number(row.episode_count)]));
    const limit = airedThrough(now.meta?.detail, watchedEpisodes(data).filter((row) => Number(row.episode) <= (full.get(Number(row.season)) || 0)));
    const list = seasonRows(now)
      .map((row) => ({ ...row, episode_count: airedCount(Number(row.season), Number(row.episode_count), limit) }))
      .filter((row) => row.episode_count > 0)
      .sort((a, b) => Number(b.season) - Number(a.season));
    if (!list.length) return "";
    const sizes = new Map(list.map((row) => [Number(row.season), Number(row.episode_count)]));
    const counts = new Map();
    for (const row of watchedEpisodes(data)) {
      const season = Number(row.season);
      if (Number(row.episode) >= 1 && Number(row.episode) <= (sizes.get(season) || 0)) counts.set(season, (counts.get(season) || 0) + 1);
    }
    const total = [...sizes.values()].reduce((sum, value) => sum + value, 0);
    const done = [...counts.values()].reduce((sum, value) => sum + value, 0);
    const pct = Math.round((done / total) * 100);
    const rows = (state.seasonsOpen ? list : list.slice(0, SEASON_LIMIT)).map((row) => {
      const watched = counts.get(Number(row.season)) || 0;
      const width = Math.round((watched / Number(row.episode_count)) * 100);
      return `<button type="button" class="cw-side-season" data-side-season="${esc(row.season)}"><span>${TH("profile.media.seasonN", { n: String(row.season) })}</span><span class="cw-side-track"><i style="width:${width}%"></i></span><small>${num(watched)}/${num(row.episode_count)}</small>${icon("chevron_right")}</button>`;
    }).join("");
    const body = `<span class="cw-side-track is-total" role="progressbar" aria-label="${TH("tracker.detail.watchProgress")}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${pct}"><i style="width:${pct}%"></i></span>
      <p class="cw-side-note">${TH("profile.side.episodesWatched", { watched: num(done), total: num(total) })}</p>
      <div class="cw-side-seasons">${rows}</div>${moreButton("seasons", state.seasonsOpen, list.length - SEASON_LIMIT)}`;
    return section(T("tracker.detail.watchProgress"), body, `<b>${pct}%</b>`);
  }

  function resumePoints(now, entry) {
    const own = Array.isArray(now.raw.records) && now.raw.records.length ? now.raw.records : now.raw.progress_percent != null ? [now.raw] : [];
    const rows = (entry?.progress || own).filter((row) => row?.provider).slice(0, 8).map((row) => {
      const pct = Math.round(Math.max(0, Math.min(100, Number(row.progress_percent) || 0)));
      const episode = row.season != null && row.episode != null ? `<b>${esc(code(row.season, row.episode))}</b>` : "";
      return `<li>${deps.providerIcon(row.provider)}<span>${esc(deps.accountName({ provider: row.provider, instance: row.instance_id || "default" }))}</span>${episode}<span class="cw-side-track"><i style="width:${pct}%"></i></span><small>${pct}%</small></li>`;
    }).join("");
    return section(T("profile.side.resume"), rows ? `<ul class="cw-side-list cw-side-resume">${rows}</ul>` : "");
  }

  const ownItem = (now) => tabs.get(state.tab)?.item?.(now.key) || null;

  function toolbar(now, data) {
    if (!actions() || !now.item.tmdb) return "";
    const button = (act, symbol, label, cls = "") => `<button type="button" class="cw-btn${cls}" data-side-act="${act}" data-side-from="tools" title="${esc(label)}" aria-label="${esc(label)}" aria-haspopup="dialog">${icon(symbol)}</button>`;
    const held = entryFor(now.item)?.held;
    const removable = LIVES.some((live) => data?.[live.key]?.present?.length);
    return `<div class="cw-side-actions">${button("watch", "add_circle", T("profile.side.addWatch"), " primary")}${button("rate", data?.ratings?.rating != null ? "star" : "star_outline", T("profile.media.rate"))}${button("watchlist", "bookmark_add", T("profile.side.addWatchlist"))}${actions().canDownload?.(now.item.type) ? button("downloads", held?.icon || "download", [T("library.downloads.title"), held?.label].filter(Boolean).join(": ")) : ""}${isMovie(now.item) ? "" : button("manage", "history", T("profile.media.manageWatches"))}${deps.originRefs(state.tab, ownItem(now)).length ? button("origin", "alt_route", T("editor.table.origin")) : ""}${removable ? button("remove", "delete", T("profile.side.remove"), " danger") : ""}</div>`;
  }

  function headHtml(now, data) {
    const item = now.item;
    const movie = isMovie(item);
    const runtime = Number(now.meta?.runtime_minutes);
    const facts = [now.meta?.year || item.year, movie && runtime > 0 ? T("profile.media.minutes", { m: runtime }) : ""].filter(Boolean).join(" · ");
    const watched = data ? Math.max(Number(data.synced?.count) || 0, (data.plays || []).length) : 0;
    const last = data ? Math.max(Number(data.synced?.last_epoch) || 0, Number(data.scrobble?.last_epoch) || 0) : 0;
    const line = watched ? [T(movie ? "profile.nouns.play" : "profile.side.episodePlays", { count: watched }), last ? deps.relTime(last) : ""].filter(Boolean).join(" · ") : data ? T("profile.side.notWatched") : "";
    const raw = now.raw;
    const episode = movie || raw.season == null ? "" : raw.episode != null ? code(raw.season, raw.episode) : T("profile.media.seasonN", { n: String(raw.season) });
    return `<div class="cw-side-title">${posterHtml(now)}
      <div class="cw-side-copy"><span class="cw-side-kind">${icon(movie ? "movie" : "tv")}${TH(movie ? "common.media.movie" : "common.media.show")}</span><span class="cw-side-head"><h2>${esc(titleOf(now))}</h2>${item.tmdb ? `<button type="button" class="cw-side-icon" data-side-act="details" data-side-from="info" title="${TH("profile.cards.viewDetails")}" aria-label="${TH("profile.cards.viewDetails")}">${icon("info")}</button>` : ""}</span>${facts ? `<span>${esc(facts)}</span>` : ""}${line ? `<span>${esc(line)}</span>` : ""}${episode ? `<span>${esc(episode)}</span>` : ""}</div>
      <button type="button" class="cw-side-icon" data-side-act="back" title="${TH("profile.side.back")}" aria-label="${TH("profile.side.back")}">${icon("close")}</button>
    </div>`;
  }

  function titleHtml(now) {
    const raw = now.raw;
    const entry = entryFor(now.item);
    const data = entry?.data || null;
    const row = deps.rowHtml(state.tab, raw);
    const rows = data ? accounts(data) : [];
    const table = data && rows.length ? accountTable(now, data, rows) : "";
    const ownRow = row && state.tab !== "playback" && (row.route || !isMovie(now.item) || !data || !table);
    const status = !now.item.tmdb ? T("profile.side.noMatch") : data ? "" : T(entry.failed ? "profile.media.syncUnavailable" : "common.status.loading");
    const own = tabs.get(state.tab)?.title;
    return `${headHtml(now, data)}${toolbar(now, data)}${own ? own(now) : ""}
      ${status ? `<p class="cw-side-note" role="status">${esc(status)}</p>` : ""}
      ${data && !own ? `${episodeCards(now, data)}${seasons(now, data)}` : ""}${resumePoints(now, entry)}${data ? watchList(now, entry) : ""}
      ${syncBlock(`${ownRow ? sub(row.route ? T("profile.side.route") : T(raw.episode != null ? "common.media.episode" : raw.season != null ? "common.media.season" : "profile.side.thisItem"), `<div class="cw-side-row">${row.html}</div>`) : ""}${table}${rows.length > 1 ? differences(now, data) : ""}`)}`;
  }

  function toneStyle(provider) {
    const rgb = String(window.CW?.ProviderMeta?.tone?.(provider)?.rgb || "").trim();
    return /^\d{1,3},\s*\d{1,3},\s*\d{1,3}$/.test(rgb) ? ` style="--side-tone:rgb(${rgb})"` : "";
  }

  function accountRow(row) {
    const [name, ...rest] = String(row.label || "").split(" · ");
    const sub = rest.join(" · ");
    return `<li class="cw-side-account"${toneStyle(row.provider)}><button type="button" class="cw-side-card" data-side-filter="provider" data-side-value="${esc(row.value)}" aria-pressed="${!!row.active}"${row.locked ? " disabled" : ""}><span class="cw-side-card-logo">${deps.providerIcon(row.provider)}</span><span class="cw-side-card-name"><span>${esc(name)}</span>${sub ? `<small>${esc(sub)}</small>` : ""}</span>${row.count != null ? `<b>${num(row.count)}</b>` : ""}</button></li>`;
  }

  function attentionRow(row) {
    const inner = `<span class="cw-side-card-logo">${icon(row.icon)}</span><span class="cw-side-card-name"><span>${esc(row.label)}</span></span>`;
    const tool = row.copy ? `<button type="button" class="cw-side-icon cw-side-row-tool" data-side-copy="${esc(row.value)}" title="${esc(row.copy)}" aria-label="${esc(row.copy)}">${icon("build")}</button>` : "";
    return row.filter
      ? `<li class="cw-side-attention${tool ? " has-tool" : ""}"><button type="button" class="cw-side-card" data-side-filter="${esc(row.filter)}" data-side-value="${esc(row.value)}" aria-pressed="${!!row.active}">${inner}<b>${num(row.count)}</b></button>${tool}</li>`
      : `<li class="cw-side-attention"><span class="cw-side-card">${inner}</span></li>`;
  }

  const feature = () => (visible() ? tabs.get(state.tab)?.feature?.() || "" : "");

  function overviewHtml() {
    const model = tabs.get(state.tab)?.model?.() || {};
    const accounts = model.accounts || [];
    const rows = accounts.map(accountRow).join("");
    const tab = tabs.get(state.tab);
    const copy = !!tab?.canCopy?.() && deps.canWrite();
    const missing = accounts.length > 1 ? accounts.filter((row) => row.missing != null && Number(row.missing) > 0).map((row) => ({ icon: "cloud_off", label: T("profile.side.missingOn", { name: row.label }), count: row.missing, filter: "missing", value: row.missingValue, active: row.missingActive, copy: copy ? T("profile.side.copyMissing", { name: row.label }) : "" })) : [];
    const attention = [...(model.attention || []), ...missing].filter((row) => !row.filter || Number(row.count) > 0).map(attentionRow).join("");
    const activity = deps.activityHtml(feature());
    const scope = feature();
    const gear = scope && deps.canWrite() ? `<button type="button" class="cw-side-icon cw-side-accounts" data-hub-accounts="${esc(scope)}" title="${TH("profile.accounts.button")}" aria-label="${TH("profile.accounts.button")}">${icon("tune")}</button>` : "";
    return `<p class="cw-side-hint">${icon("touch_app")}<span>${TH("profile.side.pick")}</span>${gear}</p>
      ${foldable("accounts", T("profile.side.accounts"), rows ? `<ul class="cw-side-list">${rows}</ul>` : "")}
      ${foldable("attention", model.attentionTitle || T("profile.side.attention"), attention ? `<ul class="cw-side-list">${attention}</ul>` : "")}
      ${(model.extra || []).map((part) => foldable(part.id, part.title, part.html)).join("")}
      ${foldable("activity", T("profile.overview.recentActivity"), activity ? `<div class="cw-side-activity">${activity}</div>` : "")}`;
  }

  function focusSelector() {
    const node = document.activeElement;
    if (!host.contains(node)) return "";
    return ["side-act", "side-from", "side-cell", "side-ref", "side-season", "side-play", "side-filter", "side-value", "side-copy"]
      .filter((name) => node.hasAttribute(`data-${name}`))
      .map((name) => `[data-${name}="${CSS.escape(node.getAttribute(`data-${name}`))}"]`).join("");
  }

  function render() {
    if (!host) return;
    const pulled = !!state.pull && !wide.matches;
    const drawer = visible() && !wide.matches;
    const show = visible() || pulled;
    host.hidden = !show;
    host.inert = pulled;
    host.classList.toggle("is-drawer", drawer || pulled);
    if (drawer) {
      host.setAttribute("role", "dialog");
      host.setAttribute("aria-modal", "true");
    } else {
      host.removeAttribute("role");
      host.removeAttribute("aria-modal");
    }
    if (backdrop) backdrop.hidden = !drawer && !(pulled && state.pull === "finger");
    document.body.toggleAttribute("data-hub-side", show && wide.matches);
    document.documentElement.classList.toggle("cw-side-drawer-open", drawer);
    renderGrab();
    for (const button of document.querySelectorAll("[data-hub-side-toggle]")) {
      const label = T(state.open ? "profile.side.hide" : "profile.side.show");
      button.hidden = !wide.matches;
      button.classList.toggle("active", !state.open);
      button.setAttribute("aria-pressed", String(!state.open));
      button.title = label;
      button.firstElementChild.textContent = state.open ? "right_panel_close" : "right_panel_open";
      button.setAttribute("aria-label", label);
    }
    if (!show) return;
    const now = current();
    const close = TH("common.actions.close");
    const back = now ? `<button type="button" class="cw-side-icon" data-side-act="back" title="${TH("profile.side.back")}" aria-label="${TH("profile.side.back")}">${icon("arrow_back")}</button>` : "<span></span>";
    const bar = drawer || pulled ? `<div class="cw-side-drawer-bar">${back}<button type="button" class="cw-side-icon" data-side-close title="${close}" aria-label="${close}">${icon("close")}</button></div>` : "";
    const html = bar + (now ? titleHtml(now) : overviewHtml());
    if (html === state.html) return;
    state.html = html;
    const focus = focusSelector();
    host.innerHTML = html;
    deps.afterRender(host);
    if (focus) host.querySelector(focus)?.focus({ preventScroll: true });
  }

  async function changed() {
    deps.invalidate();
    markStale();
    const now = current();
    if (now) request(now);
    await tabs.get(state.tab)?.reload?.();
  }

  function actionItem(now, entry) {
    const imdb = now.meta?.ids?.imdb || "";
    const base = { type: now.item.type, title: titleOf(now), year: now.meta?.year || now.item.year || "" };
    const ids = { ...now.item.ids, ...(imdb ? { imdb } : {}) };
    const found = entry?.entry;
    return found ? { ...base, ...found, ids: { ...ids, ...(found.ids || {}) } } : { ...base, ids };
  }

  function quick(now, options, child = false) {
    const raw = now.raw;
    const part = child && !isMovie(now.item) && raw.season != null ? { type: raw.episode != null ? "episode" : "season", season: Number(raw.season), ...(raw.episode != null ? { episode: Number(raw.episode) } : {}), show_ids: now.item.ids } : {};
    actions()?.openHistory({ item: { ...actionItem(now, null), ...part }, itemAccounts: deps.itemAccounts(state.tab, raw), onChanged: changed, ...options });
  }

  const openManage = (now) => quick(now, { action: "history", start: "details" });

  function openAdd(now, key, accounts = []) {
    const entry = entryFor(now.item)?.data?.[key] || {};
    if (key === "ratings") quick(now, { mode: "rate", rating: entry.rating ?? null, accounts });
    else quick(now, { action: LIVES.find((row) => row.key === key).feature, direct: true, accounts, sameEpoch: key === "synced" && accounts.length && isMovie(now.item) ? entry.last_epoch : 0 }, key === "synced" && !accounts.length);
  }

  function openFeature(node, now, key, focus = null) {
    const live = LIVES.find((row) => row.key === key);
    const data = entryFor(now.item)?.data;
    if (!live || !data) return;
    const history = live.feature === "history";
    if (history && !isMovie(now.item)) {
      openManage(now);
      return;
    }
    const entry = data[key] || {};
    void actions().openMenu({
      anchor: node,
      feature: live.feature,
      item: actionItem(now, entry),
      refs: { present: entry.present || [], missing: entry.missing || [] },
      focus,
      rating: entry.rating ?? null,
      epoch: history ? Number(entry.last_epoch) || 0 : 0,
      releaseDate: history ? String(now.meta?.release?.date || now.meta?.detail?.release_date || "").slice(0, 10) || null : null,
      scope: () => [node.closest(".cw-side-section")],
      onChanged: changed,
      openHistory: history ? () => openManage(now) : null,
    });
  }

  function openDownloads(now) {
    const { season, episode } = isMovie(now.item) ? {} : now.raw;
    deps.openDetails(now.raw, null, season == null ? {} : { season: Number(season), ...(episode != null ? { episode: Number(episode) } : {}) });
  }

  function runAction(node, act, now) {
    if (act === "back") clear();
    else if (act === "details") deps.openDetails(now.raw);
    else if (act === "plays" || act === "seasons") {
      state[`${act}Open`] = !state[`${act}Open`];
      render();
    } else if (!actions()) return;
    else if (act.startsWith("diff:")) openAdd(now, act.slice(5), entryFor(now.item)?.data?.[act.slice(5)]?.missing || []);
    else if (act === "rate") openAdd(now, "ratings");
    else if (act === "manage") openManage(now);
    else if (act === "downloads") openDownloads(now);
    else if (act === "origin") deps.openOrigin(state.tab, ownItem(now), node);
    else if (act === "remove") quick(now, { mode: "remove", removeKind: tabs.get(state.tab)?.removeKind?.() || { ratings: "rating", watchlist: "watchlist", collection: "collection" }[state.tab] || "history" });
    else if (act === "watch") openAdd(now, "synced");
    else if (act === "watchlist") openAdd(now, "watchlist");
  }

  function onClick(event) {
    const target = event.target;
    const handlers = tabs.get(state.tab);
    if (target.closest("[data-side-close]")) {
      void closeDrawer();
      return;
    }
    const own = handlers?.click?.(event, current()?.key || "");
    if (own) {
      if (typeof own === "function") void closeDrawer().then(own);
      return;
    }
    const copy = target.closest("[data-side-copy]");
    if (copy) {
      const value = copy.dataset.sideCopy;
      void closeDrawer().then(() => handlers?.copyMissing?.(value));
      return;
    }
    const filter = target.closest("[data-side-filter]");
    if (filter) {
      const kind = filter.dataset.sideFilter;
      const value = filter.getAttribute("aria-pressed") === "true" ? "" : filter.dataset.sideValue;
      const apply = () => handlers?.filter?.(kind, value, filter.dataset.sideValue);
      if (kind === "provider" && handlers?.toggles) apply();
      else void closeDrawer().then(apply);
      return;
    }
    const now = current();
    if (!now) {
      if (state.drawer && target.closest("[data-event-group-id]")) void closeDrawer().then(() => deps.activityClick(event));
      else deps.activityClick(event);
      return;
    }
    const act = target.closest("[data-side-act]");
    const season = target.closest("[data-side-season]");
    const play = target.closest("[data-side-play]");
    const cell = target.closest("[data-side-cell]");
    const chip = target.closest("[data-ia-chip]");
    if (act) runAction(act, act.dataset.sideAct, now);
    else if (play) removePlay(now, play.dataset.sidePlay);
    else if (season) deps.openDetails(now.raw, { season: Number(season.dataset.sideSeason) });
    else if (cell) {
      const [provider, ...instance] = cell.dataset.sideRef.split(":");
      const ref = { provider, instance: instance.join(":") || "default" };
      const key = cell.dataset.sideCell;
      if (!actions()) return;
      if (cell.closest(".is-off") && (key !== "synced" || isMovie(now.item))) openAdd(now, key, [ref]);
      else openFeature(cell, now, key, ref);
    } else if (chip) {
      event.preventDefault();
      handlers?.rowAction?.(chip, now.key);
    }
  }

  function show(tab) {
    if (tab !== state.tab) hint.blocked = "";
    if (state.pull && (tab !== state.tab || wide.matches)) {
      dropPull();
      selected.delete(state.tab);
    }
    if (state.drawer && (tab !== state.tab || wide.matches)) {
      dropPull();
      state.drawer = false;
      selected.delete(state.tab);
      if (state.pushed && tab === state.tab) window.history.back();
      state.pushed = false;
    }
    state.tab = tab;
    state.seq += 1;
    clearTimeout(state.dwell);
    if (!host) return;
    mark();
    render();
    const now = current();
    if (now && visible()) request(now);
    queueHint();
  }

  function toggle() {
    state.open = !state.open;
    saveOpen();
    show(state.tab);
  }

  const drawerReady = () => !!host && !wide.matches && tabs.has(state.tab);

  const slideNodes = () => [host, backdrop, grab];
  const shiftOf = (node) => new DOMMatrixReadOnly(getComputedStyle(node).transform).m41;

  function slideTo(shift) {
    const width = host.offsetWidth || 1;
    const at = Math.max(0, Math.min(width, shift));
    host.style.transform = `translateX(${at}px)`;
    grab.style.transform = `translateX(${at - width}px)`;
    backdrop.style.opacity = String(1 - at / width);
  }

  function dropPull() {
    clearTimeout(settling);
    settling = 0;
    hint.moves?.forEach((move) => move.cancel());
    hint.moves = null;
    hint.leaving = false;
    state.pull = "";
    for (const node of slideNodes()) {
      node.classList.remove("is-pulled", "is-settling");
      node.style.removeProperty("transform");
      node.style.removeProperty("opacity");
    }
  }

  function endPull() {
    if (!state.pull) return dropPull();
    dropPull();
    if (!state.drawer) selected.delete(state.tab);
    render();
  }

  function startPull(card) {
    const from = state.pull ? Math.max(0, host.offsetWidth - shiftOf(host)) : 0;
    dropPull();
    const next = card ? readPick(card) : null;
    if (next) selected.set(state.tab, next);
    else selected.delete(state.tab);
    state.playsOpen = false;
    state.seasonsOpen = false;
    state.pull = "finger";
    slideNodes().forEach((node) => node.classList.add("is-pulled"));
    render();
    host.scrollTop = 0;
    slideTo(host.offsetWidth - from);
    return from;
  }

  function holdSlide() {
    const shift = shiftOf(host);
    clearTimeout(settling);
    settling = 0;
    slideNodes().forEach((node) => {
      node.classList.remove("is-settling");
      node.classList.add("is-pulled");
    });
    slideTo(shift);
    return shift;
  }

  function glide(shift, done) {
    clearTimeout(settling);
    settling = 0;
    if (still.matches) {
      slideTo(shift);
      return done();
    }
    host.getBoundingClientRect();
    slideNodes().forEach((node) => node.classList.add("is-settling"));
    slideTo(shift);
    settling = setTimeout(() => {
      settling = 0;
      done();
    }, SLIDE_MS);
  }

  function settled() {
    for (const node of slideNodes()) {
      node.classList.remove("is-settling");
      node.style.removeProperty("transform");
      node.style.removeProperty("opacity");
    }
  }

  function openDrawer(card = null) {
    if (!drawerReady()) return false;
    const next = card ? readPick(card) : null;
    if (card && !next) return false;
    if (state.pull === "finger") state.pull = "";
    else dropPull();
    hintDone();
    if (!state.drawer) {
      state.drawer = true;
      state.opener = card?.querySelector("[data-profile-poster-key]") || grab;
      try {
        state.token = `${Date.now()}:${Math.random()}`;
        window.history.pushState({ ...(window.history.state || {}), cwSideDrawer: state.token }, "");
        state.pushed = true;
      } catch {}
    }
    if (next) pick(card);
    else {
      selected.delete(state.tab);
      mark();
      render();
    }
    host.scrollTop = 0;
    host.querySelector("[data-side-close]")?.focus({ preventScroll: true });
    return true;
  }

  function shut() {
    dropPull();
    state.drawer = false;
    selected.delete(state.tab);
    state.seq += 1;
    clearTimeout(state.dwell);
    mark();
    render();
    const opener = state.opener;
    state.opener = null;
    if (opener?.isConnected && opener.getClientRects().length) opener.focus({ preventScroll: true });
  }

  function closeDrawer() {
    if (!state.drawer) return Promise.resolve();
    shut();
    if (!state.pushed) return Promise.resolve();
    state.pushed = false;
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        window.removeEventListener("popstate", done);
        resolve();
      };
      const timer = setTimeout(done, 1000);
      window.addEventListener("popstate", done);
      window.history.back();
    });
  }

  const canCompare = (node) => drawerReady() && !!readPick(node?.closest?.(CARDS));

  function needsAttention() {
    const model = tabs.get(state.tab)?.model?.() || {};
    const accounts = model.accounts || [];
    return (model.attention || []).some((row) => row.filter && Number(row.count) > 0)
      || (accounts.length > 1 && accounts.some((row) => Number(row.missing) > 0));
  }

  function grabRange() {
    const nav = document.getElementById("cw-mobile-bottom-nav")?.getBoundingClientRect();
    const top = Math.max(0, document.querySelector("body > header")?.getBoundingClientRect().bottom || 0) + 44;
    return [top, Math.max(top, (nav?.height ? nav.top : window.innerHeight) - 44)];
  }

  function placeGrab(middle = window.innerHeight * (Number(saved(GRAB_KEY)) || 66) / 100) {
    const [top, bottom] = grabRange();
    const at = Math.max(top, Math.min(bottom, middle));
    grab.style.top = `${at}px`;
    return at;
  }

  const keepGrab = (middle) => keep(GRAB_KEY, String(Math.round(placeGrab(middle) / window.innerHeight * 1000) / 10));

  function hintDone() {
    clearTimeout(hint.timer);
    if (hint.seen) return;
    hint.seen = true;
    keep(HINT_KEY, "1");
  }

  function hintCard() {
    const [top, bottom] = grabRange();
    return cards().find((card) => {
      const box = card.getBoundingClientRect();
      return box.height && box.top >= top - 44 && box.bottom <= bottom + 44 && readPick(card);
    });
  }

  function queueHint() {
    clearTimeout(hint.timer);
    if (hint.seen || hint.moves || !host || !coarse.matches || !drawerReady() || state.drawer || hint.blocked === state.tab) return;
    hint.timer = setTimeout(startHint, 900);
  }

  function startHint() {
    if (hint.seen || hint.moves || state.pull || state.drawer || !drawerReady() || grab.hidden || document.hidden) return;
    if (document.body.dataset.cxModalOpen || document.querySelector(`${OVERLAYS},.cw-nav-open,.cw-ia-sheet-open,.cw-profile-panel.active .has-selection`)) return;
    if (document.activeElement?.matches?.("input,textarea,select")) return;
    const card = hintCard();
    if (!card) return;
    hint.card = card;
    hint.leaving = false;
    const timing = { duration: HINT_MS, iterations: Infinity };
    if (still.matches) {
      hint.moves = [grab.animate([{ opacity: 1 }, { opacity: 0.35, offset: 0.2 }, { opacity: 1, offset: 0.42 }, { opacity: 1 }], timing)];
      return;
    }
    const steps = (rest, out) => [{ ...rest, offset: 0, easing: SLIDE_EASE }, { ...out, offset: 0.16 }, { ...out, offset: 0.26, easing: "cubic-bezier(.77,0,.175,1)" }, { ...rest, offset: 0.42 }, { ...rest, offset: 1 }];
    state.pull = "hint";
    [host, grab].forEach((node) => node.classList.add("is-pulled"));
    render();
    host.scrollTop = 0;
    const width = host.offsetWidth;
    hint.moves = [
      host.animate(steps({ transform: `translateX(${width}px)`, visibility: "hidden" }, { transform: `translateX(${width - HINT_REACH}px)`, visibility: "visible" }), timing),
      grab.animate(steps({ transform: "translateX(0)" }, { transform: `translateX(${-HINT_REACH}px)` }), timing),
      card.animate(steps({ translate: "0" }, { translate: "-36px" }), timing),
    ];
  }

  const hintPlayed = () => !hint.leaving && Number(hint.moves?.[0].currentTime) >= HINT_MS * 0.42;

  function restartHint() {
    if (hintPlayed()) hint.played = true;
    if (hint.moves) endPull();
    queueHint();
  }

  function answerHint() {
    hint.edge = 0;
    clearTimeout(hint.timer);
    if (hintPlayed()) hint.played = true;
    if (hint.played) hintDone();
    if (!hint.moves || hint.leaving) return;
    if (!hint.played) hint.blocked = state.tab;
    if (still.matches) return endPull();
    hint.leaving = true;
    const card = hint.card;
    const shift = shiftOf(host);
    const moved = shiftOf(grab);
    const along = getComputedStyle(card).translate;
    hint.edge = moved < -4 ? window.innerWidth + moved : 0;
    hint.moves.forEach((move) => move.cancel());
    const timing = { duration: 200, easing: SLIDE_EASE, fill: "forwards" };
    const width = host.offsetWidth;
    hint.moves = [
      host.animate([{ transform: `translateX(${shift}px)` }, { transform: `translateX(${width}px)` }], timing),
      grab.animate([{ transform: `translateX(${moved}px)` }, { transform: "translateX(0)" }], timing),
      card.animate([{ translate: along === "none" ? "0" : along }, { translate: "0" }], timing),
    ];
    hint.moves[0].onfinish = () => { if (state.pull === "hint") endPull(); };
  }

  function wireHint() {
    document.addEventListener("pointerdown", answerHint, { capture: true, passive: true });
    document.addEventListener("keydown", answerHint, true);
    for (const name of ["pointerup", "pointercancel", "scroll"]) document.addEventListener(name, queueHint, { capture: true, passive: true });
    document.addEventListener("visibilitychange", () => {
      if (hint.moves) endPull();
      queueHint();
    });
    window.addEventListener("resize", restartHint);
  }

  function renderGrab() {
    if (!grab) return;
    const show = drawerReady() && !state.drawer && !!panelOf()?.classList.contains("active");
    grab.hidden = !show;
    if (!show) return;
    if (!grab.classList.contains("is-moving")) placeGrab();
    grab.classList.toggle("has-attention", needsAttention());
    grab.title = T("profile.side.show");
    grab.setAttribute("aria-label", T("profile.side.show"));
  }

  function scrolls(node, stop) {
    for (let el = node; el && el !== stop && el !== document.body; el = el.parentElement) {
      const style = getComputedStyle(el);
      if (el.scrollWidth > el.clientWidth + 2 && /auto|scroll/.test(style.overflowX)) return true;
    }
    return false;
  }

  function wireSwipe() {
    let swipe = null;
    const finish = () => {
      const card = swipe?.card;
      for (const type of Object.keys(steps)) swipe?.target.removeEventListener(type, relay);
      clearTimeout(swipe?.timer);
      grab.classList.remove("is-moving");
      if (card) {
        card.classList.remove("is-swiping", "is-swipe-armed");
        card.classList.add("is-swipe-return");
        card.style.removeProperty("--swipe-x");
        setTimeout(() => card.classList.remove("is-swipe-return"), 220);
      }
      swipe = null;
    };
    const stop = () => {
      const was = swipe;
      finish();
      if (was?.drawer && (was.on || was.from)) glide(0, settled);
      else if (was?.on) glide(host.offsetWidth, endPull);
    };
    const eatClick = (scope) => {
      const eat = (event) => {
        if (!scope?.contains(event.target)) return;
        event.preventDefault();
        event.stopPropagation();
      };
      window.addEventListener("click", eat, true);
      setTimeout(() => window.removeEventListener("click", eat, true), 400);
    };
    const begin = (event) => {
      stop();
      if (event.touches.length !== 1 || !(event.target instanceof Element)) return;
      const touch = event.touches[0];
      const start = { target: event.target, x: touch.clientX, y: touch.clientY, dx: 0, on: false, from: 0, speed: 0, at: event.timeStamp };
      if (state.drawer) {
        if (host.contains(event.target) && !scrolls(event.target, host)) swipe = { ...start, drawer: true, from: settling ? holdSlide() : 0 };
        return;
      }
      if (!drawerReady()) return;
      if (grab && grab.contains(event.target)) {
        const gesture = { ...start, grab: true, tap: !!hint.edge };
        gesture.timer = setTimeout(() => {
          gesture.move = true;
          gesture.top = placeGrab();
          grab.classList.add("is-moving");
          window.CW?.MobileUI?.feedback?.();
        }, 350);
        swipe = gesture;
        return;
      }
      if (hint.edge && touch.clientX >= hint.edge && hint.card?.isConnected) {
        swipe = { ...start, card: hint.card, tap: true };
        return;
      }
      const card = event.target.closest(CARDS);
      if (!card || !panelOf()?.contains(card) || event.target.closest("input,select,textarea,label,[data-no-swipe],[data-playback-seek]") || scrolls(event.target, card) || !readPick(card)) return;
      swipe = { ...start, card };
    };
    const move = (event) => {
      if (!swipe || event.touches.length !== 1) return;
      const touch = event.touches[0];
      const dx = touch.clientX - swipe.x;
      const dy = touch.clientY - swipe.y;
      const want = swipe.drawer ? dx : -dx;
      if (swipe.move) {
        if (event.cancelable) event.preventDefault();
        if (Math.abs(dy) > 2) swipe.moved = true;
        if (swipe.moved) swipe.middle = placeGrab(swipe.top + dy);
        return;
      }
      if (!swipe.on) {
        if (document.querySelector(".cw-card-action-menu:popover-open")) return stop();
        if (Math.abs(dy) > 10 && Math.abs(dy) >= Math.abs(dx)) return stop();
        if (want < 12) {
          if (want < -12) stop();
          return;
        }
        if (want < Math.abs(dy) * 1.5) return stop();
        swipe.on = true;
        clearTimeout(swipe.timer);
        if (swipe.drawer) slideNodes().forEach((node) => node.classList.add("is-pulled"));
        else swipe.from = startPull(swipe.card);
        swipe.card?.classList.add("is-swiping");
      }
      if (event.cancelable) event.preventDefault();
      swipe.speed = (want - swipe.dx) / Math.max(8, event.timeStamp - swipe.at);
      swipe.at = event.timeStamp;
      swipe.dx = Math.max(0, want);
      slideTo(swipe.drawer ? swipe.from + swipe.dx : host.offsetWidth - swipe.from - swipe.dx);
      if (swipe.card) {
        swipe.card.style.setProperty("--swipe-x", `${-Math.min(swipe.dx * 0.6, 120)}px`);
        swipe.card.classList.toggle("is-swipe-armed", swipe.dx >= SWIPE_OPEN);
      }
    };
    const end = (event) => {
      const done = swipe;
      finish();
      if (!done) return;
      if (done.move) {
        if (!done.moved) return;
        eatClick(grab);
        return keepGrab(done.middle);
      }
      if (!done.on) {
        if (done.drawer && done.from) return glide(0, settled);
        if (!done.tap) return;
        eatClick(document);
        openDrawer(done.card || null);
        return;
      }
      eatClick(done.card || (done.grab ? grab : host));
      const speed = event.timeStamp - done.at > 50 ? 0 : done.speed;
      const through = speed >= -0.2 && (done.dx >= (done.grab ? 24 : SWIPE_OPEN) || speed > 0.5 && done.dx >= 40);
      if (done.drawer) return through ? glide(host.offsetWidth, () => void closeDrawer()) : glide(0, settled);
      if (through && openDrawer(done.card || null)) return glide(0, settled);
      glide(host.offsetWidth, endPull);
    };
    const steps = { touchmove: move, touchend: end, touchcancel: stop };
    const relay = (event) => {
      if (!event.currentTarget.isConnected) steps[event.type](event);
    };
    document.addEventListener("touchstart", (event) => {
      begin(event);
      for (const type of Object.keys(steps)) swipe?.target.addEventListener(type, relay, { passive: type !== "touchmove" });
    }, { passive: true });
    for (const [type, step] of Object.entries(steps)) document.addEventListener(type, step, { passive: type !== "touchmove" });
  }

  const OVERLAYS = 'dialog[open], :popover-open, #cw-media-modal:not([hidden]), [aria-haspopup][aria-expanded="true"], [data-timeline-filters-toggle][aria-expanded="true"], [data-playback-filters-toggle][aria-expanded="true"]';

  function trapFocus(event) {
    if (event.key !== "Tab" || !state.drawer || !host.contains(document.activeElement)) return;
    const items = [...host.querySelectorAll("button:not([disabled]),a[href],summary,[tabindex]:not([tabindex='-1'])")].filter((node) => node.getClientRects().length);
    if (!items.length) return;
    const first = items[0];
    const end = items.at(-1);
    if (event.shiftKey && document.activeElement === first) {
      event.preventDefault();
      end.focus();
    } else if (!event.shiftKey && document.activeElement === end) {
      event.preventDefault();
      first.focus();
    }
  }

  function onEscape(event) {
    if (event.key !== "Escape" || event.defaultPrevented || event.repeat) return;
    if (event.target?.closest?.("input, textarea, select, [contenteditable]")) return;
    if (document.body.dataset.cxModalOpen || document.querySelector(OVERLAYS)) return;
    if (state.drawer) {
      event.preventDefault();
      void closeDrawer();
      return;
    }
    const panel = document.querySelector(".cw-profile-panel.active");
    if (!panel?.getClientRects().length) return;
    const bars = [...document.querySelectorAll(".cw-selection-bar:not([inert]):not([hidden]) .cw-selection-clear")].filter((button) => button.getClientRects().length);
    const focused = !!current();
    if (!bars.length && !focused) return;
    bars.forEach((button) => button.click());
    if (focused) clear();
  }

  function reset() {
    titles.clear();
    versions.clear();
    selected.clear();
    state.seq += 1;
    mark();
    render();
  }

  function init(options) {
    deps = options;
    host = document.getElementById("profile-side");
    if (!host) return;
    host.addEventListener("click", onClick);
    host.addEventListener("toggle", (event) => {
      const fold = event.target?.dataset?.sideFold;
      if (fold) {
        if (event.target.open) state.closed.delete(fold); else state.closed.add(fold);
        return saveOpen();
      }
      if (!event.target?.matches?.("[data-side-sync]")) return;
      state.syncOpen = event.target.open;
      saveOpen();
    }, true);
    document.addEventListener("click", (event) => {
      if (event.target?.closest?.("[data-hub-side-toggle]")) toggle();
    });
    window.addEventListener("keydown", onEscape, true);
    host.addEventListener("keydown", trapFocus);
    backdrop = document.createElement("div");
    backdrop.className = "cw-side-backdrop";
    backdrop.hidden = true;
    backdrop.addEventListener("click", () => void closeDrawer());
    host.before(backdrop);
    grab = document.createElement("button");
    grab.type = "button";
    grab.className = "cw-side-grab";
    grab.hidden = true;
    grab.innerHTML = `${icon("chevron_left")}<i aria-hidden="true"></i>`;
    grab.addEventListener("click", () => openDrawer());
    grab.addEventListener("contextmenu", (event) => event.preventDefault());
    grab.addEventListener("keydown", (event) => {
      if (!["ArrowUp", "ArrowDown"].includes(event.key)) return;
      event.preventDefault();
      keepGrab(placeGrab() + window.innerHeight * (event.key === "ArrowUp" ? -0.05 : 0.05));
    });
    document.body.append(grab);
    window.addEventListener("popstate", () => {
      if (!state.pushed || window.history.state?.cwSideDrawer === state.token) return;
      state.pushed = false;
      if (state.drawer) shut();
    });
    wireSwipe();
    wireHint();
    wide.addEventListener("change", () => show(state.tab));
    const header = document.querySelector("body > header");
    const place = () => {
      const top = (header?.getBoundingClientRect().height || 0) + 12;
      document.body.style.setProperty("--hub-side-top", `${Math.min(top, window.innerHeight - host.offsetHeight - 12)}px`);
    };
    const observer = new ResizeObserver(place);
    [host, header].filter(Boolean).forEach((node) => observer.observe(node));
    window.addEventListener("resize", place);
    window.addEventListener("resize", () => { if (!grab.hidden) placeGrab(); });
    window.addEventListener("cw:sync-state-cleared", reset);
    window.addEventListener("cw:overview-profile-changed", reset);
  }

  (window.CW ||= {}).HubSide = { init, register: (tab, handlers) => tabs.set(tab, handlers), show, refresh: () => show(state.tab), feature, pick, compare: (node) => openDrawer(node?.closest?.(CARDS) || null), canCompare, ownsSwipe: drawerReady, listChanged, release: (keys) => { if (keys.includes(current()?.key)) clear(); }, markStale, render };
})();
