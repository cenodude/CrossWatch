/* assets/helpers/provider-meta.js */
/* Expanded provider metadata helper with labels, logos, and branding info */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function(){
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const providers = Object.freeze({
    CROSSWATCH: { key: "CROSSWATCH", label: "CrossWatch", shortLabel: "CW", brandClass: "brand-crosswatch", badgeId: "badge-crosswatch", authSectionId: "sec-crosswatch", authGroupId: "sec-auth-trackers", aliases: ["CROSSWATCH", "CW", "LOCALTRACKER", "LOCAL TRACKER"], hasLogo: true, hasLogLogo: true, tone: { solid: "#7c5cff", rgb: "124,92,255" }, watchlist: true, collection: true, scrobblerSink: true },
    PLEX: { key: "PLEX", label: "Plex", shortLabel: "Plex", brandClass: "brand-plex", badgeId: "badge-plex", authSectionId: "sec-plex", authGroupId: "sec-auth-media", aliases: ["PLEX"], statusLegacy: ["plex_connected", "plex"], hasLogo: true, hasLogLogo: true, tone: { solid: "#e5a000", rgb: "229,160,0" }, watchlist: true, collection: true, scrobblerSink: true, tier: "gold" },
    SIMKL: { key: "SIMKL", label: "SIMKL", shortLabel: "SIMKL", brandClass: "brand-simkl", badgeId: "badge-simkl", authSectionId: "sec-simkl", authGroupId: "sec-auth-trackers", aliases: ["SIMKL"], statusLegacy: ["simkl_connected", "simkl"], hasLogo: true, hasLogLogo: true, tone: { solid: "#00b8f5", rgb: "0,184,245" }, watchlist: true, playlists: true, scrobblerSink: true, tier: "gold" },
    TRAKT: { key: "TRAKT", label: "Trakt", shortLabel: "Trakt", brandClass: "brand-trakt", badgeId: "badge-trakt", authSectionId: "sec-trakt", authGroupId: "sec-auth-trackers", aliases: ["TRAKT"], statusLegacy: ["trakt_connected", "trakt"], hasLogo: true, hasLogLogo: true, tone: { solid: "#ed1c24", rgb: "237,28,36" }, watchlist: true, collection: true, scrobblerSink: true, tier: "gold" },
    KITSU: { key: "KITSU", label: "Kitsu", shortLabel: "Kitsu", brandClass: "brand-kitsu", badgeId: "badge-kitsu", authSectionId: "sec-kitsu", authGroupId: "sec-auth-trackers", aliases: ["KITSU"], statusLegacy: ["kitsu_connected", "kitsu"], hasLogo: true, hasLogLogo: false, tone: { solid: "#fd755c", rgb: "253,117,92" }, watchlist: true, scrobblerSink: true },
    MYANIMELIST: { key: "MYANIMELIST", label: "MyAnimeList", shortLabel: "MAL", brandClass: "brand-myanimelist", badgeId: "badge-myanimelist", authSectionId: "sec-myanimelist", authGroupId: "sec-auth-trackers", aliases: ["MYANIMELIST", "MY ANIME LIST", "MAL"], statusLegacy: ["myanimelist_connected", "myanimelist"], hasLogo: true, hasLogLogo: false, tone: { solid: "#2f52a2", rgb: "47,82,162" }, watchlist: true, ratings: true, history: true, progress: false, playlists: false, scrobblerSink: true, syncSurface: true },
    ANILIST: { key: "ANILIST", label: "AniList", shortLabel: "AniList", brandClass: "brand-anilist", badgeId: "badge-anilist", authSectionId: "sec-anilist", authGroupId: "sec-auth-trackers", aliases: ["ANILIST", "ANI LIST", "ANI-LIST"], statusLegacy: ["anilist_connected", "anilist"], hasLogo: true, hasLogLogo: false, tone: { solid: "#02a9ff", rgb: "2,169,255" }, watchlist: true, scrobblerSink: true },
    TMDB: { key: "TMDB", label: "TMDb", shortLabel: "TMDb", brandClass: "brand-tmdb-sync", badgeId: "badge-tmdb", authSectionId: "sec-tmdb-sync", authGroupId: "sec-auth-trackers", aliases: ["TMDB", "TMDBSYNC", "TMDB SYNC", "TMDB-SYNC"], statusLegacy: ["tmdb_connected", "tmdb"], hasLogo: true, hasLogLogo: false, tone: { solid: "#01b4e4", rgb: "1,180,228" }, watchlist: true },
    JELLYFIN: { key: "JELLYFIN", label: "Jellyfin", shortLabel: "Jellyfin", brandClass: "brand-jellyfin", badgeId: "badge-jellyfin", authSectionId: "sec-jellyfin", authGroupId: "sec-auth-media", aliases: ["JELLYFIN"], statusLegacy: ["jellyfin_connected", "jellyfin"], hasLogo: true, hasLogLogo: true, tone: { solid: "#7b61ff", rgb: "123,97,255" }, watchlist: true, collection: true, scrobblerSink: true, tier: "gold" },
    EMBY: { key: "EMBY", label: "Emby", shortLabel: "Emby", brandClass: "brand-emby", badgeId: "badge-emby", authSectionId: "sec-emby", authGroupId: "sec-auth-media", aliases: ["EMBY"], statusLegacy: ["emby_connected", "emby"], hasLogo: true, hasLogLogo: true, tone: { solid: "#3bb273", rgb: "59,178,115" }, watchlist: true, collection: true, scrobblerSink: true, tier: "gold" },
    SILO: { key: "SILO", label: "Silo", shortLabel: "Silo", brandClass: "brand-silo", badgeId: "badge-silo", authSectionId: "sec-silo", authGroupId: "sec-auth-media", aliases: ["SILO", "SILO SERVER", "SILOSERVER"], statusLegacy: ["silo_connected", "silo"], hasLogo: true, hasLogLogo: true, tone: { solid: "#1487fe", rgb: "20,135,254" }, watchlist: true, ratings: true, history: true, progress: true, playlists: true, collection: true, scrobblerSink: true },
    TOFA: { key: "TOFA", label: "Tofa", shortLabel: "Tofa", brandClass: "brand-tofa", badgeId: "badge-tofa", authSectionId: "sec-tofa", authGroupId: "sec-auth-media", aliases: ["TOFA", "TOFA TV", "TOFATV"], statusLegacy: ["tofa_connected", "tofa"], hasLogo: true, hasLogLogo: true, tone: { solid: "#08d6b8", rgb: "8,214,184" }, watchlist: true, ratings: false, history: true, progress: true, playlists: false, collection: true, scrobblerSink: true },
    MDBLIST: { key: "MDBLIST", label: "MDBList", shortLabel: "MDBList", brandClass: "brand-mdblist", badgeId: "badge-mdblist", authSectionId: "sec-mdblist", authGroupId: "sec-auth-trackers", aliases: ["MDBLIST", "MDB LIST", "MDB-LIST"], statusLegacy: ["mdblist_connected", "mdblist"], hasLogo: true, hasLogLogo: true, tone: { solid: "#2d74da", rgb: "45,116,218" }, watchlist: true, collection: true, scrobblerSink: true, tier: "gold" },
    PUBLICMETADB: { key: "PUBLICMETADB", label: "PublicMetaDB", shortLabel: "PMDB", brandClass: "brand-publicmetadb", badgeId: "badge-publicmetadb", authSectionId: "sec-publicmetadb", authGroupId: "sec-auth-trackers", aliases: ["PUBLICMETADB", "PUBLIC META DB", "PUBLIC-META-DB", "PMDB"], statusLegacy: ["publicmetadb_connected", "publicmetadb"], hasLogo: true, hasLogLogo: true, tone: { solid: "#f5f5f5", rgb: "245,245,245" }, watchlist: true, ratings: true, history: true, progress: true, playlists: true, bulkWrites: false },
    FLOPPY: { key: "FLOPPY", label: "Floppy", shortLabel: "Floppy", brandClass: "brand-floppy", badgeId: "badge-floppy", authSectionId: "sec-floppy", authGroupId: "sec-auth-trackers", aliases: ["FLOPPY"], statusLegacy: ["floppy_connected", "floppy"], hasLogo: true, hasLogLogo: false, logoFile: "FLOPPY.png", tone: { solid: "#f5651e", rgb: "245,101,30" }, watchlist: true, ratings: true, history: true, progress: false, playlists: true, collection: true, scrobblerSink: true, bulkWrites: false },
    NUVIO: { key: "NUVIO", label: "Nuvio", shortLabel: "Nuvio", brandClass: "brand-nuvio", badgeId: "badge-nuvio", authSectionId: "sec-nuvio", authGroupId: "sec-auth-clients", aliases: ["NUVIO"], statusLegacy: ["nuvio_connected", "nuvio"], hasLogo: true, hasLogLogo: true, logoFile: "NUVIO.png", tone: { solid: "#b048f0", rgb: "176,72,240" }, watchlist: true, ratings: false, history: true, progress: true, playlists: false },
    KODI: { key: "KODI", label: "Kodi", shortLabel: "Kodi", brandClass: "brand-kodi", badgeId: "badge-kodi", authSectionId: "sec-kodi", authGroupId: "sec-auth-clients", aliases: ["KODI", "XBMC"], statusLegacy: ["kodi_connected", "kodi"], hasLogo: true, hasLogLogo: false, logoFile: "KODI.png", tone: { solid: "#17b5d1", rgb: "23,181,209" }, ratings: true, history: true, progress: true, playlists: false, collection: true, scrobblerSink: true, tier: "gold" },
    STREMIO: { key: "STREMIO", label: "Stremio", shortLabel: "Stremio", brandClass: "brand-stremio", badgeId: "badge-stremio", authSectionId: "sec-stremio", authGroupId: "sec-auth-clients", aliases: ["STREMIO"], statusLegacy: ["stremio_connected", "stremio"], hasLogo: true, hasLogLogo: false, logoFile: "STREMIO.png", tone: { solid: "#722cfe", rgb: "114,44,254" }, watchlist: true, ratings: true, history: true, progress: true, playlists: false },
    WETRAKR: { key: "WETRAKR", label: "WeTrakr", shortLabel: "WeTrakr", brandClass: "brand-wetrakr", badgeId: "badge-wetrakr", authSectionId: "sec-wetrakr", authGroupId: "sec-auth-trackers", aliases: ["WETRAKR", "WE TRAKR"], statusLegacy: ["wetrakr_connected", "wetrakr"], hasLogo: true, hasLogLogo: false, tone: { solid: "#ffffff", rgb: "255,255,255" }, watchlist: true, ratings: true, history: true, progress: true, playlists: true, collection: true, scrobblerSink: true, syncSurface: true, tier: "silver" },
    PUNCHPLAY: { key: "PUNCHPLAY", label: "PunchPlay", shortLabel: "PunchPlay", brandClass: "brand-punchplay", badgeId: "badge-punchplay", authSectionId: "sec-punchplay", authGroupId: "sec-auth-trackers", aliases: ["PUNCHPLAY", "PUNCH PLAY", "PUNCH-PLAY"], statusLegacy: ["punchplay_connected", "punchplay"], hasLogo: true, hasLogLogo: false, logoFile: "PUNCHPLAY.png", tone: { solid: "#f4400f", rgb: "244,64,15" }, watchlist: true, ratings: true, history: true, progress: true, playlists: true, collection: true, scrobblerSink: true },
    BINGEBASE: { key: "BINGEBASE", label: "BingeBase", shortLabel: "BingeBase", brandClass: "brand-bingebase", badgeId: "badge-bingebase", authSectionId: "sec-bingebase", authGroupId: "sec-auth-trackers", aliases: ["BINGEBASE", "BINGE BASE", "BINGE-BASE"], statusLegacy: ["bingebase_connected", "bingebase"], hasLogo: true, hasLogLogo: false, logoFile: "BINGEBASE.png", tone: { solid: "#ff8533", rgb: "255,133,51" }, watchlist: true, ratings: true, history: true, progress: true, playlists: true, scrobblerSink: true },
    FLICKLIST: { key: "FLICKLIST", label: "FlickList", shortLabel: "FlickList", brandClass: "brand-flicklist", badgeId: "badge-flicklist", authSectionId: "sec-flicklist", authGroupId: "sec-auth-trackers", aliases: ["FLICKLIST", "FLICK LIST", "FLICK-LIST"], statusLegacy: ["flicklist_connected", "flicklist"], hasLogo: true, hasLogLogo: false, logoFile: "FLICKLIST.png", tone: { solid: "#0850b8", rgb: "8,80,184" }, watchlist: true, ratings: true, history: true, progress: true, playlists: true, collection: true, scrobblerSink: true },
    MOVIEPARADISE: { key: "MOVIEPARADISE", label: "Movie Paradise", shortLabel: "Movie Paradise", brandClass: "brand-movieparadise", badgeId: "badge-movieparadise", authSectionId: "sec-movieparadise", authGroupId: "sec-auth-trackers", aliases: ["MOVIEPARADISE", "MOVIE PARADISE", "MOVIE-PARADISE"], statusLegacy: ["movieparadise_connected", "movieparadise"], hasLogo: true, hasLogLogo: false, logoFile: "MOVIEPARADISE.png", tone: { solid: "#d7628f", rgb: "215,98,143" }, watchlist: true, ratings: true, history: true, progress: true, playlists: true, scrobblerSink: true },
    SCROB: { key: "SCROB", label: "Scrob", shortLabel: "Scrob", brandClass: "brand-scrob", badgeId: "badge-scrob", authSectionId: "sec-scrob", authGroupId: "sec-auth-trackers", aliases: ["SCROB"], statusLegacy: ["scrob_connected", "scrob"], hasLogo: true, hasLogLogo: false, logoFile: "SCROB.png", tone: { solid: "#6f36cc", rgb: "111,54,204" }, watchlist: true, ratings: true, history: true, progress: true, playlists: true, collection: true, scrobblerSink: true, bulkWrites: false, bestEffort: true },
    TAUTULLI: { key: "TAUTULLI", label: "Tautulli", shortLabel: "Tautulli", brandClass: "brand-tautulli", badgeId: "badge-tautulli", authSectionId: "sec-tautulli", authGroupId: "sec-auth-others", aliases: ["TAUTULLI"], statusLegacy: ["tautulli_connected", "tautulli"], hasLogo: true, hasLogLogo: false, tone: { solid: "#f59e0b", rgb: "245,158,11" } },
    TRACEARR: { key: "TRACEARR", label: "Tracearr", shortLabel: "Tracearr", brandClass: "brand-tracearr", badgeId: "badge-tracearr", authSectionId: "sec-tracearr", authGroupId: "sec-auth-others", aliases: ["TRACEARR"], statusLegacy: ["tracearr_connected", "tracearr"], hasLogo: true, hasLogLogo: false, logoFile: "TRACEARR.png", tone: { solid: "#18d1e7", rgb: "24,209,231" } },
    FETCHER: { key: "FETCHER", label: "Fetcher", shortLabel: "Fetcher", brandClass: "brand-fetcher", badgeId: "badge-fetcher", authSectionId: "sec-fetcher", authGroupId: "sec-auth-streaming", aliases: ["FETCHER", "CROSSWATCH FETCHER", "CW FETCHER"], statusLegacy: ["fetcher_connected", "fetcher"], hasLogo: true, hasLogLogo: false, tone: { solid: "#7c5cff", rgb: "124,92,255" }, history: true },
    RADARR: { key: "RADARR", label: "Radarr", shortLabel: "Radarr", brandClass: "brand-radarr", authSectionId: "sec-radarr", authGroupId: "sec-auth-requests", aliases: ["RADARR"], hasLogo: true, hasLogLogo: false, requestServer: true, beta: true, tone: { solid: "#ffc230", rgb: "255,194,48" } },
    SONARR: { key: "SONARR", label: "Sonarr", shortLabel: "Sonarr", brandClass: "brand-sonarr", authSectionId: "sec-sonarr", authGroupId: "sec-auth-requests", aliases: ["SONARR"], hasLogo: true, hasLogLogo: false, requestServer: true, beta: true, tone: { solid: "#35c5f4", rgb: "53,197,244" } },
  });
  const requestServerKeys = Object.freeze(["RADARR", "SONARR"]);
  const order = Object.freeze(["CROSSWATCH","PLEX","JELLYFIN","EMBY","SILO","TOFA","SIMKL","TRAKT","ANILIST","MYANIMELIST","KITSU","TMDB","MDBLIST","PUBLICMETADB","WETRAKR","PUNCHPLAY","BINGEBASE","FLICKLIST","MOVIEPARADISE","FLOPPY","SCROB","NUVIO","KODI","STREMIO","TAUTULLI","TRACEARR","FETCHER"]);
  function normalizeToken(v){ return String(v || "").trim().toUpperCase().replace(/[^A-Z0-9]+/g, ""); }
  function aliasPool(key){
    const info = providers[key];
    return [key, ...(Array.isArray(info?.aliases) ? info.aliases : [])];
  }
  function keyOf(v){
    const raw = normalizeToken(v);
    if (!raw) return "";
    for (const key of order) {
      const pool = aliasPool(key);
      if (pool.some((alias) => normalizeToken(alias) === raw)) return key;
    }
    return String(v || "").trim().toUpperCase();
  }
  function matchKey(v){
    const exact = keyOf(v);
    if (providers[exact]) return exact;
    const raw = normalizeToken(v);
    if (!raw) return "";
    for (const key of order) {
      const pool = aliasPool(key);
      if (pool.some((alias) => raw.includes(normalizeToken(alias)))) return key;
    }
    return exact;
  }
  function get(v){ return providers[keyOf(v)] || null; }
  function label(v){ const info = get(v); return info?.label || keyOf(v) || "?"; }
  function instanceLabel(provider, instance, config = window.CW?.Cache?.getCfg?.() || window._cfgCache || {}){
    const key = keyOf(provider).toLowerCase();
    const id = String(instance || "default").trim() || "default";
    const keys = key === "tmdb" ? ["tmdb_sync", "tmdb"] : key === "crosswatch" ? ["crosswatch", "cw"] : [key];
    const block = keys.map(name => config[name]).find(value => value && typeof value === "object");
    if (id.includes("~")) {
      const [parent, ...rest] = id.split("~");
      const user = rest.join("~");
      const owner = parent.toLowerCase() === "default" ? block : block?.instances?.[parent];
      const name = String(owner?.sync_users?.[user]?.username || "").trim() || user;
      return parent.toLowerCase() === "default" ? name : `${instanceLabel(provider, parent, config)} · ${name}`;
    }
    const entry = id.toLowerCase() === "default" ? block : block?.instances?.[id];
    return String(entry?.label || "").trim() || (id.toLowerCase() === "default" ? T("connections.defaultInstance") : id);
  }
  function placeLabel(provider, instance, config){
    const id = String(instance || "default").trim() || "default";
    return id.toLowerCase() === "default" ? label(provider) : `${label(provider)} · ${instanceLabel(provider, id, config)}`;
  }
  function shortLabel(v){ const info = get(v); return info?.shortLabel || info?.label || keyOf(v) || "?"; }
  function aliases(v){ const info = get(v); return Array.isArray(info?.aliases) && info.aliases.length ? info.aliases.slice() : [keyOf(v)].filter(Boolean); }
  function aliasesMap(){ return Object.fromEntries(order.map((key) => [key, aliases(key)])); }
  function badgeId(v){ return get(v)?.badgeId || ""; }
  function isHidden(v){ return !!get(v)?.hidden; }
  function sectionId(v){ const info = get(v); return info && !info.hidden ? info.authSectionId || "" : ""; }
  function authGroupId(v){ return get(v)?.authGroupId || ""; }
  function statusLegacy(v){ return (get(v)?.statusLegacy || []).slice(); }
  function tone(v){ return get(v)?.tone || get("CROSSWATCH")?.tone || { solid: "#7c5cff", rgb: "124,92,255" }; }
  function statusProviders(){ return order.map((key) => get(key)).filter((info) => info?.badgeId && !info.hidden).map((info) => ({ key: info.key, badgeId: info.badgeId, legacy: statusLegacy(info.key) })); }
  function authProviders(){ return order.map((key) => get(key)).filter((info) => info?.authSectionId && !info.hidden).map((info) => ({ key: info.key, sectionId: info.authSectionId, groupId: info.authGroupId || "" })); }
  function requestServers(){ return requestServerKeys.map((key) => get(key)).map((info) => ({ key: info.key, sectionId: info.authSectionId, groupId: info.authGroupId })); }
  function watchlistProviders(){ return order.filter((key) => !!get(key)?.watchlist); }
  function scrobblerSinks(){ return order.filter((key) => !!get(key)?.scrobblerSink); }
  function syncSurfaceProvider(v){ return get(v)?.syncSurface !== false; }
  function assetPath(path){
    const version = String(window.APP_VERSION || window.__CW_VERSION__ || "").trim();
    return version ? `${path}?v=${encodeURIComponent(version)}` : path;
  }
  function logoPath(v){ const info = get(v); if (!info?.hasLogo) return ""; const file = info.logoFile || `${info.key}.svg`; return assetPath(`/assets/img/${file}`); }
  function logLogoPath(v){ const info = get(v); return info?.hasLogLogo ? assetPath(`/assets/img/${info.key}-log.svg`) : ""; }
  function brandInfo(v){
    const k = keyOf(v);
    const info = get(k);
    return {
      key: info?.key || k,
      label: label(k),
      shortLabel: shortLabel(k),
      cls: info?.brandClass || "",
      icon: logoPath(k) || "",
      logIcon: logLogoPath(k) || "",
      tone: tone(k),
    };
  }
  function logoHtml(v, cls = "token-logo"){
    const k = keyOf(v);
    const src = logoPath(k);
    if (!src) return `<span class="token-text">${v || ""}</span>`;
    return `<img class="${cls}" src="${src}" alt="${String(T("connections.logoAlt", { name: k })).replace(/"/g, "&quot;")}" width="28" height="28" loading="lazy">`;
  }
  function logLogoHtml(v, cls = "token-logo"){
    const k = keyOf(v);
    const src = logLogoPath(k);
    if (!src) return logoHtml(k, cls);
    return `<img class="${cls}" src="${src}" alt="${String(T("connections.logoAlt", { name: k })).replace(/"/g, "&quot;")}" width="28" height="28" loading="lazy">`;
  }
  function mdblistAccountDetails(data) {
    const username = String(data?.username || "").trim();
    const plan = String(data?.plan || data?.vip_type || data?.patron_status || (data?.vip ? T("dashboard.status.planSupporter") : data?.vip === false ? T("dashboard.status.planFree") : "")).trim();
    const label = plan.replace(/^active[_ -]/i, "").replace(/[_-]+/g, " ").replace(/\b\w/g, c => c.toUpperCase());
    return [username ? T("dashboard.status.account", { name: username }) : "", label ? T("dashboard.status.plan", { plan: label }) : "", ...dailyQuotaDetails(data)].filter(Boolean);
  }
  function dailyQuotaDetails(data) {
    if (data?.daily_quota_expired) return [T("dashboard.status.awaitingQuota")];
    const remaining = data?.daily_remaining;
    const reset = Number(data?.daily_resets_at);
    const seen = Number(data?.daily_seen_at);
    const now = Date.now() / 1000;
    if (remaining == null || !Number.isFinite(Number(remaining)) || Number(remaining) < 0) return [];
    if ((reset > 0 && reset <= now) || (!(reset > 0) && seen > 0 && now - seen >= 300)) return [T("dashboard.status.awaitingQuota")];
    if (!(reset > 0) && !seen) return [];
    const limit = Number(data?.daily_limit);
    const lines = [Number.isFinite(limit) && limit > 0 ? T("dashboard.status.callsLeftOf", { left: Number(remaining), limit }) : T("dashboard.status.callsLeft", { left: Number(remaining) })];
    if (reset > 0 && Number.isFinite(reset)) {
      const date = new Date(reset * 1000);
      const options = { year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", timeZoneName: "short" };
      const label = data?.daily_resets_label || window.CW?.ProfileDateTime?.format?.(date, options) || date.toLocaleString((window.CW?.I18n || window.__cwI18n)?.locale, options);
      lines.push(T("dashboard.status.resets", { time: label }));
    }
    return lines;
  }
  function movieParadiseQuotaDetails(data) {
    const lines = [];
    const left = Number(data?.mp_items_remaining);
    const limit = Number(data?.mp_items_limit);
    if (data?.mp_quota_expired) lines.push(T("dashboard.status.awaitingQuota"));
    else if (data?.mp_items_remaining != null && Number.isFinite(left) && left >= 0) {
      lines.push(T("dashboard.status.changesLeftOf", { left, limit: Number.isFinite(limit) && limit > 0 ? limit : "?" }));
      const reset = Number(data?.mp_resets_at);
      if (reset > 0) {
        const date = new Date(reset * 1000);
        const options = { year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", timeZoneName: "short" };
        lines.push(T("dashboard.status.resets", { time: window.CW?.ProfileDateTime?.format?.(date, options) || date.toLocaleString((window.CW?.I18n || window.__cwI18n)?.locale, options) }));
      }
    }
    const holds = { trakt_sync: "Trakt sync", simkl_sync: "Simkl sync", stremio_writeback: "Stremio write-back", nuvio_writeback: "Nuvio write-back" };
    const pool = Number(data?.mp_pool_remaining);
    if (data?.mp_pool_hold) lines.push(T("dashboard.status.firstSyncHeld", { name: holds[data.mp_pool_hold] || String(data.mp_pool_hold) }));
    else if (data?.mp_pool_remaining != null && Number.isFinite(pool) && pool > 0) lines.push(T("dashboard.status.firstSyncLeft", { left: pool }));
    return lines;
  }
  (window.CW ||= {});
  window.CW.ProviderMeta = {
    providers, order: Object.freeze(order.filter((key) => !isHidden(key))), get, isHidden, normalizeToken, keyOf, matchKey, label, instanceLabel, placeLabel, shortLabel, aliases, aliasesMap, badgeId, sectionId, authGroupId,
    statusLegacy, tone, statusProviders, authProviders, requestServers, watchlistProviders, scrobblerSinks, syncSurfaceProvider, assetPath, logoPath, logLogoPath, brandInfo, logoHtml,
    logLogoHtml, mdblistAccountDetails, dailyQuotaDetails, movieParadiseQuotaDetails, logo: logoPath, logLogo: logLogoPath,
    labels: Object.fromEntries(order.map((key) => [key, label(key)])),
  };
})();
