/* assets/helpers/help-links.js */
/* Central wiki help link registry */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function(){
  const BASE = "https://wiki.crosswatch.app/";

  const PATHS = Object.freeze({
    radarr: "crosswatch/settings/connections/requests/radarr",
    sonarr: "crosswatch/settings/connections/requests/sonarr",
    plex: "crosswatch/settings/connections/media-servers/plex",
    emby: "crosswatch/settings/connections/media-servers/emby",
    jellyfin: "crosswatch/settings/connections/media-servers/jellyfin",
    silo: "crosswatch/settings/connections/media-servers/silo",
    tofa: "crosswatch/settings/connections/media-servers/tofa",
    trakt: "crosswatch/settings/connections/trackers/trakt",
    simkl: "crosswatch/settings/connections/trackers/simkl",
    tmdb: "crosswatch/settings/connections/trackers/tmdb",
    mdblist: "crosswatch/settings/connections/trackers/mdblist",
    publicmetadb: "crosswatch/settings/connections/trackers/publicmetadb",
    kitsu: "crosswatch/settings/connections/trackers/kitsu",
    myanimelist: "crosswatch/settings/connections/trackers/myanimelist",
    anilist: "crosswatch/settings/connections/trackers/anilist",
    wetrakr: "crosswatch/settings/connections/trackers/wetrakr",
    punchplay: "crosswatch/settings/connections/trackers/punchplay",
    bingebase: "crosswatch/settings/connections/trackers/bingebase",
    flicklist: "crosswatch/settings/connections/trackers/flicklist",
    movieparadise: "crosswatch/settings/connections/trackers/movieparadise",
    floppy: "crosswatch/settings/connections/trackers/floppy",
    scrob: "crosswatch/settings/connections/trackers/scrob",
    crosswatch: "crosswatch/settings/connections/trackers/crosswatch",
    nuvio: "crosswatch/settings/connections/media-clients/nuvio",
    kodi: "crosswatch/settings/connections/media-clients/kodi",
    stremio: "crosswatch/settings/connections/media-clients/stremio",
    tautulli: "crosswatch/settings/connections/others/tautulli",
    tracearr: "crosswatch/settings/connections/others/tracearr",
    fetcher: "crosswatch/settings/connections/streaming-services/crosswatch-fetcher",
    "tmdb-metadata": "crosswatch/settings/connections/metadata/tmdb-metadata",
    "fanart-metadata": "crosswatch/settings/connections/metadata/fanart-tv",
    "anime-mapping": "crosswatch/settings/connections/metadata/anime-id-mapping",
    "connection-instances": "crosswatch/settings/connections/instances",
    "scrobbler-watcher": "crosswatch/settings/scrobbler/watcher",
    "scrobbler-webhooks": "crosswatch/settings/scrobbler/webhooks",
    "scrobbler-filters": "crosswatch/settings/scrobbler/filters",
  });

  function normalizeKey(v){ return String(v || "").trim().toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, ""); }

  function path(key){ return PATHS[normalizeKey(key)] || ""; }

  function url(key){
    const rel = path(key);
    return /^https:\/\//.test(rel) ? rel : rel ? BASE + rel : BASE;
  }

  const HelpLinks = Object.freeze({ base: BASE, paths: PATHS, path, url });

  window.CW = window.CW || {};
  window.CW.HelpLinks = HelpLinks;
})();
