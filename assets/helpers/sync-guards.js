/* assets/helpers/sync-guards.js */
/* Shared text for sync protection guards */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const MESSAGES = { mass_delete: "massDelete", drop_guard: "dropGuard", source_down: "sourceDown", target_down: "targetDown" };
  const SETTINGS = { mass_delete: "sync.guards.setting.massDelete", drop_guard: "sync.guards.setting.dropGuard" };
  const FEATURES = {
    watchlist: "common.media.watchlist", ratings: "profile.ratings.title", history: "profile.history.title",
    progress: "profile.playback.title", playlists: "navigation.tabs.playlists", collection: "profile.collection.title",
  };
  const num = (value) => Math.max(0, Number(value) || 0);
  const provider = (value) => {
    const raw = String(value || "");
    return (raw && window.CW?.ProviderMeta?.label?.(raw)) || raw;
  };
  const feature = (value) => {
    const key = String(value || "").toLowerCase();
    return FEATURES[key] ? T(FEATURES[key]) : key;
  };
  const route = (g) => T(g?.mode === "two-way" ? "sync.guards.routeTwoWay" : "sync.guards.route", { src: provider(g?.src), dst: provider(g?.dst) });
  const text = (g) => {
    return T(`sync.guards.message.${MESSAGES[g?.guard] || "unknown"}`, {
      count: num(g?.count), provider: provider(g?.provider), feature: feature(g?.feature), route: route(g),
      limit: num(g?.limit), baseline: num(g?.baseline), prev: num(g?.prev_count), cur: num(g?.cur_count),
    });
  };
  const setting = (g) => SETTINGS[g?.guard] ? T(SETTINGS[g.guard]) : "";
  const titles = (g) => (Array.isArray(g?.titles) ? g.titles : []).map((title) => String(title || "")).filter(Boolean);
  const more = (g) => {
    const count = num(g?.titles_omitted);
    return count ? T("sync.guards.titlesMore", { count }) : "";
  };
  (window.CW ||= {});
  window.CW.SyncGuards = { text, setting, route, titles, more };
})();
