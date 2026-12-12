/* assets/js/editor/sources.js */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const NS = (window.CW ||= {});
  const Editor = (NS.Editor ||= {});
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const TR = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.rich?.(key, vars) ?? key;

  const SOURCES = ["state", "playlist"];

  function stateOf(ctx) {
    return (ctx && ctx.state) || {};
  }

  function normalizeSource(value) {
    const s = String(value || "").trim();
    if (!SOURCES.includes(s)) return "state";
    return s;
  }

  function isProviderPickerSource(state) {
    const s = stateOf({ state });
    return s.source === "state";
  }

  function isPolicySource(state) {
    const s = stateOf({ state });
    return s.source === "state";
  }

  function hasPlaylistEndpoints(state) {
    const s = stateOf({ state });
    return Array.isArray(s.playlistEndpoints) && s.playlistEndpoints.length > 0;
  }

  function playlistEndpointsLoaded(state) {
    return stateOf({ state }).playlistEndpointsLoaded === true;
  }

  function ensureSourceOptions(sourceSel, state) {
    if (!sourceSel) return;
    sourceSel.querySelector('option[value="tracker"]')?.remove();
    const showPlaylist = hasPlaylistEndpoints(state);
    const playlistOpt = sourceSel.querySelector('option[value="playlist"]');
    if (!showPlaylist) {
      playlistOpt?.remove();
    } else if (playlistOpt) {
      playlistOpt.textContent = T("editor.raw.playlist");
    }
    sourceSel.querySelector('option[value="manual"]')?.remove();
    if (showPlaylist && !sourceSel.querySelector('option[value="playlist"]')) {
      const opt = document.createElement("option");
      opt.value = "playlist";
      opt.textContent = T("editor.raw.playlist");
      sourceSel.appendChild(opt);
    }
  }

  function currentPlaylistEndpoint(state) {
    const s = stateOf({ state });
    const id = String(s.snapshot || "").trim();
    return (s.playlistEndpoints || []).find(ep => String(ep && ep.id || "") === id) || null;
  }

  function playlistEditable(state) {
    const s = stateOf({ state });
    if (s.source !== "playlist") return true;
    const r = s.playlistResource || {};
    return !!r && !r.smart && !!(r.can_add || r.can_remove || r.can_reorder);
  }

  function syncSnapshotControlVisibility(ctx = {}) {
    const state = stateOf(ctx);
    if (ctx.snapLabel) ctx.snapLabel.style.display = "";
    if (ctx.snapSel) {
      ctx.snapSel.style.display = "";
      const wrap = ctx.snapSel.nextElementSibling && ctx.snapSel.nextElementSibling.classList?.contains("cw-icon-select")
        ? ctx.snapSel.nextElementSibling
        : null;
      if (wrap) wrap.style.display = "";
    }
  }

  function playlistIdLabel(id) {
    const raw = String(id || "");
    return raw.toLowerCase().startsWith("share:") ? T("playlists.listType.shareLink") : raw;
  }

  function playlistEndpointLabel(ep) {
    if (!ep) return T("editor.sources.endpoint");
    const name = String(ep.name || ep.id || T("editor.sources.endpoint"));
    const provider = String(ep.provider_label || ep.provider || "").trim();
    const playlist = String(ep.playlist_name || playlistIdLabel(ep.playlist_id) || "").trim();
    const type = String(ep.playlist_type || ep.resource_kind || ep.kind || "").trim();
    const parts = [name];
    if (provider) parts.push(provider);
    if (playlist && playlist !== name) parts.push(playlist);
    if (type) parts.push(type);
    return parts.join(" - ");
  }

  function rebuildSnapshots(ctx = {}) {
    const state = stateOf(ctx);
    const snapSel = ctx.snapSel;
    if (!snapSel) return;
    const providerPicker = isProviderPickerSource(state);
    const isPlaylist = state.source === "playlist";
    const esc = typeof ctx.escapeHtml === "function" ? ctx.escapeHtml : (s => String(s || ""));

    if (ctx.snapLabel) ctx.snapLabel.textContent = providerPicker ? T("editor.sources.provider") : T("editor.sources.endpoint");
    syncSnapshotControlVisibility(ctx);
    if (ctx.instanceLabel) ctx.instanceLabel.style.display = providerPicker ? "" : "none";
    if (ctx.instanceSel) ctx.instanceSel.style.display = providerPicker ? "" : "none";
    ctx.syncProfileIconSelect?.(ctx.instanceSel, providerPicker);
    ctx.syncPlaylistEndpointIconSelect?.(snapSel, isPlaylist);

    if (isPlaylist) {
      const list = Array.isArray(state.playlistEndpoints) ? state.playlistEndpoints : [];
      const options = list
        .map(ep => `<option value="${esc(ep && ep.id)}">${esc(playlistEndpointLabel(ep))}</option>`)
        .join("");
      snapSel.innerHTML = options || `<option value="">${TH("editor.sources.noEndpoints")}</option>`;
      const opts = Array.from(snapSel.options).map(o => o.value);
      const next = opts.includes(state.snapshot) ? state.snapshot : opts[0] || "";
      if (next !== state.snapshot) state.snapshot = next;
      snapSel.value = state.snapshot || "";
      ctx.syncPlaylistEndpointIconSelect?.(snapSel, true);
      syncSnapshotControlVisibility(ctx);
      return;
    }

    if (providerPicker) {
      const list = Array.isArray(state.snapshots) ? state.snapshots : [];
      const label = typeof ctx.providerLabel === "function" ? ctx.providerLabel : ((p, fallback) => fallback || p);
      const all = ctx.allProviders && list.length > 1 ? `<option value="${ctx.allProviders}">${TH("editor.sources.allProviders")}</option>` : "";
      snapSel.innerHTML = all + list.map(p => `<option value="${p}">${label(p, p)}</option>`).join("");
      const opts = Array.from(snapSel.options).map(o => o.value);
      const next = opts.includes(state.snapshot) ? state.snapshot : opts[0] || "";
      if (next !== state.snapshot) state.snapshot = next;
      snapSel.value = state.snapshot || "";
      ctx.syncProviderIconSelect?.(snapSel, true);
      syncSnapshotControlVisibility(ctx);
    }
  }

  function syncSourceUI(ctx = {}) {
    const state = stateOf(ctx);
    state.source = normalizeSource(state.source);
    if (state.source === "playlist" && playlistEndpointsLoaded(state) && !hasPlaylistEndpoints(state)) {
      state.source = "state";
      state.snapshot = "";
    }
    if (ctx.sourceSel) {
      ctx.sourceSel.querySelector('option[value="pair"]')?.remove();
      ensureSourceOptions(ctx.sourceSel, state);
    }
    const providerPicker = isProviderPickerSource(state);
    const isPlaylist = state.source === "playlist";
    const policy = isPolicySource(state);
    if (ctx.sourceSel) ctx.sourceSel.value = state.source;
    if (ctx.pairLabel) ctx.pairLabel.style.display = "none";
    if (ctx.pairSel) ctx.pairSel.style.display = "none";
    if (ctx.snapLabel) ctx.snapLabel.textContent = providerPicker ? T("editor.sources.provider") : T("editor.sources.endpoint");
    syncSnapshotControlVisibility(ctx);
    if (ctx.kindSel) ctx.kindSel.disabled = isPlaylist;
    if (ctx.instanceLabel) ctx.instanceLabel.style.display = providerPicker ? "" : "none";
    if (ctx.instanceSel) ctx.instanceSel.style.display = providerPicker ? "" : "none";
    if (ctx.backupCard) ctx.backupCard.style.display = "none";
    if (ctx.stateBackupCard) ctx.stateBackupCard.style.display = policy ? "" : "none";
    if (ctx.blockedOnlyBtn) ctx.blockedOnlyBtn.style.display = policy ? "" : "none";
    if (ctx.trackerNotice) ctx.trackerNotice.style.display = "none";

    const sub = ctx.host?.querySelector(".cw-sub");
    if (sub) {
      sub.textContent = T("editor.sources.sub");
    }

    if (isPlaylist) {
      state.kind = "watchlist";
      state.instance = "default";
    }
    ctx.syncKindUI?.();

    if (!policy && state.blockedOnly) {
      state.blockedOnly = false;
      ctx.syncTypeFilterUI?.();
      ctx.persistUIState?.();
    }
    ctx.syncStateBulkUI?.();
    ctx.syncImportUI?.();
    ctx.syncTypeFilterUI?.();
    ctx.syncActionButtons?.();
    ctx.syncHeaderPills?.();
  }

  function showStateHint(mode, ctx = {}) {
    const stateHint = ctx.stateHint;
    if (!stateHint) return;
    if (mode === "state") {
      stateHint.innerHTML =
        TR("editor.sources.noState");
      stateHint.style.display = "block";
      return;
    }
    if (mode === "playlist") {
      stateHint.innerHTML =
        TR("editor.sources.noPlaylists");
      stateHint.style.display = "block";
      return;
    }
    stateHint.style.display = "none";
  }

  async function loadSnapshots(ctx = {}) {
    const state = stateOf(ctx);
    try {
      const [endpointData, providerData] = await Promise.all([
        ctx.fetchJSON("/api/editor/playlists/endpoints").catch(() => null),
        isProviderPickerSource(state) ? ctx.fetchJSON("/api/editor/state/providers") : Promise.resolve(null),
      ]);
      state.playlistEndpoints = Array.isArray(endpointData && endpointData.endpoints) ? endpointData.endpoints : [];
      state.playlistEndpointsLoaded = true;
      if (state.source === "playlist" && !state.playlistEndpoints.length) {
        state.source = "state";
        state.snapshot = "";
        ctx.persistUIState?.();
      }
      ensureSourceOptions(ctx.sourceSel, state);
      if (ctx.sourceSel) ctx.sourceSel.value = state.source;
      if (state.source === "playlist") {
        state.snapshots = state.playlistEndpoints;
        rebuildSnapshots(ctx);
        if (!state.playlistEndpoints.length) showStateHint("playlist", ctx);
        else showStateHint(null, ctx);
        return;
      }
      if (isProviderPickerSource(state)) {
        const data = providerData || await ctx.fetchJSON(`/api/editor/state/providers`);
        state.snapshots = Array.isArray(data.providers) ? data.providers : [];
        rebuildSnapshots(ctx);

        const prov = state.snapshot || (ctx.snapSel ? (ctx.snapSel.value || "") : "");
        if (prov && prov === ctx.allProviders) {
          if (prov !== state.snapshot) state.snapshot = prov;
        } else if (prov) {
          const nextInst = await ctx.loadInstanceOptions?.(prov, ctx.instanceSel, state.instance);
          if (prov !== state.snapshot || nextInst !== state.instance) {
            state.snapshot = prov;
            state.instance = nextInst;
            ctx.persistUIState?.();
          }
        } else {
          const nextInst = ctx.renderInstanceOptions?.(ctx.instanceSel, [{ id: "default", label: T("editor.importers.default") }], "default");
          if (state.instance !== nextInst) {
            state.instance = nextInst;
            ctx.persistUIState?.();
          }
        }

        if (!state.snapshots.length) showStateHint("state", ctx);
        else showStateHint(null, ctx);
        return;
      }
      state.source = "state";
      rebuildSnapshots(ctx);
    } catch (e) {
      console.error(e);
    }
  }

  Editor.Sources = {
    SOURCES,
    normalizeSource,
    isProviderPickerSource,
    isPolicySource,
    ensureSourceOptions,
    currentPlaylistEndpoint,
    playlistEditable,
    syncSnapshotControlVisibility,
    playlistEndpointLabel,
    rebuildSnapshots,
    syncSourceUI,
    showStateHint,
    loadSnapshots,
  };
  window.CrossWatchEditorSources = Editor.Sources;
})();
