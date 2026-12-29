/* assets/js/editor/table-controller.js */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const NS = (window.CW ||= {});
  const Editor = (NS.Editor ||= {});
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;

  function compareValues(aVal, bVal) {
    if (typeof aVal === "number" && typeof bVal === "number") {
      if (aVal < bVal) return -1;
      if (aVal > bVal) return 1;
      return 0;
    }
    const aStr = aVal == null ? "" : String(aVal).toLowerCase();
    const bStr = bVal == null ? "" : String(bVal).toLowerCase();
    if (aStr < bStr) return -1;
    if (aStr > bStr) return 1;
    return 0;
  }

  function applyFilter(rows, ctx = {}) {
    const state = ctx.state;
    const rawQ = (state.filter || "").trim();
    const q = ctx.normalizeSearchText(rawQ);
    const queryCoord = ctx.parseSeasonEpisodeText(rawQ);
    const queryTokens = q ? q.split(" ").filter(Boolean) : [];
    const filters = state.typeFilter || {};
    const hasTypeFilter = filters.movie || filters.show || filters.anime || filters.season || filters.episode;

    return (rows || []).filter(r => {
      if (hasTypeFilter) {
        const t = (r.type || "").toLowerCase();
        const known = t === "movie" || t === "show" || t === "anime" || t === "season" || t === "episode";
        let allowed = true;
        if (known) {
          if (t === "movie") allowed = !!filters.movie;
          else if (t === "show") allowed = !!filters.show;
          else if (t === "anime") allowed = !!filters.anime;
          else if (t === "season") allowed = !!filters.season;
          else if (t === "episode") allowed = !!filters.episode;
        }
        if (!allowed) return false;
      }

      if (state.blockedOnly && ctx.isPolicySource()) {
        if (!(r._ignored || r.deleted && r._origin === "baseline")) return false;
      }

      if (!q) return true;

      const rowCoord = ctx.rowSeasonEpisode(r);
      if (queryCoord.season != null && rowCoord.season !== queryCoord.season) return false;
      if (queryCoord.episode != null && rowCoord.episode !== queryCoord.episode) return false;

      const haystack = ctx.rowSearchHaystack(r);
      return haystack.includes(q) || queryTokens.every(token => haystack.includes(token));
    });
  }

  function sortRows(rows, ctx = {}) {
    const state = ctx.state;
    const key = state.sortKey;
    const dir = state.sortDir === "desc" ? -1 : 1;
    if (!key) return rows;
    return (rows || []).slice().sort((a, b) => {
      let av;
      let bv;
      if (key === "title") {
        av = a.title || "";
        bv = b.title || "";
      } else if (key === "type") {
        av = a.type || "";
        bv = b.type || "";
      } else if (key === "key") {
        av = a.key || "";
        bv = b.key || "";
      } else if (key === "year") {
        av = a.year ? Number(a.year) || String(a.year) : "";
        bv = b.year ? Number(b.year) || String(b.year) : "";
      } else if (key === "id") {
        av = ctx.isAnilistMode?.() ? a.mal || "" : a.tmdb || "";
        bv = ctx.isAnilistMode?.() ? b.mal || "" : b.tmdb || "";
      } else if (["imdb", "tvdb", "trakt", "simkl", "anilist"].includes(key)) {
        av = a[key] || "";
        bv = b[key] || "";
      } else if (key === "extra") {
        if (state.kind === "ratings") {
          av = a.raw && a.raw.rating != null ? Number(a.raw.rating) : -Infinity;
          bv = b.raw && b.raw.rating != null ? Number(b.raw.rating) : -Infinity;
        } else if (state.kind === "history") {
          const aw = a.raw && a.raw.watched_at;
          const bw = b.raw && b.raw.watched_at;
          av = aw ? Date.parse(aw) || 0 : 0;
          bv = bw ? Date.parse(bw) || 0 : 0;
        } else if (state.kind === "collection") {
          const ac = a.raw && a.raw.collected_at;
          const bc = b.raw && b.raw.collected_at;
          av = ac ? Date.parse(ac) || 0 : 0;
          bv = bc ? Date.parse(bc) || 0 : 0;
        } else {
          av = "";
          bv = "";
        }
      } else {
        av = "";
        bv = "";
      }
      return compareValues(av, bv) * dir;
    });
  }

  function updateSortUI(ctx = {}) {
    const state = ctx.state;
    const table = ctx.host?.querySelector(".cw-table-wrap");
    if (table && !table.querySelector(".cw-mobile-sort")) {
      const controls = document.createElement("div");
      controls.className = "cw-mobile-sort";
      const label = document.createElement("label");
      label.textContent = T("editor.table.sortBy");
      const select = document.createElement("select");
      select.className = "cw-select";
      select.dataset.cwNativeSelect = "true";
      select.setAttribute("aria-label", T("editor.table.sortBy"));
      select.onchange = () => ctx.host.querySelector(`th[data-sort="${select.value}"]`)?.click();
      label.appendChild(select);
      const direction = document.createElement("button");
      direction.type = "button";
      direction.className = "cw-btn";
      direction.onclick = () => ctx.host.querySelector(`th[data-sort="${select.value}"]`)?.click();
      controls.append(label, direction);
      table.prepend(controls);
    }
    const controls = table?.querySelector(".cw-mobile-sort");
    if (controls) {
      const select = controls.querySelector("select");
      select.replaceChildren(...ctx.sortHeaders.map(th => new Option(ctx.columnLabel?.(th.dataset.column || th.dataset.sort) || th.querySelector('.cw-th-label')?.textContent || th.textContent.trim(), th.dataset.sort)));
      select.value = state.sortKey;
      const direction = controls.querySelector("button");
      direction.innerHTML = `<span class="material-symbol" aria-hidden="true">${state.sortDir === "desc" ? "arrow_downward" : "arrow_upward"}</span>`;
      direction.setAttribute("aria-label", state.sortDir === "desc" ? T("editor.table.descending") : T("editor.table.ascending"));
      direction.title = direction.getAttribute("aria-label");
    }
    ctx.sortHeaders.forEach(th => {
      const k = th.dataset.sort;
      th.classList.remove("sort-asc", "sort-desc");
      if (k === state.sortKey) th.classList.add(state.sortDir === "desc" ? "sort-desc" : "sort-asc");
    });
  }

  function viewingUnits(rows, ctx = {}) {
    const helpers = Editor.Rows || {};
    if (ctx.state?.kind !== "history" || typeof helpers.viewingBaseKey !== "function") {
      return rows.map(row => ({ row }));
    }
    const units = [];
    const groups = new Map();
    for (const row of rows) {
      const base = helpers.viewingBaseKey(row.key);
      if (!base) {
        units.push({ row });
        continue;
      }
      let unit = groups.get(base);
      if (!unit) {
        unit = { base, rows: [] };
        groups.set(base, unit);
        units.push(unit);
      }
      unit.rows.push(row);
    }
    return units.map(unit => {
      if (!unit.rows) return unit;
      if (unit.rows.length === 1) return { row: unit.rows[0] };
      unit.rows.sort((a, b) => helpers.viewingTime(b) - helpers.viewingTime(a));
      return unit;
    });
  }

  function unitRows(unit) {
    return unit.rows || [unit.row];
  }

  function tableRowContext(ctx = {}, anilistMode, wideActions) {
    return {
      state: ctx.state,
      anilistMode,
      wideActions,
      isPolicySource: ctx.isPolicySource,
      isRowLocked: ctx.isRowLocked,
      isExtraKindEditable: ctx.isExtraKindEditable,
      canReplaceRow: ctx.canReplaceRow,
      simple: !ctx.state?.advanced,
      merged: !!ctx.isMergedView?.(),
      sendRow: ctx.sendRow,
      ignoreRow: ctx.ignoreRow,
      undoIgnoreRows: ctx.undoIgnoreRows,
      ignoredText: ctx.ignoredText,
      columnLabel: ctx.columnLabel,
      markChanged: ctx.markChanged,
      renderRows: ctx.renderRows,
      loadState: ctx.loadState,
      setStatus: ctx.setStatus,
      syncBulkBar: ctx.syncBulkBar,
      syncSelectPageCheckbox: ctx.syncSelectPageCheckbox,
      updateTypeDisplay: ctx.updateTypeDisplay,
      updateExtraDisplay: ctx.updateExtraDisplay,
      createDateTimeEditor: ctx.createDateTimeEditor,
      statusForRow: ctx.statusForRow,
      updateStatusCells: ctx.updateStatusCells,
      formatEpisodeVisualTitle: ctx.formatEpisodeVisualTitle,
      formatSxxEyy: ctx.formatSxxEyy,
      openTypeEditor: ctx.openTypeEditor,
      openTitleSearchEditor: ctx.openTitleSearchEditor,
      openItemReplacer: ctx.openItemReplacer,
      canTraceOrigin: ctx.canTraceOrigin,
      openItemOrigin: ctx.openItemOrigin,
      openRawFieldsModal: ctx.openRawFieldsModal,
      openRatingEditor: ctx.openRatingEditor,
      openHistoryEditor: ctx.openHistoryEditor,
      openCollectionEditor: ctx.openCollectionEditor,
      openProgressEditor: ctx.openProgressEditor,
    };
  }

  function renderRows(ctx = {}) {
    const state = ctx.state;
    ctx.closePopup();
    if (state.rowSheet && !(state.rows || []).some(row => row._rid === state.rowSheet.rid)) state.rowSheet.dialog.close();
    ctx.syncColumnVisibilityUI?.();
    updateSortUI(ctx);
    ctx.syncIdColumnHeaders();

    let filtered = applyFilter(state.rows || [], ctx);
    const totalFiltered = filtered.length;
    const totalAll = (state.rows || []).length;
    ctx.syncHeaderPills(totalFiltered, totalAll);

    filtered = sortRows(filtered, ctx);

    let movies = 0;
    let shows = 0;
    let seasons = 0;
    let episodes = 0;
    for (const row of state.rows || []) {
      const t = (row.type || "").toLowerCase();
      if (t === "movie") movies += 1;
      else if (t === "show") shows += 1;
      else if (t === "season") seasons += 1;
      else if (t === "episode") episodes += 1;
    }
    if (ctx.summaryMovies) ctx.summaryMovies.textContent = String(movies);
    if (ctx.summaryShows) ctx.summaryShows.textContent = String(shows);
    if (ctx.summarySeasons) ctx.summarySeasons.textContent = String(seasons);
    if (ctx.summaryEpisodes) ctx.summaryEpisodes.textContent = String(episodes);

    if (ctx.tbody) ctx.tbody.innerHTML = "";

    const actionHead = ctx.host.querySelector(".cw-action-head");
    const wideActions = !!ctx.isPolicySource();
    if (actionHead) {
      actionHead.classList.toggle("cw-action-wide", wideActions);
      actionHead.style.width = wideActions ? "56px" : "46px";
      actionHead.style.minWidth = actionHead.style.width;
    }

    if (!totalFiltered) {
      if (ctx.empty) ctx.empty.style.display = "grid";
      if (ctx.empty) {
        const label = ctx.empty.querySelector(".cw-empty-text");
        const icon = ctx.empty.querySelector(".cw-empty-icon");
        if (label) label.textContent = state.loadError ? T("editor.table.loadFailed")
          : state.loading ? T("editor.table.loading") : T("editor.table.nothing");
        if (icon) icon.textContent = state.loadError ? "error_outline" : state.loading ? "hourglass_empty" : "table_rows";
        const main = ctx.empty.closest(".cw-main");
        if (main) main.classList.add("cw-main-empty");
      }
      if (ctx.pager) ctx.pager.style.display = "none";
      if (ctx.summaryVisible) ctx.summaryVisible.textContent = "0";
      if (ctx.summaryTotal) ctx.summaryTotal.textContent = String(totalAll || 0);
      ctx.setStatus(state.loading ? T("editor.table.loading") : T("editor.table.zeroRows"));
      state.pageRids = [];
      ctx.syncSelectPageCheckbox();
      ctx.syncBulkBar();
      if (ctx.pageInfo) ctx.pageInfo.textContent = "";
      return;
    }

    if (ctx.empty) ctx.empty.style.display = "none";
    if (ctx.empty) {
      const main = ctx.empty.closest(".cw-main");
      if (main) main.classList.remove("cw-main-empty");
    }

    const units = viewingUnits(filtered, ctx);
    const totalUnits = units.length;
    const pageSize = ctx.pageSize || 50;
    const pageCount = Math.max(1, Math.ceil(totalUnits / pageSize));
    if (state.page >= pageCount) state.page = pageCount - 1;
    if (state.page < 0) state.page = 0;

    const start = state.page * pageSize;
    const end = start + pageSize;
    const pageUnits = units.slice(start, end);
    const rows = pageUnits.flatMap(unitRows);

    state.pageRids = rows.map(r => r._rid);
    ctx.syncSelectPageCheckbox();
    ctx.syncBulkBar();

    if (!state.expandedViewings) state.expandedViewings = new Set();
    const frag = document.createDocumentFragment();
    const rowCtx = tableRowContext(ctx, ctx.isAnilistMode(), wideActions);
    pageUnits.forEach(unit => {
      if (!unit.rows) {
        const tr = ctx.editorTable.createRowElement(unit.row, rowCtx);
        if (tr) frag.appendChild(tr);
        return;
      }
      const expanded = state.expandedViewings.has(unit.base);
      const head = ctx.editorTable.createViewingGroupElement?.(unit, rowCtx, expanded);
      if (head) frag.appendChild(head);
      if (!expanded && head) return;
      unit.rows.forEach(row => {
        const tr = ctx.editorTable.createRowElement(row, rowCtx);
        if (!tr) return;
        tr.classList.add("cw-row-viewing");
        frag.appendChild(tr);
      });
    });
    if (ctx.tbody) ctx.tbody.appendChild(frag);
    ctx.applyColumnWidths?.();

    const vis = pageUnits.length;
    const first = start + 1;
    const last = start + vis;
    const unitLabel = totalUnits === totalFiltered ? "rows" : "titles";

    if (ctx.summaryVisible) ctx.summaryVisible.textContent = String(vis);
    if (ctx.summaryTotal) ctx.summaryTotal.textContent = String(totalAll);

    if (ctx.pageInfo) ctx.pageInfo.textContent = T(unitLabel === "rows" ? "editor.table.pageRows" : "editor.table.pageTitles", {page: state.page + 1, pages: pageCount, first, last, total: totalUnits});
    if (ctx.pager) ctx.pager.style.display = pageCount > 1 ? "flex" : "none";
    if (ctx.prevBtn) ctx.prevBtn.disabled = state.page <= 0;
    if (ctx.nextBtn) ctx.nextBtn.disabled = state.page >= pageCount - 1;

    if (totalUnits > vis) {
      ctx.setRowsStatus(T(unitLabel === "rows" ? "editor.table.visibleFilteredRows" : "editor.table.visibleFilteredTitles", {visible: vis, first, last, filtered: totalUnits, total: totalAll}));
    } else {
      ctx.setRowsStatus(T(unitLabel === "rows" ? "editor.table.visibleRows" : "editor.table.visibleTitles", {visible: vis, total: totalAll}));
    }
  }

  Editor.TableController = { applyFilter, sortRows, updateSortUI, renderRows, viewingUnits };
  window.CrossWatchEditorTableController = Editor.TableController;
})();
