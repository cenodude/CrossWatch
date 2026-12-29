/* assets/js/editor/table.js */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const NS = (window.CW ||= {});
  const Editor = (NS.Editor ||= {});
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;

  function call(ctx, name, ...args) {
    const fn = ctx && ctx[name];
    return typeof fn === "function" ? fn(...args) : undefined;
  }

  function cell(inner, className = "") {
    const td = document.createElement("td");
    if (className) td.className = className;
    td.appendChild(inner);
    return td;
  }

  function dataColumnOrder(ctx = {}) {
    const order = Array.isArray(ctx.state?.columnOrder) ? ctx.state.columnOrder : [];
    const valid = ["key", "type", "title", "year", "id", "imdb", "tvdb", "trakt", "simkl", "anilist", "extra", "status"];
    const seen = new Set();
    const out = [];
    order.forEach(column => {
      if (!valid.includes(column) || seen.has(column)) return;
      seen.add(column);
      out.push(column);
    });
    valid.forEach(column => {
      if (!seen.has(column)) out.push(column);
    });
    return out;
  }

  function presenceChips(row, ctx) {
    const meta = window.CW?.ProviderMeta || {};
    const targets = Array.isArray(ctx.state?.mergedTargets) ? ctx.state.mergedTargets : [];
    const present = new Map((row.presence || []).map(entry => [entry[0], entry]));
    const wrap = document.createElement("div");
    wrap.className = "cw-presence";
    const missing = [];
    targets.forEach((target, index) => {
      const entry = present.get(index);
      if (!entry && !target.can_send) return;
      const chip = document.createElement(entry ? "span" : "button");
      const unverified = !!entry && target.verified === false;
      chip.className = `cw-presence-chip ${entry ? "is-on" : "is-off"}${unverified ? " is-unverified" : ""}`;
      const name = target.display || target.label || target.provider;
      const src = meta.logoPath?.(target.provider) || meta.logLogoPath?.(target.provider) || "";
      if (src) {
        const img = document.createElement("img");
        img.src = src;
        img.alt = "";
        chip.appendChild(img);
      }
      const friendly = String(target.instance_label || "").trim();
      const account = target.instance !== "default" ? friendly || target.instance : /^default$/i.test(friendly) ? "" : friendly;
      if (!src || account) {
        const text = document.createElement("span");
        text.textContent = src ? account : name;
        chip.appendChild(text);
      }
      if (entry) {
        chip.title = [unverified ? T("editor.table.sentTo", {name}) : T("editor.table.on", {name}), entry[1] > 1 ? T("editor.table.entries", {count: entry[1]}) : "", entry[2] != null ? String(entry[2]) : ""].filter(Boolean).join(" · ")
          + (unverified ? `. ${T("editor.table.notValidated")}` : "");
        chip.setAttribute("role", "img");
        chip.setAttribute("aria-label", chip.title);
      } else {
        chip.type = "button";
        chip.id = `cw-editor-destination-${row._rid}-${index}`;
        chip.title = T("editor.table.notOn", {name});
        chip.setAttribute("aria-label", chip.title);
        chip.onclick = () => call(ctx, "sendRow", row, target);
      }
      if (entry) wrap.appendChild(chip);
      else missing.push(chip);
    });
    wrap.append(...missing);
    if (missing.length) {
      const toggle = document.createElement("button");
      toggle.type = "button";
      toggle.className = "cw-mobile-providers-toggle";
      toggle.setAttribute("aria-controls", missing.map(chip => chip.id).join(" "));
      const sync = () => {
        const expanded = wrap.classList.contains("cw-presence-expanded");
        toggle.textContent = expanded ? T("editor.table.less") : `+${missing.length}`;
        toggle.setAttribute("aria-expanded", String(expanded));
        toggle.setAttribute("aria-label", `${toggle.textContent}, ${T(expanded ? "editor.table.hideDestinations" : "editor.table.showDestinations", {count: missing.length, name: row.title || row.key})}`);
      };
      toggle.onclick = () => {
        wrap.classList.toggle("cw-presence-expanded");
        sync();
      };
      sync();
      wrap.appendChild(toggle);
    }
    return wrap;
  }

  function episodeGroupBadges(row, ctx) {
    const wrap = document.createElement("div");
    wrap.className = "cw-presence cw-episode-groups";
    if (ctx.state?.kind !== "history") return wrap;
    for (const group of row._episodeGroups || []) {
      const badge = document.createElement(group.can_edit ? "button" : "span");
      badge.className = "cw-presence-chip cw-episode-group-badge";
      badge.textContent = T("editor.table.episodeGroup");
      const sides = ["source", "target"].map(side => {
        const value = group[side];
        const codes = value.episodes.map(item => `S${String(item.season).padStart(2, "0")}E${String(item.episode).padStart(2, "0")}`).join(", ");
        return `${window.CW?.ProviderMeta?.placeLabel?.(value.provider, value.instance) || value.provider}: ${codes}`;
      });
      badge.title = [group.name, group.pair_name, ...sides, T(group.scrobble ? "editor.table.scrobblesOn" : "editor.table.scrobblesOff")].join("\n");
      badge.setAttribute("aria-label", T("editor.table.groupLabel", {title: badge.title}));
      if (group.can_edit) {
        badge.type = "button";
        badge.setAttribute("aria-haspopup", "dialog");
        badge.onclick = async () => {
          const state = ctx.state || {};
          if (state.hasChanges || state.saving || state.loading || state.mappingEditing) {
            call(ctx, "setStatus", T("editor.table.saveFirst"));
            return;
          }
          try {
            const {openEpisodeGroups} = await import(`/assets/js/editor/episode-groups.js?v=${encodeURIComponent(window.APP_VERSION || "1")}`);
            await openEpisodeGroups(badge, {pairId:group.pair_id, groupId:group.id, onSaved:() => call(ctx, "loadState")});
          } catch (error) {
            call(ctx, "setStatus", error.message || T("editor.table.groupFailed"));
          }
        };
      } else {
        badge.setAttribute("role", "img");
      }
      wrap.appendChild(badge);
    }
    return wrap;
  }

  function cloudHistoryLabel(rows, kind) {
    if (kind !== "history" || !rows.some(row => row.raw?._plex_cloud_history === true)) return null;
    const source = document.createElement("div");
    source.className = "cw-title-sub";
    source.textContent = T("editor.table.plexCloud");
    source.title = T("editor.table.plexCloudTitle");
    return source;
  }

  const HUB_TABS = {history: "history/synced", watchlist: "watchlist", ratings: "ratings", progress: "playback", collection: "collection"};

  function hubLink(row, state) {
    const tab = HUB_TABS[state.kind];
    const raw = row.raw || {};
    const title = String(raw.series_title || raw.show_title || row.title || "").trim();
    if (!tab || !title) return "";
    const kind = String(raw.type || row.type || "").toLowerCase();
    const shows = state.kind === "history" && (kind === "episode" || kind === "season") ? "&type=show" : "";
    const tracker = state.snapshot === "CROSSWATCH" && state.instance ? `&tracker=${encodeURIComponent(state.instance)}` : "";
    return `/hub#${tab}?q=${encodeURIComponent(title)}${shows}${tracker}`;
  }

  function titleArt(row) {
    const cfg = window._cfgCache && typeof window._cfgCache === "object" ? window._cfgCache : {};
    if (cfg.tmdb_configured !== true && !String(cfg.tmdb?.api_key || "").trim()) return "";
    const raw = row.raw || {};
    const kind = String(raw.type || row.type || "").toLowerCase();
    const part = kind === "episode" || kind === "season";
    const tmdb = String((part ? raw.show_ids?.tmdb : raw.ids?.tmdb || row.tmdb) || "");
    const media = kind === "movie" ? "movie" : ["show", "anime", "tv", "series"].includes(kind) || part ? "tv" : "";
    if (!media || !/^\d{1,10}$/.test(tmdb)) return "";
    return `/art/tmdb/${media}/${tmdb}?fallback=2&size=w92${window.CW?.ArtChoice?.param?.(media, tmdb) || ""}`;
  }

  function dragToClose(dialog, grip) {
    let start = null;
    grip.addEventListener("pointerdown", ev => {
      start = {y: ev.clientY, id: ev.pointerId};
      grip.setPointerCapture(ev.pointerId);
      dialog.classList.add("is-dragging");
    });
    grip.addEventListener("pointermove", ev => {
      if (start?.id !== ev.pointerId) return;
      dialog.style.transform = `translateY(${Math.max(0, ev.clientY - start.y)}px)`;
    });
    const end = ev => {
      if (start?.id !== ev.pointerId) return;
      const moved = ev.clientY - start.y;
      start = null;
      dialog.classList.remove("is-dragging");
      dialog.style.transform = "";
      if (ev.type === "pointerup" && moved > 80) dialog.close();
    };
    grip.addEventListener("pointerup", end);
    grip.addEventListener("pointercancel", end);
  }

  function openRowSheet(tr, row, ctx) {
    const state = ctx.state || {};
    const host = tr.closest("#page-editor");
    if (!host || !window.CW?.MobileUI?.openDialog) return false;
    state.rowSheet?.dialog.close();
    const dialog = document.createElement("dialog");
    dialog.className = "cw-editor-sheet";
    dialog.setAttribute("aria-label", row.title || row.key || T("editor.table.row"));
    const grip = document.createElement("div");
    grip.className = "cw-editor-sheet-grip";
    grip.setAttribute("aria-hidden", "true");
    const table = document.createElement("table");
    table.className = tr.closest("table")?.className || "cw-table";
    const body = document.createElement("tbody");
    table.appendChild(body);
    const done = document.createElement("button");
    done.type = "button";
    done.className = "cw-btn primary cw-editor-sheet-done";
    done.textContent = T("editor.done");
    done.onclick = () => dialog.close();
    dialog.append(grip, table, done);
    const sheet = {rid: row._rid, dialog, tr: null, slot: null};
    sheet.adopt = next => {
      const slot = document.createElement("tr");
      slot.style.display = "none";
      next.replaceWith(slot);
      sheet.slot = slot;
      if (sheet.tr) sheet.tr.replaceWith(next);
      else body.appendChild(next);
      sheet.tr = next;
      next.classList.add("cw-mobile-fields-open");
    };
    sheet.adopt(tr);
    const expandedRows = (state.mobileExpandedRows ||= new Set());
    expandedRows.clear();
    expandedRows.add(row._rid);
    state.rowSheet = sheet;
    dialog.addEventListener("click", ev => {
      if (ev.target !== dialog) return;
      const box = dialog.getBoundingClientRect();
      if (ev.clientY < box.top || ev.clientY > box.bottom || ev.clientX < box.left || ev.clientX > box.right) dialog.close();
    });
    const phone = matchMedia("(max-width:760px)");
    const onPhone = () => { if (!phone.matches) dialog.close(); };
    const modals = new MutationObserver(() => { if (document.body.classList.contains("cx-modal-open")) dialog.close(); });
    phone.addEventListener("change", onPhone);
    modals.observe(document.body, {attributes: true, attributeFilter: ["class"]});
    dialog.addEventListener("close", () => {
      phone.removeEventListener("change", onPhone);
      modals.disconnect();
      if (state.rowSheet === sheet) state.rowSheet = null;
      expandedRows.delete(row._rid);
      const current = sheet.tr;
      current.classList.remove("cw-mobile-fields-open");
      current.querySelector(".cw-mobile-fields-toggle")?.setAttribute("aria-expanded", "false");
      if (sheet.slot.isConnected) sheet.slot.replaceWith(current);
      dialog.remove();
      if (current.isConnected) current.querySelector(".cw-mobile-fields-toggle")?.focus({preventScroll: true});
    }, {once: true});
    dragToClose(dialog, grip);
    host.appendChild(dialog);
    window.CW.MobileUI.openDialog(dialog);
    return true;
  }

  function createRowElement(row, ctx = {}) {
    const state = ctx.state || {};
    const anilistMode = !!ctx.anilistMode;
    const locked = !!call(ctx, "isRowLocked", row);
    const blockMode = !!call(ctx, "isPolicySource");
    const tr = document.createElement("tr");
    const fieldName = suffix => `cw-row-${row._rid || "new"}-${suffix}`;

    if (row.episode) tr.classList.add("cw-row-episode");
    if (row.deleted || row._ignored) tr.classList.add("cw-row-deleted");

    const selCb = document.createElement("input");
    selCb.type = "checkbox";
    selCb.name = fieldName("selected");
    selCb.className = "cw-checkbox";
    selCb.setAttribute("aria-label", T("editor.table.select", {name: row.title || row.key || T("editor.table.row")}));
    selCb.checked = (state.selected || new Set()).has(row._rid);
    selCb.onchange = () => {
      if (!state.selected) state.selected = new Set();
      if (selCb.checked) state.selected.add(row._rid);
      else state.selected.delete(row._rid);
      call(ctx, "syncBulkBar");
      call(ctx, "syncSelectPageCheckbox");
    };
    const selectionLabel = document.createElement("label");
    selectionLabel.className = "cw-row-select";
    selectionLabel.appendChild(selCb);
    tr.appendChild(cell(selectionLabel));

    const baselineRow = blockMode && row._origin === "baseline";
    const delBtn = document.createElement("button");
    delBtn.type = "button";
    delBtn.className = "cw-btn cw-btn-del danger";
    delBtn.innerHTML = `<span class="material-symbol">${blockMode ? "block" : "delete"}</span>`;
    delBtn.title = row._ignored ? [T("common.ignored.undo"), call(ctx, "ignoredText", row)].filter(Boolean).join(" · ") : blockMode
      ? (baselineRow
          ? (row.deleted ? T("editor.table.restoreFuture") : T("editor.table.blockFuture"))
          : (row.deleted ? T("editor.table.restoreRow") : T("editor.table.removeCorrection")))
      : (row.deleted ? T("editor.table.restoreRow") : T("editor.table.deleteRow"));
    delBtn.setAttribute("aria-label", delBtn.title);
    delBtn.onclick = () => {
      if (row._ignored) return call(ctx, "undoIgnoreRows", [row]);
      row.deleted = !row.deleted;
      call(ctx, "markChanged");
      call(ctx, "renderRows");
    };
    const actionWrap = document.createElement("div");
    actionWrap.className = "cw-action-buttons";
    if (!ctx.merged) actionWrap.appendChild(delBtn);
    if (baselineRow && !ctx.merged && !row.deleted && !row._ignored && typeof ctx.ignoreRow === "function" && ["show", "anime", "season", "episode"].includes(row.type)) {
      const showBtn = document.createElement("button");
      showBtn.type = "button";
      showBtn.className = "cw-btn cw-btn-del cw-btn-ignore-show";
      showBtn.innerHTML = '<span class="material-symbol">tv_off</span>';
      showBtn.title = T("common.ignored.title", {title: row.raw?.series_title || row.raw?.show_title || row.title || row.key});
      showBtn.setAttribute("aria-label", showBtn.title);
      showBtn.onclick = () => call(ctx, "ignoreRow", row);
      actionWrap.appendChild(showBtn);
    }
    const delTd = cell(actionWrap);
    delTd.className = "cw-action-cell";
    if (ctx.wideActions) delTd.classList.add("cw-action-wide");

    if (blockMode && (ctx.simple || ctx.merged) && typeof ctx.sendRow === "function") {
      const sendBtn = document.createElement("button");
      sendBtn.type = "button";
      sendBtn.className = "cw-btn cw-btn-del cw-btn-send";
      sendBtn.innerHTML = '<span class="material-symbol">send</span>';
      sendBtn.title = T("editor.table.send");
      sendBtn.setAttribute("aria-label", sendBtn.title);
      sendBtn.disabled = !!row.deleted;
      sendBtn.onclick = () => call(ctx, "sendRow", row);
      actionWrap.appendChild(sendBtn);
    } else if (blockMode) {
      const rawBtn = document.createElement("button");
      rawBtn.type = "button";
      rawBtn.className = "cw-btn cw-btn-del";
      rawBtn.innerHTML = '<span class="material-symbol">database</span>';
      rawBtn.title = T("editor.table.details");
      rawBtn.setAttribute("aria-label", T("editor.table.details"));
      rawBtn.onclick = () => call(ctx, "openRawFieldsModal", row);
      actionWrap.appendChild(rawBtn);
    }
    tr.appendChild(delTd);

    const keyIn = document.createElement("input");
    keyIn.name = fieldName("key");
    keyIn.value = row.key || "";
    keyIn.className = "cw-key";
    keyIn.disabled = locked;
    keyIn.oninput = e => {
      row.key = e.target.value;
      call(ctx, "markChanged");
    };
    const dataCells = {};
    dataCells.key = cell(keyIn, "cw-col-key");

    const typeBtn = document.createElement("button");
    typeBtn.type = "button";
    typeBtn.className = "cw-extra-display cw-type-display";
    typeBtn.disabled = locked;
    if (locked) {
      typeBtn.style.opacity = "0.6";
      typeBtn.style.cursor = "not-allowed";
    }
    call(ctx, "updateTypeDisplay", row, typeBtn);
    typeBtn.onclick = () => {
      if (typeBtn.disabled) return;
      call(ctx, "openTypeEditor", row, typeBtn);
    };
    dataCells.type = cell(typeBtn, "cw-col-type");

    const titleCell = document.createElement("div");
    titleCell.className = "cw-title-cell";
    const artSrc = ctx.merged ? titleArt(row) : "";
    if (artSrc) {
      const art = document.createElement("div");
      art.className = "cw-title-art";
      art.setAttribute("aria-hidden", "true");
      const img = Object.assign(document.createElement("img"), { src: artSrc, alt: "", loading: "lazy", decoding: "async" });
      img.addEventListener("error", () => img.remove(), { once: true });
      art.append(img);
      titleCell.append(art);
      titleCell.classList.add("has-art");
    }

    const titleRow = document.createElement("div");
    titleRow.className = "cw-title-row";
    titleCell.appendChild(titleRow);
    const mobileMeta = document.createElement("div");
    mobileMeta.className = "cw-mobile-row-meta";
    titleCell.appendChild(mobileMeta);
    let mobileTitle;
    const compactTitle = () => call(ctx, "formatEpisodeVisualTitle", row) || row.title || row.key || T("editor.table.untitled");

    const titleIn = document.createElement("input");
    titleIn.name = fieldName("title");
    titleIn.value = call(ctx, "formatEpisodeVisualTitle", row) || row.title || "";
    titleIn.disabled = locked;
    titleIn.onfocus = () => {
      const visual = call(ctx, "formatEpisodeVisualTitle", row);
      if (visual) titleIn.value = row.title || "";
    };
    titleIn.oninput = e => {
      row.title = e.target.value;
      row.raw.title = e.target.value || null;
      if (mobileTitle) mobileTitle.textContent = compactTitle();
      call(ctx, "markChanged");
    };
    titleIn.onblur = () => {
      const visual = call(ctx, "formatEpisodeVisualTitle", row);
      if (visual) titleIn.value = visual;
      if (mobileTitle) mobileTitle.textContent = compactTitle();
    };
    if (ctx.merged) {
      const text = document.createElement("strong");
      text.className = "cw-merged-title";
      text.textContent = titleIn.value || row.key || "";
      titleRow.appendChild(text);
    } else {
      titleRow.appendChild(titleIn);
    }
    if (row._mappingScope) {
      const indicator = document.createElement("span");
      indicator.className = "material-symbols-rounded cw-mapping-indicator";
      indicator.textContent = "link";
      indicator.title = row._mappingScope === "pair" ? T("editor.table.pairMapping")
        : state.mappingPair ? T("editor.table.inherited") : T("editor.table.sharedAll");
      indicator.setAttribute("role", "img");
      indicator.setAttribute("aria-label", indicator.title);
      titleRow.appendChild(indicator);
    }

    const yearIn = document.createElement("input");
    yearIn.name = fieldName("year");
    yearIn.value = row.year || "";
    yearIn.disabled = locked;
    yearIn.oninput = e => {
      row.year = e.target.value;
      const v = e.target.value.trim();
      const n = v ? parseInt(v, 10) : NaN;
      row.raw.year = Number.isFinite(n) ? n : null;
      syncMobileMeta();
      call(ctx, "markChanged");
    };

    const setIdValue = (idKey, value) => {
      row[idKey] = value;
      row.raw = row.raw || {};
      row.raw.ids = row.raw.ids || {};
      if (value) row.raw.ids[idKey] = value;
      else delete row.raw.ids[idKey];
      call(ctx, "markChanged");
      call(ctx, "updateStatusCells", row);
    };

    const makeIdInput = (idKey, label) => {
      const input = document.createElement("input");
      input.name = fieldName(idKey);
      input.value = row[idKey] || "";
      input.placeholder = `${label}...`;
      input.disabled = locked;
      input.oninput = e => setIdValue(idKey, e.target.value);
      return input;
    };

    const imdbIn = makeIdInput("imdb", "IMDb");
    const idAIn = makeIdInput(anilistMode ? "mal" : "tmdb", anilistMode ? "MAL" : "TMDB");
    const tvdbIn = makeIdInput("tvdb", "TVDB");
    const traktIn = makeIdInput("trakt", "Trakt");
    const simklIn = makeIdInput("simkl", "SIMKL");
    const anilistIn = makeIdInput("anilist", "AniList");

    const searchBtn = document.createElement("button");
    searchBtn.type = "button";
    const searchUsesCorrection = !!call(ctx, "canReplaceRow", row);
    searchBtn.className = searchUsesCorrection ? "cw-btn cw-btn-del cw-btn-map" : "cw-title-search-btn";
    searchBtn.innerHTML = `<span class="material-symbol" aria-hidden="true">${searchUsesCorrection ? "compare_arrows" : "search"}</span>`;
    searchBtn.title = searchUsesCorrection ? T("editor.table.editMapping") : T("editor.table.searchIds");
    searchBtn.setAttribute("aria-label", searchBtn.title);
    searchBtn.disabled = locked && !searchUsesCorrection;
    if (searchBtn.disabled) {
      searchBtn.style.opacity = "0.6";
      searchBtn.style.cursor = "not-allowed";
    }
    searchBtn.onclick = () => {
      if (searchBtn.disabled) return;
      if (searchUsesCorrection) {
        call(ctx, "openItemReplacer", row, searchBtn);
        return;
      }
      call(ctx, "openTitleSearchEditor", row, searchBtn, {
        keyIn,
        titleIn,
        yearIn,
        imdbIn,
        tmdbIn: anilistMode ? null : idAIn,
        tvdbIn,
        traktIn,
        simklIn,
        typeBtn,
      });
    };
    if (searchUsesCorrection) actionWrap.appendChild(searchBtn);
    else if (!ctx.merged) titleRow.appendChild(searchBtn);
    if (!ctx.merged && call(ctx, "canTraceOrigin", row)) {
      const originBtn = document.createElement("button");
      originBtn.type = "button";
      originBtn.className = "cw-title-search-btn cw-btn-origin";
      originBtn.innerHTML = '<span class="material-symbol" aria-hidden="true">alt_route</span>';
      originBtn.title = T("editor.table.origin");
      originBtn.setAttribute("aria-label", originBtn.title);
      originBtn.onclick = () => call(ctx, "openItemOrigin", row, originBtn);
      titleRow.appendChild(originBtn);
    }
    const hubHref = blockMode ? hubLink(row, state) : "";
    if (hubHref) {
      const hubBtn = document.createElement("a");
      hubBtn.className = "cw-title-search-btn cw-btn-hub";
      hubBtn.href = hubHref;
      hubBtn.target = "_blank";
      hubBtn.rel = "noopener";
      hubBtn.innerHTML = '<span class="material-symbol" aria-hidden="true">bar_chart</span>';
      hubBtn.title = T("editor.table.openInHub");
      hubBtn.setAttribute("aria-label", hubBtn.title);
      titleRow.appendChild(hubBtn);
    }
    const cloudLabel = cloudHistoryLabel([row], state.kind);
    if (cloudLabel) titleCell.appendChild(cloudLabel);
    if (ctx.merged) titleCell.appendChild(presenceChips(row, ctx));
    if (row._episodeGroups?.length) titleCell.appendChild(episodeGroupBadges(row, ctx));

    const subType = (((row.raw && row.raw.type) || row.type || "") + "").toLowerCase();
    if (subType === "season" && row.raw && row.raw.series_title) {
      const sub = document.createElement("div");
      sub.className = "cw-title-sub";
      let label = row.raw.series_title;
      const code = subType === "episode"
        ? call(ctx, "formatSxxEyy", row.raw.season, row.raw.episode)
        : call(ctx, "formatSxxEyy", row.raw.season, null);
      if (code) label += " - " + code;
      sub.textContent = label;
      titleCell.appendChild(sub);
    }
    dataCells.title = cell(titleCell, "cw-col-title");

    const yearText = document.createElement("span");
    yearText.className = "cw-merged-year";
    yearText.textContent = row.year || "";
    const yearTd = cell(ctx.merged ? yearText : yearIn);
    yearTd.className = "cw-col-year";
    dataCells.year = yearTd;
    dataCells.id = cell(idAIn, "cw-col-id");
    dataCells.imdb = cell(imdbIn, "cw-col-imdb");
    dataCells.tvdb = cell(tvdbIn, "cw-col-tvdb");
    dataCells.trakt = cell(traktIn, "cw-col-trakt");
    dataCells.simkl = cell(simklIn, "cw-col-simkl");
    dataCells.anilist = cell(anilistIn, "cw-col-anilist");

    const inlineDate = !ctx.merged && (state.kind === "history" || state.kind === "collection") && ctx.createDateTimeEditor;
    const extraBtn = inlineDate ? ctx.createDateTimeEditor(row) : document.createElement("button");
    if (!inlineDate) {
      extraBtn.type = "button";
      extraBtn.className = "cw-extra-display";
      call(ctx, "updateExtraDisplay", row, extraBtn);
    }

    if (!call(ctx, "isExtraKindEditable")) {
      extraBtn.disabled = true;
      extraBtn.style.opacity = "0.6";
      extraBtn.style.cursor = "default";
    } else if (inlineDate) {
      extraBtn.disabled = false;
    } else if (state.kind === "ratings") {
      extraBtn.onclick = () => call(ctx, "openRatingEditor", row, extraBtn, extraBtn);
    } else if (state.kind === "history") {
      extraBtn.onclick = () => call(ctx, "openHistoryEditor", row, extraBtn, extraBtn);
    } else if (state.kind === "collection") {
      extraBtn.onclick = () => call(ctx, "openCollectionEditor", row, extraBtn, extraBtn);
    } else if (state.kind === "progress") {
      extraBtn.onclick = () => call(ctx, "openProgressEditor", row, extraBtn, extraBtn);
    }
    dataCells.extra = cell(extraBtn, "cw-col-extra");
    dataCells.extra.classList.toggle("cw-empty-extra", extraBtn.disabled && !extraBtn.textContent.trim());
    const status = call(ctx, "statusForRow", row) || {label: "—", hint: ""};
    const statusText = document.createElement("span");
    statusText.dataset.statusRow = String(row._rid);
    statusText.textContent = status.label;
    statusText.title = status.hint;
    dataCells.status = cell(statusText, "cw-col-status");

    dataColumnOrder(ctx).forEach(column => {
      const td = dataCells[column];
      if (!td) return;
      td.dataset.column = column;
      td.dataset.label = ({key: T('editor.table.col.key'), type: T('editor.rowType.type'), title: T('editor.meta.titleField'), year: T('editor.meta.year'),
        id: anilistMode ? 'MAL' : 'TMDB', imdb: 'IMDb', tvdb: 'TVDB', trakt: 'Trakt',
        simkl: 'SIMKL', anilist: 'AniList', status: T('editor.table.col.status'), extra: call(ctx, 'columnLabel', 'extra') || T('editor.table.col.extra')})[column];
      td.querySelectorAll('input,button').forEach(control => {
        if (!control.hasAttribute('aria-label')) control.setAttribute('aria-label', td.dataset.label);
      });
      tr.appendChild(td);
    });

    const fieldsToggle = document.createElement("button");
    fieldsToggle.type = "button";
    fieldsToggle.className = "cw-mobile-fields-toggle";
    const expandedRows = (state.mobileExpandedRows ||= new Set());
    const syncFields = () => {
      const expanded = expandedRows.has(row._rid);
      tr.classList.toggle("cw-mobile-fields-open", expanded);
      fieldsToggle.setAttribute("aria-expanded", String(expanded));
      fieldsToggle.innerHTML = '<span class="material-symbol" aria-hidden="true">chevron_right</span>';
      fieldsToggle.setAttribute("aria-label", T(expanded ? "editor.table.hideFields" : "editor.table.showFields", {name: row.title || row.key || T("editor.table.row")}));
    };
    const mobile = () => !!window.CW?.MobileUI?.mobile?.();
    fieldsToggle.setAttribute("aria-haspopup", "dialog");
    fieldsToggle.onclick = () => {
      if (state.rowSheet?.tr === tr) return state.rowSheet.dialog.close();
      if (mobile() && openRowSheet(tr, row, ctx)) return;
      if (expandedRows.has(row._rid)) expandedRows.delete(row._rid);
      else expandedRows.add(row._rid);
      syncFields();
    };
    syncFields();
    actionWrap.appendChild(fieldsToggle);
    tr.addEventListener("click", ev => {
      if (state.rowSheet?.tr === tr || !mobile()) return;
      if (ev.target.closest("input,button,a,label,select,textarea")) return;
      fieldsToggle.click();
    });
    if (state.rowSheet?.rid === row._rid) {
      queueMicrotask(() => { if (tr.isConnected && state.rowSheet?.rid === row._rid) state.rowSheet.adopt(tr); });
    } else if (expandedRows.has(row._rid) && mobile()) {
      queueMicrotask(() => { if (tr.isConnected && !state.rowSheet) openRowSheet(tr, row, ctx); });
    }
    mobileTitle = document.createElement("strong");
    mobileTitle.className = "cw-mobile-row-title";
    mobileTitle.textContent = compactTitle();
    titleCell.prepend(mobileTitle);
    if (!ctx.merged) titleIn.classList.add(locked ? "cw-locked-title-input" : "cw-mobile-title-input");
    const syncMobileMeta = () => {
      const type = row.type || row.raw?.type || (row.episode ? "episode" : "");
      mobileMeta.textContent = [type.charAt(0).toUpperCase() + type.slice(1), row.year].filter(Boolean).join(" · ");
    };
    syncMobileMeta();

    return tr;
  }

  function createViewingGroupElement(unit, ctx = {}, expanded = false) {
    const state = ctx.state || {};
    const rows = (unit && unit.rows) || [];
    const latest = rows[0];
    if (!latest) return null;
    const tr = document.createElement("tr");
    tr.className = "cw-row-viewing-group";
    if (latest.episode) tr.classList.add("cw-row-episode");

    const selected = state.selected || new Set();
    const picked = rows.filter(row => selected.has(row._rid)).length;
    const selCb = document.createElement("input");
    selCb.type = "checkbox";
    selCb.name = `cw-group-${latest._rid || "new"}-selected`;
    selCb.className = "cw-checkbox";
    selCb.checked = picked === rows.length;
    selCb.indeterminate = picked > 0 && picked < rows.length;
    selCb.title = T("editor.table.selectWatches");
    selCb.setAttribute("aria-label", selCb.title);
    selCb.onchange = () => {
      if (!state.selected) state.selected = new Set();
      rows.forEach(row => {
        if (selCb.checked) state.selected.add(row._rid);
        else state.selected.delete(row._rid);
      });
      call(ctx, "syncBulkBar");
      call(ctx, "syncSelectPageCheckbox");
      call(ctx, "renderRows");
    };
    const selectionLabel = document.createElement("label");
    selectionLabel.className = "cw-row-select";
    selectionLabel.appendChild(selCb);
    tr.appendChild(cell(selectionLabel));

    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "cw-btn cw-btn-del cw-viewing-toggle";
    toggle.innerHTML = `<span class="material-symbol">${expanded ? "expand_less" : "expand_more"}</span>`;
    toggle.title = expanded ? T("editor.table.hideWatches") : T("editor.table.showWatches");
    toggle.setAttribute("aria-label", toggle.title);
    toggle.setAttribute("aria-expanded", expanded ? "true" : "false");
    toggle.onclick = () => {
      if (!state.expandedViewings) state.expandedViewings = new Set();
      if (state.expandedViewings.has(unit.base)) state.expandedViewings.delete(unit.base);
      else state.expandedViewings.add(unit.base);
      call(ctx, "renderRows");
    };
    const actionWrap = document.createElement("div");
    actionWrap.className = "cw-action-buttons";
    actionWrap.appendChild(toggle);
    const actionTd = cell(actionWrap, "cw-action-cell");
    if (ctx.wideActions) actionTd.classList.add("cw-action-wide");
    tr.appendChild(actionTd);

    const summary = document.createElement("div");
    summary.className = "cw-viewing-summary";
    const title = document.createElement("strong");
    title.textContent = call(ctx, "formatEpisodeVisualTitle", latest) || latest.title || latest.key || "";
    summary.appendChild(title);
    const cloudLabel = cloudHistoryLabel(rows, state.kind);
    if (cloudLabel) summary.appendChild(cloudLabel);
    if (latest._episodeGroups?.length) summary.appendChild(episodeGroupBadges(latest, ctx));
    if (latest.year) {
      const year = document.createElement("span");
      year.className = "cw-viewing-year";
      year.textContent = latest.year;
      summary.appendChild(year);
    }
    const count = document.createElement("span");
    count.className = "cw-viewing-count";
    count.textContent = T("editor.table.watches", {count: rows.length});
    summary.appendChild(count);
    const last = document.createElement("span");
    last.className = "cw-viewing-latest";
    call(ctx, "updateExtraDisplay", latest, last);
    summary.appendChild(last);

    const summaryTd = cell(summary, "cw-viewing-summary-cell");
    summaryTd.colSpan = dataColumnOrder(ctx).length;
    tr.appendChild(summaryTd);
    return tr;
  }

  Editor.Table = {
    createRowElement,
    createViewingGroupElement,
  };
  window.CrossWatchEditorTable = Editor.Table;
})();
