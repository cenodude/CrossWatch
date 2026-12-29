/* assets/js/editor/saved-mappings.js */
/* CrossWatch - saved mapping comparisons in the Editor */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const icon = name => `<span class="material-symbols-rounded" aria-hidden="true">${name}</span>`;
const place = (provider, instance) => window.CW?.ProviderMeta?.placeLabel?.(provider, instance) || (String(instance || "default") === "default" ? provider : `${provider} · ${instance}`);
let dialog;

export function ruleIdentity(row) {
  if (row.ignored_id) return {ignored_id:row.ignored_id};
  return {provider:row.provider, instance:row.instance, pair_id:row.pair_id || "", feature:row.feature,
    key:row.key, entry_type:row.entry_type || "mapping"};
}

export async function readMappingFile(file) {
  if (file.size > 20 * 1024 * 1024) throw new Error(T("editor.saved.tooLarge"));
  let data;
  try { data = JSON.parse(await file.text()); } catch { throw new Error(T("editor.saved.invalidJson")); }
  if (data?.format !== "crosswatch-mappings-blocks" || ![1, 2, 3, 4].includes(data.version) || !Array.isArray(data.records)
      || (data.episode_groups !== undefined && !Array.isArray(data.episode_groups))
      || (data.version < 3 && data.episode_groups?.length)
      || (data.ignored !== undefined && (data.version !== 4 || !Array.isArray(data.ignored)))) {
    throw new Error(T("editor.saved.version"));
  }
  return data;
}

export async function navigateToMapping(mapping, ctx) {
  const state = ctx.state;
  if (state.loading || state.saving) throw new Error(T("editor.saved.wait"));
  if (state.hasChanges && !(await (window.CW?.MobileUI?.ask || window.confirm)(T("editor.saved.discard")))) return false;
  const previous = {...state, typeFilter:{...state.typeFilter}};
  try {
    state.source = "state";
    state.kind = mapping.feature;
    state.snapshot = mapping.provider;
    state.instance = mapping.instance;
    state.mappingPair = mapping.pair_id || "";
    state.page = 0;
    state.blockedOnly = false;
    for (const type of Object.keys(state.typeFilter)) state.typeFilter[type] = true;
    ctx.clearFilter();
    ctx.syncSourceUI();
    await ctx.loadSnapshots();
    if (state.snapshot !== mapping.provider || state.instance !== mapping.instance) {
      throw new Error(T("editor.saved.unavailable"));
    }
    await ctx.loadState();
    if (state.loadError) throw new Error(T("editor.saved.openFailed"));
    const row = state.rows.find(row => row.key === mapping.key && row._origin !== "baseline");
    if (!row) throw new Error(T("editor.saved.gone"));
    const index = ctx.sortRows(ctx.applyFilter ? ctx.applyFilter(state.rows) : state.rows).indexOf(row);
    state.page = Math.floor(index / state.pageSize);
    ctx.syncTypeFilterUI();
    ctx.persistUIState();
    ctx.renderRows();
    return () => ctx.focusMapping(row);
  } catch (error) {
    Object.assign(state, previous);
    ctx.restoreUI();
    throw error;
  }
}

const mediaKind = type => /^(movies?|film)$/i.test(type || "") ? "movie" : /^(shows?|tv|series|anime)$/i.test(type || "") ? "show" : "";
const ID_PAGES = {
  tmdb: (id, kind) => /^\d+$/.test(id) && kind ? `https://www.themoviedb.org/${kind === "show" ? "tv" : "movie"}/${id}` : "",
  tvdb: (id, kind) => /^\d+$/.test(id) && kind ? `https://thetvdb.com/dereferrer/${kind === "show" ? "series" : "movie"}/${id}` : "",
  imdb: id => /^tt\d+$/i.test(id) ? `https://www.imdb.com/title/${id}/` : "",
  anilist: id => /^\d+$/.test(id) ? `https://anilist.co/anime/${id}` : "",
  mal: id => /^\d+$/.test(id) ? `https://myanimelist.net/anime/${id}` : "",
};

export function idUrl(name, value, type) {
  const page = Object.hasOwn(ID_PAGES, String(name).toLowerCase()) ? ID_PAGES[String(name).toLowerCase()] : null;
  return page ? page(String(value ?? ""), mediaKind(type)) : "";
}

export function keyDetails(key) {
  const match = /^([a-z]+):([^#@|]+)(?:#(show|season:\d+|s\d+e\d+|part:\d+))?(?:@.+)?$/i.exec(String(key ?? "").trim());
  if (!match || !Object.hasOwn(ID_PAGES, match[1].toLowerCase())) return null;
  const name = match[1].toLowerCase(), fragment = (match[3] || "").toLowerCase();
  const type = fragment === "show" ? "show" : fragment.startsWith("season:") ? "season" : fragment.startsWith("part:") ? "movie"
    : fragment ? "episode" : name === "tmdb" ? "movie" : "";
  const idType = type === "season" || type === "episode" ? "show" : type;
  return {name, value:match[2], type, idType, coordinates:type === "episode" ? fragment.toUpperCase() : type === "season" ? `S${fragment.slice(7).padStart(2,"0")}` : ""};
}

function idLabel(name, value, type) {
  const text = `${esc(name.toUpperCase())}: ${esc(value)}`, url = idUrl(name, value, type);
  return url ? `<a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${text}</a>` : `<span>${text}</span>`;
}

function keyOnly(key) {
  const details = keyDetails(key);
  const types = {movie:T("editor.rowType.movie"), show:T("editor.rowType.show"), season:T("editor.rowType.season"), episode:T("editor.rowType.episode")};
  const meta = details ? [details.coordinates, types[details.type]].filter(Boolean).join(" · ") : "";
  return `<div class="sm-item-heading"><span class="sm-block-icon" role="img" aria-label="${TH("editor.saved.blocked")}" title="${TH("editor.saved.blockedItem")}">${icon("block")}</span><strong>${esc(key)}</strong>${meta ? `<span class="sm-muted">${esc(meta)}</span>` : ""}</div>${details ? `<div class="sm-ids">${idLabel(details.name, details.value, details.idType)}</div>` : ""}<small>${TH("editor.saved.noSaved")}</small>`;
}

function itemDetails(item, key, blocked = false) {
  if (!item) return '<span class="sm-muted">' + TH("editor.saved.noDetails") + '</span>';
  const title = item.series_title || item.show_title || item.title || item.name || T("editor.saved.untitled");
  const coordinates = item.season != null ? `S${String(item.season).padStart(2,"0")}${item.episode != null ? `E${String(item.episode).padStart(2,"0")}` : ""}` : "";
  const ids = {...item.ids, ...item.show_ids};
  return `<div class="sm-item-heading">${blocked ? `<span class="sm-block-icon" role="img" aria-label="${TH("editor.saved.blocked")}" title="${TH("editor.saved.blockedItem")}">${icon("block")}</span>` : ""}<strong>${esc(title)}</strong><span class="sm-muted">${esc([item.year, coordinates, item.type].filter(Boolean).join(" · "))}</span></div><div class="sm-ids">${Object.entries(ids).filter(([,value])=>value).map(([name,value])=>idLabel(name, value, item.show_ids && Object.hasOwn(item.show_ids, name) ? "show" : item.type)).join("")}</div>${key ? `<small class="sm-key">${esc(key)}</small>` : ""}`;
}

const pickHead = () => `<th class="sm-pick"><input type="checkbox" data-pick-page aria-label="${TH("editor.saved.selectPage")}"></th>`;
const pickCell = (index, name) => `<td class="sm-pick"><input type="checkbox" data-pick="${index}" aria-label="${TH("editor.saved.selectRow", {name})}"></td>`;

function ignoredScope(row) {
  if (!row.ignored_id) return [row.scope_label || T("editor.saved.allPairs"), `${place(row.provider, row.instance)} · ${row.feature}`];
  if (row.feature === "playlists") return [T("common.ignored.everywhere"), row.feature];
  const what = row.kind === "show" ? T("common.ignored.show") : row.kind === "watch" ? T("common.ignored.watch") : "";
  const watched = row.kind === "watch" && row.watched_at ? I18N()?.date?.(row.watched_at) : "";
  return [[what, row.scope_label || T("editor.saved.allPairs")].filter(Boolean).join(" · "),
    [place(row.provider, row.instance), row.feature || T("editor.saved.allFeatures"), watched].filter(Boolean).join(" · ")];
}

function blockedRows(rows) {
  return `<table class="sm-blocks-table"><thead><tr>${pickHead()}<th>${TH("editor.saved.blockedItem")}</th><th>${TH("editor.saved.appliesTo")}</th><th>${TH("editor.saved.action")}</th></tr></thead><tbody>${rows.map((row,index) => `<tr>${pickCell(index, row.corrected?.title || row.corrected?.series_title || row.key)}<td>${row.corrected ? itemDetails(row.corrected,row.key,true) : keyOnly(row.key)}</td><td><div class="sm-scope"><strong>${esc(ignoredScope(row)[0])}</strong><span class="sm-scope-meta">${esc(ignoredScope(row)[1])}</span></div></td><td><button type="button" data-unblock="${index}">${icon("undo")}${TH("editor.saved.unblock")}</button></td></tr>`).join("")}</tbody></table>`;
}

export function resizeMappingColumns(table, savedWidths = new Map()) {
  if (!table) return;
  const headers = [...table.querySelectorAll("thead th:not(.sm-pick)")];
  if (headers.length < 2) return;
  const key = headers.map(header => header.textContent).join("|");
  const initial = headers.map(header => header.getBoundingClientRect().width);
  const total = table.getBoundingClientRect().width;
  if (!total) return;
  let widths = savedWidths.get(key) || initial.map(width => width / total * 100);
  const apply = () => {
    headers.forEach((header, index) => { header.style.width = `${widths[index]}%`; });
    handles.forEach((handle, index) => {
      handle.setAttribute("aria-valuenow", String(Math.round(widths[index])));
    });
    savedWidths.set(key, [...widths]);
  };
  const handles = headers.slice(0, -1).map((header, index) => {
    const handle = document.createElement("span");
    handle.className = "sm-column-resizer";
    handle.tabIndex = 0;
    handle.setAttribute("role", "separator");
    handle.setAttribute("aria-orientation", "vertical");
    handle.setAttribute("aria-label", T("editor.saved.resizeColumn", {name: header.textContent}));
    handle.title = T("editor.saved.dragResize");
    const resize = (left, right, delta) => {
      const minimum = Math.min(140 / table.getBoundingClientRect().width * 100, (left + right) / 2);
      widths[index] = Math.max(minimum, Math.min(left + right - minimum, left + delta));
      widths[index + 1] = left + right - widths[index];
      apply();
    };
    handle.onpointerdown = event => {
      if (event.button !== 0) return;
      event.preventDefault();
      const start = event.clientX, left = widths[index], right = widths[index + 1];
      handle.setPointerCapture(event.pointerId);
      handle.onpointermove = move => resize(left, right, (move.clientX - start) / table.getBoundingClientRect().width * 100);
    };
    handle.onpointerup = handle.onpointercancel = handle.onlostpointercapture = () => { handle.onpointermove = null; };
    handle.onkeydown = event => {
      if (!["ArrowLeft", "ArrowRight"].includes(event.key)) return;
      event.preventDefault();
      resize(widths[index], widths[index + 1], event.key === "ArrowLeft" ? -2 : 2);
    };
    handle.ondblclick = () => { widths = initial.map(width => width / total * 100); apply(); };
    header.append(handle);
    return handle;
  });
  apply();
}

function featureOptions(view) {
  const names = ["watchlist","history","ratings","progress","collection", ...(view === "block" ? ["playlists"] : [])];
  return `<option value="">${TH("editor.saved.allFeatures")}</option>${names.map(f=>`<option value="${f}">${f[0].toUpperCase()+f.slice(1)}</option>`).join("")}`;
}

export function open(trigger, editor) {
  if (dialog?.open) { dialog.focus(); return; }
  if (!document.getElementById("saved-mappings-style")) {
    const style = document.createElement("link");
    style.id = "saved-mappings-style";
    style.rel = "stylesheet";
    style.href = `/assets/css/saved-mappings.css?v=${encodeURIComponent(window.APP_VERSION || "1")}`;
    document.head.append(style);
  }
  dialog = document.createElement("dialog");
  const root = dialog;
  root.className = "sm-dialog";
  root.setAttribute("aria-labelledby", "sm-title");
  root.innerHTML = `<header class="cw-tool-head"><span class="cw-tool-icon">${icon("link")}</span><span class="cw-tool-titles"><h2 id="sm-title">${TH("editor.saved.title")}</h2><p>${TH("editor.saved.titleHint")}</p></span><button type="button" class="cw-tool-close" data-close aria-label="${TH("editor.saved.close")}" title="${TH("editor.saved.close")}">${icon("close")}</button></header>
    <div class="sm-toolbar"><div class="sm-tabs" role="group" aria-label="${TH("editor.saved.rules")}"><button type="button" data-view="mapping" aria-pressed="true">${icon("link")}${TH("editor.saved.mappings")}</button><button type="button" data-view="block" aria-pressed="false">${icon("block")}${TH("editor.saved.blockedItems")}</button></div><div class="sm-transfer"><button type="button" data-import>${icon("upload")}${TH("editor.saved.import")}</button><button type="button" data-export title="${TH("editor.saved.exportHint")}">${icon("download")}${TH("editor.saved.export")}</button><input type="file" data-import-file accept=".json,application/json" hidden></div></div>
    <div class="sm-filters"><label>${TH("editor.saved.search")}<input type="search" placeholder="${TH("editor.saved.searchPlaceholder")}" data-search></label><label>${TH("editor.saved.source")}<select data-source aria-label="${TH("editor.saved.source")}" data-cw-sort="alphabetical"><option value="">${TH("editor.saved.allSources")}</option></select></label><label>${TH("editor.saved.feature")}<select data-feature aria-label="${TH("editor.saved.feature")}">${featureOptions("mapping")}</select></label><button type="button" data-refresh>${icon("refresh")}${TH("editor.saved.refresh")}</button></div>
    <p class="sm-note">${TH("editor.saved.note")}</p>
    <form class="sm-add-block" hidden><label>${TH("editor.saved.itemKey")}<input data-block-key required maxlength="1024" placeholder="${TH("editor.saved.keyPlaceholder")}"></label><label>${TH("editor.saved.appliesTo")}<select data-block-pair aria-label="${TH("editor.saved.appliesTo")}"><option value="">${TH("editor.saved.allPairs")}</option></select></label><button type="submit">${icon("block")}${TH("editor.saved.blockItem")}</button><small class="sm-block-notice" role="status"></small><small>${TH("editor.saved.blockHint")}</small></form>
    <p class="sm-edit-error" role="alert"></p><p class="sm-action-status" role="status"></p><div class="sm-bulk" hidden><span data-picked></span><button type="button" data-pick-all></button><button type="button" data-pick-clear>${TH("editor.saved.clearPicks")}</button><button type="button" data-bulk></button></div><div class="sm-results" aria-live="polite"></div><footer><span data-count></span><div><button type="button" data-prev>${TH("editor.saved.previous")}</button><button type="button" data-next>${TH("editor.saved.next")}</button></div></footer>`;
  document.body.append(root);
  const $ = selector => root.querySelector(selector);
  let offset = 0, total = 0, controller, timer, editing = false, afterClose;
  let entryType = "mapping";
  const mappingNote = $(".sm-note").textContent;
  let currentRows = [], blockReady = false;
  const picked = new Map();
  const columnWidths = new Map();
  const scope = () => String(window.CW?.OverviewProfile?.id || "");

  function filterParams(extra) {
    const params = new URLSearchParams({q:$("[data-search]").value,feature:$("[data-feature]").value,user_profile:scope(),entry_type:entryType,...extra});
    if ($("[data-source]").value) {
      const [provider,instance] = JSON.parse($("[data-source]").value);
      params.set("provider",provider); params.set("instance",instance);
    }
    return params;
  }
  const pickId = row => JSON.stringify(ruleIdentity(row));
  function syncPicks() {
    const boxes = [...root.querySelectorAll("[data-pick]")];
    boxes.forEach(box => { box.checked = picked.has(pickId(currentRows[Number(box.dataset.pick)])); });
    const page = root.querySelector("[data-pick-page]");
    if (page) {
      const on = boxes.filter(box => box.checked).length;
      page.checked = !!on && on === boxes.length;
      page.indeterminate = !!on && on < boxes.length;
    }
    $(".sm-bulk").hidden = !picked.size;
    $("[data-picked]").textContent = T("editor.saved.picked", {count: String(picked.size)});
    $("[data-pick-all]").hidden = picked.size >= total;
    $("[data-pick-all]").textContent = T("editor.saved.pickAll", {count: String(total)});
    $("[data-bulk]").innerHTML = entryType === "block" ? icon("undo") + TH("editor.saved.unblockSelected") : icon("delete") + TH("editor.saved.deleteSelected");
  }
  function showBlockScopes(scopes = []) {
    const select = $("[data-block-pair]"), selected = select.value;
    const options = `<option value="">${TH("editor.saved.allPairs")}</option>` + scopes.map(pair => `<option value="${esc(pair.id)}">${esc(pair.label)}</option>`).join("");
    if (select.innerHTML !== options) select.innerHTML = options;
    select.value = scopes.some(pair => pair.id === selected) ? selected : "";
  }
  function setBlockForm(ready, destinationOnly = false) {
    blockReady = ready && !destinationOnly && $("[data-feature]").value !== "playlists";
    $('.sm-add-block button[type="submit"]').disabled = !blockReady;
    $(".sm-block-notice").textContent = destinationOnly ? T("editor.saved.destinationOnly") : "";
  }
  const clearPicks = () => { picked.clear(); syncPicks(); };

  async function load() {
    controller?.abort();
    const request = controller = new AbortController();
    setBlockForm(false);
    $(".sm-results").innerHTML = '<p class="sm-empty" role="status">' + TH("editor.saved.loading") + '</p>';
    $("[data-prev]").disabled = $("[data-next]").disabled = true;
    $("[data-count]").textContent = "";
    await window.CW?.OverviewProfile?.ready;
    if (request.signal.aborted || !root.open) return;
    const params = filterParams({offset:String(offset),limit:"50"});
    try {
      const response = await fetch(`/api/editor/mappings?${params}`, {credentials:"same-origin",cache:"no-store",signal:request.signal});
      if (response.status === 404) throw new Error(T("editor.saved.notAvailable"));
      if (response.status === 401) throw new Error(T("editor.saved.expired"));
      if (response.status === 403) throw new Error(T("editor.saved.noPermission"));
      if (!response.ok) throw new Error(T("editor.saved.loadFailed", {status: String(response.status)}));
      const data = await response.json();
      if (request.signal.aborted || !root.open) return;
      const source = $("[data-source]"), selected = source.value;
      const sources = [...data.sources];
      if (selected) {
        const [provider, instance] = JSON.parse(selected);
        if (!sources.some(s => s.provider === provider && s.instance === instance)) sources.unshift({provider, instance});
      }
      const options = '<option value="">' + TH("editor.saved.allSources") + '</option>' + sources.map(s=>`<option value="${esc(JSON.stringify([s.provider,s.instance]))}">${esc(place(s.provider, s.instance))}</option>`).join("");
      if (source.innerHTML !== options) { source.innerHTML = options; source.value = selected; }
      showBlockScopes(data.block_scopes);
      setBlockForm(true, !!data.destination_only);
      total = data.total;
      currentRows = data.items;
      const showOriginal = data.items.some(row => row.original && Object.keys(row.original).length);
      $(".sm-results").innerHTML = entryType === "block" ? (data.items.length ? blockedRows(data.items) : '<div class="sm-empty">' + TH("editor.saved.noBlocked") + '</div>') : data.items.length ? `<table class="sm-mappings-table"><thead><tr>${pickHead()}${showOriginal ? '<th class="sm-original-column">' + TH("editor.saved.original") + '</th>' : ""}<th>${TH("editor.saved.correction")}</th><th>${TH("editor.saved.appliesTo")}</th></tr></thead><tbody>${data.items.map((row,index)=>`<tr>${pickCell(index, row.corrected.title || row.corrected.series_title || row.key)}${showOriginal ? `<td>${itemDetails(row.original,row.original_key)}</td>` : ""}<td>${itemDetails(row.corrected,row.key)}</td><td><div class="sm-scope"><strong>${esc(row.scope_label || T("editor.saved.allPairs"))}</strong><span class="sm-scope-meta">${esc(place(row.provider, row.instance))} · ${esc(row.feature)}</span><div class="sm-saved-meta"><small>${row.origin === "interactive_sync" ? T("editor.saved.inInteractive") : row.origin === "editor" ? T("editor.saved.inEditor") : row.origin === "analyzer" ? T("editor.saved.inAnalyzer") : row.origin === "hub" ? T("editor.saved.inHub") : T("editor.saved.override")}</small>${row.saved_at ? `<small>${esc((window.CW?.I18n || window.__cwI18n)?.date?.(row.saved_at))}</small>` : ""}${row.excluded ? `<span class="sm-block-label" title="${TH("editor.saved.excludedHint")}">${icon("block")}${TH("editor.saved.blocked")}</span>` : ""}</div><div class="sm-row-actions">${editor ? `<button type="button" class="sm-edit" data-edit-mapping="${index}" title="${TH("editor.saved.editMapping")}" aria-label="${TH("editor.saved.editLabel", {name: row.corrected.title || row.corrected.series_title || row.key})}">${icon("edit")}</button>` : ""}<button type="button" class="sm-delete" data-delete-mapping="${index}" title="${TH("editor.saved.deleteMapping")}" aria-label="${TH("editor.saved.deleteLabel", {name: row.corrected.title || row.corrected.series_title || row.key})}">${icon("delete")}</button></div></div></td></tr>`).join("")}</tbody></table>` : '<div class="sm-empty">' + TH("editor.saved.noMappings") + '<p>' + TH("editor.saved.noMappingsHint") + '</p></div>';
      if (data.items.length) resizeMappingColumns($(".sm-results table"), columnWidths);
      const nounKey = entryType === "block" ? "editor.saved.rangeBlocked" : "editor.saved.rangeCorrections";
      $("[data-count]").textContent = T(nounKey, {start: total ? offset+1 : 0, end: Math.min(offset+50,total), count: total});
      $("[data-prev]").disabled = offset === 0;
      $("[data-next]").disabled = offset+50 >= total;
      syncPicks();
      window.CW?.IconSelect?.enhancePlain(root);
    } catch(error) {
      if (!request.signal.aborted) $(".sm-results").innerHTML = `<p class="sm-empty" role="alert">${esc(error.message)}</p>`;
    }
  }
  const resetScope = () => { if (editing) root.close(); else { offset=0; picked.clear(); $("[data-source]").value=""; showBlockScopes(); load(); } };
  const closeOnNavigation = () => root.close();
  window.addEventListener("cw:overview-profile-changed", resetScope);
  window.addEventListener("auth-changed", closeOnNavigation);
  window.addEventListener("cw:auth-state-changed", closeOnNavigation);
  document.addEventListener("tab-changed", closeOnNavigation);
  root.addEventListener("close", () => {
    controller?.abort(); clearTimeout(timer);
    window.removeEventListener("cw:overview-profile-changed", resetScope);
    window.removeEventListener("auth-changed", closeOnNavigation);
    window.removeEventListener("cw:auth-state-changed", closeOnNavigation);
    document.removeEventListener("tab-changed", closeOnNavigation);
    root.remove();
    if (afterClose) afterClose();
    else trigger?.focus();
  }, {once:true});
  $("[data-close]").onclick = () => root.close();
  root.addEventListener("cancel", event => { if (editing) event.preventDefault(); });
  async function runAction(action, {mutates = true} = {}) {
    if (editing) return;
    $(".sm-edit-error").textContent = $(".sm-action-status").textContent = "";
    if (mutates && (editor?.state?.hasChanges || editor?.state?.saving || editor?.state?.loading || editor?.state?.mappingEditing)) {
      $(".sm-edit-error").textContent = T("editor.saved.saveFirst");
      return;
    }
    editing = true;
    clearTimeout(timer); controller?.abort();
    const activeProfile = scope();
    const controls = [...root.querySelectorAll("button,input,select")];
    const disabled = controls.map(control => control.disabled);
    controls.forEach(control => { control.disabled = true; });
    try {
      const message = await action();
      if (!root.open || scope() !== activeProfile) return;
      $(".sm-action-status").textContent = message;
      if (mutates) {
        if (editor && !editor.state.hasChanges) await editor.loadState();
        $("[data-block-key]").value = "";
        offset = 0;
        picked.clear();
      }
    } catch (error) { if (root.open) $(".sm-edit-error").textContent = error.message; }
    finally {
      editing = false;
      controls.forEach((control,index) => { control.disabled = disabled[index]; });
      if (root.open && scope() === activeProfile) await load();
    }
  }
  async function postRule(path, payload) {
    const response = await fetch(`/api/editor/${path}`, {method:"POST", credentials:"same-origin",
      headers:{"Content-Type":"application/json"}, body:JSON.stringify(payload)});
    const data = await response.json();
    if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : T("editor.saved.updateFailed"));
    return data;
  }
  async function changeBlock(rule, blocked) {
    return runAction(async () => {
      if (rule.ignored_id) {
        await postRule("ignored/undo", {ids:[rule.ignored_id]});
        return T("editor.saved.blockRemoved");
      }
      await postRule("mapping-block", {...rule, blocked});
      return blocked ? T("editor.saved.blockedFuture") : T("editor.saved.blockRemoved");
    });
  }
  $("[data-export]").onclick = () => runAction(async () => {
    const params = new URLSearchParams({feature:$("[data-feature]").value, user_profile:scope()});
    if ($("[data-source]").value) {
      const [provider,instance] = JSON.parse($("[data-source]").value);
      params.set("provider", provider); params.set("instance", instance);
    }
    const response = await fetch(`/api/editor/mappings/export?${params}`, {credentials:"same-origin", cache:"no-store"});
    if (!response.ok) {
      const data = await response.json();
      throw new Error(typeof data.detail === "string" ? data.detail : T("editor.saved.exportFailed"));
    }
    const blob = await response.blob();
    if (!root.open) return "";
    const url = URL.createObjectURL(blob), link = document.createElement("a");
    link.href = url; link.download = "crosswatch-mappings-blocks.json";
    root.append(link); link.click(); link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
      return T("editor.saved.exported");
  }, {mutates:false});
  const groupsButton = document.createElement("button");
  groupsButton.type = "button";
  groupsButton.textContent = T("editor.saved.episodeGroups");
  $(".sm-transfer").prepend(groupsButton);
  const addButton = document.createElement("button");
  addButton.type = "button";
  addButton.innerHTML = icon("add") + TH("editor.saved.addMapping");
  $(".sm-transfer").prepend(addButton);
  addButton.onclick = () => {
    if (editing) return;
    if (editor?.state?.hasChanges || editor?.state?.saving || editor?.state?.loading || editor?.state?.mappingEditing) {
      $(".sm-edit-error").textContent = T("editor.saved.saveFirst");
      return;
    }
    root.close();
    if (window.cwOpenFixMatchPicker) window.cwOpenFixMatchPicker();
    else window.location.assign("/hub?fix-match=1");
  };
  groupsButton.onclick = async () => {
    if (editing) return;
    if (editor?.state?.hasChanges || editor?.state?.saving || editor?.state?.loading || editor?.state?.mappingEditing) {
      $(".sm-edit-error").textContent = T("editor.saved.saveFirstGroups");
      return;
    }
    const {openEpisodeGroups} = await import(`/assets/js/editor/episode-groups.js?v=${encodeURIComponent(window.APP_VERSION || "1")}`);
    await openEpisodeGroups(groupsButton, {pairId:"", backTo:"editor.groups.backToRules",
      onSaved:() => { if (editor && !editor.state.hasChanges) editor.loadState(); }});
  };
  $("[data-import]").onclick = () => $("[data-import-file]").click();
  $("[data-import-file]").onchange = async event => {
    const file = event.target.files?.[0];
    event.target.value = "";
    if (!file) return;
    await runAction(async () => {
      const data = await readMappingFile(file);
      if (!root.open) return "";
      if (!(await (window.CW?.MobileUI?.ask || window.confirm)(T("editor.saved.importConfirm", {records: String(data.records.length + (data.ignored?.length || 0)), groups: String(data.episode_groups?.length || 0)})))) return T("editor.saved.importCancelled");
      const body = new FormData(); body.append("file", file);
      const response = await fetch("/api/editor/mappings/import", {method:"POST", credentials:"same-origin", body});
      const result = await response.json();
      if (!response.ok) throw new Error(typeof result.detail === "string" ? result.detail : T("editor.saved.importFailed"));
      return T("editor.saved.imported", {records: String(result.imported), groups: String(result.groups_imported || 0), skipped: String(result.skipped), skippedGroups: String(result.groups_skipped || 0)});
    });
  };
  $(".sm-add-block").onsubmit = event => {
    event.preventDefault();
    if (!blockReady) return;
    const source = $("[data-source]").value, feature = $("[data-feature]").value;
    if (!source || !feature) { $(".sm-edit-error").textContent = T("editor.saved.selectScope"); return; }
    const [provider,instance] = JSON.parse(source);
    changeBlock({provider, instance, feature, key:$("[data-block-key]").value, pair_id:$("[data-block-pair]").value}, true);
  };
  $(".sm-results").addEventListener("change", event => {
    const box = event.target.closest("[data-pick],[data-pick-page]");
    if (!box || editing) return;
    const rows = box.matches("[data-pick-page]") ? currentRows : [currentRows[Number(box.dataset.pick)]];
    for (const row of rows) if (row) box.checked ? picked.set(pickId(row), ruleIdentity(row)) : picked.delete(pickId(row));
    syncPicks();
  });
  $("[data-pick-clear]").onclick = clearPicks;
  $("[data-pick-all]").onclick = () => runAction(async () => {
    const response = await fetch(`/api/editor/mappings?${filterParams({rules_only:"true"})}`, {credentials:"same-origin",cache:"no-store"});
    const data = await response.json();
    if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : T("editor.saved.updateFailed"));
    for (const rule of data.rules) picked.set(JSON.stringify(rule), rule);
    return "";
  }, {mutates:false});
  $("[data-bulk]").onclick = async () => {
    if (editing || !picked.size) return;
    const count = String(picked.size), block = entryType === "block";
    if (!(await (window.CW?.MobileUI?.ask || window.confirm)(T(block ? "editor.saved.unblockManyConfirm" : "editor.saved.deleteManyConfirm", {count})))) return;
    await runAction(async () => {
      const ids = [...picked.values()].map(rule => rule.ignored_id).filter(Boolean), rules = [...picked.values()].filter(rule => !rule.ignored_id);
      const undone = ids.length ? (await postRule("ignored/undo", {ids})).undone : 0;
      const result = rules.length ? await postRule("mappings/delete-many", {rules}) : {deleted:0, skipped:0};
      result.deleted += undone;
      const done = T(block ? "editor.saved.unblockedMany" : "editor.saved.deletedMany", {count: String(result.deleted)});
      return result.skipped ? `${done} ${T("editor.saved.bulkSkipped", {count: String(result.skipped)})}` : done;
    });
  };
  $(".sm-results").addEventListener("click", async event => {
    const remove = event.target.closest("[data-delete-mapping]");
    if (remove && !editing) {
      const rule = currentRows[Number(remove.dataset.deleteMapping)];
      if (rule && (await (window.CW?.MobileUI?.ask || window.confirm)(T("editor.saved.deleteConfirm", {scope: rule.scope_label || T("editor.saved.allPairs")})))) {
        await runAction(async () => {
          await postRule("mappings/delete", ruleIdentity(rule));
          return T("editor.saved.deleted");
        });
      }
      return;
    }
    const unblock = event.target.closest("[data-unblock]");
    if (unblock && !editing) {
      const rule = currentRows[Number(unblock.dataset.unblock)];
      if (rule) await changeBlock(rule, false);
      return;
    }
    const button = event.target.closest("[data-edit-mapping]");
    if (!button || !editor || editing) return;
    const mapping = currentRows[Number(button.dataset.editMapping)];
    if (!mapping) return;
    editing = true;
    button.disabled = true;
    $("[data-close]").disabled = true;
    $(".sm-edit-error").textContent = "";
    try {
      const focus = await navigateToMapping(mapping, editor);
      if (focus) { afterClose = focus; root.close(); }
    } catch (error) { $(".sm-edit-error").textContent = error.message; }
    finally { editing = false; button.disabled = false; $("[data-close]").disabled = false; }
  });
  $("[data-refresh]").onclick = load;
  for (const button of root.querySelectorAll("[data-view]")) button.onclick = () => {
    if (editing) return;
    entryType = button.dataset.view;
    const feature = $("[data-feature]"), chosen = feature.value;
    feature.innerHTML = featureOptions(entryType);
    feature.value = entryType !== "block" && chosen === "playlists" ? "" : chosen;
    offset = 0;
    picked.clear();
    for (const tab of root.querySelectorAll("[data-view]")) tab.setAttribute("aria-pressed", String(tab === button));
    $(".sm-add-block").hidden = entryType !== "block";
    addButton.hidden = entryType !== "mapping";
    $(".sm-note").textContent = entryType === "block"
      ? T("editor.saved.blocksHint")
      : mappingNote;
    $(".sm-edit-error").textContent = $(".sm-action-status").textContent = "";
    load();
  };
  $("[data-search]").oninput = () => { offset=0; picked.clear(); clearTimeout(timer); timer=setTimeout(load,200); };
  for(const field of ["[data-source]","[data-feature]"]) $(field).onchange = () => {offset=0; picked.clear(); showBlockScopes(); load();};
  $("[data-prev]").onclick = () => {offset=Math.max(0,offset-50);load();};
  $("[data-next]").onclick = () => {offset+=50;load();};
  window.CW?.MobileUI?.openDialog(root) || root.showModal();
  load();
}
