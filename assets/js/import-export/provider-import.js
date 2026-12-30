/* assets/js/import-export/provider-import.js */
/* CrossWatch - Import from a connected provider into a CrossWatch tracker */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { instanceName, route, setLogo, side, trackerSide } from "./transfer.js";

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const esc = value => String(value ?? "").replace(/[&<>"']/g, char => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[char]);
const icon = name => `<span class="material-symbols-rounded" aria-hidden="true">${name}</span>`;
const option = (value, label) => `<option value="${esc(value)}">${esc(label)}</option>`;
const field = (id, title) => `<label class="ie-field" for="${id}"><span id="${id}-label">${title}</span><select id="${id}" data-cw-native-select="true"></select></label>`;
const FEATURES = {history:"profile.history.title", watchlist:"common.media.watchlist", ratings:"profile.ratings.title", progress:"profile.playback.title", collection:"profile.tabs.collection"};
const API = "/api/tracker/import";
const ERRORS = {profile_limit_reached:"profileLimit", profile_scope_denied:"profileScope", tracker_unreadable:"unreadable"};

async function request(url, body, signal) {
  const response = await fetch(url, {credentials:"same-origin", signal, ...(body ? {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(body)} : {cache:"no-store"})});
  const data = await response.json().catch(() => ({}));
  if (!response.ok || data?.ok === false) {
    const code = String(data?.error || data?.detail || `HTTP ${response.status}`);
    const known = T(`tracker.errors.${ERRORS[code] || code.replace(/_([a-z])/g, (_, letter) => letter.toUpperCase())}`);
    throw new Error(known.startsWith("tracker.errors.") ? code : known);
  }
  return data;
}

function jobText(job) {
  const from = `${job.source_label || job.source || ""}${job.source_instance && job.source_instance !== "default" ? ` (${job.source_instance_label || job.source_instance})` : ""}`;
  if (job.state === "running") {
    const writing = job.phase === "writing" && !!job.total;
    const step = Number(job.feature_count) > 1 ? ` · ${T("tracker.import.listOf", {index:Number(job.feature_index) || 0, count:Number(job.feature_count) || 0})}` : "";
    const text = job.cancel_requested ? T("tracker.import.stopping")
      : writing ? T("tracker.import.writing", {done:Number(job.done) || 0, total:Number(job.total) || 0, step})
      : job.phase === "reading" ? T("tracker.import.reading", {from, step})
      : T("tracker.import.starting");
    return {title:T("tracker.import.importingFrom", {from}), text, percent:writing ? Math.min(100, Math.round(Number(job.progress || 0) * 100)) : null};
  }
  const added = Number(job.added || 0);
  const records = T("tracker.count.record", {count:added});
  if (job.state === "completed") {
    const extra = [Number(job.unresolved) ? T("tracker.import.unmatched", {count:Number(job.unresolved)}) : "", Number(job.errors) ? T("tracker.count.error", {count:Number(job.errors)}) : ""].filter(Boolean).join(" · ");
    return {kind:"success", title:T("tracker.import.finished", {from}), text:added ? (extra ? T("tracker.import.addedExtra", {records, extra}) : T("tracker.import.added", {records})) : extra ? T("tracker.import.nothingNewExtra", {extra}) : T("tracker.import.nothingNew")};
  }
  if (job.state === "cancelled") return {kind:"info", title:T("tracker.import.stopped", {from}), text:T("tracker.import.stoppedText", {records})};
  return {kind:"error", title:T("tracker.import.notFinished", {from}), text:job.state === "interrupted" ? T("tracker.import.restarted") : T("tracker.import.errorText")};
}

export function mountProviderImport(host, {NEW_TRACKER, createTracker}) {
  host.innerHTML = `<div id="pi-message" class="ie-notice" role="status" hidden></div>
  <div id="pi-progress" class="ie-progress" role="status" hidden><div class="ie-progress-copy"><strong id="pi-stage"></strong><button type="button" class="ie-button" id="pi-stop">${icon("stop_circle")}${TH("tracker.import.stop")}</button></div><div id="pi-bar" class="ie-progress-track" role="progressbar" aria-labelledby="pi-stage" aria-valuemin="0" aria-valuemax="100"><span></span></div><p id="pi-count"></p></div>
  <form id="pi-form" class="ie-panel ie-card cw-page-panel" novalidate hidden>
    <div class="ie-route">${route(side({id:"pi-logo", title:TH("importExport.page.fromProvider"), logo:icon("hub"), body:`<div class="ie-fields">${field("pi-source", TH("importExport.page.provider"))}${field("pi-account", TH("importExport.page.instance"))}</div>`}), trackerSide(`<div class="ie-fields">${field("pi-target", TH("importExport.page.target"))}<label class="ie-field" for="pi-new-name" id="pi-new-name-wrap" hidden><span>${TH("importExport.page.newName")}</span><input id="pi-new-name" type="text" maxlength="24" autocomplete="off"></label></div>`))}</div>
    <div class="ie-options"><div role="group" aria-labelledby="pi-features-label"><h3 id="pi-features-label">${TH("tracker.import.what")}</h3><div class="ie-checks" id="pi-features"></div></div>
      <div class="ie-checks ie-extras"><label id="pi-dropped-wrap" hidden><input id="pi-dropped" type="checkbox"><span>${TH("tracker.import.dropped")}</span></label><label><input id="pi-review" type="checkbox" checked><span>${TH("tracker.import.review")}</span></label></div></div>
    <div class="ie-foot"><p id="pi-hint"></p><div class="ie-foot-actions"><button type="submit" class="ie-button ie-primary" id="pi-start"></button></div></div>
  </form>`;
  const $ = selector => host.querySelector(selector);
  const lifetime = new AbortController();
  const on = (el, type, fn) => el.addEventListener(type, fn, {signal:lifetime.signal});
  const gone = () => lifetime.signal.aborted;
  let sources = [], trackers = [], canCreate = false, job = null, sending = false, loading = false, timer = 0, asked = "", picked = new Set();

  const source = () => {
    const id = $("#pi-source").value, instance = $("#pi-account").value;
    const row = sources.find(entry => entry.id === id);
    return {row, id, instance, name:row ? `${row.label}${instance !== "default" ? ` (${row.instances.find(entry => entry.id === instance)?.label || instance})` : ""}` : ""};
  };
  const newName = () => $("#pi-new-name").value.trim() || T("tracker.import.namePlaceholder", {name:source().row?.label || ""});

  function message(kind, title = "", text = "") {
    const node = $("#pi-message");
    node.hidden = !title;
    node.dataset.kind = kind;
    node.innerHTML = `${icon(kind === "error" ? "error" : kind === "success" ? "check_circle" : "info")}<div><strong>${esc(title)}</strong>${text ? `<p>${esc(text)}</p>` : ""}</div>`;
  }

  function enhance(select) {
    const wrap = window.CW?.IconSelect?.enhance(select, {className:"ie-select", menuClassName:"ie-select-menu", sortAlphabetically:true, sortFirstValues:[NEW_TRACKER]});
    wrap?.querySelector("button")?.setAttribute("aria-labelledby", `${select.id}-label`);
    wrap?.__cwMenu?.setAttribute("aria-labelledby", `${select.id}-label`);
  }

  function setOptions(select, html, wanted) {
    if (select.__piOptions !== html) { select.innerHTML = html; select.__piOptions = html; }
    select.value = wanted;
    if (select.selectedIndex < 0 && select.options.length) select.selectedIndex = 0;
    enhance(select);
  }

  function setAccounts(wanted = $("#pi-account").value) {
    const rows = sources.find(entry => entry.id === $("#pi-source").value)?.instances || [];
    setOptions($("#pi-account"), rows.map(entry => option(entry.id, instanceName(entry.id, entry.label))).join(""), wanted);
    $("#pi-account").closest(".ie-field").hidden = rows.length < 2;
    setLogo($("#pi-logo"), $("#pi-source").value);
  }

  function setTargets(wanted = $("#pi-target").value) {
    const chosen = source();
    const rows = trackers.filter(entry => !(chosen.id === "CROSSWATCH" && chosen.instance === entry.id));
    const select = $("#pi-target");
    setOptions(select, rows.map(entry => option(entry.id, instanceName(entry.id, entry.label))).join("") + (canCreate ? option(NEW_TRACKER, T("importExport.tracker.newInstance")) : ""), wanted);
  }

  function setFeatures() {
    const features = Object.entries(FEATURES).filter(([id]) => source().row?.features.includes(id));
    picked = new Set(features.map(([id]) => id));
    $("#pi-features").innerHTML = features.map(([id, label]) => `<label><input type="checkbox" data-pi-feature="${id}" checked><span>${TH(label)}</span></label>`).join("");
  }

  function update() {
    if (gone()) return;
    const running = job?.state === "running";
    const chosen = source(), creating = $("#pi-target").value === NEW_TRACKER, review = $("#pi-review").checked;
    $("#pi-form").hidden = running || !sources.length;
    $("#pi-progress").hidden = !running;
    if (running) {
      const view = jobText(job), bar = $("#pi-bar");
      $("#pi-stage").textContent = view.title;
      $("#pi-count").textContent = view.text;
      $("#pi-stop").disabled = !!job.cancel_requested;
      if (view.percent == null) bar.removeAttribute("aria-valuenow");
      else bar.setAttribute("aria-valuenow", String(view.percent));
      bar.firstElementChild.style.width = view.percent == null ? "" : `${view.percent}%`;
      bar.firstElementChild.style.animation = view.percent == null ? "" : "none";
      return;
    }
    if (!sources.length) return;
    $("#pi-new-name-wrap").hidden = !creating;
    $("#pi-new-name").placeholder = T("tracker.import.namePlaceholder", {name:chosen.row?.label || ""});
    $("#pi-dropped-wrap").hidden = !(chosen.row?.dropped && picked.has("history"));
    $("#pi-hint").textContent = !$("#pi-target").value ? T("tracker.import.noTargets") : T(creating ? "tracker.import.newHint" : "tracker.import.mergeHint");
    $("#pi-start").innerHTML = `${icon(review ? "fact_check" : "download")}${TH(review ? "tracker.ui.reviewImport" : "tracker.ui.startImport")}`;
    $("#pi-start").disabled = sending || loading || !picked.size || !$("#pi-target").value;
  }

  function watch() {
    clearTimeout(timer);
    if (job?.state !== "running" || gone()) return;
    timer = setTimeout(async () => {
      if (host.offsetParent !== null) {
        const instance = job.instance;
        try {
          const data = await request(`${API}?${new URLSearchParams({provider_instance:instance})}`, null, lifetime.signal);
          job = data.job ? {...data.job, instance} : null;
        } catch {}
        if (gone()) return;
        if (job && !["running", "idle"].includes(job.state)) {
          const view = jobText(job);
          message(view.kind, view.title, view.text);
        }
        update();
      }
      watch();
    }, 2000);
  }

  async function open(target = "") {
    if (sending || loading) return;
    loading = true;
    message("info", sources.length ? "" : T("tracker.import.loadingServices"));
    update();
    try {
      const [listed, current] = await Promise.all([request(`${API}/sources`, null, lifetime.signal), request("/api/tracker/check/current", null, lifetime.signal).catch(() => ({}))]);
      const before = $("#pi-source").value, account = $("#pi-account").value;
      sources = listed.sources || [];
      trackers = listed.instances || [];
      canCreate = listed.can_create !== false;
      if (current.import?.state === "running") job = current.import;
      else if (job?.state !== "running") job = null;
      message("info", sources.length ? "" : T("tracker.import.noServices"));
      const first = sources.find(row => row.id !== "CROSSWATCH") || sources[0];
      setOptions($("#pi-source"), sources.map(row => option(row.id, row.label)).join(""), sources.some(row => row.id === before) ? before : first?.id || "");
      setAccounts(account);
      setTargets(target && target !== asked ? target : $("#pi-target").value);
      asked = target || asked;
      if ($("#pi-source").value !== before || !$("#pi-features").childElementCount) setFeatures();
    } catch (error) {
      if (!gone()) message("error", error.message);
    } finally {
      loading = false;
      update();
      watch();
    }
  }

  async function start() {
    const chosen = source(), review = $("#pi-review").checked;
    let target = $("#pi-target").value;
    if (sending || loading || !chosen.row || !picked.size || !target) return;
    const body = {source:chosen.id, source_instance:chosen.instance, features:[...picked], dropped:!$("#pi-dropped-wrap").hidden && $("#pi-dropped").checked};
    sending = true;
    message("info");
    update();
    try {
      if (review) {
        const data = await request(`${API}/preview`, {...body, provider_instance:target, ...(target === NEW_TRACKER ? {name:newName()} : {})});
        if (gone()) return;
        try { sessionStorage.setItem("cw.tracker_import.return", location.hash.slice(1)); } catch {}
        location.hash = `interactive_sync?session=${encodeURIComponent(data.session.id)}`;
        return;
      }
      if (target === NEW_TRACKER) {
        if ((await request(`${API}/sources`)).busy) throw new Error(T("tracker.errors.syncRunning"));
        const made = await createTracker(newName());
        trackers.push(made);
        setTargets(made.id);
        target = made.id;
      }
      const data = await request(API, {...body, provider_instance:target});
      job = {...(data.job?.state ? data.job : {state:"running", source_label:chosen.name}), instance:target};
      watch();
    } catch (error) {
      if (!gone()) message("error", error.message);
    } finally {
      sending = false;
      update();
    }
  }

  async function stop() {
    if (job?.state !== "running") return;
    try {
      await request(`${API}/cancel`, {provider_instance:job.instance});
      if (job) job.cancel_requested = true;
    } catch (error) {
      if (!gone()) message("error", error.message);
    }
    update();
  }

  on($("#pi-form"), "submit", event => { event.preventDefault(); void start(); });
  on($("#pi-stop"), "click", () => void stop());
  on($("#pi-form"), "change", event => {
    const input = event.target;
    if (input.dataset.piFeature) input.checked ? picked.add(input.dataset.piFeature) : picked.delete(input.dataset.piFeature);
    else if (input.id === "pi-source") { setAccounts(); setTargets(); setFeatures(); }
    else if (input.id === "pi-account") setTargets();
    update();
  });
  return {open, destroy() {
    clearTimeout(timer);
    lifetime.abort();
    window.CW?.IconSelect?.closeAll();
    host.querySelectorAll("select").forEach(input => { input.__cwOptionsObserver?.disconnect(); input.nextElementSibling?.__cwMenu?.remove(); });
  }};
}
