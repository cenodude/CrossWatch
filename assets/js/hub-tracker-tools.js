/* assets/js/hub-tracker-tools.js */
/* CrossWatch - CW Tracker tools inside the Hub */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
const num = (value) => new Intl.NumberFormat((window.CW?.I18n || window.__cwI18n)?.locale || undefined).format(Number(value) || 0);
const clock = (date, options) => window.CW?.ProfileDateTime?.format?.(date, options) ?? date.toLocaleString(undefined, options);

const FEATURES = {
  history: ["history", "profile.history.title"],
  watchlist: ["bookmark", "common.media.watchlist"],
  ratings: ["star", "profile.ratings.title"],
  progress: ["play_circle", "profile.playback.title"],
  collection: ["video_library", "profile.tabs.collection"],
  notes: ["edit_note", "tracker.views.titleDetails"],
};
const KINDS = [["", "", "profile.types.all"], ["logged", "add_circle", "tracker.changes.kinds.logged"], ["edited", "edit", "tracker.changes.kinds.edited"], ["deleted", "delete", "tracker.changes.kinds.deleted"], ["notes", "edit_note", "tracker.changes.kinds.notes"], ["undone", "undo", "tracker.changes.kinds.undone"]];
const STATUSES = { watching: "tracker.statuses.watching", planned: "tracker.statuses.planned", completed: "tracker.statuses.completed", on_hold: "tracker.statuses.onHold", dropped: "tracker.statuses.dropped" };
const NOTE_FIELDS = ["status", "started", "finished", "notes", "tags", "fields"];

async function request(url, body) {
  const response = await fetch(url, body ? { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : { credentials: "same-origin", cache: "no-store" });
  const data = await response.json().catch(() => ({}));
  if (!response.ok || data?.ok === false) {
    const code = String(data?.error || data?.detail || `HTTP ${response.status}`);
    const known = T(`tracker.errors.${code.replace(/_([a-z])/g, (_, letter) => letter.toUpperCase())}`);
    throw new Error(known.startsWith("tracker.errors.") ? code : known);
  }
  return data;
}

function fieldLabel(field) {
  const label = T(`tracker.changes.fields.${field}`);
  return label.startsWith("tracker.changes.fields.") ? field : label;
}

function rowName(row) {
  if (!row) return T("tracker.changes.details");
  const child = row.type === "episode" || row.type === "season";
  const title = child ? row.series_title || row.title || row.key : row.title || row.series_title || row.key;
  const pad = (value) => String(value).padStart(2, "0");
  const sub = row.type === "episode" && row.season != null && row.episode != null ? `S${pad(row.season)} · E${pad(row.episode)}`
    : row.type === "season" && row.season != null ? T("common.media.seasonN", { n: String(row.season) }) : row.year || "";
  return sub ? `${title} (${sub})` : String(title || "");
}

function changeText(change) {
  const first = change.items?.[0];
  const name = rowName(first?.row);
  const others = change.count > 1 ? ` ${T("tracker.changes.andOthers", { others: T("tracker.count.other", { count: change.count - 1 }) })}` : "";
  const status = (value) => T(STATUSES[value] || "") || value;
  if (change.action === "note") {
    if (change.feature === "status_control") return T("tracker.changes.autoPref", { name, others });
    if (!first?.before || !first.after) {
      const note = first?.after || first?.before || {};
      const fields = NOTE_FIELDS.filter((field) => note[field] && (typeof note[field] !== "object" || Object.keys(note[field]).length));
      if (first?.after && fields.length === 1 && fields[0] === "status") return T("tracker.changes.setStatus", { status: status(note.status), name, others });
      const label = fields.map(fieldLabel).join(", ") || T("tracker.changes.titleDetails");
      return `${T(first?.after ? "tracker.ui.addedFor" : "tracker.ui.removedFor", { label, name })}${others}`;
    }
    if (first.old_key !== first.key) return T("tracker.changes.moved", { name, others });
    if (first.fields?.length === 1 && first.fields[0] === "status") {
      return first.after.status ? T("tracker.changes.setStatus", { status: status(first.after.status), name, others }) : T("tracker.changes.clearedStatus", { name, others });
    }
    const fields = [...new Set((first.fields || []).map(fieldLabel))];
    return T("tracker.changes.changedFor", { fields: fields.length ? fields.join(", ") : T("tracker.changes.titleDetails"), name, others });
  }
  if (change.action === "add") return T("tracker.changes.logged", { name, others });
  if (change.action === "delete") return T("tracker.changes.deleted", { name, others });
  if (change.action === "undo") return T("tracker.changes.undid", { name, others });
  const fields = [...new Set((first?.fields || []).map((field) => fieldLabel(field === "progress_ms" || field === "progress_percent" ? "progress" : field === "series_title" ? "title" : field === "series_year" ? "year" : field)))];
  return T("tracker.changes.changedOf", { fields: fields.length ? fields.join(", ") : T("tracker.changes.details"), name, others });
}

function dayLabel(value) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return T("profile.records.unknownDate");
  const key = (d) => clock(d, { year: "numeric", month: "2-digit", day: "2-digit" });
  const today = new Date();
  if (key(date) === key(today)) return T("common.time.today");
  if (key(date) === key(new Date(today.getTime() - 86400000))) return T("common.time.yesterday");
  return clock(date, { weekday: "long", day: "numeric", month: "long" });
}

function dialogShell() {
  let dialog = document.getElementById("profile-tracker-tool-dialog");
  if (!dialog) {
    dialog = document.createElement("dialog");
    dialog.id = "profile-tracker-tool-dialog";
    dialog.className = "cw-hub-tool-dialog";
    dialog.setAttribute("aria-labelledby", "profile-tracker-tool-title");
    document.body.append(dialog);
  }
  return dialog;
}

function claim(dialog) {
  const run = {};
  dialog.cwToolRun = run;
  return () => dialog.cwToolRun === run;
}

function paint(dialog, tool, html) {
  const keep = dialog.open && dialog.dataset.tool === tool ? dialog.querySelector(".cw-tool-body")?.scrollTop || 0 : 0;
  dialog.dataset.tool = tool;
  dialog.innerHTML = html;
  const body = dialog.querySelector(".cw-tool-body");
  if (body && keep) body.scrollTop = keep;
}

function openDialog(dialog) {
  if (!dialog.open && !window.CW?.MobileUI?.openDialog?.(dialog)) dialog.showModal();
  dialog.querySelector(".cw-tool-titles h2")?.focus({ preventScroll: true });
}

const head = (glyph, title, sub = "") => `<header class="cw-tool-head"><span class="cw-tool-icon">${icon(glyph)}</span><span class="cw-tool-titles"><h2 id="profile-tracker-tool-title" tabindex="-1">${title}</h2>${sub ? `<p>${sub}</p>` : ""}</span><button type="button" class="cw-tool-close" data-tool-close aria-label="${TH("common.actions.close")}" title="${TH("common.actions.close")}">${icon("close")}</button></header>`;
const foot = (start, end) => `<footer class="cw-tool-foot"><div class="cw-tool-foot-start">${start || ""}</div><div class="cw-tool-foot-end">${end || ""}</div></footer>`;
const card = (glyph, label, control, stack = false) => `<div class="cw-tool-card${stack ? " is-stack" : ""}"><span class="cw-tool-card-icon">${icon(glyph)}</span><div class="cw-tool-card-main"><span class="cw-tool-card-label">${label}</span><div class="cw-tool-card-control">${control}</div></div></div>`;
const note = (glyph, html) => `<p class="cw-tool-note">${icon(glyph)}<span>${html}</span></p>`;
const blank = (glyph, title, hint = "") => `<div class="cw-tool-empty">${icon(glyph)}<strong>${title}</strong>${hint ? `<span>${hint}</span>` : ""}</div>`;
const chip = (attrs, active, glyph, label, count = null) => `<button type="button" class="cw-tool-chip${active ? " active" : ""}" ${attrs} aria-pressed="${active}">${glyph ? icon(glyph) : ""}<span>${label}</span>${count != null ? `<b>${esc(count)}</b>` : ""}</button>`;
const errorLine = (text) => (text ? `<p class="cw-tool-error" role="alert">${esc(text)}</p>` : "");
const meter = (pct, busy = false) => `<div class="cw-tool-meter${busy ? " is-busy" : ""}" aria-hidden="true"><i style="width:${pct}%"></i></div>`;
const status = (glyph, title, text, extra = "") => `<div class="cw-tool-status"><span class="cw-tool-card-icon">${icon(glyph)}</span><div class="cw-tool-status-copy"><strong>${title}</strong>${text ? `<span>${text}</span>` : ""}${extra}</div></div>`;

export function openTrackerChanges({ instance, onChanged, toast, query = "" }) {
  const dialog = dialogShell();
  const current = claim(dialog);
  const state = { rows: [], total: 0, all: 0, kind: "", q: String(query || "").slice(0, 200), busy: false, error: "", open: new Set(), seq: 0 };
  let timer = 0;

  const changeRow = (change) => {
    const [featureIcon, featureLabel] = FEATURES[change.feature] || FEATURES.notes;
    const mark = change.action === "delete" ? "delete" : change.action === "undo" ? "undo" : change.action === "add" ? "add" : change.action === "note" ? "edit_note" : "edit";
    const tone = change.action === "add" ? "is-good" : change.action === "delete" ? "is-bad" : change.action === "undo" ? "is-muted" : "is-accent";
    const when = clock(new Date(change.at), { hour: "2-digit", minute: "2-digit" });
    const tag = change.undone ? `<span class="cw-tool-tag">${icon("undo")}${TH("tracker.ui.undone")}</span>` : "";
    const undo = change.undoable ? `<button type="button" class="cw-btn" data-tool-undo="${esc(change.batch)}"${state.busy ? " disabled" : ""}>${icon("undo")}<span>${TH("tracker.changes.undo")}</span></button>` : "";
    return `<li class="cw-tool-row${change.undone ? " is-undone" : ""}"><span class="cw-tool-row-icon ${tone}">${icon(mark)}</span><span class="cw-tool-row-copy"><span class="cw-tool-row-title">${esc(changeText(change))}</span><small>${icon(featureIcon)}${TH(featureLabel)} · ${esc(when)}${tag}</small></span>${undo}</li>`;
  };

  const render = () => {
    if (!current()) return;
    const days = [];
    for (const change of state.rows) {
      const label = dayLabel(change.at);
      if (days.at(-1)?.label !== label) days.push({ label, rows: [] });
      const rows = days.at(-1).rows;
      let group = change.automatic_group && rows.find((row) => row.group === change.automatic_group);
      if (!group) rows.push(group = { group: change.automatic_group || "", changes: [] });
      group.changes.push(change);
    }
    const filtered = !!(state.kind || state.q.trim());
    const list = days.map((day) => {
      const total = day.rows.reduce((sum, row) => sum + row.changes.length, 0);
      const rows = day.rows.map((row) => row.group
        ? `<li class="cw-tool-auto"><details data-tool-group="${esc(row.group)}"${state.open.has(row.group) ? " open" : ""}><summary><span class="cw-tool-row-icon is-muted">${icon("autorenew")}</span><span class="cw-tool-row-title">${TH("tracker.changes.autoGroup", { count: row.changes.length })}</span>${icon("expand_more")}</summary><ul class="cw-tool-rows">${row.changes.map(changeRow).join("")}</ul></details></li>`
        : row.changes.map(changeRow).join("")).join("");
      return `<section class="cw-tool-day"><header><span class="cw-tool-day-tab">${icon("calendar_today")}${esc(day.label)}</span><span class="cw-tool-count">${esc(T("tracker.count.change", { count: total }))}</span></header><ul class="cw-tool-rows">${rows}</ul></section>`;
    }).join("");
    const empty = blank(state.busy && !state.rows.length ? "hourglass_empty" : "history", TH(state.busy && !state.rows.length ? "common.status.loading" : filtered ? "tracker.changes.noMatch" : "tracker.changes.none"));
    const more = state.rows.length < state.total ? `<div class="cw-tool-more"><button type="button" class="cw-btn" data-tool-more${state.busy ? " disabled" : ""}>${icon("expand_more")}<span>${TH(state.busy ? "common.status.loading" : "tracker.overview.showMore")}</span></button></div>` : "";
    const count = filtered && !state.busy ? `<p class="cw-tool-meta" role="status">${TH("tracker.changes.matchCount", { shown: num(state.total), total: num(state.all) })}</p>` : "";
    const sub = state.all ? T("tracker.changes.countDays", { changes: T("tracker.count.change", { count: state.all }) }) : T("tracker.changes.subtitle");
    const chips = KINDS.map(([id, glyph, label]) => chip(`data-tool-kind="${id}"`, state.kind === id, glyph || "apps", TH(label))).join("");
    const focused = document.activeElement?.matches?.("[data-tool-q]");
    paint(dialog, "changes", `<div class="cw-tool">${head("manage_history", TH("tracker.secondary.changes"), esc(sub))}<div class="cw-tool-body">
      <label class="cw-tool-search">${icon("search")}<input type="search" data-tool-q value="${esc(state.q)}" placeholder="${TH("tracker.changes.searchPlaceholder")}" aria-label="${TH("tracker.changes.search")}" autocomplete="off"></label>
      <div class="cw-tool-chips" role="group" aria-label="${TH("tracker.changes.kind")}">${chips}</div>
      ${note("info", TH("tracker.changes.groupHint"))}${count}${errorLine(state.error)}
      <div class="cw-tool-list">${list || empty}${more}</div>
    </div></div>`);
    if (focused) {
      const input = dialog.querySelector("[data-tool-q]");
      input?.focus();
      input?.setSelectionRange(input.value.length, input.value.length);
    }
  };

  const load = async (append = false) => {
    const seq = ++state.seq;
    state.busy = true;
    state.error = "";
    if (!append) { state.rows = []; state.total = 0; }
    render();
    try {
      const params = new URLSearchParams({ provider_instance: instance, offset: String(append ? state.rows.length : 0), limit: "40", kind: state.kind, q: state.q.trim() });
      const data = await request(`/api/tracker/changes?${params}`);
      if (seq !== state.seq) return;
      const rows = Array.isArray(data.changes) ? data.changes : [];
      state.rows = append ? state.rows.concat(rows) : rows;
      state.total = Number(data.total || 0);
      state.all = Number(data.all ?? data.total ?? 0);
    } catch (error) {
      if (seq === state.seq) state.error = error?.message || T("common.status.failed");
    } finally {
      if (seq === state.seq) { state.busy = false; render(); }
    }
  };

  const undo = async (batch) => {
    state.busy = true;
    render();
    try {
      await request("/api/tracker/undo", { provider_instance: instance, batch });
      toast?.(T("tracker.changes.undone"));
      await onChanged?.();
      await load(false);
    } catch (error) {
      state.busy = false;
      state.error = error?.message || T("common.status.failed");
      render();
    }
  };

  dialog.onchange = null;
  dialog.onsubmit = null;
  dialog.onclick = (event) => {
    const target = event.target;
    if (target.closest("[data-tool-close]")) return dialog.close();
    const kind = target.closest("[data-tool-kind]");
    if (kind) { state.kind = kind.dataset.toolKind; return void load(false); }
    if (target.closest("[data-tool-more]")) return void load(true);
    const undoButton = target.closest("[data-tool-undo]");
    if (undoButton && !undoButton.disabled) return void undo(undoButton.dataset.toolUndo);
  };
  if (dialog.cwToolToggle) dialog.removeEventListener("toggle", dialog.cwToolToggle, true);
  dialog.cwToolToggle = (event) => {
    const group = event.target.closest?.("[data-tool-group]");
    if (!group) return;
    if (group.open) state.open.add(group.dataset.toolGroup);
    else state.open.delete(group.dataset.toolGroup);
  };
  dialog.addEventListener("toggle", dialog.cwToolToggle, true);
  dialog.oninput = (event) => {
    if (!event.target.matches("[data-tool-q]")) return;
    state.q = event.target.value;
    clearTimeout(timer);
    timer = setTimeout(() => void load(false), 250);
  };
  openDialog(dialog);
  void load(false);
}

function importFrom(job) {
  return `${job.source_label || job.source || ""}${job.source_instance && job.source_instance !== "default" ? ` (${job.source_instance_label || job.source_instance})` : ""}`;
}

function importJobView(job) {
  const from = importFrom(job);
  if (job.state === "running") {
    const writing = job.phase === "writing" && job.total;
    const step = Number(job.feature_count) > 1 ? ` · ${T("tracker.import.listOf", { index: Number(job.feature_index) || 0, count: Number(job.feature_count) || 0 })}` : "";
    const text = job.cancel_requested ? T("tracker.import.stopping")
      : writing ? T("tracker.import.writing", { done: Number(job.done) || 0, total: Number(job.total) || 0, step })
      : job.phase === "reading" ? T("tracker.import.reading", { from, step })
      : T("tracker.import.starting");
    const pct = writing ? Math.min(100, Math.round(Number(job.progress || 0) * 100)) : 100;
    return `${status("downloading", TH("tracker.import.importingFrom", { from }), esc(text), meter(pct, !writing))}${note("info", TH("tracker.automation.closeHint"))}`;
  }
  const added = Number(job.added || 0);
  const records = T("tracker.count.record", { count: added });
  const extra = [Number(job.unresolved) ? T("tracker.import.unmatched", { count: Number(job.unresolved) }) : "", Number(job.errors) ? T("tracker.count.error", { count: Number(job.errors) }) : ""].filter(Boolean).join(" · ");
  if (job.state === "completed") {
    const text = added ? (extra ? T("tracker.import.addedExtra", { records, extra }) : T("tracker.import.added", { records })) : extra ? T("tracker.import.nothingNewExtra", { extra }) : T("tracker.import.nothingNew");
    return status("task_alt", esc(T("tracker.import.finished", { from })), esc(text));
  }
  if (job.state === "cancelled") return status("block", esc(T("tracker.import.stopped", { from })), esc(T("tracker.import.stoppedText", { records })));
  return status("error", esc(T("tracker.import.notFinished", { from })), esc(job.state === "interrupted" ? T("tracker.import.restarted") : T("tracker.import.errorText")));
}

export function openTrackerImport({ instance, onChanged, toast }) {
  const dialog = dialogShell();
  const current = claim(dialog);
  let poll = 0;
  const imp = { job: null, jobInstance: instance, loading: true, sources: [], instances: [], source: "", features: new Set(), target: instance, mergeTarget: instance, name: "", busy: false, canCreate: false, dropped: false, review: true, sending: false, error: "" };
  const pick = () => {
    const [id, inst] = String(imp.source || "").split("|");
    const row = imp.sources.find((entry) => entry.id === id);
    const instanceRow = row?.instances?.find((entry) => entry.id === inst);
    return { row, id, instance: inst, label: row ? `${row.label}${inst && inst !== "default" ? ` (${instanceRow?.label || inst})` : ""}` : "" };
  };
  const targets = () => {
    const chosen = pick();
    return imp.instances.filter((entry) => !(chosen.id === "CROSSWATCH" && chosen.instance === entry.id));
  };
  const setSource = (value) => {
    imp.source = value;
    imp.features = new Set(pick().row?.features || []);
    if (imp.target !== "new" && !targets().some((entry) => entry.id === imp.target)) imp.target = targets()[0]?.id || (imp.canCreate ? "new" : "");
  };
  const setMode = (value) => {
    if (value === "new" && imp.canCreate) {
      if (imp.target !== "new") imp.mergeTarget = imp.target;
      imp.target = "new";
    } else if (value === "merge") {
      imp.target = targets().find((entry) => entry.id === imp.mergeTarget)?.id || targets()[0]?.id || (imp.canCreate ? "new" : "");
    }
  };

  const render = () => {
    if (!current()) return;
    let body;
    let fileLink = "";
    if (imp.job) body = importJobView(imp.job);
    else if (imp.loading) body = blank("hourglass_empty", TH("tracker.import.loadingServices"));
    else if (!imp.sources.length) body = blank("cloud_off", TH("tracker.import.noServices"));
    else {
      const chosen = pick();
      const creating = imp.target === "new";
      const available = targets();
      const sources = imp.sources.flatMap((row) => (row.instances || []).map((entry) => {
        const value = `${row.id}|${entry.id}`;
        return `<option value="${esc(value)}"${value === imp.source ? " selected" : ""}>${esc(row.label)}${entry.id === "default" ? "" : ` · ${esc(entry.label)}`}</option>`;
      })).join("");
      const chips = Object.entries(FEATURES).filter(([id]) => chosen.row?.features?.includes(id)).map(([id, [glyph, label]]) => chip(`data-imp-feature="${esc(id)}"`, imp.features.has(id), glyph, TH(label))).join("");
      const into = available.map((entry) => `<option value="${esc(entry.id)}"${entry.id === imp.target ? " selected" : ""}>${esc(entry.label)}</option>`).join("");
      const returnTo = `${location.pathname}${location.search}${location.hash}`;
      fileLink = `/#import_export?target=${encodeURIComponent(creating ? instance : imp.target)}&returnTo=${encodeURIComponent(returnTo)}`;
      const dropped = chosen.row?.dropped && imp.features.has("history") ? `<label class="cw-tool-check"><input type="checkbox" data-imp="dropped"${imp.dropped ? " checked" : ""}><span>${TH("tracker.import.dropped")}</span></label>` : "";
      const how = `<select class="cw-tool-select" data-imp="mode" aria-label="${TH("tracker.import.how")}"><option value="merge"${creating ? "" : " selected"}${available.length ? "" : " disabled"}>${TH("tracker.import.merge")}</option>${imp.canCreate ? `<option value="new"${creating ? " selected" : ""}>${TH("tracker.import.new")}</option>` : ""}</select>`;
      const target = creating
        ? card("add_box", TH("tracker.import.newName"), `<input type="text" class="cw-tool-input" data-imp="name" value="${esc(imp.name)}" maxlength="24" placeholder="${TH("tracker.import.namePlaceholder", { name: chosen.row?.label || T("tracker.secondary.import") })}">`)
        : card("inventory_2", TH("tracker.instance.label"), `<select class="cw-tool-select" data-imp="target" aria-label="${TH("tracker.import.into")}">${into}</select>`);
      body = `${card("database", TH("tracker.log.from"), `<select class="cw-tool-select" data-imp="source" aria-label="${TH("tracker.import.from")}">${sources}</select>`)}
        ${card("layers", TH("tracker.import.what"), `<div class="cw-tool-chips" role="group" aria-label="${TH("tracker.import.what")}">${chips}</div>${dropped}`, true)}
        ${card("account_tree", TH("tracker.import.how"), how)}
        ${target}
        ${note("info", `${creating ? TH(imp.review ? "tracker.import.newReviewHint" : "tracker.import.newHint") : TH("tracker.import.mergeHint")} ${TH("tracker.ui.nothingWritten", { name: chosen.label })}`)}
        ${!creating && !available.length ? note("warning", TH("tracker.import.noTargets")) : ""}
        <label class="cw-tool-check is-block"><input type="checkbox" data-imp="review"${imp.review ? " checked" : ""}><span><strong>${TH("tracker.import.review")}</strong><small>${TH(imp.review ? "tracker.import.reviewHint" : "tracker.import.backgroundHint")}</small></span></label>
        ${imp.busy ? errorLine(T("tracker.import.syncRunning")) : ""}`;
    }
    const ready = !imp.job && !imp.loading && imp.sources.length && imp.features.size && !imp.busy && imp.target && !imp.sending;
    const running = imp.job?.state === "running";
    const start = !imp.job && imp.sources.length && fileLink ? `<span class="cw-tool-foot-note">${TH("tracker.import.haveFile")} <a href="${esc(fileLink)}">${TH("tracker.import.importFile")}</a></span>` : "";
    const end = `${running ? `<button type="button" class="cw-btn" data-imp-stop${imp.job.cancel_requested ? " disabled" : ""}>${icon("stop_circle")}<span>${TH("tracker.import.stop")}</span></button>` : ""}<button type="button" class="cw-btn" data-tool-close>${TH(imp.job ? "common.actions.close" : "common.actions.cancel")}</button>${imp.sources.length && !imp.job ? `<button type="submit" class="cw-btn primary"${ready ? "" : " disabled"}>${icon(imp.review ? "fact_check" : "download")}<span>${TH(imp.review ? "tracker.ui.reviewImport" : "tracker.ui.startImport")}</span></button>` : ""}`;
    paint(dialog, "import", `<form class="cw-tool" novalidate>${head("download", TH("tracker.secondary.import"), TH("tracker.import.subtitle"))}<div class="cw-tool-body">${body}${errorLine(imp.error)}</div>${foot(start, end)}</form>`);
  };

  const watch = () => {
    clearTimeout(poll);
    if (imp.job?.state !== "running") return;
    poll = setTimeout(async () => {
      if (!dialog.open || !current()) return;
      try {
        const data = await request(`/api/tracker/import?${new URLSearchParams({ provider_instance: imp.jobInstance })}`);
        imp.job = data.job || null;
      } catch {}
      render();
      if (imp.job?.state === "running") return watch();
      await onChanged?.();
    }, 2000);
  };

  const stop = async () => {
    try {
      await request("/api/tracker/import/cancel", { provider_instance: imp.jobInstance });
      if (imp.job) imp.job.cancel_requested = true;
    } catch (error) {
      imp.error = error?.message || T("common.status.failed");
    }
    render();
    watch();
  };

  const start = async () => {
    const chosen = pick();
    if (imp.sending || imp.busy || !chosen.row || !imp.features.size) return;
    imp.sending = true;
    imp.error = "";
    render();
    try {
      let target = imp.target;
      if (target === "new" && !imp.review) {
        const label = imp.name.trim() || T("tracker.import.namePlaceholder", { name: chosen.row.label });
        const made = await request("/api/provider-instances/CROSSWATCH/next", { label, template: { connected: true } });
        target = made.id;
      }
      const dropped = !!(chosen.row.dropped && imp.features.has("history") && imp.dropped);
      const data = await request(imp.review ? "/api/tracker/import/preview" : "/api/tracker/import", {
        source: chosen.id, source_instance: chosen.instance, provider_instance: target, features: [...imp.features], dropped,
        ...(target === "new" ? { name: imp.name.trim() || T("tracker.import.namePlaceholder", { name: chosen.row.label }) } : {}),
      });
      if (imp.review && data.session?.id) {
        dialog.close();
        location.href = `/#interactive_sync?session=${encodeURIComponent(data.session.id)}`;
        return;
      }
      toast?.(T("tracker.import.started", { from: chosen.label }));
      imp.sending = false;
      imp.jobInstance = target;
      imp.job = data.job?.state ? data.job : { state: "running", source_label: chosen.row.label };
      render();
      watch();
      await onChanged?.();
    } catch (error) {
      imp.sending = false;
      imp.error = error?.message || T("common.status.failed");
      if (error?.message === T("tracker.errors.syncRunning")) imp.busy = true;
      render();
    }
  };

  dialog.onclick = (event) => {
    if (event.target.closest("[data-tool-close]")) return dialog.close();
    const stopButton = event.target.closest("[data-imp-stop]");
    if (stopButton && !stopButton.disabled) return void stop();
    const feature = event.target.closest("[data-imp-feature]");
    if (!feature) return;
    const id = feature.dataset.impFeature;
    if (imp.features.has(id)) imp.features.delete(id);
    else imp.features.add(id);
    render();
  };
  dialog.oninput = (event) => {
    if (event.target.matches('[data-imp="name"]')) imp.name = event.target.value;
  };
  dialog.onchange = (event) => {
    const field = event.target.dataset?.imp;
    if (field === "source") setSource(event.target.value);
    else if (field === "mode") setMode(event.target.value);
    else if (field === "target") imp.target = event.target.value;
    else if (field === "dropped") imp.dropped = event.target.checked;
    else if (field === "review") imp.review = event.target.checked;
    else return;
    render();
  };
  dialog.onsubmit = (event) => {
    event.preventDefault();
    void start();
  };
  if (dialog.cwToolToggle) dialog.removeEventListener("toggle", dialog.cwToolToggle, true);
  render();
  openDialog(dialog);
  request(`/api/tracker/import?${new URLSearchParams({ provider_instance: instance })}`).then((data) => {
    if (!current() || data.job?.state !== "running") return;
    imp.job = data.job;
    render();
    watch();
  }).catch(() => {});
  request("/api/tracker/import/sources").then((data) => {
    imp.sources = Array.isArray(data.sources) ? data.sources : [];
    imp.instances = Array.isArray(data.instances) ? data.instances : [];
    imp.busy = !!data.busy;
    imp.canCreate = data.can_create !== false;
    const first = imp.sources.find((row) => row.id !== "CROSSWATCH") || imp.sources[0];
    if (first) setSource(`${first.id}|${first.instances[0].id}`);
  }).catch((error) => {
    imp.error = error?.message || T("common.status.failed");
  }).finally(() => {
    imp.loading = false;
    render();
  });
}

const HEALTH = [["attention", "report", "tracker.health.needAttention"], ["unchecked", "help", "tracker.health.notChecked"], ["ok", "verified", "tracker.health.matchTmdb"]];
const CHECK_FEATURES = ["history", "watchlist", "ratings", "progress", "collection"];

function checkInfo(record) {
  const c = record?.check;
  if (!c) return { icon: "help", title: T("tracker.check.notCheckedYet"), text: "", tmdb: false };
  const name = c.title ? `"${c.title}"${c.year ? ` (${c.year})` : ""}` : T("tracker.check.thisTitle");
  const what = T(c.kind === "movie" ? "tracker.check.whatMovie" : "tracker.check.whatShow");
  const pad = (value) => String(value).padStart(2, "0");
  const spot = c.episode != null ? `S${pad(c.season)} · E${pad(c.episode)}` : c.season != null ? T("tracker.check.seasonSpot", { n: String(c.season) }) : T("tracker.check.thisEpisode");
  const info = {
    no_tmdb: ["link_off", "noMatchTitle", "noMatchText", {}],
    not_found: ["search_off", "notFoundTitle", "notFoundText", { what, id: String(c.tmdb) }],
    mismatch: ["compare_arrows", "mismatchTitle", "mismatchText", { what, id: String(c.tmdb), title: name }, true],
    incomplete: ["edit_note", "incompleteTitle", "incompleteText", { title: name }, true],
    episode_missing: ["playlist_remove", "episodeMissingTitle", "episodeMissingText", { spot }],
    episode_unverified: ["help", "unverifiedTitle", "unverifiedText", {}],
  }[c.code];
  if (!info) return { icon: "verified", title: T(c.code === "ok" ? "tracker.check.matches" : "tracker.check.notCheckedType"), text: "", tmdb: false };
  return { icon: info[0], title: T(`tracker.check.${info[1]}`), text: T(`tracker.check.${info[2]}`, info[3]), tmdb: !!info[4] && !!(c.title || c.year) };
}

export function openTrackerCleanup({ instance, onChanged, toast, fixMatch }) {
  const dialog = dialogShell();
  const current = claim(dialog);
  const state = { feature: "history", health: "attention", counts: {}, job: null, tmdbKey: true, rows: [], total: 0, busy: false, loading: true, error: "", seq: 0 };
  let poll = 0;

  const recordRow = (record) => {
    const info = checkInfo(record);
    const fix = fixMatch && state.feature !== "progress" ? `<button type="button" class="cw-btn" data-clean-fix="${esc(record.key)}"${state.busy ? " disabled" : ""}>${icon("compare_arrows")}<span>${TH("tracker.detail.fixMatch")}</span></button>` : "";
    const tmdb = info.tmdb ? `<button type="button" class="cw-btn" data-clean-tmdb="${esc(record.key)}"${state.busy ? " disabled" : ""}>${icon("auto_fix_high")}<span>${TH("tracker.detail.useTmdbTitle")}</span></button>` : "";
    return `<li class="cw-tool-row"><span class="cw-tool-row-icon is-warn">${icon(info.icon)}</span><span class="cw-tool-row-copy"><span class="cw-tool-row-title">${esc(rowName(record))}</span><small>${esc(info.title)}</small>${info.text ? `<small class="cw-tool-row-why">${esc(info.text)}</small>` : ""}</span>${fix || tmdb ? `<span class="cw-tool-row-actions">${fix}${tmdb}</span>` : ""}</li>`;
  };

  const render = () => {
    if (!current()) return;
    const job = state.job;
    const running = job?.state === "running";
    const counts = state.counts[state.feature] || {};
    const features = CHECK_FEATURES.map((id) => `<option value="${id}"${id === state.feature ? " selected" : ""}>${TH(FEATURES[id][1])}</option>`).join("");
    const chips = HEALTH.map(([id, glyph, label]) => chip(`data-clean-health="${id}"`, state.health === id, glyph, TH(label), num(counts[id]))).join("");
    let top;
    if (running) {
      const pct = job.total ? Math.round((Number(job.done || 0) / job.total) * 100) : 0;
      top = `<div class="cw-tool-toolbar">${status("autorenew", TH("tracker.health.checking"), TH("tracker.health.progress", { done: num(job.done), records: T("tracker.count.record", { count: Number(job.total) || 0 }) }), meter(pct))}<button type="button" class="cw-btn" data-clean-cancel>${icon("stop_circle")}<span>${TH("tracker.import.stop")}</span></button></div>`;
    } else {
      const when = job?.finished_at ? dayLabel(job.finished_at * 1000) : T("tracker.tools.never");
      const why = job?.state === "interrupted" ? T("tracker.health.restarted") : job?.state === "failed" ? T("tracker.health.stopped") : "";
      top = `<div class="cw-tool-toolbar"><span class="cw-tool-pill">${icon("event")}<span>${TH("tracker.tools.lastCheck")}</span><strong>${esc(when)}</strong></span><button type="button" class="cw-btn primary" data-clean-check${state.tmdbKey && !state.busy ? "" : " disabled"}>${icon("health_and_safety")}<span>${TH("tracker.health.checkAll")}</span></button></div>${why ? note("warning", esc(why)) : ""}${state.tmdbKey ? "" : note("key", TH("tracker.ui.addTmdbKey"))}`;
    }
    const unchecked = Number(counts.unchecked) || 0;
    const empty = state.loading ? blank("hourglass_empty", TH("common.status.loading"))
      : state.health === "attention" ? blank("verified_user", TH("tracker.empty.nothingAttention", { feature: T(FEATURES[state.feature][1]).toLowerCase() }), TH(unchecked ? "tracker.tools.unchecked" : "tracker.tools.allMatch", { count: unchecked }))
      : blank("search_off", TH("tracker.empty.noRecordsFilter"));
    const list = state.rows.length ? `<ul class="cw-tool-rows is-boxed">${state.rows.map(recordRow).join("")}</ul>` : "";
    const more = state.rows.length < state.total ? `<div class="cw-tool-more"><button type="button" class="cw-btn" data-clean-more${state.loading ? " disabled" : ""}>${icon("expand_more")}<span>${TH(state.loading ? "common.status.loading" : "tracker.overview.showMore")}</span></button></div>` : "";
    paint(dialog, "health", `<div class="cw-tool">${head("health_and_safety", TH("tracker.health.title"), TH("tracker.health.note"))}<div class="cw-tool-body">
      ${top}
      <select class="cw-tool-select" data-clean-feature aria-label="${TH("tracker.filters.cleanList")}">${features}</select>
      <div class="cw-tool-chips" role="group" aria-label="${TH("tracker.health.title")}">${chips}</div>
      ${errorLine(state.error)}
      <div class="cw-tool-list">${list || empty}${more}</div>
    </div></div>`);
  };

  const loadSummary = async () => {
    const data = await request(`/api/tracker/summary?${new URLSearchParams({ provider_instance: instance })}`);
    state.counts = data.health || {};
    state.job = data.check || null;
    state.tmdbKey = data.tmdb_key !== false;
  };

  const load = async (append = false, keep = false) => {
    const seq = ++state.seq;
    state.loading = true;
    state.error = "";
    const shown = state.rows.length;
    if (!append && !keep) { state.rows = []; state.total = 0; }
    render();
    try {
      const limit = keep && !append ? Math.min(200, Math.max(40, shown)) : 40;
      const params = new URLSearchParams({ feature: state.feature, provider_instance: instance, health: state.health, sort: "title", offset: String(append ? state.rows.length : 0), limit: String(limit) });
      const data = await request(`/api/tracker/items?${params}`);
      if (seq !== state.seq) return;
      const rows = Array.isArray(data.items) ? data.items : [];
      state.rows = append ? state.rows.concat(rows) : rows;
      state.total = Number(data.total || 0);
    } catch (error) {
      if (seq === state.seq) state.error = error?.message || T("common.status.failed");
    } finally {
      if (seq === state.seq) { state.loading = false; render(); }
    }
  };

  const reload = async () => {
    try { await loadSummary(); } catch {}
    await load(false, true);
  };

  const watch = () => {
    clearTimeout(poll);
    if (state.job?.state !== "running") return;
    poll = setTimeout(async () => {
      if (!dialog.open || !current()) return;
      try {
        const data = await request(`/api/tracker/check?${new URLSearchParams({ provider_instance: instance })}`);
        state.job = data.job || null;
      } catch {}
      if (state.job?.state === "running") { render(); watch(); return; }
      await reload();
      await onChanged?.();
    }, 2000);
  };

  const act = async (work) => {
    state.busy = true;
    state.error = "";
    render();
    try {
      await work();
    } catch (error) {
      state.error = error?.message || T("common.status.failed");
    } finally {
      state.busy = false;
      render();
    }
  };

  const useTmdb = (record) => act(async () => {
    const c = record.check || {};
    const changes = {};
    if (c.title) changes.title = c.title;
    if (c.year) changes.year = c.year;
    await request("/api/tracker/edit", { feature: state.feature, provider_instance: instance, key: record.key, changes });
    toast?.(T("tracker.map.tookTitle", { title: rowName(record) }));
    await onChanged?.();
    await reload();
  });

  dialog.onchange = (event) => {
    if (!event.target.matches("[data-clean-feature]")) return;
    state.feature = event.target.value;
    void load(false);
  };
  dialog.oninput = null;
  dialog.onsubmit = null;
  dialog.onclick = (event) => {
    const target = event.target;
    if (target.closest("[data-tool-close]")) return dialog.close();
    const health = target.closest("[data-clean-health]");
    if (health) { state.health = health.dataset.cleanHealth; return void load(false); }
    if (target.closest("[data-clean-more]")) return void load(true);
    const record = (attr) => {
      const button = target.closest(`[${attr}]`);
      return button && !button.disabled ? state.rows.find((row) => row.key === button.getAttribute(attr)) : null;
    };
    const fix = record("data-clean-fix");
    if (fix) return void fixMatch(state.feature, fix, reload);
    const tmdb = record("data-clean-tmdb");
    if (tmdb) return void useTmdb(tmdb);
    if (target.closest("[data-clean-check]")) return void act(async () => {
      const data = await request("/api/tracker/check", { provider_instance: instance });
      state.job = data.job || null;
      watch();
    });
    if (target.closest("[data-clean-cancel]")) return void act(async () => {
      await request("/api/tracker/check/cancel", { provider_instance: instance });
    });
  };
  if (dialog.cwToolToggle) dialog.removeEventListener("toggle", dialog.cwToolToggle, true);
  render();
  openDialog(dialog);
  loadSummary().then(watch).catch((error) => { state.error = error?.message || T("common.status.failed"); }).finally(() => void load(false));
}

function idText(record) {
  const ids = record?.ids && typeof record.ids === "object" ? record.ids : {};
  return Object.entries(ids).filter(([, value]) => value != null && value !== "" && typeof value !== "object").map(([name, value]) => `${name} ${value}`).join(" · ");
}

export function openTrackerDuplicates({ instance, onChanged, toast }) {
  const dialog = dialogShell();
  const current = claim(dialog);
  const state = { groups: [], total: 0, removable: 0, hours: 0, loading: true, busy: false, confirm: false, batch: "", error: "", seq: 0 };

  const render = () => {
    if (!current()) return;
    const when = (value) => {
      const date = new Date(value);
      return Number.isNaN(date.getTime()) ? "" : clock(date, { year: "numeric", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit" });
    };
    const list = state.groups.map((records, index) => `<section class="cw-tool-day is-dupe">
      <header><span class="cw-tool-row-copy"><span class="cw-tool-row-title">${esc(rowName(records[0]))}</span><small>${icon("schedule")}${esc(when(records[0].date))} · ${esc(T("tracker.count.record", { count: records.length }))}</small></span><button type="button" class="cw-btn" data-dupe-keep="${index}"${state.busy ? " disabled" : ""}>${icon("delete_sweep")}<span>${TH("tracker.tools.keepOne")}</span></button></header>
      <ul class="cw-tool-ids">${records.map((record, at) => `<li>${icon(at ? "content_copy" : "check_circle")}<span>${esc([when(record.date), at ? "" : T("tracker.tools.kept"), idText(record) || record.key].filter(Boolean).join(" · "))}</span></li>`).join("")}</ul>
    </section>`).join("");
    const empty = blank(state.loading ? "hourglass_empty" : "task_alt", TH(state.loading ? "common.status.loading" : "tracker.tools.noDuplicates"));
    const more = state.groups.length < state.total ? `<div class="cw-tool-more"><button type="button" class="cw-btn" data-dupe-more${state.loading ? " disabled" : ""}>${icon("expand_more")}<span>${TH(state.loading ? "common.status.loading" : "tracker.overview.showMore")}</span></button></div>` : "";
    const hint = state.hours ? TH("tracker.tools.duplicatesWindowHint", { count: state.hours }) : TH("tracker.filters.duplicatesHint");
    const undo = state.batch ? note("undo", `${TH("tracker.tools.removedDuplicates", { count: state.lastCount })} <button type="button" class="cw-btn" data-dupe-undo${state.busy ? " disabled" : ""}>${TH("tracker.changes.undo")}</button>`) : "";
    const bulk = !state.removable ? "" : state.confirm
      ? foot(esc(T("tracker.tools.keepAllConfirm", { count: state.removable })), `<button type="button" class="cw-btn" data-dupe-cancel${state.busy ? " disabled" : ""}>${TH("common.actions.cancel")}</button><button type="button" class="cw-btn primary" data-dupe-all-confirm${state.busy ? " disabled" : ""}>${icon("delete_sweep")}<span>${TH("tracker.tools.removeDuplicates")}</span></button>`)
      : foot(esc(T("tracker.tools.duplicatesFound", { count: state.removable })), `<button type="button" class="cw-btn primary" data-dupe-all${state.busy || state.loading ? " disabled" : ""}>${icon("delete_sweep")}<span>${TH("tracker.tools.keepAll")}</span></button>`);
    paint(dialog, "duplicates", `<div class="cw-tool">${head("content_copy", TH("tracker.tools.duplicates"), hint)}<div class="cw-tool-body">
      ${undo}${errorLine(state.error)}
      <div class="cw-tool-list">${list || (state.groups.length < state.total ? "" : empty)}${more}</div>
    </div>${bulk}</div>`);
  };

  const load = async (append = false) => {
    const seq = ++state.seq;
    state.loading = true;
    state.confirm = false;
    state.error = "";
    if (!append) { state.groups = []; state.total = 0; state.removable = 0; }
    render();
    try {
      const params = new URLSearchParams({ provider_instance: instance, offset: String(append ? state.groups.length : 0), limit: "50" });
      const data = await request(`/api/tracker/duplicates?${params}`);
      if (seq !== state.seq) return;
      const groups = Array.isArray(data.groups) ? data.groups : [];
      state.groups = append ? state.groups.concat(groups) : groups;
      state.total = Number(data.total || 0);
      state.removable = Number(data.removable || 0);
      state.hours = Number(data.window_hours || 0);
    } catch (error) {
      if (seq === state.seq) state.error = error?.message || T("common.status.failed");
    } finally {
      if (seq === state.seq) { state.loading = false; render(); }
    }
  };

  const act = async (run) => {
    let failure = "";
    state.busy = true;
    state.error = "";
    render();
    try {
      await run();
      await onChanged?.();
    } catch (error) {
      failure = error?.message || T("common.status.failed");
    } finally {
      state.busy = false;
    }
    await load(false);
    if (failure) { state.error = failure; render(); }
  };

  const remove = (url, body) => act(async () => {
    const data = await request(url, body);
    state.batch = String(data.batch || "");
    state.lastCount = Number(data.count || 0);
    toast?.(T("tracker.tools.removedDuplicates", { count: state.lastCount }));
  });

  dialog.onchange = null;
  dialog.oninput = null;
  dialog.onsubmit = null;
  dialog.onclick = (event) => {
    const target = event.target;
    if (target.closest("[data-tool-close]")) return dialog.close();
    if (state.busy) return;
    if (target.closest("[data-dupe-more]")) return void load(true);
    if (target.closest("[data-dupe-all]")) { state.confirm = true; return render(); }
    if (target.closest("[data-dupe-cancel]")) { state.confirm = false; return render(); }
    if (target.closest("[data-dupe-all-confirm]")) return void remove("/api/tracker/duplicates/resolve", { provider_instance: instance, expected: state.removable });
    if (target.closest("[data-dupe-undo]")) {
      const batch = state.batch;
      return void act(async () => {
        await request("/api/tracker/undo", { provider_instance: instance, batch });
        state.batch = "";
        toast?.(T("tracker.changes.undone"));
      });
    }
    const keep = target.closest("[data-dupe-keep]");
    const records = keep && !keep.disabled ? state.groups[Number(keep.dataset.dupeKeep)] : null;
    if (records) void remove("/api/tracker/delete", { feature: "history", provider_instance: instance, keys: records.slice(1).map((record) => record.key) });
  };
  if (dialog.cwToolToggle) dialog.removeEventListener("toggle", dialog.cwToolToggle, true);
  render();
  openDialog(dialog);
  void load(false);
}

export function openTrackerAutomation({ instance, onChanged }) {
  const dialog = dialogShell();
  const current = claim(dialog);
  const state = { review: null, busy: false, error: "" };
  let poll = 0;
  const active = () => ["scanning", "processing"].includes(state.review?.state);

  const render = () => {
    if (!current()) return;
    const job = state.review || { state: "idle" };
    const running = active();
    const message = job.state === "scanning" ? T("tracker.automation.scanning", { count: Number(job.scanned || 0) })
      : job.state === "processing" ? T("tracker.automation.processing", { done: Number(job.processed || 0), total: Number(job.titles || 0) })
      : job.state === "complete" ? T("tracker.automation.complete", { count: Number(job.processed || 0) })
      : job.state === "cancelled" ? T("tracker.automation.cancelled", { count: Number(job.processed || 0) }) : T("tracker.automation.idleHint");
    const heading = running ? T("tracker.automation.updating") : job.state === "complete" ? T("tracker.automation.done") : T("tracker.automation.update");
    const pct = job.titles ? Math.min(100, Math.round((Number(job.processed || 0) / Number(job.titles)) * 100)) : 100;
    const bar = running || job.state === "complete" ? meter(pct, !job.titles) : "";
    const loading = !state.review && !state.error;
    const action = running
      ? `<button type="button" class="cw-btn" data-auto-stop${state.busy ? " disabled" : ""}>${icon("stop_circle")}<span>${TH("tracker.automation.stop")}</span></button>`
      : `<button type="button" class="cw-btn primary" data-auto-start${state.busy || loading ? " disabled" : ""}>${icon("autorenew")}<span>${TH(job.state === "complete" || job.state === "cancelled" ? "tracker.automation.again" : "tracker.automation.start")}</span></button>`;
    const glyph = running ? "autorenew" : job.state === "complete" ? "task_alt" : job.state === "cancelled" ? "block" : "info";
    paint(dialog, "automation", `<div class="cw-tool">${head("autorenew", TH("tracker.automation.title"), TH("tracker.automation.update"))}<div class="cw-tool-body">
      ${note("format_list_bulleted", TH(running ? "tracker.automation.closeHint" : "tracker.automation.explain"))}
      ${status(glyph, esc(heading), esc(loading ? T("common.status.loading") : message), bar)}
      ${job.state === "complete" ? note("undo", TH("tracker.automation.saved")) : ""}
      ${errorLine(state.error)}
    </div>${foot("", `<button type="button" class="cw-btn" data-tool-close>${TH("common.actions.close")}</button>${action}`)}</div>`);
  };

  const load = async () => {
    clearTimeout(poll);
    if (!dialog.open || !current()) return;
    const was = active();
    try {
      const data = await request(`/api/tracker/automatic-status/review?${new URLSearchParams({ provider_instance: instance })}`);
      state.review = data.review || { state: "idle" };
      state.error = "";
    } catch (error) {
      state.error = error?.message || T("common.status.failed");
    }
    render();
    if (active()) poll = setTimeout(load, 5000);
    else if (was) await onChanged?.();
  };

  const act = async (action) => {
    if (state.busy) return;
    clearTimeout(poll);
    state.busy = true;
    state.error = "";
    render();
    try {
      const data = await request("/api/tracker/automatic-status", { provider_instance: instance, action });
      state.review = data.review || state.review;
    } catch (error) {
      state.error = error?.message || T("common.status.failed");
    }
    state.busy = false;
    render();
    if (active()) poll = setTimeout(load, 5000);
  };

  dialog.onchange = null;
  dialog.oninput = null;
  dialog.onsubmit = null;
  dialog.onclick = (event) => {
    const target = event.target;
    if (target.closest("[data-tool-close]")) return dialog.close();
    const button = target.closest("[data-auto-start],[data-auto-stop]");
    if (button && !button.disabled) void act(button.hasAttribute("data-auto-stop") ? "review-cancel" : "review-start");
  };
  if (dialog.cwToolToggle) dialog.removeEventListener("toggle", dialog.cwToolToggle, true);
  render();
  openDialog(dialog);
  void load();
}

const FIELD_TYPES = ["text", "number", "date", "bool", "choice"];

export function openTrackerFields({ instance, fields, toast, onSaved }) {
  const dialog = dialogShell();
  const current = claim(dialog);
  const state = { defs: (fields || []).map((field) => ({ ...field, choicesText: (field.choices || []).join(", ") })), busy: false, error: "" };

  const render = () => {
    if (!current()) return;
    const rows = state.defs.map((field, index) => `<div class="cw-tool-card is-def">
      <span class="cw-tool-card-icon">${icon(field.type === "choice" ? "list" : field.type === "bool" ? "toggle_on" : field.type === "date" ? "event" : field.type === "number" ? "tag" : "short_text")}</span>
      <div class="cw-tool-def">
        <label class="cw-tool-field"><span>${TH("tracker.fields.name")}</span><input type="text" class="cw-tool-input" data-def="${index}:name" value="${esc(field.name || "")}" maxlength="40"></label>
        <label class="cw-tool-field"><span>${TH("tracker.filters.type")}</span><select class="cw-tool-select" data-def="${index}:type">${FIELD_TYPES.map((type) => `<option value="${type}"${type === field.type ? " selected" : ""}>${TH(`tracker.fieldTypes.${type}`)}</option>`).join("")}</select></label>
        ${field.type === "choice" ? `<label class="cw-tool-field is-wide"><span>${TH("tracker.fields.choices")}</span><input type="text" class="cw-tool-input" data-def="${index}:choicesText" value="${esc(field.choicesText || "")}"></label>` : ""}
      </div>
      <button type="button" class="cw-tool-close" data-def-remove="${index}" title="${TH("tracker.fields.remove")}" aria-label="${TH("tracker.fields.remove")}">${icon("delete")}</button>
    </div>`).join("");
    paint(dialog, "fields", `<form class="cw-tool" novalidate>${head("tune", TH("tracker.fields.yourFields"), TH("tracker.fields.subtitle"))}<div class="cw-tool-body">
      ${rows || blank("tune", TH("tracker.fields.none"))}
      ${state.defs.length < 20 ? `<div class="cw-tool-more is-start"><button type="button" class="cw-btn" data-def-add>${icon("add")}<span>${TH("tracker.fields.add")}</span></button></div>` : ""}
      ${note("warning", TH("tracker.fields.warning"))}
      ${errorLine(state.error)}
    </div>${foot("", `<button type="button" class="cw-btn" data-tool-close>${TH("common.actions.cancel")}</button><button type="submit" class="cw-btn primary"${state.busy ? " disabled" : ""}>${icon("save")}<span>${TH("tracker.fields.save")}</span></button>`)}</form>`);
  };

  const save = async () => {
    if (state.busy) return;
    state.busy = true;
    state.error = "";
    render();
    try {
      const payload = state.defs.map((field) => ({ id: field.id || "", name: field.name, type: field.type, ...(field.type === "choice" ? { choices: String(field.choicesText || "").split(",").map((choice) => choice.trim()).filter(Boolean) } : {}) }));
      const data = await request("/api/tracker/note-fields", { provider_instance: instance, fields: payload });
      toast?.(T("tracker.fields.saved"));
      dialog.close();
      await onSaved?.(Array.isArray(data.fields) ? data.fields : []);
    } catch (error) {
      state.busy = false;
      state.error = error?.message || T("common.status.failed");
      render();
    }
  };

  dialog.oninput = (event) => {
    const [index, name] = String(event.target.dataset?.def || "").split(":");
    if (name && state.defs[Number(index)] && name !== "type") state.defs[Number(index)][name] = event.target.value;
  };
  dialog.onchange = (event) => {
    const [index, name] = String(event.target.dataset?.def || "").split(":");
    if (name !== "type" || !state.defs[Number(index)]) return;
    state.defs[Number(index)].type = event.target.value;
    render();
  };
  dialog.onsubmit = (event) => {
    event.preventDefault();
    void save();
  };
  dialog.onclick = (event) => {
    const target = event.target;
    if (target.closest("[data-tool-close]")) return dialog.close();
    if (target.closest("[data-def-add]")) {
      state.defs.push({ id: "", name: "", type: "text", choicesText: "" });
      render();
      dialog.querySelector(`[data-def="${state.defs.length - 1}:name"]`)?.focus();
      return;
    }
    const remove = target.closest("[data-def-remove]");
    if (remove) {
      state.defs.splice(Number(remove.dataset.defRemove), 1);
      render();
    }
  };
  if (dialog.cwToolToggle) dialog.removeEventListener("toggle", dialog.cwToolToggle, true);
  render();
  openDialog(dialog);
}
