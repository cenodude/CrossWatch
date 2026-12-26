/* assets/js/bulk-download.js */
/* CrossWatch - Sends selected Watchlist titles to Radarr and Sonarr */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
const ANIME_IDS = ["mal", "anilist", "anidb", "kitsu"];
const GROUPS = [
  { id: "movie", media: "movie", use: "standard", icon: "movie", label: "common.media.movies" },
  { id: "anime_movie", media: "movie", use: "anime", icon: "movie", label: "connections.requests.uses.radarr.anime" },
  { id: "show", media: "show", use: "standard", icon: "tv", label: "common.media.shows" },
  { id: "anime", media: "show", use: "anime", icon: "animation", label: "common.media.anime" },
];
const APPS = { movie: "Radarr", show: "Sonarr" };
const POLL_MS = 700;
const MISSES = 20;
let active = null;

async function request(url, body) {
  const response = await fetch(url, body ? { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : { credentials: "same-origin", cache: "no-store" });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw Object.assign(new Error(String(data?.error || data?.detail || `HTTP ${response.status}`)), { status: response.status });
  return data;
}

function toTitle(entry) {
  const ids = entry?.ids || {};
  const type = String(entry?.type || "").toLowerCase();
  const media = type === "movie" ? "movie" : "show";
  const tmdb = type === "anime" ? 0 : Number(ids.tmdb) || 0;
  const tvdb = media === "show" ? Number(ids.tvdb) || 0 : 0;
  return { media_type: media, tmdb, tvdb, title: String(entry?.title || ""), year: Number(entry?.year) || 0, anime: type === "anime" || ANIME_IDS.some((key) => ids[key]) };
}

function dialogShell() {
  let dialog = document.getElementById("cw-bulk-download-dialog");
  if (!dialog) {
    dialog = document.createElement("dialog");
    dialog.id = "cw-bulk-download-dialog";
    dialog.className = "cw-hub-tool-dialog cw-dl-dialog";
    dialog.setAttribute("aria-labelledby", "cw-bulk-download-title");
    document.body.append(dialog);
  }
  return dialog;
}

const head = (title, sub) => `<header class="cw-tool-head"><span class="cw-tool-icon">${icon("download")}</span><span class="cw-tool-titles"><h2 id="cw-bulk-download-title" tabindex="-1">${title}</h2>${sub ? `<p>${sub}</p>` : ""}</span><button type="button" class="cw-tool-close" data-dl-close aria-label="${TH("common.actions.close")}" title="${TH("common.actions.close")}">${icon("close")}</button></header>`;
const note = (glyph, text) => `<p class="cw-tool-note">${icon(glyph)}<span>${esc(text)}</span></p>`;
const serverId = (row) => `${String(row.kind || row.provider || "").toUpperCase()}:${row.instance || "default"}`;
const logo = (kind) => `<img class="cw-dl-logo" src="/assets/img/${esc(String(kind).toUpperCase())}.svg" alt="" aria-hidden="true">`;

export function openBulkDownload({ entries = [], onDone = () => {} } = {}) {
  const dialog = dialogShell();
  const resumed = !!active;
  const run = active || { job: null, count: 0, names: {}, onDone, stopping: false, result: null, error: "" };
  const state = { loading: !resumed, servers: [], groups: [], skipped: 0, starting: false, error: "" };
  dialog.cwRun = run;
  const shown = () => dialog.cwRun === run && dialog.open;

  const targets = (group) => state.servers.filter((row) => row.media_type === group.media);
  const ready = (group) => group.titles.length && group.selected.size;
  const count = () => state.groups.reduce((sum, group) => sum + (ready(group) ? group.titles.length : 0), 0);

  function arrange() {
    const titles = entries.map(toTitle);
    const usable = titles.filter((title) => title.tmdb || title.tvdb);
    state.skipped = titles.length - usable.length;
    const animeServer = (media) => state.servers.some((row) => row.media_type === media && row.uses?.includes("anime") && !row.setup_needed);
    const split = { movie: animeServer("movie"), show: animeServer("show") };
    state.groups = GROUPS.map((group) => {
      const own = usable.filter((title) => title.media_type === group.media && (group.use === "anime") === (split[group.media] && title.anime));
      const open = targets(group).filter((row) => !row.setup_needed);
      const first = open.filter((row) => row.uses?.includes(group.use));
      return { ...group, titles: own, selected: new Set((first.length ? first : open.slice(0, 1)).map(serverId)) };
    }).filter((group) => group.titles.length);
  }

  function chooseHtml() {
    if (state.loading) return `<p class="cw-tool-meta" role="status">${TH("common.status.loading")}</p>`;
    const cards = state.groups.map((group) => {
      const rows = targets(group);
      const chips = rows.map((row) => {
        const id = serverId(row), on = group.selected.has(id);
        return `<button type="button" class="cw-tool-chip${on ? " active" : ""}" data-dl-group="${group.id}" data-dl-server="${esc(id)}" aria-pressed="${on}"${row.setup_needed ? " disabled" : ""}>${logo(row.kind)}<span>${esc(row.label)}</span>${row.setup_needed ? `<small>${TH("library.downloads.setupNeeded")}</small>` : ""}</button>`;
      }).join("");
      return `<div class="cw-tool-card"><span class="cw-tool-card-icon">${icon(group.icon)}</span><div class="cw-tool-card-main"><span class="cw-tool-card-label">${TH(group.label)}<small class="cw-tool-meta">${TH("profile.nouns.title", { count: group.titles.length })}</small></span><div class="cw-tool-card-control">${chips ? `<div class="cw-tool-chips" role="group" aria-label="${TH(group.label)}">${chips}</div>` : `<span class="cw-tool-meta">${TH("library.downloads.bulk.noServer", { name: APPS[group.media] })}</span>`}</div></div></div>`;
    }).join("");
    return `${cards}${state.skipped ? note("info", T("library.downloads.bulk.skipped", { count: state.skipped })) : ""}`;
  }

  const nameOf = (row) => run.names[serverId(row)] || row.label || row.provider;
  const status = (row, line, extra = "") => `<div class="cw-tool-status"><span class="cw-tool-card-icon">${logo(row.provider)}</span><div class="cw-tool-status-copy"><strong>${esc(nameOf(row))}</strong><span>${esc(line)}</span>${extra}</div></div>`;

  function progressHtml() {
    const rows = (run.job.accounts || []).map((row) => {
      const total = Number(row.total) || 0, done = Math.min(Number(row.done) || 0, total);
      const finished = ["done", "issues", "failed"].includes(row.state);
      const line = finished ? T("library.quickAdd.job.done") : row.state === "running" && total ? T("library.quickAdd.job.sent", { done, total }) : T("library.quickAdd.job.waiting");
      return status(row, line, `<div class="cw-tool-meter" aria-hidden="true"><i style="width:${finished ? 100 : total ? Math.round(100 * done / total) : 0}%"></i></div>`);
    }).join("");
    return `${rows}<p class="cw-tool-meta">${TH(run.stopping ? "library.downloads.bulk.stopping" : "library.quickAdd.job.leave")}</p>`;
  }

  function resultHtml() {
    if (!run.result) return note("error", run.error);
    return (run.result.results || []).map((row) => {
      const parts = ["added", "already", "failed", "left"].filter((key) => Number(row[key]) > 0).map((key) => T(`library.downloads.bulk.${key}`, { count: Number(row[key]) }));
      const reason = (code) => (code === "stopped" ? T("library.downloads.bulk.stopped") : window.CW?.ItemActions?.downloadError?.(code, nameOf(row)) || code);
      const problems = row.problems || [];
      const shared = row.reason ? `<span>${esc(reason(row.reason))}</span>` : "";
      const list = problems.length && !(row.reason && problems.every((item) => item.reason === row.reason))
        ? `<ul class="cw-dl-problems">${problems.map((item) => `<li><b>${esc(item.title)}${item.year ? ` (${esc(item.year)})` : ""}</b><span>${esc(reason(item.reason))}</span></li>`).join("")}${row.failed > problems.length ? `<li><span>${TH("library.downloads.bulk.more", { count: row.failed - problems.length })}</span></li>` : ""}</ul>` : "";
      return status(row, parts.join(", ") || T("library.quickAdd.job.done"), shared + list);
    }).join("");
  }

  function render() {
    if (dialog.cwRun !== run) return;
    const running = !!run.job && !run.result && !run.error;
    const finished = !!run.result || !!run.error;
    const total = run.job ? run.count : count();
    const title = T(finished ? "library.downloads.bulk.finished" : running ? "library.downloads.bulk.sending" : "library.downloads.bulk.title", { count: total });
    const sub = !run.job && !state.loading ? TH("library.downloads.bulk.hint") : "";
    const button = finished ? `<button type="button" class="cw-btn primary" data-dl-close>${TH("common.actions.close")}</button>`
      : running ? `<button type="button" class="cw-btn" data-dl-stop${run.stopping ? " disabled" : ""}>${icon("stop_circle")}<span>${TH("library.downloads.bulk.stop")}</span></button>`
        : `<button type="button" class="cw-btn" data-dl-close>${TH("common.actions.cancel")}</button><button type="button" class="cw-btn primary" data-dl-start${state.loading || state.starting || !total ? " disabled" : ""}>${icon("download")}<span>${TH("library.downloads.bulk.start", { count: total })}</span></button>`;
    const focus = document.activeElement?.closest?.("#cw-bulk-download-dialog [data-dl-server]")?.dataset;
    const scroll = dialog.querySelector(".cw-tool-body")?.scrollTop || 0;
    dialog.innerHTML = `<div class="cw-tool">${head(state.loading ? TH("library.downloads.action") : esc(title), sub)}<div class="cw-tool-body" aria-live="polite">${finished ? resultHtml() : running ? progressHtml() : chooseHtml()}${state.error ? `<p class="cw-tool-error" role="alert">${esc(state.error)}</p>` : ""}</div><footer class="cw-tool-foot"><div class="cw-tool-foot-end">${button}</div></footer></div>`;
    dialog.querySelector(".cw-tool-body").scrollTop = scroll;
    if (focus) dialog.querySelector(`[data-dl-group="${focus.dlGroup}"][data-dl-server="${CSS.escape(focus.dlServer)}"]`)?.focus({ preventScroll: true });
  }

  async function follow() {
    if (run.following) return;
    run.following = true;
    let misses = 0;
    while (run.job.state === "running" && shown()) {
      await new Promise((resolve) => setTimeout(resolve, POLL_MS));
      if (!shown()) break;
      try {
        const data = await request(`/api/editor/jobs/${encodeURIComponent(run.job.id)}?follow=1`);
        if (data?.job) run.job = data.job;
        misses = 0;
      } catch (error) {
        if (error.status === 404 || ++misses >= MISSES) {
          run.error = T("library.quickAdd.job.lost");
          break;
        }
      }
      if (run.job.state === "running") dialog.cwRender?.();
    }
    run.following = false;
    if (run.job.state === "running" && !run.error) return;
    if (!run.error) {
      if (run.job.result?.results) run.result = run.job.result;
      else run.error = T("library.quickAdd.job.lost");
    }
    if (active === run) active = null;
    window.dispatchEvent(new CustomEvent("cw:notifications-refresh"));
    run.onDone();
    dialog.cwRender?.();
  }

  async function start() {
    const groups = state.groups.filter(ready);
    if (!groups.length || state.starting) return;
    state.starting = true;
    state.error = "";
    render();
    const chosen = [...new Set(groups.flatMap((group) => [...group.selected]))];
    const rows = state.servers.filter((row) => chosen.includes(serverId(row)));
    run.count = count();
    run.names = Object.fromEntries(rows.map((row) => [serverId(row), row.label]));
    try {
      const data = await request("/api/requests/bulk", {
        groups: groups.map((group) => ({ servers: [...group.selected], titles: group.titles.map(({ media_type, tmdb, tvdb, title, year }) => ({ media_type, tmdb, tvdb, title, year })) })),
        background: { op: "download", count: run.count, href: `${location.pathname}${location.search}${location.hash}`, accounts: rows.map((row) => ({ provider: row.kind.toUpperCase(), instance: row.instance })) },
      });
      if (!data?.job) throw new Error("no_job");
      run.job = data.job;
      active = run;
      void follow();
    } catch {
      state.error = T("library.downloads.bulk.notStarted");
    }
    state.starting = false;
    render();
  }

  async function stop() {
    run.stopping = true;
    render();
    try {
      await request(`/api/editor/jobs/${encodeURIComponent(run.job.id)}/stop`, {});
    } catch {
      run.stopping = false;
      render();
    }
  }

  dialog.cwRender = render;
  dialog.onclick = (event) => {
    const target = event.target;
    if (target === dialog || target.closest?.("[data-dl-close]")) return dialog.close();
    const server = target.closest?.("[data-dl-server]");
    if (server) {
      const group = state.groups.find((row) => row.id === server.dataset.dlGroup);
      const id = server.dataset.dlServer;
      if (!group.selected.delete(id)) group.selected.add(id);
      return render();
    }
    if (target.closest?.("[data-dl-start]")) return void start();
    if (target.closest?.("[data-dl-stop]")) return void stop();
  };
  dialog.onclose = () => {
    if (run.job && active === run) void fetch(`/api/editor/jobs/${encodeURIComponent(run.job.id)}?away=1`, { cache: "no-store", credentials: "same-origin" }).then(() => window.dispatchEvent(new CustomEvent("cw:notifications-refresh")), () => {});
  };

  render();
  if (!dialog.open && !window.CW?.MobileUI?.openDialog?.(dialog)) dialog.showModal();
  dialog.querySelector(".cw-tool-titles h2")?.focus({ preventScroll: true });
  if (resumed) return void follow();
  request("/api/requests/servers").then((data) => {
    state.servers = Array.isArray(data?.servers) ? data.servers : [];
    arrange();
  }, () => { state.error = T("library.downloads.bulk.notLoaded"); }).finally(() => {
    state.loading = false;
    if (shown()) render();
  });
}
