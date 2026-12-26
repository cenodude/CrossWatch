/* assets/js/downloads/index.js */
/* CrossWatch - Downloads page */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { DAYS, arrivals, comingItems, dayAfter, disks, groupActivity, groupMissing, groupProgress, groupTransfers, isoDay, keepSamples, leftNow, newArrivals, nextUp, problems, upcomingDays } from "./model.js";
import { wireStageSwipe } from "./swipe.js";
import * as view from "./view.js";

const { P, T, button, dayOf, esc } = view;
const BUSY_EVERY = 10000;
const IDLE_EVERY = 60000;
const FIRST_NEEDS = 6;
const CONFIRM_FROM = 25;
const AT_ONCE = 100;
const TABS = ["overview", "missing", "activity", "autopilot"];
const PILOT_AFTER = 3000;
const SHINE = 6000;

const WAITING = () => `<div class="dlc-stage is-loading" role="status"><span class="dlc-sr">${esc(P("reading"))}</span></div>`;

let root = null;
let S = null;

const fresh = () => ({
  tab: "overview", only: "", lead: "", watched: false, allNeeds: false, seq: 0, polledAt: 0, polling: -1, timer: 0, tick: 0,
  servers: null, profiles: [], failed: "", queues: new Map(), states: new Map(), arrivals: new Map(), upcoming: new Map(), errors: new Map(), misses: new Map(), waits: new Map(),
  next: null, watchlist: null, answered: new Set(), fresh: new Set(), busy: new Set(), painted: new Map(), tops: new Map(),
  list: { mode: "missing", rows: [], pages: new Map(), errors: new Map(), loading: false, picked: new Set(), picking: null, follow: false, turn: 0, asked: false },
  log: { rows: [], pages: new Map(), errors: new Map(), loading: false, filter: "all", turn: 0, asked: false },
  pilot: { data: null, previews: new Map(), error: "", timer: 0 },
});

const profile = () => String(window.CW?.OverviewProfile?.id || "").trim();
const today = () => window.CW?.ProfileDateTime?.dayKey?.(Date.now() / 1000) || isoDay();
const toast = (text, ok = true) => window.cxToast?.(text, ok);
const phone = () => !!window.CW?.MobileUI?.mobile?.();
const shown = () => !!root && !document.hidden && !root.classList.contains("hidden");
const busy = (key) => S.busy.has(key);
const errorText = (code, name) => window.CW?.ItemActions?.downloadError?.(code, name) || T("library.downloads.errors.unreachable", { name });
const visible = (feature = "") => (S.servers || []).filter((server) => (!S.only || server.id === S.only) && (!feature || server.features.includes(feature)));
const serverOf = (id) => (S.servers || []).find((server) => server.id === id);

async function read(path, values = {}) {
  const query = new URLSearchParams(Object.entries(values).filter(([, value]) => value !== "" && value != null));
  try {
    const res = await fetch(`/api/requests/center/${path}${query.size ? `?${query}` : ""}`, { credentials: "same-origin", cache: "no-store" });
    return await res.json();
  } catch {
    return { ok: false, error: "unreachable" };
  }
}

async function send(path, body) {
  try {
    const res = await fetch(`/api/requests/center/${path}`, { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    return await res.json();
  } catch {
    return { ok: false, error: "unconfirmed" };
  }
}

const slot = (name) => root?.querySelector(`[data-slot="${name}"]`);

function paint(name, html) {
  const node = slot(name);
  if (!node || S.painted.get(name) === html) return;
  const active = node.contains(document.activeElement) ? document.activeElement.dataset.key : "";
  const scrolls = [...node.querySelectorAll("[data-scroll]")].map((row) => [row.dataset.scroll, row.scrollLeft]);
  const opened = [...node.querySelectorAll("details[open]>summary[data-key]")].map((row) => row.dataset.key);
  node.innerHTML = html;
  node.hidden = !html;
  S.painted.set(name, html);
  for (const [key, left] of scrolls) {
    const row = node.querySelector(`[data-scroll="${key}"]`);
    if (row) row.scrollLeft = left;
  }
  for (const summary of node.querySelectorAll("summary[data-key]")) if (opened.includes(summary.dataset.key)) summary.parentElement.open = true;
  if (active) [...node.querySelectorAll("[data-key]")].find((row) => row.dataset.key === active)?.focus({ preventScroll: true });
}

function noticeRows() {
  const rows = [];
  const settings = `<a class="dlc-btn" href="#settings/providers">${view.icon("settings")}<span>${esc(P("openConnections"))}</span></a>`;
  for (const server of visible()) {
    if (S.errors.has(server.id)) rows.push(view.noticeRow({ server, title: server.label, text: errorText(S.errors.get(server.id), server.label), action: `${button("again", "refresh", T("profile.media.tryAgain"), {}, { key: `again-${server.id}` })}${settings}` }));
    else if (server.setup_needed) rows.push(view.noticeRow({ server, title: server.label, text: T("library.downloads.errors.setup", { name: server.label }), action: settings }));
    const notes = S.states.get(server.id)?.health || [];
    if (notes.length) rows.push(view.noticeRow({ server, title: server.label, notes }));
  }
  for (const row of disks(visible("storage"), S.states, S.queues)) {
    if (row.reachable && row.low) rows.push(view.noticeRow({ symbol: "hard_drive", title: row.folders.length === 1 ? row.folders[0] : row.path, text: P(row.full ? "diskWillFill" : "diskLow", { free: view.sizeText(row.free) || "0", size: view.sizeText(row.coming) }) }));
  }
  return rows;
}

function drawHead() {
  const servers = S.servers || [];
  const down = servers.length > 0 && servers.every((server) => S.errors.has(server.id));
  const queues = visible("queue");
  const ready = queues.some((server) => S.queues.has(server.id));
  const count = problems(queues, S.queues).length + noticeRows().length;
  paint("summary", esc(down ? P("sumDown") : ready ? view.summary(groupTransfers(queues, S.queues), count, Date.now()) : P("reading")));
  paint("servers", servers.length > 1 || S.errors.size ? view.serverChips(servers, { only: S.only, errors: S.errors, loading: (id) => !S.queues.has(id) }) : "");
  paint("filter", servers.length > 1 ? view.button("choose-server", "filter_list", S.only ? `${P("chooseServer")}: ${serverOf(S.only)?.label}` : P("chooseServer"), {}, { only: true, menu: true, primary: !!S.only, key: "choose-server" }) : "");
  const on = S.pilot.data ? Object.values(S.pilot.data.settings).filter((rule) => rule?.enabled).length : 0;
  paint("tabs", TABS.filter((tab) => tab !== "missing" || servers.some((server) => server.features.includes("missing"))).filter((tab) => tab !== "activity" || servers.some((server) => server.features.includes("activity")))
    .map((tab) => `<button type="button" role="tab" id="dlc-tab-${tab}" data-act="tab" data-tab="${tab}" data-key="tab-${tab}" aria-controls="dlc-pane-${tab}" aria-selected="${S.tab === tab}" tabindex="${S.tab === tab ? 0 : -1}">${esc(P(`tab${tab[0].toUpperCase()}${tab.slice(1)}`))}${tab === "autopilot" && on ? `<b>${on}</b>` : ""}</button>`).join(""));
}

function drawStage() {
  const queues = visible("queue");
  const groups = groupTransfers(queues, S.queues);
  if (!queues.some((server) => S.queues.has(server.id))) return paint("stage", queues.every((server) => S.errors.has(server.id)) ? "" : WAITING());
  const lead = groups.find((group) => group.key === S.lead) || groups[0];
  if (lead) {
    const kinds = new Set((S.servers || []).map((server) => server.media_type));
    paint("stage", view.stage(lead, { many: (S.servers || []).length > kinds.size, busy, swipe: groups.length > 1 }) + view.film(groups, lead.key));
    return tick();
  }
  if (visible("arrivals").some((server) => !S.answered.has(`arrivals|${server.id}`) && !S.errors.has(server.id))) return paint("stage", WAITING());
  const found = arrivals(visible("arrivals"), S.arrivals, { watched: true }).groups;
  const days = upcomingDays(visible("upcoming"), S.upcoming, today(), dayOf);
  const coming = days.flatMap(({ day, rows }) => rows.map((row) => ({ ...row, day }))).find((row) => !row.have && row.step !== "cinema");
  return paint("stage", view.idleStage({ arrival: found.find((group) => !group.watched) || found[0], coming, scenery: S.next?.[0]?.media || S.watchlist?.[0], today: today() }));
}

function drawNeeds() {
  const stuck = problems(visible("queue"), S.queues);
  const rows = [...stuck.map((row) => view.problemRow(row, { busy })), ...noticeRows()];
  paint("needs", view.needs(S.allNeeds ? rows : rows.slice(0, FIRST_NEEDS), stuck.filter((row) => row.transfer.problem.fix).length, rows.length, { busy }));
}

function drawOverview() {
  drawStage();
  drawNeeds();
  paint("ready", view.ready(arrivals(visible("arrivals"), S.arrivals, { watched: S.watched }), { fresh: S.fresh, watched: S.watched }));
  paint("coming", view.comingUp(upcomingDays(visible("upcoming"), S.upcoming, today(), dayOf), today()));
  const shows = nextUp((S.next || []).filter((show) => !S.only || show.server === S.only), S.servers || [], S.queues);
  const kinds = new Set(visible().map((server) => server.media_type));
  const wanted = (S.watchlist || []).filter((item) => kinds.has(item.type));
  paint("worth", view.worth(shows, wanted, { busy, follows: S.profiles.length > 1 ? S.profiles.find((row) => row.id === profile())?.label || "" : "" }));
  paint("storage", view.storage(disks(visible("storage"), S.states, S.queues)));
}

const listErrors = (box) => [...box.errors].filter(([id]) => !S.only || id === S.only).map(([id, code]) => errorText(code, serverOf(id)?.label || id));
const hasMore = (box, feature) => visible(feature).some((server) => { const page = box.pages.get(server.id); return page && page.number * page.size < page.total; });

function missingGroups() {
  const box = S.list;
  const rows = box.rows.filter(({ server }) => !S.only || server.id === S.only);
  return { rows, groups: groupMissing(rows, comingItems(S.servers || [], S.queues)).filter((group) => !box.follow || group.why) };
}

function drawMissing() {
  const box = S.list;
  const { groups } = missingGroups();
  const total = visible(box.mode).reduce((count, server) => count + (box.pages.get(server.id)?.total || 0), 0);
  paint("missing", view.missing({
    groups, mode: box.mode, total, shown: groups.reduce((count, group) => count + group.items.length, 0), more: hasMore(box, box.mode), loading: box.loading,
    errors: listErrors(box), picked: box.picked, picking: !!box.picking, busy, follow: box.follow, can: (feature) => (S.servers || []).some((server) => server.features.includes(feature)),
  }));
}

function drawActivity() {
  const box = S.log;
  const rows = groupActivity(box.rows.filter((row) => (!S.only || row.server.id === S.only) && (box.filter === "all" || row.event === box.filter)));
  paint("activity", view.activity({ rows, filter: box.filter, more: hasMore(box, "activity"), loading: box.loading, errors: listErrors(box), today: today(), many: (S.servers || []).length > 1 }));
}

const drawPilot = () => paint("autopilot", view.autopilot({ data: S.pilot.data, profiles: S.profiles, previews: S.pilot.previews, busy, now: Date.now(), error: S.pilot.error }));

function draw() {
  if (!root || !S.servers) return;
  drawHead();
  for (const pane of root.querySelectorAll("[data-pane]")) pane.hidden = pane.dataset.pane !== S.tab;
  if (S.tab === "missing") return drawMissing();
  if (S.tab === "activity") return drawActivity();
  if (S.tab === "autopilot") return drawPilot();
  return drawOverview();
}

function tick() {
  if (!shown() || S.tab !== "overview") return;
  const now = Date.now();
  const groups = groupTransfers(visible("queue"), S.queues);
  const lead = groups.find((group) => group.key === S.lead) || groups[0];
  const card = root.querySelector(".dlc-stage.is-live");
  const write = (node, text) => { if (node && node.textContent !== text) node.textContent = text; };
  if (lead && card) {
    const progress = groupProgress(lead, now);
    card.style.setProperty("--done", `${progress.percent.toFixed(2)}%`);
    write(card.querySelector("[data-percent]"), T("library.downloads.percent", { percent: Math.floor(progress.percent) }));
    write(card.querySelector("[data-left]"), progress.seconds ? P("timeLeft", { time: view.timeText(progress.seconds) }) : "");
    write(card.querySelector("[data-speed]"), view.speedText(progress.speed));
    card.querySelector("[role=progressbar]")?.setAttribute("aria-valuenow", String(Math.floor(progress.percent)));
    for (const line of card.querySelectorAll("[data-line]")) {
      const transfer = lead.transfers.find((row) => row.key === line.dataset.line);
      if (!transfer) continue;
      const { left } = leftNow(transfer, now);
      const percent = transfer.size ? ((transfer.size - left) * 100) / transfer.size : transfer.percent;
      line.style.setProperty("--done", `${percent.toFixed(2)}%`);
      write(line.querySelector("b"), transfer.state === "downloading" ? T("library.downloads.percent", { percent: Math.floor(percent) }) : view.stateText(transfer.state));
    }
  }
  const frames = new Map(groups.map((group) => [group.key, group]));
  for (const frame of root.querySelectorAll(".dlc-frame")) {
    const group = frames.get(frame.dataset.group);
    if (!group) continue;
    const progress = groupProgress(group, now);
    frame.style.setProperty("--done", `${progress.percent.toFixed(2)}%`);
    write(frame.querySelector("[data-frame]"), group.state === "downloading" ? T("library.downloads.percent", { percent: Math.floor(progress.percent) }) : view.stateText(group.state));
  }
}

async function each(feature, path, values, box, seq = S.seq) {
  await Promise.all((S.servers || []).filter((server) => server.features.includes(feature)).map(async (server) => {
    const data = await read(path, { server: server.id, ...values });
    if (!S || seq !== S.seq) return;
    S.answered.add(`${path}|${server.id}`);
    if (data.ok) box.set(server.id, data);
    draw();
  }));
}

async function poll() {
  if (!S?.servers || S.polling === S.seq) return;
  clearTimeout(S.timer);
  const mine = S;
  const seq = S.seq;
  S.polling = seq;
  let landed = false;
  await Promise.all(S.servers.filter((server) => server.features.includes("queue") && Date.now() >= (S.waits.get(server.id) || 0)).map(async (server) => {
    const data = await read("queue", { server: server.id });
    if (S !== mine || seq !== S.seq) return;
    if (!data.ok) {
      const misses = (S.misses.get(server.id) || 0) + 1;
      S.misses.set(server.id, misses);
      S.waits.set(server.id, Date.now() + IDLE_EVERY);
      S.errors.set(server.id, data.error);
      if (misses > 1) S.queues.delete(server.id);
      return draw();
    }
    S.misses.delete(server.id);
    const back = S.errors.delete(server.id);
    const before = S.queues.get(server.id);
    const transfers = keepSamples(before?.transfers, data.transfers, Date.now());
    const left = new Set(transfers.map((row) => row.key));
    if (back || before?.transfers.some((row) => !left.has(row.key))) landed = true;
    S.queues.set(server.id, { ...data, transfers });
    draw();
  }));
  if (S !== mine || seq !== S.seq) return;
  S.polling = -1;
  S.polledAt = Date.now();
  plan();
  if (landed) void afterLanding();
}

function plan() {
  if (!S) return;
  clearTimeout(S.timer);
  if (!shown()) return;
  const active = [...S.queues.values()].some((queue) => queue.transfers.some((row) => ["downloading", "importing"].includes(row.state)));
  S.timer = setTimeout(() => void poll(), active ? BUSY_EVERY : IDLE_EVERY);
}

async function afterLanding() {
  const mine = S;
  const before = new Map([...S.arrivals].map(([id, data]) => [id, new Set(data.arrivals.map((row) => row.id))]));
  await Promise.all([each("arrivals", "arrivals", { profile: profile() }, S.arrivals), each("health", "state", {}, S.states)]);
  if (S !== mine) return;
  const landed = arrivals(S.servers, newArrivals(before, S.arrivals), { watched: true }).groups;
  if (!landed.length) return;
  const shine = new Set(landed.map((group) => group.key));
  S.fresh = shine;
  setTimeout(() => shine.clear(), SHINE);
  draw();
  toast(landed.length === 1 ? P("landedOne", { title: landed[0].media.title }) : P("landedMany", { count: landed.length }));
}

async function readWanted() {
  const mine = S;
  const seq = S.seq;
  await Promise.all([
    read("next", { profile: profile() }).then((data) => { if (S === mine && seq === S.seq && data.ok) S.next = data.shows; }),
    fetch(`/api/profile/watchlist?${new URLSearchParams({ download: "missing", page_size: "24", ...(profile() ? { user_profile: profile() } : {}) })}`, { credentials: "same-origin", cache: "no-store" })
      .then((res) => (res.ok ? res.json() : null)).catch(() => null).then((data) => {
        if (S !== mine || seq !== S.seq || !Array.isArray(data?.items)) return;
        S.watchlist = data.items.map((item) => ({ type: item.type === "movie" ? "movie" : "show", tmdb: String(item.tmdb || item.ids?.tmdb || ""), title: item.title || "", year: item.year || "" })).filter((item) => /^\d+$/.test(item.tmdb));
      }),
  ]);
  if (S === mine) draw();
}

async function load(opening = true) {
  const mine = S;
  const seq = ++S.seq;
  S.waits.clear();
  const found = await read("servers");
  if (S !== mine || seq !== S.seq) return;
  if (!found.ok) {
    if (!S.servers) paint("page", view.emptyState("cloud_off", found.error === "admin_required" ? P("adminOnly") : P("failed"), false, button("reload", "refresh", T("profile.media.tryAgain"), {}, { key: "reload" })));
    else toast(P("failed"), false);
    return;
  }
  S.servers = found.servers;
  S.profiles = found.profiles;
  if (S.only && !serverOf(S.only)) S.only = "";
  if (!S.servers.length) {
    paint("page", view.emptyState("download", P("noServers"), false, `<a class="dlc-btn is-primary" href="#settings/providers">${view.icon("add_link")}<span>${esc(P("connect"))}</span></a>`));
    return;
  }
  frame();
  draw();
  if (opening && S.tab !== "overview") void openTab();
  const day = today();
  await Promise.all([
    poll(),
    each("health", "state", {}, S.states),
    each("arrivals", "arrivals", { profile: profile() }, S.arrivals),
    each("upcoming", "upcoming", { start: day, end: dayAfter(day, DAYS - 1) }, S.upcoming),
    readWanted(),
    S.tab === "autopilot" ? null : readPilot(),
  ]);
}

async function readPages(box, feature, path, values, keep) {
  const mine = S;
  const turn = ++box.turn;
  box.loading = true;
  box.asked = true;
  draw();
  await Promise.all((S.servers || []).filter((server) => server.features.includes(feature)).map(async (server) => {
    const page = box.pages.get(server.id);
    if (keep && page && page.number * page.size >= page.total) return;
    const number = keep && page ? page.number + 1 : 1;
    const data = await read(path, { server: server.id, page: number, ...values });
    if (S !== mine || turn !== box.turn) return;
    if (!data.ok) { box.errors.set(server.id, data.error); return; }
    box.errors.delete(server.id);
    box.pages.set(server.id, { number, size: data.page_size, total: data.total });
    if (number === 1) box.rows = box.rows.filter((row) => row.server.id !== server.id);
    box.rows.push(...(data.items ? data.items.map((item) => ({ server, item })) : data.events.map((event) => ({ ...event, server }))));
    draw();
  }));
  if (S !== mine || turn !== box.turn) return;
  box.loading = false;
  draw();
}

const readMissing = (keep = false) => readPages(S.list, S.list.mode, "missing", { ...(S.list.mode === "upgrades" ? { upgrades: "true" } : {}), profile: profile() }, keep);
const readActivity = (keep = false) => readPages(S.log, "activity", "activity", {}, keep);

async function readPilot() {
  const mine = S;
  const data = await read("autopilot");
  if (S !== mine) return;
  takePilot(data);
}

function takePilot(data) {
  clearTimeout(S.pilot.timer);
  if (data?.ok) Object.assign(S.pilot, { data, error: "" });
  else if (!S.pilot.data) S.pilot.error = P("failed");
  if (S.pilot.data?.running.length && S.tab === "autopilot" && shown()) S.pilot.timer = setTimeout(() => void readPilot(), PILOT_AFTER);
  draw();
}

function openTab() {
  if (S.tab === "missing" && !S.list.asked) return readMissing();
  if (S.tab === "activity") return readActivity();
  if (S.tab === "autopilot") return readPilot();
  return undefined;
}

function setTab(tab, focus = false) {
  if (!TABS.includes(tab) || S.tab === tab) return;
  if (S.list.picking) return void S.list.picking.dismiss(() => S && setTab(tab, focus));
  const top = window.scrollY;
  S.tops.set(S.tab, top);
  S.tab = tab;
  history.replaceState(history.state, "", tab === "overview" ? "#downloads" : `#downloads?view=${tab}`);
  draw();
  if (phone()) {
    const start = window.scrollY + root.querySelector(".dlc-top").getBoundingClientRect().bottom + parseFloat(getComputedStyle(root.querySelector(".dlc")).rowGap) - (document.querySelector("body>header")?.offsetHeight || 0);
    const place = Math.max(S.tops.get(tab) || 0, top > start ? start : 0);
    window.CW.MobileUI.restoreScroll(place, () => S?.tab === tab);
  }
  if (focus) root.querySelector(`#dlc-tab-${tab}`)?.focus();
  void openTab();
}

async function sure(title, message) {
  return window.CW?.MobileUI?.confirm ? window.CW.MobileUI.confirm({ title, message, confirmLabel: title, danger: false }) : window.confirm(message);
}

async function act(op, items, keys, message) {
  if (keys.some(busy)) return false;
  const mine = S;
  keys.forEach((key) => S.busy.add(key));
  draw();
  const results = [];
  for (let at = 0; at < items.length; at += AT_ONCE) {
    const data = await send("act", { op, items: items.slice(at, at + AT_ONCE) });
    results.push(...(data.results || [{ ok: false, reason: data.error, server: items[at].server, ids: [] }]));
    if (!data.ok) break;
  }
  if (S !== mine) return false;
  keys.forEach((key) => S.busy.delete(key));
  const wrong = results.find((row) => !row.ok);
  const done = results.filter((row) => row.ok).reduce((count, row) => count + row.ids.length, 0);
  if (wrong) {
    const text = (["rejected", "server_error"].includes(wrong.reason) && wrong.message) || errorText(wrong.reason, serverOf(wrong.server)?.label || "");
    toast(done ? `${P("partly", { done, count: items.length })} ${text}` : text, false);
  } else if (message) toast(message);
  draw();
  void refreshSoon(["search"].includes(op) ? 5000 : 1500);
  return !wrong;
}

async function refreshSoon(wait) {
  const mine = S;
  await new Promise((resolve) => setTimeout(resolve, wait));
  if (S === mine && shown()) void poll();
}

const transferItem = (node) => ({ server: node.dataset.server, id: Number(node.dataset.id) });

async function settle(op, server, id) {
  const title = { retry: P("getAnother"), remove: P("remove"), cancel: T("library.downloads.panel.cancel") }[op];
  const ask = { retry: T("library.downloads.panel.retryAsk"), remove: P("removeAsk"), cancel: T("library.downloads.panel.cancelAsk") }[op];
  if (!(await sure(title, ask)) || !S) return;
  await act(op, [{ server, id }], [`${op}|${server}|${id}`], { retry: T("library.downloads.panel.searching"), remove: P("removed"), cancel: T("library.downloads.panel.cancelled") }[op]);
}

async function fixAll() {
  const rows = problems(visible("queue"), S.queues).filter((row) => row.transfer.problem.fix);
  const count = rows.length;
  if (!count || !(await sure(P("fixAll", { count }), P("fixAllAsk", { count }))) || !S || busy("fix-all")) return;
  const mine = S;
  S.busy.add("fix-all");
  let good = true;
  for (const op of ["retry", "remove"]) {
    const items = rows.filter((row) => row.transfer.problem.fix === op).map(({ server, transfer }) => ({ server: server.id, id: transfer.id }));
    if (items.length && good) good = await act(op, items, items.map((item) => `${op}|${item.server}|${item.id}`));
    if (S !== mine) return;
  }
  S.busy.delete("fix-all");
  if (good) toast(P("fixedAll", { count }));
  draw();
}

function transferMenu(node) {
  const group = groupTransfers(visible("queue"), S.queues).find((row) => row.key === node.dataset.group);
  if (!group) return;
  const entries = [];
  const name = group.media.title || group.transfers[0].name;
  if (group.media.tmdb) entries.push({ label: P("openTitle"), icon: "info", run: () => openTitle(group.media, group.episodes[0], true) });
  for (const transfer of group.transfers.slice(0, 8)) {
    if (group.transfers.length > 1) entries.push({ section: view.partsText(transfer.media, transfer.episodes) || transfer.name });
    if (transfer.state === "delayed") entries.push({ label: P("getNow"), icon: "bolt", run: () => void act("now", [{ server: group.server.id, id: transfer.id }], [`now|${group.server.id}|${transfer.id}`], P("getting")) });
    entries.push({ label: T("library.downloads.panel.retry"), icon: "autorenew", run: () => void settle("retry", group.server.id, transfer.id) });
    entries.push({ label: T("library.downloads.panel.cancel"), icon: "close", run: () => void settle("cancel", group.server.id, transfer.id), ...(group.transfers.length === 1 ? { danger: true } : {}) });
  }
  window.CW?.CardActions?.open(node, entries, { title: name });
}

function problemMenu(node) {
  const { server, id } = transferItem(node);
  const transfer = S.queues.get(server)?.transfers.find((row) => row.id === id);
  if (!transfer) return;
  const { fix } = transfer.problem;
  window.CW?.CardActions?.open(node, [
    ...(transfer.media.tmdb ? [{ label: P("openTitle"), icon: "info", run: () => openTitle(transfer.media, transfer.episodes[0], true) }] : []),
    ...(fix === "retry" ? [] : [{ label: P("getAnother"), icon: "autorenew", run: () => void settle("retry", server, id) }]),
    ...(fix === "remove" ? [] : [{ label: P("remove"), icon: "delete", run: () => void settle("remove", server, id), danger: true }]),
  ], { title: transfer.media.title || transfer.name });
}

function openTitle(media, part = null, downloads = false) {
  const modal = window.CW?.ProfileMediaModal;
  const tmdb = String(media.tmdb || "");
  const item = { type: media.type === "movie" ? "movie" : "show", tmdb, ids: { tmdb }, title: media.title, year: Number(media.year) || undefined };
  if (!modal?.canOpen?.(item)) return;
  const place = part?.season != null && part.season !== "" ? { season: Number(part.season), ...(Number(part.episode) ? { episode: Number(part.episode) } : {}) } : null;
  void modal.open(item, downloads ? { downloads: item.type === "show" && place ? place : {} } : place && item.type === "show" ? { view: place } : {});
}

async function searchGroups(groups, key) {
  const items = groups.flatMap((group) => group.items.filter((item) => !item.busy).map((item) => ({ server: group.server.id, id: item.id })));
  if (!items.length) return;
  if (items.length >= CONFIRM_FROM && !(await sure(P("search"), P("searchAsk", { count: items.length })))) return;
  if (!S) return;
  if (await act("search", items, [key, ...groups.map((group) => `search|${group.key}`)].filter((value, index, all) => all.indexOf(value) === index), P("searchingCount", { count: items.length }))) endPicking();
  draw();
}

function startPicking(key = "") {
  if (!S.list.picking) S.list.picking = window.CW.MobileUI.layer(() => {
    if (!S) return;
    S.list.picking = null;
    S.list.picked.clear();
    draw();
  });
  if (key) S.list.picked.add(key);
  draw();
}

function endPicking() {
  if (S.list.picking) return void S.list.picking.dismiss();
  S.list.picked.clear();
  return draw();
}

function chooseServer(node) {
  const pick = (id) => () => { S.only = id; S.list.picked.clear(); draw(); };
  window.CW?.CardActions?.open(node, [
    { label: P("allServers"), icon: S.only ? "dns" : "check", run: pick("") },
    ...S.servers.map((server) => ({ label: server.label, icon: S.only === server.id ? "check" : S.errors.has(server.id) ? "error" : "dns", logos: [{ src: window.CW?.ProviderMeta?.logoPath?.(server.kind) || "", name: server.name }], run: pick(server.id) })),
  ], { title: P("chooseServer") });
}

function hold(event) {
  const node = event.target;
  if (node.matches(".dlc-frame")) return transferMenu(node);
  if (node.matches(".dlc-miss")) return startPicking(node.dataset.group);
  const menu = node.querySelector('[data-act="problem-menu"]');
  return menu ? problemMenu(menu) : undefined;
}

function moveLead(step) {
  const groups = groupTransfers(visible("queue"), S.queues);
  if (groups.length < 2) return;
  const at = Math.max(0, groups.findIndex((group) => group.key === S.lead));
  S.lead = groups[(at + step + groups.length) % groups.length].key;
  draw();
  root.querySelector(".dlc-stage")?.classList.add(step > 0 ? "is-from-end" : "is-from-start");
  const film = root.querySelector(".dlc-film");
  const frame = film?.querySelector('[aria-pressed="true"]');
  if (frame) film.scrollTo({ left: frame.parentElement.offsetLeft - film.offsetLeft - 12, behavior: "smooth" });
  window.CW?.MobileUI?.feedback?.();
}

async function getEpisodes(node) {
  const show = nextUp(S.next, S.servers, S.queues).find((row) => row.server === node.dataset.server && String(row.media.tmdb) === node.dataset.tmdb);
  if (!show) return;
  const done = await act("episodes", show.episodes.map((part) => ({ server: show.server, id: part.id })), [`episodes|${show.server}|${show.media.tmdb}`], T("library.downloads.panel.searching"));
  if (!done || !S) return;
  S.next = S.next.filter((row) => row.server !== show.server || row.media.tmdb !== show.media.tmdb);
  draw();
}

async function preview(rule) {
  const { previews } = S.pilot;
  if (previews.has(rule)) { previews.delete(rule); return draw(); }
  const mine = S;
  const mark = { loading: true };
  previews.set(rule, mark);
  draw();
  const data = await send("autopilot/preview", { rule });
  if (S !== mine || previews.get(rule) !== mark) return undefined;
  previews.set(rule, data.ok ? data : { error: P("failed") });
  return draw();
}

async function runRule(rule) {
  const key = `run|${rule}`;
  if (busy(key) || !(await sure(P("runNow"), P(`rule.${rule}.runAsk`))) || !S) return;
  const mine = S;
  S.busy.add(key);
  draw();
  const data = await send("autopilot/run", { rule });
  if (S !== mine) return;
  S.busy.delete(key);
  S.pilot.previews.delete(rule);
  toast(data.ok ? P("ruleStarted") : data.error === "busy" ? P("ruleBusy") : P("failed"), !!data.ok);
  await readPilot();
}

async function saveRule(node) {
  const { rule, field } = node.dataset;
  const value = field === "enabled" ? node.checked : field === "profile" ? node.value : Number(node.value);
  const mine = S;
  const key = `rule|${rule || field}`;
  S.busy.add(key);
  const data = await send("autopilot", rule ? { [rule]: { [field]: value } } : { profile: value });
  if (S !== mine) return;
  S.busy.delete(key);
  if (!data.ok) toast(P("notSaved"), false);
  else if (field === "enabled") toast(P(value ? "ruleOn" : "ruleOff"));
  if (rule) S.pilot.previews.delete(rule);
  else S.pilot.previews.clear();
  S.painted.delete("autopilot");
  if (data.ok) takePilot(data);
  else draw();
}

function click(event) {
  const row = S?.list.picking && !event.target.closest?.(".dlc-pick") ? event.target.closest?.(".dlc-miss[data-hold]") : null;
  if (row) {
    const { group } = row.dataset;
    if (!S.list.picked.delete(group)) S.list.picked.add(group);
    return draw();
  }
  const node = event.target.closest?.("[data-act]");
  if (!node || !root.contains(node) || !S) return undefined;
  const { act: what } = node.dataset;
  if (what === "reload") { S.painted.clear(); return void load(); }
  if (what === "refresh" || what === "again") return void refresh();
  if (what === "add") return document.getElementById("cw-search-button")?.click();
  if (what === "choose-server") return chooseServer(node);
  if (what === "picking") return startPicking();
  if (what === "tab") return setTab(node.dataset.tab);
  if (what === "server") { S.only = S.only === node.dataset.server ? "" : node.dataset.server; S.list.picked.clear(); return draw(); }
  if (what === "open") return openTitle(node.dataset, node.dataset, S.tab !== "overview" || !!node.closest('[data-slot="stage"],[data-slot="needs"]'));
  if (what === "lead") { S.lead = node.dataset.group; return draw(); }
  if (what === "transfer-menu") return transferMenu(node);
  if (what === "problem-menu") return problemMenu(node);
  if (what === "retry" || what === "remove") { const { server, id } = transferItem(node); return void settle(what, server, id); }
  if (what === "now") { const item = transferItem(node); return void act("now", [item], [`now|${item.server}|${item.id}`], P("getting")); }
  if (what === "fix-all") return void fixAll();
  if (what === "needs-more") { S.allNeeds = true; return draw(); }
  if (what === "watched") { S.watched = !S.watched; return draw(); }
  if (what === "episodes") return void getEpisodes(node);
  if (what === "request") return window.CW?.ItemActions?.openHistory({ item: { type: node.dataset.type, title: node.dataset.title, year: node.dataset.year, ids: { tmdb: node.dataset.tmdb } }, action: "download", direct: true });
  if (what === "mode") {
    if (S.list.mode === node.dataset.mode) return undefined;
    S.list.picking?.dismiss();
    Object.assign(S.list, { mode: node.dataset.mode, rows: [], pages: new Map(), errors: new Map(), picked: new Set() });
    return void readMissing();
  }
  if (what === "follow") { S.list.follow = !S.list.follow; S.list.picked.clear(); return draw(); }
  if (what === "missing-more") return void readMissing(true);
  if (what === "search") return void searchGroups(missingGroups().groups.filter((group) => group.key === node.dataset.group), `search|${node.dataset.group}`);
  if (what === "search-picked") return void searchGroups(missingGroups().groups.filter((group) => S.list.picked.has(group.key)), "search-picked");
  if (what === "pick-all") {
    for (const group of missingGroups().groups) if (group.coming < group.items.length) S.list.picked.add(group.key);
    return draw();
  }
  if (what === "pick-none") return endPicking();
  if (what === "filter") { S.log.filter = node.dataset.filter; return draw(); }
  if (what === "activity-more") return void readActivity(true);
  if (what === "preview") return void preview(node.dataset.rule);
  if (what === "run") return void runRule(node.dataset.rule);
  return undefined;
}

function change(event) {
  const node = event.target;
  if (node.dataset?.pick) {
    if (node.checked) S.list.picked.add(node.dataset.pick);
    else S.list.picked.delete(node.dataset.pick);
    return draw();
  }
  return node.dataset?.field ? void saveRule(node) : undefined;
}

function keydown(event) {
  const tab = event.target.closest?.('[role="tab"]');
  const move = { ArrowRight: 1, ArrowLeft: -1 }[event.key];
  if (!tab || !move) return;
  const tabs = [...root.querySelectorAll('[role="tab"]')].map((node) => node.dataset.tab);
  event.preventDefault();
  setTab(tabs[(tabs.indexOf(tab.dataset.tab) + move + tabs.length) % tabs.length], true);
}

async function refresh() {
  const icon = root?.querySelector('[data-act="refresh"]');
  icon?.classList.add("is-busy");
  await load(false);
  if (S?.servers?.length && S.tab !== "overview") {
    if (S.tab === "missing") await readMissing();
    else await openTab();
  }
  icon?.classList.remove("is-busy");
}

function frame() {
  if (root.querySelector(".dlc")) return;
  const slots = ["stage", "needs", "ready", "coming", "worth", "storage"].map((name) => `<section class="dlc-part is-${name}" data-slot="${name}" hidden></section>`).join("");
  const pane = (tab, body) => `<div class="dlc-pane" role="tabpanel" id="dlc-pane-${tab}" aria-labelledby="dlc-tab-${tab}" data-pane="${tab}" hidden>${body}</div>`;
  root.innerHTML = `<div class="dlc"><div class="dlc-top"><div><h1>${esc(P("title"))}</h1><p data-slot="summary" role="status"></p></div><div class="dlc-top-tools"><div class="dlc-servers" data-slot="servers" hidden></div><div class="dlc-filter" data-slot="filter" hidden></div>${button("refresh", "refresh", P("refresh"), {}, { only: true, key: "refresh" })}${button("add", "add", P("add"), {}, { primary: true, key: "add" })}</div></div>
    <div class="dlc-tabs dlc-scroll" role="tablist" aria-label="${esc(P("title"))}" data-slot="tabs"></div>
    ${pane("overview", slots)}${["missing", "activity", "autopilot"].map((tab) => pane(tab, `<div data-slot="${tab}"></div>`)).join("")}</div>`;
  S.painted.clear();
}

function wake() {
  if (!S?.servers) return;
  if (!shown()) { clearTimeout(S.timer); clearTimeout(S.pilot.timer); return; }
  if (Date.now() - S.polledAt > BUSY_EVERY) void poll();
  else plan();
}

const routeTab = () => new URLSearchParams(String(window.location.hash).split("?")[1] || "").get("view") || "";

const DownloadsPage = {
  async mount(host) {
    if (!host) return;
    if (root === host && S?.servers?.length) {
      setTab(routeTab() || "overview");
      S.painted.delete("page");
      return void refresh();
    }
    this.unmount();
    root = host;
    S = fresh();
    if (TABS.includes(routeTab())) S.tab = routeTab();
    root.innerHTML = `<div data-slot="page"></div>`;
    paint("page", view.emptyState("progress_activity", P("reading"), true));
    root.addEventListener("click", click);
    root.addEventListener("change", change);
    root.addEventListener("keydown", keydown);
    root.addEventListener("cw:hold", hold);
    S.touch = new AbortController();
    wireStageSwipe(root, moveLead, S.touch.signal);
    S.tick = setInterval(tick, 1000);
    await load();
  },
  hide() {
    if (!S) return;
    clearTimeout(S.timer);
    clearTimeout(S.pilot.timer);
  },
  unmount() {
    if (S) {
      clearTimeout(S.timer);
      clearTimeout(S.pilot.timer);
      clearInterval(S.tick);
      S.touch?.abort();
    }
    root?.removeEventListener("click", click);
    root?.removeEventListener("change", change);
    root?.removeEventListener("keydown", keydown);
    root?.removeEventListener("cw:hold", hold);
    root?.replaceChildren();
    root = null;
    S = null;
  },
};

const header = document.querySelector("body>header");
if (header && window.ResizeObserver) new ResizeObserver(() => document.documentElement.style.setProperty("--dlc-header", `${header.offsetHeight}px`)).observe(header);
window.CW?.MobileUI?.pullRefresh?.({
  scope: () => S?.tab || "",
  blocked: () => !shown() || !S?.servers?.length || !!S.list.picking,
  through: ".dlc-stage",
  refresh: (done) => void refresh().finally(done),
});
document.addEventListener("visibilitychange", wake);
window.addEventListener("cw:downloads-changed", () => { if (S?.servers) void refreshSoon(1500).then(() => S && shown() && readWanted()); });
window.addEventListener("cw:overview-profile-changed", () => { if (S?.servers) void (shown() ? refresh() : null); });

window.DownloadsPage = DownloadsPage;
