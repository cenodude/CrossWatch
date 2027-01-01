/* assets/js/downloads/index.js */
/* CrossWatch - Downloads page */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { pageBackLink } from "../page-return.js";
import { wireAhead } from "./ahead.js";
import { createFinder, searchParts } from "./finder.js";
import { createLibrary } from "./library.js";
import { DAYS, ahead, arrivals, comingItems, dayAfter, disks, firstType, groupActivity, groupMissing, groupProgress, groupTransfers, isoDay, joinArrivals, keepSamples, leftNow, matcher, newArrivals, nextUp, problems, upcomingDays } from "./model.js";
import { wireRows } from "./rows.js";
import { wireStageSwipe } from "./swipe.js";
import * as view from "./view.js";

const { P, T, button, dayOf, esc } = view;
const BUSY_EVERY = 10000;
const IDLE_EVERY = 60000;
const FIRST_NEEDS = 6;
const FIRST_AHEAD = 6;
const CONFIRM_FROM = 25;
const AT_ONCE = 100;
const TABS = ["overview", "library", "missing", "activity", "autopilot"];
const SYMBOLS = { overview: "dashboard", library: "video_library", missing: "manage_search", activity: "history", autopilot: "smart_toy" };
const PILOT_AFTER = 3000;
const SHINE = 6000;
const AHEAD = 900;
const TYPING = 160;
const IN_A_ROW = 6;
const FEATURE = { missing: "missing", soon: "missing", upgrades: "upgrades" };
const ORDERS = ["newest", "oldest", "title", "waiting"];

const WAITING = () => `<div class="dlc-stage is-loading" role="status"><span class="dlc-sr">${esc(P("reading"))}</span></div>`;

let root = null;
let rowSteps = null;
let rise = null;
let S = null;
let finder = null;
let library = null;

const fresh = () => ({
  tab: "overview", type: "", only: "", query: "", back: null, lead: "", watched: false, allNeeds: false, seq: 0, polledAt: 0, polling: -1, timer: 0, tick: 0,
  servers: null, profiles: [], failed: "", queues: new Map(), states: new Map(), arrivals: new Map(), upcoming: new Map(), errors: new Map(), misses: new Map(), waits: new Map(),
  next: null, watchlist: null, answered: new Set(), fresh: new Set(), busy: new Set(), painted: new Map(), tops: new Map(),
  list: { mode: "missing", order: "newest", rows: [], pages: new Map(), errors: new Map(), loading: false, picked: new Set(), picking: null, follow: false, turn: 0, asked: false, run: 0 },
  log: { rows: [], pages: new Map(), errors: new Map(), loading: false, filter: "all", turn: 0, asked: false, run: 0 },
  pilot: { data: null, previews: new Map(), error: "", timer: 0, saving: Promise.resolve(), all: false, turn: 0 },
});

const profile = () => String(window.CW?.OverviewProfile?.id || "").trim();
const today = () => window.CW?.ProfileDateTime?.dayKey?.(Date.now() / 1000) || isoDay();
const toast = (text, ok = true) => window.cxToast?.(text, ok);
const phone = () => !!window.CW?.MobileUI?.mobile?.();
const shown = () => !!root && !document.hidden && !root.classList.contains("hidden");
const busy = (key) => S.busy.has(key);
const errorText = (code, name) => window.CW?.ItemActions?.downloadError?.(code, name) || T("library.downloads.errors.unreachable", { name });
const visible = (feature = "") => (S.servers || []).filter((server) => (!S.type || server.media_type === S.type) && (!S.only || server.id === S.only) && (!feature || server.features.includes(feature)));
const serverOf = (id) => (S.servers || []).find((server) => server.id === id);
const nameOf = (server) => view.serverName(server, S.servers || []);
const many = (server) => (S.servers || []).filter((row) => row.media_type === server?.media_type).length > 1;
const placeOf = (server) => (many(server) ? nameOf(server) : "");
const hits = () => matcher(S.query);
const seenGroups = () => { const hit = hits(); return groupTransfers(visible("queue"), S.queues).filter((group) => hit(group.media.title, group.transfers[0].name)); };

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

const comingTitles = () => new Set([...S.queues].flatMap(([server, queue]) => queue.transfers.map((row) => `${server}|${row.media.item_id}`)));

const newLibrary = (mine) => createLibrary({
  slot, paint, read, send, toast, sure, phone, shown, profile, errorText, openTitle, openSheet, trouble: view.trouble, spin: view.spin, number: view.number,
  finder: () => finder,
  alive: () => S === mine,
  open: () => S.tab === "library",
  scope: () => ({ q: S.query, type: S.type, server: S.only }),
  servers: () => visible(),
  nameOf: (id) => nameOf(serverOf(id)),
  labelOf: (id) => serverOf(id)?.label || "",
  typeOf: (id) => serverOf(id)?.media_type || "",
  placeOf: (id) => (many(serverOf(id)) ? view.ownName(serverOf(id)) : ""),
  redraw: () => draw(),
  touched: () => { S.list.asked = false; Object.assign(S.list, { rows: [], pages: new Map(), errors: new Map() }); },
});

const newFinder = (mine) => createFinder({
  read: ({ server, commands, items, since, whole }) => read("search", { server, commands: commands.join(), items: items.join(), since, whole: whole ? "true" : "" }),
  settled: async () => { S.waits.clear(); S.polledAt = 0; await poll(); },
  coming: (group) => { const busyItems = group.whole ? comingTitles() : comingItems(S.servers || [], S.queues); return group.items.filter((item) => busyItems.has(item)); },
  change: () => draw(),
  alive: () => S === mine,
});

const slot = (name) => root?.querySelector(`[data-slot="${name}"]`);

function paint(name, html) {
  const node = slot(name);
  if (!node || S.painted.get(name) === html) return;
  const active = node.contains(document.activeElement) ? document.activeElement.dataset.key : "";
  const scrolls = [...node.querySelectorAll("[data-scroll]")].map((row) => [row.dataset.scroll, row.scrollLeft]);
  view.put(node, html);
  node.hidden = !html;
  S.painted.set(name, html);
  for (const [key, left] of scrolls) {
    const row = node.querySelector(`[data-scroll="${key}"]`);
    if (row) row.scrollLeft = left;
  }
  rowSteps?.(node);
  if (name === "stage") rise?.(node);
  if (active) [...node.querySelectorAll("[data-key]")].find((row) => row.dataset.key === active)?.focus({ preventScroll: true });
}

const notesOf = (server, hidden) => (S.states.get(server.id)?.health || []).filter((note) => !!note.hidden === hidden);
const hiddenNotes = () => visible().map((server) => ({ server, notes: notesOf(server, true) })).filter(({ notes }) => notes.length);

function notices() {
  const rows = [];
  const settings = `<a class="cw-btn" href="#settings/providers">${view.icon("settings")}<span>${esc(P("openConnections"))}</span></a>`;
  for (const server of visible()) {
    const row = { id: server.id, server, title: nameOf(server) };
    if (S.errors.has(server.id)) rows.push({ ...row, symbol: "cloud_off", text: errorText(S.errors.get(server.id), server.label), action: `${button("again", "refresh", T("profile.media.tryAgain"), {}, { key: `again-${server.id}` })}${settings}` });
    else if (server.setup_needed) rows.push({ ...row, symbol: "settings", text: T("library.downloads.errors.setup", { name: server.label }), action: settings });
    const notes = notesOf(server, false);
    if (notes.length) rows.push({ ...row, id: `health-${server.id}`, notes });
  }
  const waiting = S.pilot.data?.watchlist.wait || 0;
  if (waiting) rows.push({ id: "waiting", symbol: "bookmark_add", title: P("waitTitle", { count: waiting }), text: P("rule.watchlist.title"), action: view.button("go-waiting", "arrow_forward", P("waitLook"), {}, { key: "go-waiting" }) });
  const places = disks(visible("storage"), S.states, S.queues);
  const names = view.diskNames(places, S.servers);
  for (const [index, row] of places.entries()) {
    if (row.reachable && row.low) rows.push({ id: `disk-${row.path}`, symbol: "hard_drive", title: names[index], text: P(row.full ? "diskWillFill" : "diskLow", { free: view.sizeText(row.free) || "0", size: view.sizeText(row.coming) }) });
  }
  return rows;
}

function drawHead() {
  const servers = S.servers || [];
  const down = servers.length > 0 && servers.every((server) => S.errors.has(server.id));
  const queues = visible("queue");
  const ready = queues.some((server) => S.queues.has(server.id));
  const now = Date.now();
  const groups = groupTransfers(queues, S.queues);
  const count = problems(queues, S.queues).length + notices().length;
  const going = groups.filter((group) => group.state === "downloading").map((group) => groupProgress(group, now));
  paint("summary", esc(down ? P("sumDown") : ready ? view.summary(groups, count, now) : P("reading")));
  paint("figures", view.figures([
    { symbol: "downloading", text: going.length ? String(going.length) : "", label: P("sumBusy", { count: going.length }) },
    { symbol: "speed", text: view.speedText(going.reduce((sum, row) => sum + row.speed, 0)), label: P("speed") },
    { symbol: "timer", text: view.timeText(Math.max(0, ...going.map((row) => row.seconds))), label: P("timeToGo") },
    { symbol: "error", text: count ? String(count) : "", label: P("sumNeeds", { count }), act: "go-needs", bad: true },
  ]));
  paint("back", view.backLink(S.back));
  const on = S.pilot.data ? Object.values(S.pilot.data.settings).filter((rule) => rule?.enabled).length : 0;
  paint("tabs", TABS.filter((tab) => tab !== "missing" || servers.some((server) => server.features.includes("missing"))).filter((tab) => tab !== "activity" || servers.some((server) => server.features.includes("activity")))
    .map((tab) => `<button type="button" role="tab" id="dlc-tab-${tab}" data-act="tab" data-tab="${tab}" data-key="tab-${tab}" aria-controls="dlc-pane-${tab}" aria-selected="${S.tab === tab}" tabindex="${S.tab === tab ? 0 : -1}">${view.icon(SYMBOLS[tab])}<span>${esc(P(`tab${tab[0].toUpperCase()}${tab.slice(1)}`))}</span>${tab === "autopilot" && on ? `<b>${on}</b>` : ""}</button>`).join(""));
  drawTools();
}

function drawTools() {
  root.querySelector("[data-tools]").hidden = S.tab === "autopilot";
  paint("types", view.typeChips(S.servers, S.type));
  const can = (feature) => S.servers.some((server) => server.features.includes(feature));
  const modes = [["missing", "tabMissing"], ["soon", "notOut"], ["upgrades", "betterQuality"]].filter(([mode]) => can(FEATURE[mode]) && (mode !== "soon" || S.servers.some((server) => server.media_type === "movie")));
  paint("views", S.tab === "missing" ? view.chips("mode", modes.map(([value, key]) => ({ value, text: P(key) })), S.list.mode, P("tabMissing")) : S.tab === "activity" ? view.eventChips(S.log.filter) : "");
  if (S.tab === "library") return paint("filter", view.filterButton(library.filterCount() + Number(!!S.only), { act: "lib-filters", popup: "dialog" }));
  const filters = filterEntries();
  return paint("filter", filters.length ? view.filterButton(Number(!!S.only) + (S.tab === "missing" ? Number(S.list.follow) + Number(S.list.order !== ORDERS[0]) : 0)) : "");
}

function filterEntries() {
  const list = S.list;
  const entries = [];
  const radio = (label, on, run) => ({ label, icon: on ? "radio_button_checked" : "radio_button_unchecked", run });
  if (S.tab === "missing") {
    if (phone() && S.list.mode !== "soon" && missingGroups().some((group) => group.coming < group.items.length)) entries.push({ label: T("common.selection.select"), icon: "checklist", run: () => startPicking() });
    entries.push({ label: P("onlyFollowed"), icon: list.follow ? "check_box" : "check_box_outline_blank", run: () => { list.follow = !list.follow; unpick(); fill("missing"); } });
    entries.push({ section: T("common.labels.sort") }, ...ORDERS.map((order) => radio(P(`sort.${order}`), list.order === order, () => { list.order = order; restart(); })));
  }
  const servers = S.servers.filter((server) => !S.type || server.media_type === S.type);
  if (servers.some(many)) entries.push({ section: P("server") }, radio(P("allServers"), !S.only, () => chooseServer("")), ...servers.map((server) => radio(nameOf(server), S.only === server.id, () => chooseServer(server.id))));
  return entries;
}

function drawStage() {
  const queues = visible("queue");
  const groups = seenGroups();
  if (!queues.some((server) => S.queues.has(server.id))) return paint("stage", queues.every((server) => S.errors.has(server.id)) ? "" : WAITING());
  const lead = groups.find((group) => group.key === S.lead) || groups[0];
  if (lead) {
    paint("stage", view.stage(lead, { place: placeOf(lead.server), busy, swipe: groups.length > 1 }) + view.film(groups, lead.key));
    return tick();
  }
  if (S.query) return paint("stage", "");
  if (visible("arrivals").some((server) => !S.answered.has(`arrivals|${server.id}`) && !S.errors.has(server.id))) return paint("stage", WAITING());
  const found = arrivals(visible("arrivals"), S.arrivals, { watched: true }).groups;
  const coming = ahead(upcomingDays(visible("upcoming"), S.upcoming, today(), dayOf), FIRST_AHEAD);
  return paint("stage", view.idleStage({ arrival: found.find((group) => !group.watched) || found[0], coming, scenery: S.next?.[0]?.media || S.watchlist?.[0], today: today() }));
}

const hiddenCount = () => (S.query ? 0 : hiddenNotes().reduce((sum, { notes }) => sum + notes.length, 0));

function drawNeeds() {
  const hit = hits();
  const stuck = problems(visible("queue"), S.queues).filter(({ transfer }) => hit(transfer.media.title, transfer.name));
  const rows = [...stuck.map((row) => view.problemRow(row, { busy })), ...(S.query ? [] : notices().map(view.noticeRow))];
  paint("needs", view.needs(S.allNeeds ? rows : rows.slice(0, FIRST_NEEDS), stuck.filter((row) => row.transfer.problem.fix).length, rows.length, { busy, hidden: hiddenCount() }));
  return rows.length;
}

function shownNext() {
  const hit = hits();
  return nextUp((S.next || []).filter((show) => visible().some((server) => server.id === show.server) && hit(show.media.title)), S.servers || [], S.queues);
}

function drawOverview() {
  const hit = hits();
  drawStage();
  const needed = drawNeeds();
  const found = arrivals(visible("arrivals"), S.arrivals, { watched: S.watched || !!S.query });
  paint("ready", view.ready({ groups: found.groups.filter((group) => hit(group.media.title)), hidden: found.hidden }, { fresh: S.fresh, watched: S.watched }));
  const days = upcomingDays(visible("upcoming"), S.upcoming, today(), dayOf);
  paint("coming", view.comingUp(S.query ? days.map((entry) => ({ ...entry, rows: entry.rows.filter((row) => hit(row.media.title)) })) : days, today()));
  const kinds = new Set(visible().map((server) => server.media_type));
  paint("worth", view.worth(shownNext(), (S.watchlist || []).filter((item) => kinds.has(item.type) && hit(item.title)), { busy, marks: finder.marks }).trim());
  paint("storage", S.query ? "" : view.storage(disks(visible("storage"), S.states, S.queues), S.servers) + (needed ? "" : view.hiddenButton(hiddenCount())));
  paint("nothing", S.query && ["stage", "needs", "ready", "coming", "worth"].every((name) => slot(name).hidden) ? view.noMatch(S.query) : "");
}

const listErrors = (box) => [...box.errors].filter(([id]) => visible().some((server) => server.id === id)).map(([id, code]) => errorText(code, serverOf(id)?.label || id));
const hasMore = (box, feature) => visible(feature).some((server) => { const page = box.pages.get(server.id); return page && page.number * page.size < page.total; });

function missingGroups() {
  const box = S.list;
  const hit = hits();
  const servers = new Set(visible().map((server) => server.id));
  const rows = box.rows.filter(({ server, item }) => servers.has(server.id) && (box.mode === "upgrades" || (item.released === false) === (box.mode === "soon")));
  return groupMissing(rows, comingItems(S.servers || [], S.queues), box.order).filter((group) => (!box.follow || group.why) && hit(group.media.title));
}

function drawMissing() {
  const box = S.list;
  const feature = FEATURE[box.mode];
  const servers = visible(feature);
  paint("missing", view.missing({
    groups: missingGroups(), mode: box.mode, total: servers.reduce((count, server) => count + (box.pages.get(server.id)?.total || 0), 0), shown: box.rows.filter((row) => servers.includes(row.server)).length,
    more: hasMore(box, feature), loading: box.loading, held: box.run >= IN_A_ROW, errors: listErrors(box), picked: box.picked, picking: !!box.picking, busy, follow: box.follow, marks: finder.marks, query: S.query, today: today(), place: (server) => (many(server) ? view.ownName(server) : ""),
  }));
  tickTiles();
}

function drawActivity() {
  const box = S.log;
  const hit = hits();
  const servers = new Set(visible().map((server) => server.id));
  const rows = groupActivity(box.rows.filter((row) => servers.has(row.server.id) && (box.filter === "all" || row.event === box.filter) && hit(row.media.title, row.name)));
  paint("activity", view.activity({ rows: box.filter === "all" ? joinArrivals(rows) : rows, more: hasMore(box, "activity"), loading: box.loading, held: box.run >= IN_A_ROW, errors: listErrors(box), today: today(), place: placeOf, query: S.query }));
}

const drawPilot = () => paint("autopilot", view.autopilot({ data: S.pilot.data, profiles: S.profiles, previews: S.pilot.previews, busy, now: Date.now(), error: S.pilot.error, allWaiting: S.pilot.all, place: (id) => nameOf(serverOf(id)) }));

function draw() {
  if (!root || !S.servers) return;
  drawHead();
  for (const pane of root.querySelectorAll("[data-pane]")) pane.hidden = pane.dataset.pane !== S.tab;
  if (S.tab === "library") return library.draw();
  if (S.tab === "missing") return drawMissing();
  if (S.tab === "activity") return drawActivity();
  if (S.tab === "autopilot") return drawPilot();
  return drawOverview();
}

function tick() {
  if (shown() && S.tab === "missing") return tickTiles();
  if (!shown() || S.tab !== "overview") return;
  const now = Date.now();
  const groups = seenGroups();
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

function tickTiles() {
  const now = Date.now();
  const tiles = root.querySelectorAll(".dlc-tile.is-coming");
  if (!tiles.length) return;
  const groups = new Map(groupTransfers(S.servers, S.queues).map((group) => [group.key, group]));
  for (const node of tiles) {
    const group = groups.get(node.dataset.group);
    if (!group) continue;
    const { percent } = groupProgress(group, now);
    node.style.setProperty("--done", `${percent.toFixed(2)}%`);
    const text = group.state === "downloading" ? T("library.downloads.percent", { percent: Math.floor(percent) }) : view.stateText(group.state);
    const label = node.querySelector("[data-coming]");
    if (label && label.textContent !== text) label.textContent = text;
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
    paint("page", view.emptyState("download", P("noServers"), false, `<a class="cw-btn primary" href="#settings/providers">${view.icon("add_link")}<span>${esc(P("connect"))}</span></a>`));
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
  await Promise.all((keep ? visible(feature) : S.servers.filter((server) => server.features.includes(feature))).map(async (server) => {
    const page = box.pages.get(server.id);
    if (keep && page && page.number * page.size >= page.total) return;
    const number = keep && page ? page.number + 1 : 1;
    const data = await read(path, { server: server.id, page: number, ...values });
    if (S !== mine || turn !== box.turn) return;
    if (!data.ok) { box.errors.set(server.id, data.error); return; }
    box.errors.delete(server.id);
    box.pages.set(server.id, { number, size: data.page_size, total: data.total });
    if (number === 1) box.rows = box.rows.filter((row) => row.server.id !== server.id);
    box.rows.push(...(data.items ? data.items.map((item) => ({ server, item, page: number })) : data.events.map((event) => ({ ...event, server }))));
    draw();
  }));
  if (S !== mine || turn !== box.turn) return;
  box.loading = false;
  draw();
  more();
}

const readMissing = (keep = false) => readPages(S.list, FEATURE[S.list.mode], "missing", { ...(S.list.mode === "upgrades" ? { upgrades: "true" } : {}), order: S.list.order, profile: profile() }, keep);
const readActivity = (keep = false) => readPages(S.log, "activity", "activity", {}, keep);

function more() {
  if (S?.tab === "library") return library.more();
  const box = { missing: S?.list, activity: S?.log }[S?.tab];
  if (!box?.asked || box.loading || !shown() || box.run >= IN_A_ROW || box.errors.size) return;
  const end = root.querySelector(`[data-slot="${S.tab}"] .dlc-more`);
  if (!end || end.getBoundingClientRect().top > window.innerHeight + AHEAD || !hasMore(box, S.tab === "missing" ? FEATURE[S.list.mode] : "activity")) return;
  box.run += 1;
  void (S.tab === "missing" ? readMissing(true) : readActivity(true));
}

function scrolled() {
  if (!S) return;
  S.list.run = 0;
  S.log.run = 0;
  more();
}

function fill(tab = S.tab) {
  if (tab === "missing") S.list.run = 0;
  if (tab === "activity") S.log.run = 0;
  if (tab === "library") { draw(); return library.restart(); }
  draw();
  more();
}

function unpick() {
  library.unpick();
  if (S.list.picking) void S.list.picking.dismiss();
  S.list.picked.clear();
}

function restart() {
  unpick();
  Object.assign(S.list, { rows: [], pages: new Map(), errors: new Map(), run: 0 });
  void readMissing();
}

async function readPilot() {
  const mine = S;
  const { turn } = S.pilot;
  const data = await read("autopilot");
  if (S !== mine || turn !== S.pilot.turn) return;
  takePilot(data);
}

function takePilot(data) {
  clearTimeout(S.pilot.timer);
  S.pilot.turn += 1;
  if (data?.ok) Object.assign(S.pilot, { data, error: "" });
  else if (!S.pilot.data) S.pilot.error = P("failed");
  if (S.pilot.data?.running.length && S.tab === "autopilot" && shown()) S.pilot.timer = setTimeout(() => void readPilot(), PILOT_AFTER);
  draw();
}

function openTab() {
  if (S.tab === "library") return library.open();
  if (S.tab === "missing") return S.list.asked ? more() : readMissing();
  if (S.tab === "activity") return readActivity();
  if (S.tab === "autopilot") return readPilot();
  return undefined;
}

function address(tab) {
  const query = new URLSearchParams({ ...(tab === "overview" ? {} : { view: tab }), ...(S.back ? { returnTo: S.back.href } : {}) });
  return query.size ? `#downloads?${query}` : "#downloads";
}

function setTab(tab, focus = false) {
  if (!TABS.includes(tab) || S.tab === tab) return;
  const picking = S.list.picking || library.picking();
  if (picking) return void picking.dismiss(() => S && setTab(tab, focus));
  const top = window.scrollY;
  S.tops.set(S.tab, top);
  S.tab = tab;
  history.replaceState(history.state, "", address(tab));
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
  void refreshSoon(1500);
  return wrong ? false : searchParts(results);
}

async function follow(parts, groups) {
  if (!parts?.length || !groups.length) return;
  const found = await finder.follow(parts, groups);
  if (found) toast(view.searchText(found));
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
  const transfer = S.queues.get(server)?.transfers.find((row) => row.id === id);
  const parts = await act(op, [{ server, id }], [`${op}|${server}|${id}`], { retry: T("library.downloads.panel.searching"), remove: P("removed"), cancel: T("library.downloads.panel.cancelled") }[op]);
  if (parts && transfer) void follow(parts, [{ key: `transfer|${server}|${transfer.key}`, title: transfer.media.title || transfer.name, items: parts.flatMap((part) => part.items.map((item) => `${server}|${item}`)) }]);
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
  const { mode } = S.list;
  const wanted = groups.map((group) => ({ key: group.key, title: group.media.title, items: group.items.filter((item) => !item.busy) , server: group.server.id })).filter((group) => group.items.length);
  const items = wanted.flatMap((group) => group.items.map((item) => ({ server: group.server, id: item.id })));
  if (!items.length) return;
  if (items.length >= CONFIRM_FROM && !(await sure(P("search"), P("searchAsk", { count: items.length })))) return;
  if (!S) return;
  const parts = await act("search", items, [key, ...wanted.map((group) => `search|${group.key}`)].filter((value, index, all) => all.indexOf(value) === index), P("searchingCount", { count: wanted.length }));
  if (!parts) return;
  unpick();
  draw();
  void follow(parts, wanted.map((group) => ({ ...group, key: view.searchKey(mode, group), items: group.items.map((item) => `${group.server}|${item.id}`) })));
}

function startPicking(key = "") {
  if (!S.list.picking && phone()) S.list.picking = window.CW.MobileUI.layer(() => {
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

function togglePick(key) {
  if (!S.list.picked.delete(key)) return startPicking(key);
  return S.list.picked.size ? draw() : endPicking();
}

function chooseServer(id) {
  S.only = id;
  unpick();
  fill();
}

function setType(type) {
  if (S.type === type) return;
  S.type = type;
  if (S.only && serverOf(S.only)?.media_type !== type) S.only = "";
  unpick();
  fill();
}

function openSheet(html) {
  if (!html) return;
  root.querySelector(".dlc-dialog")?.remove();
  const dialog = document.createElement("dialog");
  dialog.className = "cw-hub-tool-dialog dlc-dialog";
  dialog.innerHTML = html;
  dialog.setAttribute("aria-label", dialog.querySelector("h2").textContent);
  dialog.addEventListener("click", (event) => { if (event.target === dialog) dialog.close(); });
  dialog.addEventListener("close", () => dialog.remove(), { once: true });
  root.querySelector(".dlc").append(dialog);
  if (window.CW?.MobileUI?.openDialog) window.CW.MobileUI.openDialog(dialog);
  else dialog.showModal();
  dialog.querySelector("h2").focus({ preventScroll: true });
}

async function closeSheet(node) {
  const dialog = node.closest("dialog");
  if (!dialog) return;
  dialog.close();
  if (phone()) await new Promise((resolve) => setTimeout(resolve, 60));
}

function openProblem(node) {
  const { server, id } = transferItem(node);
  const transfer = S.queues.get(server)?.transfers.find((row) => row.id === id);
  if (transfer?.problem) openSheet(view.problemSheet({ server: serverOf(server), transfer }, placeOf(serverOf(server))));
}

function openNotice(node) {
  if (node.dataset.notice === "waiting") return goWaiting();
  const row = notices().find((entry) => entry.id === node.dataset.notice);
  if (row) openSheet(view.noticeSheet(row));
}

async function setNote(node) {
  const mine = S;
  const { server, text } = node.dataset;
  const hidden = !!node.dataset.hidden;
  node.disabled = true;
  const data = await send("notes", { server, text, hidden });
  if (S !== mine) return;
  node.disabled = false;
  if (!data.ok) return void toast(P("failed"), false);
  for (const note of S.states.get(server)?.health || []) if (note.text === text) note.hidden = hidden;
  draw();
  const dialog = node.closest("dialog");
  const section = node.closest(".dlc-said");
  node.closest(".dlc-note-row").remove();
  if (!section.querySelector(".dlc-note-row")) section.remove();
  if (!dialog?.querySelector(".dlc-note-row")) return void dialog?.close();
  dialog.querySelector("h2").focus({ preventScroll: true });
}

function hold(event) {
  const node = event.target;
  if (node.matches(".dlc-frame")) return transferMenu(node);
  if (node.dataset.cell) return library.startPicking(node.dataset.cell);
  if (node.matches(".dlc-tile")) return startPicking(node.dataset.group);
  const menu = node.querySelector('[data-act="problem-menu"]');
  return menu ? problemMenu(menu) : undefined;
}

function moveLead(step) {
  const groups = seenGroups();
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
  const key = `${show.server}|${show.media.tmdb}`;
  const parts = await act("episodes", show.episodes.map((part) => ({ server: show.server, id: part.id })), [`episodes|${key}`], T("library.downloads.panel.searching"));
  if (parts) void follow(parts, [{ key: `next|${key}`, title: show.media.title, items: show.episodes.map((part) => `${show.server}|${part.id}`) }]);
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
  draw();
  return rule === "watchlist" && data.ok ? readPilot() : undefined;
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
  const value = node.type === "checkbox" ? node.checked : field === "profile" ? node.value : Number(node.value);
  const mine = S;
  const key = `rule|${rule || field}`;
  S.busy.add(key);
  const data = await send("autopilot", rule ? { [rule]: { [field]: value } } : { profile: value });
  if (S !== mine) return;
  S.busy.delete(key);
  if (!data.ok) toast(P("notSaved"), false);
  else if (node.type === "checkbox") toast(P(value ? "ruleOn" : "ruleOff"));
  if (rule) S.pilot.previews.delete(rule);
  else S.pilot.previews.clear();
  S.painted.delete("autopilot");
  if (data.ok) takePilot(data);
  else draw();
}

function pickList(node) {
  const { account, kind } = node.dataset;
  const mine = S;
  const key = `list|${account}|${kind}`;
  if (busy(key)) return;
  S.busy.add(key);
  draw();
  S.pilot.saving = S.pilot.saving.then(async () => {
    if (S !== mine) return;
    const chosen = S.pilot.data.settings.watchlist.accounts;
    const kinds = chosen[account] || [];
    const data = await send("autopilot", { watchlist: { accounts: { ...chosen, [account]: kinds.includes(kind) ? kinds.filter((value) => value !== kind) : [...kinds, kind] } } });
    if (S !== mine) return;
    S.busy.delete(key);
    S.pilot.previews.delete("watchlist");
    if (!data.ok) toast(P("notSaved"), false);
    takePilot(data.ok ? data : null);
  });
}

async function answerWaiting(node) {
  const { op, account = "", item = "" } = node.dataset;
  const mine = S;
  const key = item ? `wait|${account}|${item}` : "wait-all";
  const { wait: count, per_day: max } = S.pilot.data.watchlist;
  if (busy(key) || (!item && !(await sure(P(op === "skip" ? "waitNone" : "waitAll"), P(op === "skip" ? "waitNoneAsk" : "waitAllAsk", { count, max })))) || S !== mine) return;
  S.busy.add(key);
  draw();
  const data = await send("autopilot/waiting", { op, account, item });
  if (S !== mine) return;
  S.busy.delete(key);
  S.pilot.previews.delete("watchlist");
  toast(data.ok ? P(op === "skip" ? "waitSkipped" : "waitSent", { count: data.done }) : P("failed"), !!data.ok);
  takePilot(data);
}

function goWaiting() {
  setTab("autopilot");
  requestAnimationFrame(() => { const head = root?.querySelector("#dlc-wait"); head?.scrollIntoView({ block: "center" }); head?.focus({ preventScroll: true }); });
}

function click(event) {
  const node = event.target.closest?.("[data-act]");
  if (!node || !root.contains(node) || !S || node.disabled) return undefined;
  const { act: what } = node.dataset;
  const dialog = node.closest("dialog");
  if (what === "sheet-close") return void closeSheet(node);
  if (what === "note") return void setNote(node);
  if (dialog) return void closeSheet(node).then(() => S && run(what, node));
  return run(what, node);
}

function run(what, node) {
  if (what === "lib-filters") return library.openFilters();
  if (what.startsWith("lib-") && library.run(what, node)) { drawTools(); return undefined; }
  if (S.tab === "library" && what === "pick-all") return void library.pickAll();
  if (S.tab === "library" && what === "pick-none") return library.endPicking();
  if (what === "reload") { S.painted.clear(); return void load(); }
  if (what === "refresh" || what === "again") return void refresh();
  if (what === "add") return window.CW?.ItemActions?.openDownload({ type: firstType(visible()), server: S.only });
  if (what === "filter-menu") return window.CW?.CardActions?.open(node, filterEntries(), { title: T("common.labels.filters") });
  if (what === "type") return setType(node.dataset.value);
  if (what === "query-clear") { root.querySelector("[data-query]").value = ""; return setQuery(""); }
  if (what === "go-needs") return goNeeds();
  if (what === "problem") return openProblem(node);
  if (what === "notice") return openNotice(node);
  if (what === "hidden-notes") return openSheet(view.hiddenSheet(hiddenNotes()));
  if (what === "open-group") {
    const { group } = node.dataset;
    const row = missingGroups().find((one) => one.key === group);
    if (!row) return undefined;
    if ((S.list.picked.size || S.list.picking) && S.list.mode !== "soon" && row.coming < row.items.length) return togglePick(group);
    return openTitle(row.media, row.items.length === 1 ? row.items[0].media : row.media.season != null ? { season: row.items[0].media.season } : null, true);
  }
  if (what === "releases") return openTitle(node.dataset, node.dataset, true);
  if (what === "tab") return setTab(node.dataset.tab);
  if (what === "open") return openTitle(node.dataset, node.dataset, S.tab !== "overview" || !!node.closest('[data-slot="stage"],[data-slot="needs"],.dlc-dialog') || !node.isConnected);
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
    const mode = node.dataset.value;
    if (S.list.mode === mode) return undefined;
    const same = FEATURE[mode] === FEATURE[S.list.mode] && S.list.asked;
    S.list.mode = mode;
    if (!same) return restart();
    unpick();
    return fill();
  }
  if (what === "missing-more" || what === "activity-more") { fill(); return undefined; }
  if (what === "search") return void searchGroups(missingGroups().filter((group) => group.key === node.dataset.group), `search|${node.dataset.group}`);
  if (what === "search-picked") return void searchGroups(missingGroups().filter((group) => S.list.picked.has(group.key)), "search-picked");
  if (what === "pick-all") {
    for (const group of missingGroups()) if (group.coming < group.items.length) S.list.picked.add(group.key);
    return draw();
  }
  if (what === "pick-none") return endPicking();
  if (what === "event") { S.log.filter = node.dataset.value; return fill(); }
  if (what === "preview") return void preview(node.dataset.rule);
  if (what === "run") return void runRule(node.dataset.rule);
  if (what === "list-kind") return pickList(node);
  if (what === "wait-one" || what === "wait-all") return void answerWaiting(node);
  if (what === "wait-more") { S.pilot.all = true; return draw(); }
  if (what === "go-waiting") return goWaiting();
  if (what === "events") return void window.openEvents?.({ domain: "download", visibility: "all" });
  return undefined;
}

function change(event) {
  const node = event.target;
  if (node.dataset?.libField) { library.setField(node.dataset.libField, node.value); return drawTools(); }
  if (node.dataset?.pick) return S.tab === "library" ? library.togglePick(node.dataset.pick) : togglePick(node.dataset.pick);
  return node.dataset?.field ? void saveRule(node) : undefined;
}

function setQuery(text) {
  if (S.query === text) return;
  S.query = text;
  unpick();
  fill();
}

function input(event) {
  if (!event.target.matches?.("[data-query]")) return;
  clearTimeout(S.typing);
  S.typing = setTimeout(() => S && setQuery(event.target.value.trim()), TYPING);
}

function goNeeds() {
  setTab("overview");
  const node = slot("needs");
  const top = node.getBoundingClientRect().top + window.scrollY - (document.querySelector("body>header")?.offsetHeight || 0) - (phone() ? 64 : 24);
  setTimeout(() => window.scrollTo({ top, behavior: "smooth" }), phone() ? 80 : 0);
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
    else if (S.tab === "library") await library.refresh();
    else await openTab();
  }
  icon?.classList.remove("is-busy");
}

function frame() {
  if (root.querySelector(".dlc")) return;
  const slots = ["nothing", "stage", "needs", "ready", "coming", "worth", "storage"].map((name) => `<section class="dlc-part is-${name}" data-slot="${name}" hidden></section>`).join("");
  const pane = (tab, body) => `<div class="dlc-pane" role="tabpanel" id="dlc-pane-${tab}" aria-labelledby="dlc-tab-${tab}" data-pane="${tab}" hidden>${body}</div>`;
  root.innerHTML = `<div class="dlc"><div data-slot="back" hidden></div><div class="dlc-top"><div class="dlc-titles"><h1>${esc(P("title"))}</h1><div class="dlc-figures-top" data-slot="figures" hidden></div><p class="dlc-sr" data-slot="summary" role="status"></p></div><div class="dlc-top-tools">${button("refresh", "refresh", P("refresh"), {}, { only: true, key: "refresh" })}${button("add", "add_circle", P("add"), {}, { primary: true, key: "add", cls: "cw-hub-quick-add" })}</div></div>
    <div class="dlc-tabs dlc-scroll" role="tablist" aria-label="${esc(P("title"))}" data-slot="tabs"></div>${view.toolbar()}
    ${pane("overview", slots)}${pane("library", ["head", "errors", "empty", "rows", "foot", "bar"].map((name) => `<div data-slot="library-${name}"></div>`).join(""))}${["missing", "activity", "autopilot"].map((tab) => pane(tab, `<div data-slot="${tab}"></div>`)).join("")}</div>`;
  S.painted.clear();
  library.forgetDrawn();
}

function wake() {
  if (!S?.servers) return;
  if (!shown()) { clearTimeout(S.timer); clearTimeout(S.pilot.timer); return; }
  if (S.tab === "library") library.wake();
  if (Date.now() - S.polledAt > BUSY_EVERY) void poll();
  else plan();
}

const route = () => new URLSearchParams(String(window.location.hash).split("?")[1] || "");
const routeTab = () => route().get("view") || "";

function routeBack() {
  const from = route().get("returnTo");
  const back = from ? pageBackLink(from, window.location.href, "downloads") : null;
  return back?.href === "#main" ? null : back;
}

const DownloadsPage = {
  async mount(host) {
    if (!host) return;
    if (root === host && S?.servers?.length) {
      S.back = routeBack();
      setTab(routeTab() || "overview");
      S.painted.delete("page");
      return void refresh();
    }
    this.unmount();
    root = host;
    S = fresh();
    if (TABS.includes(routeTab())) S.tab = routeTab();
    S.back = routeBack();
    finder = newFinder(S);
    library = newLibrary(S);
    root.innerHTML = `<div data-slot="page"></div>`;
    paint("page", view.emptyState("progress_activity", P("reading"), true));
    root.addEventListener("click", click);
    root.addEventListener("change", change);
    root.addEventListener("input", input);
    root.addEventListener("keydown", keydown);
    root.addEventListener("cw:hold", hold);
    S.touch = new AbortController();
    wireStageSwipe(root, moveLead, S.touch.signal);
    rowSteps = wireRows(root, S.touch.signal);
    rise = wireAhead(root, S.touch.signal);
    window.addEventListener("scroll", scrolled, { passive: true, signal: S.touch.signal });
    S.tick = setInterval(tick, 1000);
    await load();
  },
  hide() {
    if (!S) return;
    clearTimeout(S.timer);
    clearTimeout(S.pilot.timer);
  },
  unmount() {
    library?.stop();
    if (S) {
      clearTimeout(S.timer);
      clearTimeout(S.pilot.timer);
      clearInterval(S.tick);
      S.touch?.abort();
    }
    root?.removeEventListener("click", click);
    root?.removeEventListener("change", change);
    root?.removeEventListener("input", input);
    root?.removeEventListener("keydown", keydown);
    root?.removeEventListener("cw:hold", hold);
    root?.replaceChildren();
    root = null;
    rowSteps = null;
    rise = null;
    S = null;
  },
};

const header = document.querySelector("body>header");
if (header && window.ResizeObserver) new ResizeObserver(() => document.documentElement.style.setProperty("--dlc-header", `${header.offsetHeight}px`)).observe(header);
window.CW?.MobileUI?.pullRefresh?.({
  scope: () => S?.tab || "",
  blocked: () => !shown() || !S?.servers?.length || !!S.list.picking || !!library.picking(),
  through: ".dlc-stage",
  refresh: (done) => void refresh().finally(done),
});
document.addEventListener("visibilitychange", wake);
window.addEventListener("cw:downloads-changed", () => { if (S?.servers) void refreshSoon(1500).then(() => { if (!S || !shown()) return; if (S.tab === "library") void library.open(); void readWanted(); }); });
window.addEventListener("cw:overview-profile-changed", () => { if (S?.servers) void (shown() ? refresh() : null); });

window.DownloadsPage = DownloadsPage;
