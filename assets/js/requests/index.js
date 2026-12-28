/* assets/js/requests/index.js */
/* CrossWatch - My requests page */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { createFinder, searchParts } from "../downloads/finder.js";
import { firstType, isoDay, matcher } from "../downloads/model.js";
import { wireRows } from "../downloads/rows.js";
import { wireStageSwipe } from "../downloads/swipe.js";
import { put } from "../downloads/view.js";
import { arrange, haveOf, hero, keepSeen, notAsked, partOf, spotlight, titleKey } from "./model.js";
import * as view from "./view.js";

const { R, T, button, esc } = view;
const BUSY_EVERY = 10000;
const IDLE_EVERY = 60000;
const STALE_AFTER = 300000;
const ROUNDS = 4;
const SHINE = 6000;
const TYPING = 160;
const MOVING = ["downloading", "importing"];
const OPEN = ["", "not_monitored"];

let root = null;
let toast = () => {};
let S = null;
let finder = null;
let rowSteps = null;

const viewing = () => String(window.CW?.ProfileViewAs?.id || "").trim();
const today = () => window.CW?.ProfileDateTime?.dayKey?.(Date.now() / 1000) || isoDay();
const shown = () => !!root && !document.hidden;
const writes = () => document.documentElement.dataset.cwPermWrite !== "off" && window.CW?.ItemActions?.canWrite?.() !== false;
const errorText = (code, name) => window.CW?.ItemActions?.downloadError?.(code, name) || T("library.downloads.errors.unreachable", { name });
const serverOf = (id) => S.servers.find((server) => server.id === id);
const nameOf = (id) => view.serverName(serverOf(id), S.servers);
const scoped = () => (S.everyone ? { everyone: "true" } : {});

function address(path, values = {}) {
  const query = new URLSearchParams(Object.entries({ ...values, ...(viewing() ? { user_profile: viewing() } : {}) }).filter(([, value]) => value !== "" && value != null));
  return `${path}${query.size ? `?${query}` : ""}`;
}

async function read(path, values = {}) {
  try {
    const res = await fetch(address(path.startsWith("/") ? path : `/api/requests/mine${path && `/${path}`}`, values), { credentials: "same-origin", cache: "no-store" });
    return await res.json();
  } catch {
    return { ok: false, error: "unreachable" };
  }
}

async function send(path, body) {
  try {
    const res = await fetch(address(`/api/requests/${path}`), { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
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
  put(node, html);
  node.hidden = !html;
  S.painted.set(name, html);
  for (const [key, left] of scrolls) {
    const row = node.querySelector(`[data-scroll="${key}"]`);
    if (row) row.scrollLeft = left;
  }
  rowSteps?.(node);
  if (active) [...node.querySelectorAll("[data-key]")].find((row) => row.dataset.key === active)?.focus({ preventScroll: true });
}

function options() {
  const kinds = new Map();
  for (const server of S.servers) kinds.set(server.kind, (kinds.get(server.kind) || 0) + 1);
  return {
    marks: finder.marks,
    admin: S.admin, write: writes(), everyone: S.everyone, today: today(), fresh: S.fresh, busy: (key) => S.busy.has(key),
    people: new Map(S.people.map((person) => [person.id, { ...person, label: person.label || R("admin") }])),
    many: (id) => kinds.get(serverOf(id)?.kind) > 1, serverName: nameOf,
  };
}

function found() {
  const hit = matcher(S.query);
  const rows = [...S.rows.values()].filter((row) => (!S.everyone || !S.person || row.owner === S.person) && (!S.type || row.media.type === S.type) && hit(row.media.title));
  return arrange(rows, new Map([...S.live.values()].flat().map((entry) => [entry.id, entry])), S.everyone ? new Map() : S.seen);
}

function draw() {
  if (!root || !S?.servers) return;
  const groups = found();
  const V = options();
  S.groups = new Map(Object.values(groups).flat().map((group) => [group.key, group]));
  const any = S.groups.size > 0;
  const hit = matcher(S.query);
  const fits = (media) => (!S.type || media.type === S.type) && hit(media.title);
  paint("summary", esc(view.summary(groups, any)));
  root.querySelector("[data-tools]").hidden = !S.rows.size && !S.query && !S.type && !S.everyone;
  paint("types", view.typeChips(S.servers, S.type));
  paint("views", S.admin && S.people.some((person) => person.id !== "admin") ? view.scope(S.everyone) : "");
  paint("filter", S.everyone && S.people.length > 1 ? view.filterButton(Number(!!S.person)) : "");
  paint("notice", S.errors.size ? [...S.errors.keys()].map((id) => `<p>${view.icon("cloud_off")}<span>${esc(R("down", { name: nameOf(id) }))}</span>${button("reload", "refresh", T("profile.media.tryAgain"), {}, { quiet: true, key: `retry-${id}` })}</p>`).join("") : "");
  const top = hero(groups, S.lead, V.today, view.dayOf);
  const asked = haveOf([...S.rows.values()].filter((row) => row.mine));
  const wanted = S.everyone ? [] : notAsked(S.watchlist, [...S.rows.values()], new Set(S.servers.map((server) => server.media_type))).filter(fits);
  const nexts = S.everyone ? [] : S.nexts.filter((show) => fits(show.media));
  const popular = S.everyone ? [] : (S.popular || []).filter(fits).map((item) => ({ ...item, asked: asked.has(titleKey(item)), download: asked.get(titleKey(item)) || item.download })).map((item) => ({ ...item, free: !item.asked && OPEN.includes(item.download) }));
  S.picks = top || any || S.query || !S.popular ? [] : spotlight(popular.filter((item) => item.free), wanted);
  if (top) paint("stage", view.stage(top, V, groups.coming.length > 1) + view.film(groups.coming, top.group.key));
  else if (any || S.query) paint("stage", S.query && !any && !wanted.length && !nexts.length && !popular.length ? view.noMatch(S.query) : "");
  else if (S.everyone && S.person) paint("stage", view.emptyState("inbox", R("nobody", { name: V.people.get(S.person)?.label || "" })));
  else if (S.type && S.rows.size) paint("stage", "");
  else if (S.picks.length) paintSpot(V);
  else paint("stage", S.everyone || (S.popular && S.known) ? view.welcome(nexts[0]?.media, V.write) : waiting());
  paint("wrong", view.wrong(groups.wrong, V));
  paint("ready", view.ready(groups.ready, V));
  paint("looking", view.looking(groups.looking, V));
  paint("soon", view.soon(groups.soon, V));
  paint("ideas", S.everyone ? "" : view.ideas(nexts, wanted, V));
  paint("popular", view.popular(popular, V));
  paint("done", view.done(groups.done, V, S.done) + (S.cut ? `<p class="dlc-note">${esc(R("cut"))}</p>` : ""));
  tick();
}

function paintSpot(V) {
  const at = Math.max(0, S.picks.findIndex((item) => titleKey(item) === S.spot));
  const item = S.picks[at];
  if (S.spot !== titleKey(item)) Object.assign(S, { spot: titleKey(item), before: null });
  paint("stage", view.spotlight(S.picks, item, V, { before: S.before, still: S.still }));
  if (!S.still && S.picks.length > 1) view.ahead(S.picks[(at + 1) % S.picks.length]);
}

function showSpot(key) {
  const before = S.picks.find((item) => titleKey(item) === S.spot);
  if (!before || key === S.spot) return;
  Object.assign(S, { spot: key, before });
  const left = root.querySelector(".req-picks")?.scrollLeft || 0;
  draw();
  const strip = root.querySelector(".req-picks");
  const frame = strip?.querySelector('[aria-pressed="true"]');
  if (!frame) return;
  strip.scrollLeft = left;
  strip.scrollTo({ left: frame.parentElement.offsetLeft - strip.offsetLeft - 12, behavior: "smooth" });
}

function moveSpot(step) {
  if (S.picks.length < 2) return;
  const at = S.picks.findIndex((item) => titleKey(item) === S.spot);
  showSpot(titleKey(S.picks[(at + step + S.picks.length) % S.picks.length]));
}

function turn(event) {
  if (event.animationName !== "req-turn" || !S?.picks.length || S.still) return;
  S.turns += 1;
  if (S.turns >= S.picks.length) S.still = true;
  moveSpot(1);
}

function tick() {
  if (!shown() || !S?.groups) return;
  const now = Date.now();
  const write = (node, text) => { if (node && node.textContent !== text) node.textContent = text; };
  const card = root.querySelector(".dlc-stage.is-live");
  const lead = card && S.groups.get(card.querySelector("[data-group]")?.dataset.group);
  if (lead?.live) {
    const text = view.liveText(lead.live, now);
    card.style.setProperty("--done", `${text.percent.toFixed(2)}%`);
    write(card.querySelector("[data-percent]"), view.percentText(text.percent));
    write(card.querySelector("[data-left]"), text.left);
    card.querySelector("[role=progressbar]")?.setAttribute("aria-valuenow", String(Math.floor(text.percent)));
  }
  for (const frame of root.querySelectorAll(".dlc-frame")) {
    const live = S.groups.get(frame.dataset.group)?.live;
    if (!live) continue;
    const { percent } = view.liveText(live, now);
    frame.style.setProperty("--done", `${percent.toFixed(2)}%`);
    write(frame.querySelector("[data-frame]"), live.state === "downloading" ? view.percentText(percent) : view.stateText(live.state));
  }
}

function take(rows) {
  for (const row of rows) if (S.rows.has(row.id)) S.rows.set(row.id, row);
}

const current = (seq) => S?.seq === seq;

async function poll(seq = S?.seq) {
  if (!S?.servers || S.polling === seq) return;
  S.polling = seq;
  clearTimeout(S.timer);
  const landed = [];
  await Promise.all(S.servers.map(async (server) => {
    if (![...S.rows.values()].some((row) => row.server === server.id)) return;
    const data = await read("live", { server: server.id, ...scoped() });
    if (!current(seq)) return;
    if (!data.ok) { S.errors.set(server.id, data.error); return; }
    S.errors.delete(server.id);
    const before = S.live.get(server.id);
    const after = keepSeen(before, data.downloads, Date.now());
    const still = new Map(after.map((entry) => [entry.id, entry]));
    landed.push(...(before || []).filter((entry) => !still.has(entry.id) || (still.get(entry.id).episodes.length < entry.episodes.length)).map((entry) => entry.id));
    S.live.set(server.id, after);
  }));
  if (!current(seq)) return;
  S.polling = -1;
  S.polledAt = Date.now();
  draw();
  plan();
  if (landed.length) void arrived(landed, seq);
}

function plan() {
  clearTimeout(S?.timer);
  if (!S?.servers || !shown()) return;
  const moving = [...S.live.values()].flat().some((entry) => MOVING.includes(entry.state));
  const open = [...S.rows.values()].some((row) => row.state !== "available" || row.more);
  if (moving || open) S.timer = setTimeout(() => void poll(), moving ? BUSY_EVERY : IDLE_EVERY);
}

const checkOnly = (ids, seq) => Promise.all(S.servers.map(async (server) => {
  const mine = ids.filter((id) => S.rows.get(id)?.server === server.id);
  if (!mine.length) return;
  const data = await read("check", { server: server.id, ids: mine.slice(0, 24).join(","), ...scoped() });
  if (current(seq) && data.ok) take(data.requests);
}));

async function arrived(ids, seq) {
  const before = new Map(ids.map((id) => [id, S.rows.get(id)?.have || 0]));
  await checkOnly(ids, seq);
  if (!current(seq)) return;
  const fresh = ids.map((id) => S.rows.get(id)).filter((row) => row && row.have > before.get(row.id));
  if (fresh.length) await readSeen(seq);
  if (!current(seq)) return;
  const shine = new Set(fresh.map((row) => `${row.server}|${titleKey(row.media)}`));
  S.fresh = shine;
  setTimeout(() => shine.clear(), SHINE);
  draw();
  if (fresh.length) toast(fresh.length === 1 ? R("landedOne", { title: fresh[0].media.title }) : R("landedMany", { count: fresh.length }));
}

async function check(server, seq) {
  let grown = false;
  for (let round = 0; round < ROUNDS; round += 1) {
    const data = await read("check", { server: server.id, since: S.since, ...scoped() });
    if (!current(seq)) return false;
    if (!data.ok || data.error) {
      S.errors.set(server.id, data.error);
      draw();
      return grown;
    }
    grown ||= data.requests.some((row) => row.have !== S.rows.get(row.id)?.have);
    take(data.requests);
    draw();
    if (!data.left) break;
  }
  return grown;
}

async function readSeen(seq) {
  const data = await read("watched", { profile: viewing() || String(window.CW?.OverviewProfile?.id || "") });
  if (current(seq) && data.ok) S.seen = new Map(data.requests.map((row) => [row.id, row]));
}

async function readIdeas(seq) {
  await Promise.all([
    read("next", { profile: String(window.CW?.OverviewProfile?.id || "") }).then((data) => { if (current(seq) && data.ok) S.nexts = data.shows; }),
    read("/api/profile/watchlist", { download: "missing", page_size: "24" }).then((data) => {
      if (!current(seq)) return;
      S.known = true;
      if (Array.isArray(data?.items)) S.watchlist = data.items.map((item) => ({ type: item.type === "movie" ? "movie" : "show", tmdb: String(item.tmdb || item.ids?.tmdb || ""), title: item.title || "", year: item.year || "" })).filter((item) => /^\d+$/.test(item.tmdb));
      draw();
    }),
  ]);
  if (current(seq)) draw();
}

async function readPopular(seq) {
  const data = await read("popular");
  if (!current(seq)) return;
  if (data.ok) S.popular = data.titles.map((row) => ({ type: row.type, tmdb: String(row.tmdb), title: row.title, year: row.year || "", overview: row.overview, score: Number(row.vote_average) || 0, rank: row.rank, download: row.download || "" }));
  else S.popular ||= [];
  draw();
}

const waiting = () => `<div class="dlc-stage is-loading" role="status"><span class="dlc-sr">${esc(T("library.downloads.page.reading"))}</span></div>`;

function page(html) {
  S.painted.clear();
  root.innerHTML = `<div class="dlc req">${html}</div>`;
}

async function load(changed = false) {
  const seq = ++S.seq;
  S.reading = true;
  const data = await read("", scoped());
  if (!current(seq)) return;
  S.reading = false;
  if (!data.ok && data.error !== "no_profile" && S.servers) {
    toast(R("failed"), false);
    return void plan();
  }
  if (!data.ok || !data.servers.length) {
    S.servers = null;
    if (!data.ok && data.error !== "no_profile") return void page(view.emptyState("cloud_off", R("failed"), false, button("reload", "refresh", T("profile.media.tryAgain"), {}, { key: "reload" })));
    return void page(view.emptyState("download", R(data.admin ? "noServerAdmin" : "noServer"), false, data.admin ? `<a class="cw-btn primary" href="/#settings/providers">${view.icon("add_link")}<span>${esc(T("library.downloads.page.connect"))}</span></a>` : ""));
  }
  Object.assign(S, { servers: data.servers, people: data.people, admin: data.admin, cut: data.cut, since: data.now, rows: new Map(data.requests.map((row) => [row.id, row])), loadedAt: Date.now() });
  if (S.person && !S.people.some((person) => person.id === S.person)) S.person = "";
  frame();
  draw();
  if (changed && S.complete) {
    await Promise.all([poll(seq), checkOnly(data.requests.filter((row) => !row.checked_at).map((row) => row.id), seq)]);
    return void (current(seq) && draw());
  }
  S.complete = false;
  await Promise.all([
    poll(seq),
    Promise.all([S.everyone ? null : readSeen(seq).then(() => current(seq) && draw()), ...S.servers.map((server) => check(server, seq))])
      .then(async ([, ...grown]) => {
        if (S.everyone || !current(seq) || !grown.includes(true)) return;
        await readSeen(seq);
        if (current(seq)) draw();
      }),
    S.everyone ? null : readIdeas(seq),
    S.everyone ? null : readPopular(seq),
  ]);
  if (current(seq)) S.complete = true;
}

async function refresh() {
  const symbol = root?.querySelector('[data-act="refresh"]');
  symbol?.classList.add("is-busy");
  await load();
  symbol?.classList.remove("is-busy");
}

function openTitle(node, downloads) {
  const modal = window.CW?.ProfileMediaModal;
  const { type, tmdb, title, year, season, episode } = node.dataset;
  const item = { type: type === "movie" ? "movie" : "show", tmdb, ids: { tmdb }, title, year: Number(year) || undefined };
  if (!modal?.canOpen?.(item)) return;
  const place = item.type === "show" && season ? { season: Number(season), ...(Number(episode) ? { episode: Number(episode) } : {}) } : null;
  void modal.open(item, downloads ? { downloads: place || {} } : place ? { view: place } : {});
}

const openGroup = (group) => openTitle({ dataset: { type: group.media.type, tmdb: String(group.media.tmdb || ""), title: group.media.title, year: group.media.year, season: partOf(group)?.season ?? "", episode: partOf(group)?.episode ?? "" } }, group.place !== "ready" && group.place !== "done");
const download = (media) => window.CW?.ItemActions?.openHistory({ item: { type: media.type, title: media.title, year: media.year, ids: { tmdb: String(media.tmdb) } }, action: "download", direct: true });

function menu(node) {
  const group = S.groups.get(node.dataset.group || node.querySelector("[data-group]")?.dataset.group);
  if (!group) return;
  const entries = [];
  if (group.media.tmdb) entries.push({ label: T("library.downloads.page.openTitle"), icon: "info", run: () => openGroup(group) });
  if (writes()) {
    if (["looking", "wrong"].includes(group.place) && !group.live) entries.push({ label: R(group.place === "wrong" ? "again" : "searchAgain"), icon: "autorenew", run: () => void again(group) });
    entries.push({ label: R("remove"), icon: "playlist_remove", danger: true, run: () => void remove(group) });
  }
  if (entries.length) window.CW?.CardActions?.open(node, entries, { title: group.media.title });
}

async function again(group) {
  if (S.busy.has(group.key)) return;
  const { row, media } = group;
  if (row.state === "not_monitored" && media.type === "show" && !row.seasons.length && !row.episodes.length) return void download(media);
  const mine = S;
  S.busy.add(group.key);
  draw();
  const data = await send("mine/again", { id: row.id });
  if (S !== mine) return;
  S.busy.delete(group.key);
  if (!data.ok) toast(data.message || errorText(data.reason || data.error, serverOf(row.server)?.label || ""), false);
  else toast(R("askedAgain"));
  draw();
  if (!data.ok) return;
  void follow([{ ...data, ok: true }], { key: group.key, title: media.title });
  await load(true);
}

async function follow(results, group) {
  const parts = searchParts(results);
  if (!parts.length) return false;
  const found = await finder.follow(parts, [{ ...group, items: parts.flatMap((part) => part.items.map((item) => `${part.server}|${item}`)) }]);
  if (found) toast(view.searchText(found));
  return !!found?.found;
}

async function remove(group) {
  const message = R("removeAsk", { title: group.media.title });
  const sure = window.CW?.MobileUI?.confirm ? await window.CW.MobileUI.confirm({ title: R("remove"), message, confirmLabel: R("remove"), danger: false }) : window.confirm(message);
  if (!sure || !S) return;
  const mine = S;
  const data = await send("mine/remove", { ids: group.ids });
  if (S !== mine) return;
  if (!data.ok) return void toast(R("failed"), false);
  for (const id of group.ids) S.rows.delete(id);
  draw();
  toast(R("removed"));
  if (S.reading) void load();
}

async function getEpisodes(node) {
  const show = S.nexts.find((row) => row.server === node.dataset.server && String(row.media.tmdb) === node.dataset.tmdb);
  const key = `episodes|${node.dataset.server}|${node.dataset.tmdb}`;
  if (!show || S.busy.has(key)) return;
  const mine = S;
  S.busy.add(key);
  draw();
  const data = await send("episodes", { episodes: show.episodes.map((part) => ({ server: show.server, id: part.id })) });
  if (S !== mine) return;
  S.busy.delete(key);
  const wrong = data.results?.find((row) => !row.ok);
  if (!data.ok) toast(errorText(wrong?.reason || data.error, serverOf(show.server)?.label || ""), false);
  else toast(T("library.downloads.panel.searching"));
  if (data.ok) {
    const target = `${show.server}|show:${show.media.tmdb}`;
    const done = () => { if (S !== mine) return; S.nexts = S.nexts.filter((row) => row !== show); draw(); };
    if (searchParts(data.results).length) void follow(data.results, { key: `next|${show.server}|${show.media.tmdb}`, title: show.media.title, target }).then((found) => found && done());
    else done();
    void soon();
  }
  draw();
}

async function soon() {
  const mine = S;
  for (const [wait, run] of [[800, () => load(true)], [6000, () => poll()]]) {
    await new Promise((resolve) => setTimeout(resolve, wait));
    if (S !== mine || !shown()) return;
    await run();
  }
}

function moveStage(step) {
  if (!S.picks.length) return moveLead(step);
  S.still = true;
  moveSpot(step);
  return window.CW?.MobileUI?.feedback?.();
}

function moveLead(step) {
  const groups = found().coming;
  if (groups.length < 2) return;
  const at = Math.max(0, groups.findIndex((group) => group.key === S.lead));
  S.lead = groups[(at + step + groups.length) % groups.length].key;
  draw();
  root.querySelector(".dlc-stage")?.classList.add(step > 0 ? "is-from-end" : "is-from-start");
  const strip = root.querySelector(".dlc-film");
  const frame = strip?.querySelector('[aria-pressed="true"]');
  if (frame) strip.scrollTo({ left: frame.parentElement.offsetLeft - strip.offsetLeft - 12, behavior: "smooth" });
  window.CW?.MobileUI?.feedback?.();
}

function setScope(everyone) {
  if (S.everyone === everyone) return;
  finder = newFinder();
  Object.assign(S, { everyone, person: "", lead: "", rows: new Map(), live: new Map(), seen: new Map(), fresh: new Set() });
  void load();
}

function click(event) {
  const node = event.target.closest?.("[data-act]");
  if (!node || !root.contains(node) || !S) return undefined;
  const { act } = node.dataset;
  if (node.closest(".req-spot")) S.still = true;
  if (act === "spot") return showSpot(node.dataset.spot);
  if (act === "refresh" || act === "reload") return void refresh();
  if (act === "ask") return window.CW?.ItemActions?.openDownload({ type: firstType(S.servers) });
  if (act === "scope") return setScope(node.dataset.value === "everyone");
  if (act === "type") { S.type = node.dataset.value; return draw(); }
  if (act === "filter-menu") return pickPerson(node);
  if (act === "query-clear") { root.querySelector("[data-query]").value = ""; S.query = ""; return draw(); }
  if (act === "releases") return openTitle(node, true);
  if (act === "open") return openTitle(node, ["looking", "soon", "wrong"].includes(S.groups.get(node.dataset.group || node.closest("[data-group]")?.dataset.group)?.place) || !!node.closest(".dlc-stage:is(.is-live,.is-looking,.is-soon)"));
  if (act === "lead") { S.lead = node.dataset.group; return draw(); }
  if (act === "menu") return menu(node);
  if (act === "again") { const group = S.groups.get(node.dataset.group); return group ? void again(group) : undefined; }
  if (act === "done") { S.done = !S.done; return draw(); }
  if (act === "episodes") return void getEpisodes(node);
  if (act === "request") return download(node.dataset);
  return undefined;
}

function pickPerson(node) {
  const choice = (label, id) => ({ label, icon: S.person === id ? "radio_button_checked" : "radio_button_unchecked", run: () => { S.person = id; draw(); } });
  window.CW?.CardActions?.open(node, [choice(R("everyone"), ""), ...[...options().people.values()].map((person) => choice(person.label, person.id))], { title: R("show") });
}

function input(event) {
  if (!event.target.matches?.("[data-query]")) return;
  clearTimeout(S.typing);
  S.typing = setTimeout(() => { S.query = event.target.value.trim(); draw(); }, TYPING);
}

function newFinder() {
  const mine = createFinder({
    read: ({ server, commands, items, since }) => read("search", { server, commands: commands.join(), items: items.join(), since }),
    settled: () => poll(),
    coming: (group) => (S.groups.get(group.target || group.key)?.live ? group.items : []),
    change: () => draw(),
    alive: () => finder === mine,
  });
  return mine;
}

function frame() {
  if (slot("stage")) return;
  const part = (name) => `<section class="dlc-part is-${name}" data-slot="${name}" hidden></section>`;
  page(`<div class="dlc-top"><div class="dlc-titles"><h1>${esc(R("title"))}</h1><p data-slot="summary" role="status"></p></div><div class="dlc-top-tools">${S.admin ? `<a class="cw-btn is-quiet req-all" href="/#downloads?returnTo=%2Frequests">${view.icon("download")}<span>${esc(R("all"))}</span></a>` : ""}${button("refresh", "refresh", T("library.downloads.page.refresh"), {}, { only: true, key: "refresh" })}${writes() ? button("ask", "add_circle", R("ask"), {}, { primary: true, key: "ask", cls: "cw-hub-quick-add" }) : ""}</div></div>
    ${view.toolbar()}<div class="req-notice" role="status" data-slot="notice" hidden></div>
    <div class="req-parts">${["stage", "wrong", "ready", "looking", "soon", "ideas", "popular", "done"].map(part).join("")}</div>`);
}

function wake() {
  if (!S?.servers) return;
  if (!shown()) return void clearTimeout(S.timer);
  if (Date.now() - S.loadedAt > STALE_AFTER) void load();
  else if (Date.now() - S.polledAt > BUSY_EVERY) void poll();
  else plan();
}

export async function mount(host, { notify } = {}) {
  root = host;
  toast = notify || toast;
  S = {
    seq: 0, reading: false, complete: false, servers: null, people: [], admin: false, everyone: false, person: "", type: "", query: "", cut: false, since: 0, rows: new Map(), live: new Map(), seen: new Map(), errors: new Map(),
    nexts: [], watchlist: [], popular: null, known: false, picks: [], spot: "", before: null, still: false, turns: 0, groups: new Map(), busy: new Set(), fresh: new Set(), painted: new Map(), lead: "", done: false, timer: 0, polling: -1, polledAt: 0, loadedAt: 0,
  };
  finder = newFinder();
  root.addEventListener("click", click);
  root.addEventListener("input", input);
  root.addEventListener("animationend", turn);
  root.addEventListener("cw:hold", (event) => menu(event.target));
  wireStageSwipe(root, moveStage, undefined);
  rowSteps = wireRows(root);
  window.CW?.MobileUI?.pullRefresh?.({ blocked: () => !shown() || !S.servers, through: ".dlc-stage", refresh: (done) => void refresh().finally(done) });
  document.addEventListener("visibilitychange", wake);
  window.addEventListener("cw:downloads-changed", () => { if (S.servers) void soon(); });
  setInterval(tick, 1000);
  page(waiting());
  await load();
}
