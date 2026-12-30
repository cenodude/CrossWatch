/* assets/js/downloads/view.js */
/* CrossWatch - Downloads page markup */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { episodeRange, groupLog, groupProgress, isoDay, mediaKey, shortRange } from "./model.js";

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
export const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
export const P = (key, vars) => T(`library.downloads.page.${key}`, vars);
const PANEL = (key, vars) => T(`library.downloads.panel.${key}`, vars);
export const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
export const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;

const FILM = 24;
const HELP = /^https:\/\/wiki\.servarr\.com\//;
export const number = (value, digits = 0) => new Intl.NumberFormat(I18N()?.locale || undefined, { maximumFractionDigits: digits }).format(value);
export const when = (options) => window.CW?.ProfileDateTime?.formatter?.(options) || new Intl.DateTimeFormat(I18N()?.locale || undefined, options);

export function sizeText(bytes) {
  const gb = (Number(bytes) || 0) / 1024 ** 3;
  if (gb <= 0) return "";
  if (gb >= 1024) return `${number(gb / 1024, 1)} TB`;
  return gb >= 1 ? `${number(gb, gb >= 100 ? 0 : 1)} GB` : `${number(Math.max(1, gb * 1024))} MB`;
}

export const speedText = (bytes) => bytes > 0 ? P("perSecond", { size: bytes >= 1024 ** 2 ? `${number(bytes / 1024 ** 2, 1)} MB` : `${number(Math.max(1, bytes / 1024))} KB` }) : "";

export function timeText(seconds) {
  const minutes = Math.ceil((Number(seconds) || 0) / 60);
  if (!minutes) return "";
  if (minutes >= 1440) return P("daysHours", { d: Math.floor(minutes / 1440), h: Math.floor((minutes % 1440) / 60) });
  return minutes >= 60 ? T("profile.media.hoursMinutes", { h: Math.floor(minutes / 60), m: minutes % 60 }) : T("profile.media.minutes", { m: minutes });
}

export function agoText(at, now = Date.now()) {
  const minutes = Math.max(1, Math.round((now - at) / 60000));
  const say = new Intl.RelativeTimeFormat(I18N()?.locale || undefined, { numeric: "auto" });
  if (minutes < 60) return say.format(-minutes, "minute");
  if (minutes < 1440) return say.format(-Math.round(minutes / 60), "hour");
  return say.format(-Math.round(minutes / 1440), "day");
}

export const dayOf = (at) => (at.length > 10 ? window.CW?.ProfileDateTime?.dayKey?.(Date.parse(at) / 1000) || isoDay(new Date(at)) : at);

const kindOf = (media) => (media.type === "movie" ? "movie" : "tv");
const choice = (media) => window.CW?.ArtChoice?.param?.(kindOf(media), media.tmdb) || "";
export const BLANK = "/assets/img/placeholder_poster.svg?v=2";
const poster = (media, size = "w342") => media?.tmdb ? `/art/tmdb/${kindOf(media)}/${encodeURIComponent(media.tmdb)}?fallback=2&size=${size}${choice(media)}` : BLANK;
export const backdrop = (media, size = "w1280") => media?.tmdb ? `/art/tmdb/${kindOf(media)}/${encodeURIComponent(media.tmdb)}?fallback=2&kind=backdrop&av=${document.documentElement.dataset.cwArt || "t"}&size=${size}${choice(media)}` : "";
export const logo = (media) => `/art/tmdb/${kindOf(media)}/${encodeURIComponent(media.tmdb)}?kind=logo&av=${document.documentElement.dataset.cwArt || "t"}&size=w500${choice(media)}`;
export const cover = (media, size, attrs = "") => `<img src="${esc(poster(media, size))}" alt="" loading="lazy" decoding="async" onerror="this.onerror=null;this.src='${BLANK}'"${attrs}>`;

export function put(node, html) {
  const keyOf = (img) => `${img.className}|${img.getAttribute("src")}`;
  const old = new Map();
  for (const img of node.querySelectorAll("img")) old.set(keyOf(img), [...(old.get(keyOf(img)) || []), img]);
  const made = document.createElement("template");
  made.innerHTML = html;
  const back = [];
  for (const img of old.size ? made.content.querySelectorAll("img") : []) {
    const same = old.get(keyOf(img))?.shift();
    if (!same) continue;
    const spot = document.createComment("");
    img.replaceWith(spot);
    back.push([spot, same]);
  }
  node.replaceChildren(made.content);
  for (const [spot, img] of back) spot.replaceWith(img);
}

const src = (server) => window.CW?.ProviderMeta?.logoPath?.(server.kind) || "";
export const logoOf = (server) => (src(server) ? `<img src="${esc(src(server))}" alt="">` : icon(server.media_type === "movie" ? "movie" : "live_tv"));
export const kindName = (type) => T(type === "movie" ? "common.media.movies" : "common.media.shows");

export const ownName = (server) => String(server?.label || "").split(" · ").slice(1).join(" · ");

export function serverName(server, servers = []) {
  const same = servers.filter((row) => row.media_type === server?.media_type).length > 1;
  return server ? [kindName(server.media_type), same ? ownName(server) : ""].filter(Boolean).join(" · ") : "";
}

export const data = (values) => Object.entries(values).map(([key, value]) => (value == null || value === "" ? "" : ` data-${key}="${esc(value)}"`)).join("");
export function button(act, symbol, label, values = {}, { primary = false, quiet = false, only = false, busy = false, key = "", menu = false, danger = false, cls = "" } = {}) {
  const names = ["cw-btn", primary && "primary", quiet && "is-quiet", only && "is-icon", busy && "is-busy", danger && "is-danger", cls].filter(Boolean).join(" ");
  return `<button type="button" class="${names}" data-act="${act}"${data({ ...values, key })}${busy ? " disabled" : ""}${menu ? ' aria-haspopup="menu"' : ""}${only ? ` aria-label="${esc(label)}" title="${esc(label)}"` : ""}>${symbol ? icon(busy ? "progress_activity" : symbol) : ""}${only ? "" : `<span>${esc(label)}</span>`}</button>`;
}

export function chips(act, entries, current, label) {
  return `<div class="cw-hub-records-chips" role="group" aria-label="${esc(label)}">${entries.map(({ value, text, logo = "", count = "" }) => `<button type="button" class="${value === current ? "active" : ""}" data-act="${act}" data-value="${esc(value)}" data-key="${act}-${esc(value)}" aria-pressed="${value === current}">${logo}<span>${esc(text)}</span>${count === "" ? "" : `<strong>${esc(count)}</strong>`}</button>`).join("")}</div>`;
}

export function typeChips(servers, current) {
  const of = (type) => servers.find((server) => server.media_type === type);
  if (!of("movie") || !of("show")) return "";
  return chips("type", [{ value: "", text: T("profile.types.all") }, ...["movie", "show"].map((type) => ({ value: type, text: kindName(type), logo: logoOf(of(type)) }))], current, T("tracker.filters.type"));
}

export function toolbar({ filters = true } = {}) {
  return `<div class="cw-hub-records dlc-tools" data-tools><label class="cw-hub-records-search">${icon("search")}<input type="search" data-query data-key="query" enterkeyhint="search" autocomplete="off" placeholder="${esc(P("find"))}" aria-label="${esc(P("find"))}">${filters ? '<span class="dlc-filter" data-slot="filter" hidden></span>' : ""}</label>
    <div class="dlc-tools-chips dlc-scroll"><div data-slot="types" hidden></div><div data-slot="views" hidden></div></div></div>`;
}

export const filterButton = (count, { act = "filter-menu", popup = "menu" } = {}) => `<button type="button" class="cw-hub-mobile-filter" data-act="${act}" data-key="${act}" aria-haspopup="${popup}" aria-label="${esc(count ? `${T("common.labels.filters")}: ${count}` : T("common.labels.filters"))}">${icon("filter_list")}${count ? `<span>${count}</span>` : ""}</button>`;

export function figures(rows) {
  return rows.filter((row) => row.text).map(({ symbol, text, label, act = "", bad = false }) => act
    ? `<button type="button" class="dlc-figure${bad ? " is-bad" : ""}" data-act="${act}" data-key="figure-${act}" aria-label="${esc(label)}" title="${esc(label)}">${icon(symbol)}<b>${esc(text)}</b></button>`
    : `<span class="dlc-figure" title="${esc(label)}">${icon(symbol)}<b aria-label="${esc(label)}">${esc(text)}</b></span>`).join("");
}

export function backLink(back) {
  return back ? `<a class="cw-page-back dlc-back" href="${esc(back.href)}">${icon("arrow_back")}${esc(back.label)}</a>` : "";
}

export const code = (part) => `S${part.season}.E${part.episode}`;

export function partsText(media, parts) {
  if (media.type === "movie") return media.year ? String(media.year) : "";
  const range = episodeRange(parts || []);
  if (!range) return media.season ? T("profile.media.seasonN", { n: media.season }) : "";
  const name = range.first.episode_title ?? range.first.title;
  if (range.count === 1) return `${code(range.first)}${name ? ` · ${name}` : ""}`;
  const count = T("profile.media.count.episode", { count: range.count });
  if (range.unbroken) return `${code(range.first)}-E${range.last.episode} · ${count}`;
  return range.season != null ? `${T("profile.media.seasonN", { n: range.season })} · ${count}` : count;
}

export const openData = (media, part = null) => ({ type: media.type, tmdb: media.tmdb || "", title: media.title, year: media.year || "", season: part?.season ?? "", episode: part?.episode ?? "" });
export const titleButton = (media, label, part, cls = "dlc-link", key = "") => media.tmdb
  ? `<button type="button" class="${cls}" data-act="open"${data({ ...openData(media, part), key })}>${esc(label)}</button>`
  : `<span>${esc(label)}</span>`;

export function returning(href, from) {
  const [path, hash = ""] = href.split("#");
  return `${path}?returnTo=${encodeURIComponent(from)}${hash ? `#${hash}` : ""}`;
}

export const heading = (label, extra = "") => `<div class="dlc-head"><h2>${esc(label)}</h2>${extra}</div>`;

const STATE = {
  downloading: ["downloading", "stateDownloading"], importing: ["drive_file_move", "stateImporting"], queued: ["schedule", "stateQueued"],
  paused: ["pause_circle", "statePaused"], delayed: ["hourglass_top", "stateDelayed"],
};
export const stateText = (state) => P(STATE[state]?.[1] || "stateQueued");

export function art(src, cls) {
  return `<div class="${cls}" aria-hidden="true">${src ? `<img class="is-grey" src="${esc(src)}" alt="" decoding="async" onerror="this.remove()"><img class="is-colour" src="${esc(src)}" alt="" decoding="async" onerror="this.remove()">` : ""}</div>`;
}

const askedBy = (transfers) => {
  const names = [...new Set(transfers.flatMap((row) => row.asked_by || []))];
  return names.length ? P("askedBy", { names: names.join(", ") }) : "";
};

export function stage(group, { place = "", busy, swipe = false }) {
  const { server, media, transfers } = group;
  const lead = transfers[0];
  const name = media.title || lead.name;
  const [symbol] = STATE[group.state] || STATE.queued;
  const lines = transfers.length > 1
    ? `<ul class="dlc-lines">${transfers.slice(0, 5).map((row) => `<li data-line="${esc(row.key)}"><span class="dlc-line-name">${esc(partsText(media, row.episodes) || row.name)}</span><span class="dlc-track"><i></i></span><b></b></li>`).join("")}${transfers.length > 5 ? `<li class="is-more">${esc(P("moreCount", { count: transfers.length - 5 }))}</li>` : ""}</ul>`
    : `<div class="dlc-track is-main" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-label="${esc(name)}"><i></i></div>`;
  const facts = [transfers.length === 1 ? lead.quality : "", sizeText(group.size), transfers.length === 1 ? lead.indexer : "", place, askedBy(transfers)].filter(Boolean);
  const now = lead.state === "delayed" ? button("now", "bolt", P("getNow"), { server: server.id, id: lead.id }, { primary: true, busy: busy(`now|${server.id}|${lead.id}`), key: "stage-now" }) : "";
  return `<article class="dlc-stage is-live is-${esc(group.state)}"${swipe ? " data-no-swipe" : ""}>${art(backdrop(media), "dlc-stage-art")}
    <div class="dlc-stage-body">
      <p class="dlc-state">${icon(symbol)}<span>${esc(stateText(group.state))}</span></p>
      <h2>${titleButton(media, name, group.episodes[0], "dlc-title", "stage-title")}</h2>
      <p class="dlc-stage-sub">${esc(partsText(media, group.episodes))}</p>
      ${transfers.length === 1 && media.title ? `<p class="dlc-release" title="${esc(lead.name)}">${esc(lead.name)}</p>` : ""}
      <p class="dlc-facts">${facts.map((text) => `<span>${esc(text)}</span>`).join("")}</p>
    </div>
    <div class="dlc-stage-foot"><div class="dlc-figures"><strong data-percent></strong><span data-left></span><span data-speed></span></div>${lines}
      <div class="dlc-stage-tools">${now}${button("transfer-menu", "more_horiz", `${name}: ${PANEL("more")}`, { group: group.key }, { quiet: true, only: true, menu: true, key: "stage-menu" })}</div>
    </div></article>`;
}

export function idleStage({ arrival, coming, scenery, today }) {
  const media = arrival?.media || coming[0]?.media || scenery;
  const title = arrival ? titleButton(arrival.media, arrival.media.title, arrival.episodes[0], "dlc-title", "stage-title") : `<span class="dlc-title">${esc(P("idleTitle"))}</span>`;
  return `<article class="dlc-stage is-idle${coming.length ? " has-ahead" : ""}">${art(media ? backdrop(media) : "", "dlc-stage-art")}
    <div class="dlc-stage-body">
      <p class="dlc-state">${icon(arrival ? "download_done" : "bedtime")}<span>${esc(arrival ? P("lastArrival", { when: agoText(arrival.at) }) : P("idle"))}</span></p>
      <h2>${title}</h2>
      ${arrival ? `<p class="dlc-stage-sub">${esc(partsText(arrival.media, arrival.episodes))}</p>` : ""}
    </div>${coming.length ? aheadStrip(coming, today) : ""}</article>`;
}

function aheadStrip(rows, today) {
  const peek = (row, index) => {
    const step = STEPS[row.step];
    const text = [farDay(row.day, today, { weekday: "long", day: "numeric", month: "long" }) || dayName(row.day, today), step ? PANEL(step[1]) : timeOf(row)].filter(Boolean).join(" · ");
    return `<div class="dlc-stage-body dlc-peek" data-place="${index}" aria-hidden="true"><p class="dlc-state">${icon(step ? step[0] : "live_tv")}<span>${esc(text)}</span></p><strong>${esc(row.media.title)}</strong><p class="dlc-stage-sub">${esc(partsText(row.media, row.episodes))}</p></div>`;
  };
  const card = (row, index) => {
    const { media } = row;
    const label = P("nextUp", { title: `${media.title}${row.step === "episode" ? ` ${code(media)}` : ""}`, day: farDay(row.day, today, { day: "numeric", month: "long" }) || dayName(row.day, today, true) });
    const day = farDay(row.day, today, { day: "numeric", month: "short" }) || (daysTo(row.day, today) > 1 ? new Intl.DateTimeFormat(I18N()?.locale || undefined, { weekday: "short", timeZone: "UTC" }).format(noon(row.day)) : dayName(row.day, today));
    return `<li data-place="${index}" data-art="${esc(backdrop(media))}" style="--i:${index}"><button type="button" data-act="open" aria-label="${esc(label)}"${data({ ...openData(media, row.episodes[0]), key: `ahead-${mediaKey(media)}` })}>${cover(media, "w185")}<span class="dlc-ahead-line"></span><b>${esc(day)}</b></button></li>`;
  };
  return `${rows.map(peek).join("")}<ol class="dlc-ahead" data-no-swipe aria-label="${esc(P("comingUp"))}">${rows.map(card).join("")}</ol>`;
}

export function film(groups, active) {
  if (groups.length < 2) return "";
  return `<ol class="dlc-film dlc-scroll" data-scroll="film" aria-label="${esc(P("allDownloads"))}">${groups.slice(0, FILM).map((group) => `<li><button type="button" class="dlc-frame is-${esc(group.state)}" data-hold data-act="lead" data-group="${esc(group.key)}" data-key="film-${esc(group.key)}" aria-pressed="${group.key === active}">
    <span class="dlc-frame-art">${cover(group.media, "w185", ' class="is-grey"')}${cover(group.media, "w185", ' class="is-colour"')}${group.state === "downloading" ? "" : icon((STATE[group.state] || STATE.queued)[0])}</span>
    <strong>${esc(group.media.title || group.transfers[0].name)}</strong><small data-frame></small></button></li>`).join("")}${groups.length > FILM ? `<li class="dlc-frame-more">${esc(P("moreCount", { count: groups.length - FILM }))}</li>` : ""}</ol>`;
}

const PROBLEM_ICONS = { dangerous: "gpp_maybe", space: "hard_drive", path: "folder_off", client: "cloud_off", already: "check_circle", match: "help", waiting: "hourglass_top", files: "draft", metadata: "link_off", stalled: "signal_disconnected", failed: "error", import: "drive_file_move", unknown: "error" };

function needCard({ art: mark, title, sub, text, act, values, tools }) {
  return `<li class="dlc-need" data-hold data-act="${act}"${data(values)}>${mark}
    <div class="dlc-need-text"><strong><button type="button" class="dlc-link" data-act="${act}"${data({ ...values, key: `${act}-${Object.values(values).join("|")}` })} aria-haspopup="dialog">${esc(title)}</button></strong>${sub ? `<small>${esc(sub)}</small>` : ""}<p>${esc(text)}</p></div>
    <div class="dlc-need-tools">${tools}</div></li>`;
}

const FIXES = { retry: ["autorenew", "getAnother"], remove: ["delete", "remove"] };
const problemText = ({ server, transfer }) => P(`problem.${transfer.problem.code}`, { name: server.name || server.label });

export function problemRow(row, { busy }) {
  const { server, transfer } = row;
  const { media, problem } = transfer;
  const name = media.title || transfer.name;
  const values = { server: server.id, id: transfer.id };
  const key = `${server.id}|${transfer.id}`;
  const working = ["retry", "remove", "cancel"].some((op) => busy(`${op}|${key}`));
  const fix = FIXES[problem.fix];
  return needCard({
    art: `<span class="dlc-need-art">${cover(media, "w342")}${icon(PROBLEM_ICONS[problem.code] || "error")}</span>`, title: name, act: "problem", values,
    sub: [partsText(media, transfer.episodes), askedBy([transfer])].filter(Boolean).join(" · "), text: problemText(row),
    tools: `${fix ? button(problem.fix, fix[0], P(fix[1]), values, { busy: working, key: `fix-${key}` }) : button("problem", "info", P("details"), values, { key: `fix-${key}` })}${button("problem-menu", "more_horiz", `${name}: ${PANEL("more")}`, values, { quiet: true, only: true, menu: true, key: `menu-${key}` })}`,
  });
}

export function noticeRow({ id, server, symbol, title, text = "", action = "", notes = [] }) {
  return needCard({
    art: `<span class="dlc-need-mark">${server ? logoOf(server) : icon(symbol)}</span>`, title, act: "notice", values: { notice: id }, sub: notes.length > 1 ? P("notices", { count: notes.length }) : "", text: text || notes[0]?.text,
    tools: action || button("notice", "info", P("details"), { notice: id }, { key: `notice-${id}` }),
  });
}

function sheet({ head, title, sub, symbol, state, lead, body, foot }) {
  return `<article class="dlc-sheet">${head}<div class="dlc-sheet-head"><p class="dlc-state">${icon(symbol)}<span>${esc(state)}</span></p><h2 tabindex="-1">${esc(title)}</h2>${sub ? `<p>${esc(sub)}</p>` : ""}<button type="button" class="cw-tool-close" data-act="sheet-close" aria-label="${esc(T("common.actions.close"))}">${icon("close")}</button></div>
    <div class="dlc-sheet-body">${lead ? `<p class="dlc-sheet-lead">${esc(lead)}</p>` : ""}${body}</div>${foot ? `<footer class="dlc-sheet-foot">${foot}</footer>` : ""}</article>`;
}

const said = (server, rows) => `<section class="dlc-said"><h3>${logoOf(server)}${esc(P("saidBy", { name: server.label }))}</h3>${rows.map((row) => `<div class="dlc-note-row"><p>${esc(row.text)}${HELP.test(row.help) ? `<a href="${esc(row.help)}" target="_blank" rel="noopener noreferrer">${icon("open_in_new")}${esc(P("howToFix"))}</a>` : ""}</p>${row.hidden == null ? "" : button("note", row.hidden ? "visibility" : "visibility_off", row.hidden ? P("showAgain") : T("common.actions.hide"), { server: server.id, text: row.text, hidden: row.hidden ? "" : 1 }, { quiet: true })}</div>`).join("")}</section>`;

export function problemSheet(row, place) {
  const { server, transfer } = row;
  const { media, problem } = transfer;
  const values = { server: server.id, id: transfer.id };
  const facts = [["release", transfer.name], ["quality", transfer.quality], ["size", sizeText(transfer.size)], ["indexer", transfer.indexer], ["client", transfer.client], ["place", place]].filter(([, value]) => value);
  const order = problem.fix === "remove" ? ["remove", "retry"] : ["retry", "remove"];
  return sheet({
    head: art(backdrop(media, "w780"), "dlc-sheet-art"), title: media.title || transfer.name, sub: partsText(media, transfer.episodes), symbol: PROBLEM_ICONS[problem.code] || "error", state: P("needsYou"), lead: problemText(row),
    body: `${problem.text ? said(server, [problem]) : ""}<dl class="dlc-details">${facts.map(([name, value]) => `<div><dt>${esc(P(`detail.${name}`))}</dt><dd>${esc(value)}</dd></div>`).join("")}</dl>`,
    foot: `${media.tmdb ? button("open", "info", P("openTitle"), openData(media, transfer.episodes?.[0]), { cls: "is-first" }) : ""}${order.reverse().map((op) => button(op, FIXES[op][0], P(FIXES[op][1]), values, { primary: op === problem.fix })).join("")}`,
  });
}

export function noticeSheet({ server, symbol, title, text = "", action = "", notes = [] }) {
  return sheet({ head: "", title, symbol: symbol || "error", state: P("needsYou"), lead: text, body: server && notes.length ? said(server, notes) : "", foot: action });
}

export function hiddenSheet(groups) {
  return groups.length ? sheet({ head: "", title: P("hiddenTitle"), symbol: "visibility_off", state: P("needsYou"), body: groups.map(({ server, notes }) => said(server, notes)).join("") }) : "";
}

export const hiddenButton = (count) => (count ? `<div class="dlc-hidden">${button("hidden-notes", "visibility_off", P("showHidden", { count }), {}, { quiet: true, key: "hidden-notes" })}</div>` : "");

export function needs(rows, fixable, total, { busy, hidden = 0 }) {
  if (!rows.length) return "";
  const all = fixable > 1 ? button("fix-all", "auto_fix_high", P("fixAll", { count: fixable }), {}, { busy: busy("fix-all"), key: "fix-all" }) : "";
  return `${heading(P("needsYou"), all)}<ul class="dlc-needs" data-scroll="needs">${rows.join("")}</ul>${total > rows.length ? button("needs-more", "expand_more", P("showAll", { count: total }), {}, { quiet: true, key: "needs-more" }) : ""}${hiddenButton(hidden)}`;
}

export function ready({ groups, hidden }, { fresh, watched }) {
  if (!groups.length && !hidden) return "";
  const toggle = hidden || watched ? button("watched", watched ? "visibility_off" : "visibility", watched ? P("hideWatched") : P("showWatched", { count: hidden }), {}, { quiet: true, key: "watched" }) : "";
  if (!groups.length) return heading(P("ready"), toggle);
  return `${heading(P("ready"), toggle)}<ol class="dlc-shelf dlc-scroll" data-scroll="ready">${groups.map((group) => {
    const part = shortRange(group.episodes);
    return `<li class="${fresh.has(group.key) ? "is-fresh" : ""}${group.watched ? " is-watched" : ""}"><button type="button" class="dlc-poster" data-act="open"${data({ ...openData(group.media, group.episodes[0]), key: `ready-${group.key}` })}>
      <span class="dlc-poster-art">${cover(group.media)}${part ? `<b>${esc(part)}</b>` : ""}</span><strong>${esc(group.media.title)}</strong><small>${esc(agoText(group.at))}</small></button></li>`;
  }).join("")}</ol>`;
}

const noon = (day) => new Date(`${day}T12:00:00Z`);
const daysTo = (day, today) => Math.round((noon(day) - noon(today)) / 86400000);
const farDay = (day, today, options) => (daysTo(day, today) < 7 ? "" : new Intl.DateTimeFormat(I18N()?.locale || undefined, { ...options, timeZone: "UTC" }).format(noon(day)));

export function dayName(day, today, inline = false) {
  const distance = daysTo(day, today);
  if (distance === 0 || distance === 1) {
    const text = new Intl.RelativeTimeFormat(I18N()?.locale || undefined, { numeric: "auto" }).format(distance, "day");
    return inline ? text : text.charAt(0).toLocaleUpperCase() + text.slice(1);
  }
  return new Intl.DateTimeFormat(I18N()?.locale || undefined, { weekday: "long", timeZone: "UTC" }).format(noon(day));
}

const timeOf = (row) => (row.step === "episode" && row.at.length > 10 ? when({ hour: "numeric", minute: "2-digit" }).format(new Date(row.at)) : "");
const STEPS = { cinema: ["theaters", "stepCinema"], digital: ["devices", "stepDigital"], disc: ["album", "stepDisc"] };

export function comingUp(days, today) {
  if (!days.some((entry) => entry.rows.length)) return "";
  const card = (row) => {
    const { media } = row;
    const step = STEPS[row.step];
    const time = timeOf(row);
    const text = step ? PANEL(step[1]) : row.count > 1 ? T("profile.media.count.episode", { count: row.count }) : code(media);
    return `<li class="${row.have ? "is-have" : ""}"><button type="button" class="dlc-date" data-act="open"${data({ ...openData(media, row.episodes[0]), key: `day-${row.step}-${mediaKey(media)}-${media.season ?? ""}-${media.episode ?? ""}` })}>${cover(media, "w154")}<span><strong>${esc(media.title)}</strong><small>${step ? icon(step[0]) : ""}${esc(text)}</small>${row.have ? `<small>${icon("download_done")}${esc(P("have"))}</small>` : time ? `<small>${esc(time)}</small>` : ""}</span></button></li>`;
  };
  return `${heading(P("comingUp"), `<a class="cw-btn is-quiet" href="${returning("/calendar", "/#downloads")}">${icon("calendar_month")}<span>${esc(P("fullCalendar"))}</span></a>`)}<ol class="dlc-days dlc-scroll" data-scroll="days">${days.map(({ day, rows }) => {
    const at = new Date(`${day}T12:00:00Z`);
    const short = new Intl.DateTimeFormat(I18N()?.locale || undefined, { weekday: "short", timeZone: "UTC" }).format(at);
    return `<li class="dlc-day${rows.length ? "" : " is-empty"}${day === today ? " is-today" : ""}"><div class="dlc-day-head"><b>${at.getUTCDate()}</b><span>${esc(rows.length ? dayName(day, today) : short)}</span></div>${rows.length ? `<ul>${rows.map(card).join("")}</ul>` : ""}</li>`;
  }).join("")}</ol>`;
}

export function nextCard({ server, media, episodes }, { busy, mark, write = true }) {
  const first = episodes[0];
  const tool = !write || mark?.state === "found" ? "" : mark?.state === "searching" ? button("", "search", P("looking"), {}, { busy: true })
    : mark?.state === "none" ? button("releases", "manage_search", PANEL("pickRelease"), openData(media, first), { key: `releases-${media.tmdb}` })
    : button("episodes", "download", P("getEpisodes", { count: episodes.length }), { server, tmdb: media.tmdb }, { primary: true, busy: busy(`episodes|${server}|${media.tmdb}`), key: `get-${media.tmdb}` });
  return `<li class="dlc-next${mark ? ` is-${mark.state}` : ""}">${art(backdrop(media, "w780"), "dlc-next-art")}<div class="dlc-next-text"><strong>${titleButton(media, media.title, first, "dlc-link", `next-${media.tmdb}`)}</strong><span>${esc(P("nextEpisode", { episode: `${code(first)}${first.title ? ` · ${first.title}` : ""}` }))}</span>${mark && mark.state !== "searching" ? `<span class="dlc-verdict">${esc(markText(mark))}</span>` : ""}</div>${tool}</li>`;
}

export function wishCard(item, { write = true, name = "want", rank = 0, note = "", ask = true } = {}) {
  const key = `${name}-${item.type}-${item.tmdb}`;
  return `<li>${rank ? `<span class="dlc-rank" aria-hidden="true">${rank}</span>` : ""}<div class="dlc-poster"><span class="dlc-poster-art">${cover(item)}<button type="button" class="dlc-poster-open" data-act="open" tabindex="-1" aria-hidden="true"${data(openData(item))}></button>${write && ask ? button("request", "download", `${T("library.downloads.action")}: ${item.title}`, openData(item), { only: true, key }) : ""}</span><strong>${titleButton(item, item.title, null, "dlc-link", `${name}title-${item.type}-${item.tmdb}`)}</strong><small>${note || esc(item.year || "")}</small></div></li>`;
}

export function wantedShelf(items, write = true) {
  return `<ol class="dlc-shelf dlc-scroll" data-scroll="wanted">${items.map((item) => wishCard(item, { write })).join("")}</ol>`;
}

export function worth(shows, watchlist, { busy, marks, from = "/#downloads", title = P("keepWatching"), wantedTitle = P("fromWatchlist"), write = true }) {
  const next = write ? shows.map((show) => nextCard(show, { busy, mark: marks.get(`next|${show.server}|${show.media.tmdb}`) })).join("") : "";
  return `${next ? `<section>${heading(title)}<ul class="dlc-nexts" data-scroll="nexts">${next}</ul></section>` : ""}
    ${watchlist.length ? `<section>${heading(wantedTitle, `<a class="cw-btn is-quiet" href="${returning("/hub#watchlist", from)}">${icon("bookmark")}<span>${esc(P("wholeWatchlist"))}</span></a>`)}${wantedShelf(watchlist, write)}</section>` : ""}`;
}

export function markText(mark) {
  if (mark.state === "searching") return P("looking");
  if (mark.state === "broken") return P("notFinished");
  if (mark.state === "none") return P("nothingFound");
  return mark.total > 1 && mark.found < mark.total ? P("foundPart", { found: mark.found, count: mark.total }) : [P("eventGrabbed"), mark.quality].filter(Boolean).join(" · ");
}

export function searchText({ groups, found, broken }) {
  const [only] = groups;
  if (groups.length === 1) return P(found ? "foundOne" : broken ? "brokenOne" : "foundNone", { title: only.title });
  return !found && broken ? P("brokenMany") : P(found ? "foundSome" : "foundNoneMany", { found, count: groups.length });
}

export function diskNames(rows, servers) {
  const names = rows.map((row) => [...new Set(row.servers.map((server) => serverName(server, servers)))].join(", "));
  return names.map((name, index) => (names.indexOf(name) === names.lastIndexOf(name) ? name : rows[index].folders.join(", ")));
}

export function storage(rows, servers) {
  if (!rows.length) return "";
  const names = diskNames(rows, servers);
  return `<ul class="dlc-disks" aria-label="${esc(P("storage"))}">${rows.map((row, index) => {
    const used = row.total ? Math.max(0, Math.min(100, ((row.total - row.free) * 100) / row.total)) : 0;
    const coming = row.total ? Math.min(100 - used, (row.coming * 100) / row.total) : 0;
    const text = !row.reachable ? P("diskGone") : row.total ? P("diskFree", { free: sizeText(row.free) || "0", total: sizeText(row.total) }) : P("diskFreeOnly", { free: sizeText(row.free) || "0" });
    return `<li class="${row.low || !row.reachable ? "is-low" : ""}" title="${esc(row.folders.join("\n"))}">${icon("hard_drive")}<strong>${esc(names[index])}</strong>${row.total ? `<span class="dlc-disk" aria-hidden="true"><i style="width:${used.toFixed(2)}%"></i><i class="is-coming" style="width:${coming.toFixed(2)}%"></i></span>` : ""}<span>${esc(text)}${row.coming ? ` ${esc(P("diskComing", { size: sizeText(row.coming) }))}` : ""}</span></li>`;
  }).join("")}</ul>`;
}

const WHY = { watching: ["play_circle", "whyWatching"], watchlist: ["bookmark", "whyWatchlist"] };
const LATER = 300;

function outText(day, today) {
  if (!day || day < today) return P("noDate");
  const at = new Date(`${day}T12:00:00Z`);
  const far = at - new Date(`${today}T12:00:00Z`) > LATER * 86400000;
  return new Intl.DateTimeFormat(I18N()?.locale || undefined, { day: "numeric", month: "short", ...(far ? { year: "numeric" } : {}), timeZone: "UTC" }).format(at);
}

export const searchKey = (mode, group) => (mode === "upgrades" ? `upgrades|${group.key}` : group.key);

function tile(group, { mode, picked, busy, mark, today, place }) {
  const { media, items, coming, key } = group;
  const on = picked.has(key);
  const why = WHY[group.why];
  const going = coming === items.length;
  const free = mode !== "soon" && !going;
  const state = going ? "is-coming" : mark ? `is-${mark.state}` : "";
  const part = media.type === "show" ? shortRange(items.map((item) => item.media)) : "";
  const say = going ? `<span class="dlc-tile-say">${icon("downloading")}<span data-coming>${esc(P("onItsWay"))}</span></span>` : mark ? `<span class="dlc-tile-say">${mark.state === "searching" ? icon("progress_activity") : ""}<span>${esc(markText(mark))}</span></span>` : mode === "soon" ? `<span class="dlc-tile-say">${icon("event")}<span>${esc(outText(media.date, today))}</span></span>` : "";
  const name = `${media.title}${part ? ` ${part}` : ""}`;
  const tool = !free || mark?.state === "searching" ? "" : mark?.state === "none" ? button("releases", "manage_search", `${PANEL("pickRelease")}: ${name}`, openData(media, items[0].media), { only: true, key: `releases-${key}` })
    : button("search", "search", `${P("search")}: ${name}`, { group: key }, { only: true, busy: busy(`search|${key}`), key: `search-${key}` });
  return `<li class="dlc-tile ${state}${on ? " is-on" : ""}"${data({ group: key })}${free ? " data-hold" : ""}>
    <div class="dlc-tile-art"><button type="button" class="dlc-tile-open" data-act="open-group" data-group="${esc(key)}" data-key="tile-${esc(key)}" aria-label="${esc(name)}">${cover(media, "w342", going ? ' class="is-grey"' : "")}${going ? cover(media, "w342", ' class="is-colour"') : ""}</button>
      ${free ? `<label class="cw-tl-select" title="${esc(T("common.selection.select"))}"><input type="checkbox" data-pick="${esc(key)}" data-key="pick-${esc(key)}" aria-label="${esc(`${T("common.selection.select")}: ${name}`)}"${on ? " checked" : ""}>${icon("check")}</label>` : ""}
      ${tileTags([why && [icon(why[0]), P(why[1])], items.length > 1 && [number(items.length), T("profile.media.count.episode", { count: items.length })]], "open-group", { group: key })}${say}${tool}</div>
    <strong>${esc(media.title)}</strong><small>${esc([place, part || media.year].filter(Boolean).join(" · "))}</small></li>`;
}

export function tileTags(tags, act, values) {
  const shown = tags.filter(Boolean);
  return shown.length ? `<span class="dlc-tile-tags" data-act="${act}"${data(values)}>${shown.map(([mark, label]) => `<b>${mark}<span class="dlc-sr">${esc(label)}</span></b>`).join("")}</span>` : "";
}

export function selectionBar(count, { busy = false, act = "search-picked", symbol = "search", label = P("search") } = {}) {
  return `<div class="cw-selection-bar dlc-selection" role="group" aria-label="${esc(T("common.selection.label"))}"><button class="cw-selection-pick" type="button" data-key="pick-menu" aria-haspopup="menu"><span class="cw-selection-count" aria-live="polite">${icon("check_box")}<strong>${number(count)}</strong><span>${esc(T("common.selection.selected"))}</span></span><span class="material-symbols-rounded cw-selection-caret" aria-hidden="true">expand_more</span></button>
    <span class="cw-selection-picks" hidden><button type="button" class="cw-selection-button" data-act="pick-all">${icon("checklist")}${esc(T("common.selection.selectAll"))}</button></span>
    <span class="cw-selection-actions"><button class="cw-selection-button" type="button" data-act="${act}" data-key="${act}"${busy || !count ? " disabled" : ""}>${icon(symbol)}${esc(label)}</button></span>
    <button class="cw-selection-button cw-selection-clear" type="button" data-act="pick-none" data-key="pick-none" title="${esc(T("common.actions.clear"))}" aria-label="${esc(T("common.actions.clear"))}">${icon("close")}</button></div>`;
}

export function noMatch(query) {
  return emptyState("search_off", P("noMatch", { text: query }), false, button("query-clear", "close", T("common.actions.clear"), {}, { key: "query-clear" }));
}

export const trouble = (errors) => (errors.length ? `<p class="dlc-trouble" role="status">${icon("cloud_off")}<span>${esc(errors.join(" "))}</span></p>` : "");
export const spin = () => `<span class="dlc-spin" role="status">${icon("progress_activity")}<span class="dlc-sr">${esc(P("reading"))}</span></span>`;
const foot = (act, { count = "", more, loading, held }) => `<div class="dlc-more">${count ? `<span>${esc(count)}</span>` : ""}${more && held ? button(act, "expand_more", P("loadMore"), {}, { busy: loading, key: act }) : loading ? spin() : ""}</div>`;

export function missing({ groups, mode, total, shown, more, loading, held, errors, picked, busy, follow, picking, marks, query, today, place = () => "" }) {
  const looking = loading || (more && !held);
  const list = groups.map((group) => tile(group, { mode, picked, busy, mark: marks.get(searchKey(mode, group)), today, place: place(group.server) })).join("");
  const empty = looking ? emptyState("progress_activity", P("reading"), true) : errors.length ? emptyState("cloud_off", errors[0]) : query ? noMatch(query) : emptyState(mode === "soon" ? "event_available" : "task_alt", P(follow ? "nothingFollowed" : { upgrades: "nothingUpgrades", soon: "nothingSoon" }[mode] || "nothingMissing"));
  const count = mode === "soon" || !groups.length ? "" : shown < total ? P("shownOf", { shown: number(shown), total: number(total) }) : "";
  return `${groups.length ? trouble(errors) : ""}${list ? `<ul class="dlc-tiles${picked.size || picking ? " has-selection" : ""}">${list}</ul>` : empty}${foot("missing-more", { count, more, loading: loading && !!groups.length, held })}${picked.size || picking ? selectionBar(picked.size, { busy: busy("search-picked") }) : ""}`;
}

const EVENTS = { grabbed: ["download", "eventGrabbed"], imported: ["download_done", "eventImported"], failed: ["error", "eventFailed"], ignored: ["block", "eventIgnored"], deleted: ["delete", "eventDeleted"] };

function logRow({ media, title, sub, text = "", symbol, label, time, facts = "", state, key, part }) {
  return `<li class="dlc-log is-${esc(state)}">${cover(media, "w154")}<div><strong>${titleButton(media, title, part, "dlc-link", key)}</strong>${sub ? `<small>${esc(sub)}</small>` : ""}${text ? `<p>${esc(text)}</p>` : ""}<span class="dlc-log-what">${icon(symbol)}<span>${esc(label)}</span>${facts ? `<small>${esc(facts)}</small>` : ""}</span></div><time>${esc(time)}</time></li>`;
}

export const eventChips = (current) => chips("event", ["all", "imported", "grabbed", "failed", "deleted"].map((value) => ({ value, text: P(value === "all" ? "all" : EVENTS[value][1]) })), current, P("tabActivity"));

export function activity({ rows, more, loading, held, errors, today, place, query }) {
  let day = "";
  const list = rows.map((row) => {
    const at = new Date(row.at);
    const key = window.CW?.ProfileDateTime?.dayKey?.(at / 1000) || isoDay(at);
    const head = key === day ? "" : `<li class="dlc-log-day"><h2>${esc(key === today ? dayName(today, today) : when({ weekday: "long", day: "numeric", month: "long" }).format(at))}</h2></li>`;
    day = key;
    const [symbol, label] = EVENTS[row.event] || EVENTS.grabbed;
    const good = row.event === "imported" || row.event === "grabbed";
    return head + logRow({
      media: row.media, title: row.media.title || row.name, part: row.episodes[0], key: `log-${row.server.id}-${row.id}`, sub: partsText(row.media, row.episodes), text: good ? "" : row.reason,
      symbol, label: P(label), state: row.event, facts: [good ? row.quality : "", place(row.server)].filter(Boolean).join(" · "), time: when({ hour: "numeric", minute: "2-digit" }).format(at),
    });
  }).join("");
  const looking = loading || (more && !held);
  const empty = looking ? emptyState("progress_activity", P("reading"), true) : errors.length ? emptyState("cloud_off", errors[0]) : query ? noMatch(query) : emptyState("history", P("nothingHappened"));
  return `${rows.length ? trouble(errors) : ""}${list ? `<ol class="dlc-logs">${list}</ol>` : empty}${foot("activity-more", { more, loading: loading && !!rows.length, held })}`;
}

export function emptyState(symbol, text, loading = false, action = "") {
  return `<div class="cw-page-empty${loading ? " is-loading" : ""}"${loading ? ' role="status"' : ""}><span class="cw-page-empty-art">${icon(symbol)}</span><span class="cw-page-empty-text">${esc(text)}</span>${action}</div>`;
}

const RULES = { stuck: "autorenew", next: "live_tv", missing: "manage_search" };
const SYMBOLS = { ...RULES, watchlist: "bookmark_add" };
const OUTCOME = { failed: "error", already_there: "check" };
const LEFT = new Set(["there", "watched", "dropped", "excluded", "no_match", "no_server", "refused", "settling", "unread"]);
const FIRST_STEPS = 12;

const range = (from, to) => Array.from({ length: to - from + 1 }, (_, index) => from + index);

function sentence(rule, values, limits) {
  const pick = (name, list, label) => `<select data-rule="${rule}" data-field="${name}" data-key="${rule}-${name}" data-cw-native-select="true" aria-label="${esc(P(`field.${name}`))}">${[...new Set([...list, values[name]])].sort((a, b) => a - b).map((value) => `<option value="${value}"${value === values[name] ? " selected" : ""}>${esc(label(value))}</option>`).join("")}</select>`;
  const hours = (value) => (value % 24 || value < 48 ? P("hours", { count: value }) : P("days", { count: value / 24 }));
  const titles = (value) => P("titles", { count: value });
  const fits = (list, [low, high]) => list.filter((value) => value >= low && value <= high);
  const slots = {
    hours: (limit) => pick("hours", fits([1, 2, 3, 6, 12, 24, 48, 72, 168], limit), hours),
    episodes: (limit) => pick("episodes", range(...limit), (value) => T("profile.media.count.episode", { count: value })),
    count: (limit) => pick("count", fits([1, 3, 5, 10, 15, 25], limit), titles),
    ask_over: (limit) => pick("ask_over", fits([1, 3, 5, 10, 25, 50, 100], limit), titles),
  };
  const names = Object.keys(slots).filter((name) => limits[name]?.[rule]);
  const text = esc(P(`rule.${rule}.text`, Object.fromEntries(names.map((name, index) => [name, String.fromCharCode(index + 1)]))));
  return names.reduce((out, name, index) => out.replace(String.fromCharCode(index + 1), slots[name](limits[name][rule])), text);
}

const reasonText = (reason) => P(LEFT.has(reason) ? `left.${reason}` : "didFail");

function stepItem({ media, note, tools = "", key }) {
  return `<li>${cover(media, "w92")}<span><strong>${titleButton(media, media.title, null, "dlc-link", key)}</strong><small>${esc([stepText(media), ...note].filter(Boolean).join(" · "))}</small></span>${tools}</li>`;
}

const fromText = (labels) => (labels || []).join(", ");
const stepList = (rows, total) => `<ul class="dlc-steps">${rows.join("")}${total > rows.length ? `<li class="is-more">${esc(P("moreCount", { count: total - rows.length }))}</li>` : ""}</ul>`;
const note = (text) => `<p class="dlc-note">${esc(text)}</p>`;

function previewList(rule, preview, now) {
  if (!preview) return "";
  if (preview.loading) return `<p class="dlc-spin" role="status">${icon("progress_activity")}<span>${esc(P("previewing"))}</span></p>`;
  if (preview.error) return `<p class="dlc-note" role="status">${esc(preview.error)}</p>`;
  const { steps, unread = [], accounts = null, held = [], skipped = [] } = preview;
  const unasked = unread.length ? note(T("library.downloads.unread", { name: unread.join(", ") })) : "";
  if (accounts && !accounts.length) return note(P("previewNoList"));
  const starts = (accounts || []).filter((row) => !row.started && row.count).map((row) => note(P("previewStart", { name: row.label, count: row.count }))).join("");
  const going = steps.slice(0, FIRST_STEPS).map((step, index) => {
    const wait = step.due ? step.due - now / 1000 : 0;
    return stepItem({ media: step.media, key: `step-${rule}-${index}`, note: [wait > 60 ? P("inTime", { time: timeText(wait) }) : "", fromText(step.from)] });
  });
  const left = [...held, ...skipped];
  const out = left.slice(0, FIRST_STEPS).map((row, index) => stepItem({ media: row.media, key: `left-${index}`, note: [reasonText(row.reason)] }));
  const nothing = !going.length && !unasked && !starts ? note(P("previewNothing")) : "";
  return `${starts}${going.length ? stepList(going, steps.length) : nothing}${out.length ? `<h4>${esc(P("leftOut"))}</h4>${stepList(out, left.length)}` : ""}${unasked}`;
}

function stepText(media) {
  if (media.type === "movie") return media.year ? String(media.year) : "";
  const first = media.season != null && media.episode ? code(media) : "";
  return media.count > 1 ? [first, T("profile.media.count.episode", { count: media.count })].filter(Boolean).join(" · ") : first || (media.year ? String(media.year) : "");
}

function listRow({ id, provider, label, pairs, ready: synced, kinds }, busy) {
  const kind = (value) => `<button type="button" class="${kinds.includes(value) ? "active" : ""}" data-act="list-kind"${data({ account: id, kind: value, key: `list-${id}-${value}` })} aria-pressed="${kinds.includes(value)}"${busy(`list|${id}|${value}`) ? ' aria-busy="true"' : ""}><span>${esc(kindName(value))}</span></button>`;
  const text = synced ? pairs.join(" · ") : [P("listNotSynced"), ...pairs].join(" · ");
  return `<li>${logoOf({ kind: provider, media_type: "movie" })}<span><strong>${esc(label)}</strong><small>${esc(text)}</small></span><div class="cw-hub-records"><div class="cw-hub-records-chips" role="group" aria-label="${esc(label)}">${kind("movie")}${kind("show")}</div></div></li>`;
}

function waitingList(waiting, count, all, busy) {
  if (!waiting.length) return "";
  const rows = (all ? waiting : waiting.slice(0, FIRST_STEPS)).map((row) => {
    const values = { account: row.account, item: row.item };
    const works = busy(`wait|${row.account}|${row.item}`);
    const act = (op, symbol, label) => button("wait-one", symbol, `${label}: ${row.media.title}`, { ...values, op, key: `wait-${op}-${row.account}-${row.item}` }, { only: true, quiet: op === "skip", busy: works, key: `wait-${op}-${row.account}-${row.item}` });
    return stepItem({ media: row.media, note: [fromText(row.from)], key: `wait-${row.account}-${row.item}`, tools: `<span class="dlc-wait-tools">${act("download", "download", P("waitGet"))}${act("skip", "close", P("waitSkip"))}</span>` });
  });
  const working = busy("wait-all");
  return `<section class="dlc-wait" aria-labelledby="dlc-wait"><div class="dlc-wait-head"><h4 id="dlc-wait" tabindex="-1">${esc(P("waitTitle", { count }))}</h4>${button("wait-all", "download", P("waitAll"), { op: "download" }, { primary: true, busy: working, key: "wait-all" })}${button("wait-all", "close", P("waitNone"), { op: "skip" }, { busy: working, key: "wait-none" })}</div>
    <ul class="dlc-steps">${rows.join("")}</ul>${rows.length < waiting.length ? button("wait-more", "expand_more", P("showAll", { count: waiting.length }), {}, { quiet: true, key: "wait-more" }) : ""}</section>`;
}

function ruleCard(rule, values, { found, previews, busy, now, body, tools = true, wide = false }) {
  const works = found.running.includes(rule);
  const preview = previews.get(rule);
  const foot = `<div class="dlc-rule-tools">${button("preview", preview ? "expand_less" : "visibility", P(preview ? "previewHide" : "preview"), { rule }, { key: `preview-${rule}` })}${values.enabled ? button("run", "play_arrow", works ? P("running") : P("runNow"), { rule }, { busy: works || busy(`run|${rule}`), key: `run-${rule}` }) : ""}</div>`;
  return `<li class="dlc-rule${values.enabled ? " is-on" : ""}${wide ? " is-wide" : ""}"><span class="dlc-rule-icon">${icon(SYMBOLS[rule])}</span><h3 id="dlc-rule-${rule}">${esc(P(`rule.${rule}.title`))}</h3>
      <label class="dlc-switch"><input type="checkbox" role="switch" data-rule="${rule}" data-field="enabled" data-key="switch-${rule}" aria-labelledby="dlc-rule-${rule}"${values.enabled ? " checked" : ""}${busy(`rule|${rule}`) ? " disabled" : ""}><span></span></label>
      ${body}${tools ? `${foot}${preview ? `<div class="dlc-rule-preview">${previewList(rule, preview, now)}</div>` : ""}` : ""}</li>`;
}

function seasonSwitch(values, busy) {
  return `<label class="dlc-rule-also"><span>${esc(P("rule.next.season"))}</span><span class="dlc-switch"><input type="checkbox" role="switch" data-rule="next" data-field="season" data-key="switch-next-season"${values.season ? " checked" : ""}${busy("rule|next") ? " disabled" : ""}><span></span></span></label>`;
}

function watchlistCard(found, options) {
  const { accounts, waiting, wait, go, per_day: most } = found.watchlist;
  const values = found.settings.watchlist;
  if (!accounts.length) return ruleCard("watchlist", values, { ...options, found, wide: true, tools: false, body: `<div class="dlc-lists-none"><p>${esc(P("listNone"))}</p><a class="cw-btn" href="#settings/sync">${icon("sync")}<span>${esc(P("listPairs"))}</span></a></div>` });
  const chosen = accounts.some((account) => account.kinds.length);
  const notes = [values.enabled && !chosen ? P("listChoose") : "", go ? P("listTurn", { count: go, max: most }) : ""].filter(Boolean).map(note).join("");
  return ruleCard("watchlist", values, { ...options, found, wide: true, body: `<ul class="dlc-lists">${accounts.map((account) => listRow(account, options.busy)).join("")}</ul><p>${sentence("watchlist", values, found.limits)}</p>${notes}${waitingList(waiting, wait, options.allWaiting, options.busy)}` });
}

export function autopilot({ data: found, profiles, previews, busy, now, error, place, allWaiting }) {
  if (error) return emptyState("cloud_off", error);
  if (!found) return emptyState("progress_activity", P("reading"), true);
  const { settings, limits, log } = found;
  const options = { previews, busy, now, allWaiting };
  const who = profiles.length > 1 || settings.profile ? `<label class="dlc-who"><span>${esc(P("follows"))}</span><select data-field="profile" data-key="profile" data-cw-native-select="true"><option value="">${esc(P("everyone"))}</option>${profiles.map((row) => `<option value="${esc(row.id)}"${row.id === settings.profile ? " selected" : ""}>${esc(row.label)}</option>`).join("")}</select></label>` : "";
  const cards = Object.keys(RULES).map((rule) => ruleCard(rule, settings[rule], { ...options, found, body: `<p>${sentence(rule, settings[rule], limits)}</p>${rule === "next" ? seasonSwitch(settings.next, busy) : ""}` })).join("");
  const history = groupLog(log).map((row) => logRow({
    media: row.media, title: row.media.title || row.label, part: row.episodes[0] || row.media, key: `auto-${row.id}`, sub: row.episodes.length ? partsText(row.media, row.episodes) : stepText(row.media), state: row.outcome === "failed" ? "failed" : "imported",
    symbol: OUTCOME[row.outcome] || SYMBOLS[row.rule] || "check", label: P(row.outcome === "failed" ? "didFail" : row.outcome === "already_there" ? "didNothing" : `rule.${row.rule}.did`), facts: [fromText(row.media.from), place(`${String(row.kind).toUpperCase()}:${row.instance}`)].filter(Boolean).join(" · "), time: agoText(row.at * 1000, now),
  })).join("");
  return `<ul class="dlc-rules">${watchlistCard(found, options)}</ul>${who}<ul class="dlc-rules is-three">${cards}</ul>${history ? `${heading(P("whatItDid"), button("events", "event_note", P("inEvents"), {}, { quiet: true, key: "events" }))}<ol class="dlc-logs">${history}</ol>` : ""}`;
}

export function summary(groups, needCount, now) {
  const active = groups.filter((group) => group.state === "downloading");
  const parts = [];
  if (active.length) {
    const time = timeText(Math.max(...active.map((group) => groupProgress(group, now).seconds)));
    parts.push(P(time ? "sumBusyTime" : "sumBusy", { count: active.length, time }));
  } else if (groups.length) parts.push(P("sumWaiting", { count: groups.length }));
  else parts.push(P("sumIdle"));
  if (needCount) parts.push(P("sumNeeds", { count: needCount }));
  return parts.join(" ");
}
