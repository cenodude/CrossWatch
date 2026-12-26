/* assets/js/downloads/view.js */
/* CrossWatch - Downloads page markup */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { episodeRange, groupLog, groupProgress, isoDay, mediaKey } from "./model.js";

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
export const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
export const P = (key, vars) => T(`library.downloads.page.${key}`, vars);
const PANEL = (key, vars) => T(`library.downloads.panel.${key}`, vars);
export const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
export const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;

const FILM = 24;
const EPISODE_CHIPS = 10;
const HELP = /^https:\/\/wiki\.servarr\.com\//;
const number = (value, digits = 0) => new Intl.NumberFormat(I18N()?.locale || undefined, { maximumFractionDigits: digits }).format(value);
const when = (options) => window.CW?.ProfileDateTime?.formatter?.(options) || new Intl.DateTimeFormat(I18N()?.locale || undefined, options);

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
export const cover = (media, size, attrs = "") => `<img src="${esc(poster(media, size))}" alt="" loading="lazy" decoding="async" onerror="this.onerror=null;this.src='${BLANK}'"${attrs}>`;
const logoOf = (server) => {
  const src = window.CW?.ProviderMeta?.logoPath?.(server.kind) || "";
  return src ? `<img src="${esc(src)}" alt="">` : icon("dns");
};

export const data = (values) => Object.entries(values).map(([key, value]) => (value == null || value === "" ? "" : ` data-${key}="${esc(value)}"`)).join("");
export function button(act, symbol, label, values = {}, { primary = false, quiet = false, only = false, busy = false, key = "", menu = false, title = "" } = {}) {
  const cls = ["dlc-btn", primary && "is-primary", quiet && "is-quiet", only && "is-icon", busy && "is-busy"].filter(Boolean).join(" ");
  return `<button type="button" class="${cls}" data-act="${act}"${data({ ...values, key })}${busy ? " disabled" : ""}${menu ? ' aria-haspopup="menu"' : ""}${only ? ` aria-label="${esc(label)}" title="${esc(label)}"` : title ? ` title="${esc(title)}"` : ""}>${symbol ? icon(busy ? "progress_activity" : symbol) : ""}${only ? "" : `<span>${esc(label)}</span>`}</button>`;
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

export function stage(group, { many, busy, swipe = false }) {
  const { server, media, transfers } = group;
  const lead = transfers[0];
  const name = media.title || lead.name;
  const [symbol] = STATE[group.state] || STATE.queued;
  const lines = transfers.length > 1
    ? `<ul class="dlc-lines">${transfers.slice(0, 5).map((row) => `<li data-line="${esc(row.key)}"><span class="dlc-line-name">${esc(partsText(media, row.episodes) || row.name)}</span><span class="dlc-track"><i></i></span><b></b></li>`).join("")}${transfers.length > 5 ? `<li class="is-more">${esc(P("moreCount", { count: transfers.length - 5 }))}</li>` : ""}</ul>`
    : `<div class="dlc-track is-main" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-label="${esc(name)}"><i></i></div>`;
  const facts = [transfers.length === 1 ? lead.quality : "", sizeText(group.size), transfers.length === 1 ? lead.indexer : "", many ? server.label : "", askedBy(transfers)].filter(Boolean);
  const now = lead.state === "delayed" ? button("now", "bolt", P("getNow"), { server: server.id, id: lead.id }, { primary: true, busy: busy(`now|${server.id}|${lead.id}`), key: "stage-now" }) : "";
  return `<article class="dlc-stage is-live is-${esc(group.state)}"${swipe ? " data-no-swipe" : ""}>${art(backdrop(media), "dlc-stage-art")}
    <div class="dlc-stage-body">
      <p class="dlc-state">${icon(symbol)}<span>${esc(stateText(group.state))}</span></p>
      <h2>${titleButton(media, name, group.episodes[0], "dlc-title", "stage-title")}</h2>
      <p class="dlc-stage-sub">${esc(partsText(media, group.episodes))}</p>
      ${transfers.length === 1 && media.title ? `<p class="dlc-release" title="${esc(lead.name)}">${esc(lead.name)}</p>` : ""}
      <p class="dlc-facts">${facts.map((text) => `<span>${esc(text)}</span>`).join("")}</p>
      ${lead.state === "delayed" ? `<p class="dlc-stage-sub">${esc(P("delayedHint"))}</p>` : ""}
    </div>
    <div class="dlc-stage-foot"><div class="dlc-figures"><strong data-percent></strong><span data-left></span><span data-speed></span></div>${lines}
      <div class="dlc-stage-tools">${now}${button("transfer-menu", "more_horiz", `${name}: ${PANEL("more")}`, { group: group.key }, { quiet: true, only: true, menu: true, key: "stage-menu" })}</div>
    </div></article>`;
}

export function idleStage({ arrival, coming, scenery, today }) {
  const media = arrival?.media || coming?.media || scenery;
  const next = coming ? P("nextUp", { title: `${coming.media.title}${coming.step === "episode" ? ` ${code(coming.media)}` : ""}`, day: dayName(coming.day, today, true) }) : "";
  const title = arrival ? titleButton(arrival.media, arrival.media.title, arrival.episodes[0], "dlc-title", "stage-title") : `<span class="dlc-title">${esc(P("idleTitle"))}</span>`;
  return `<article class="dlc-stage is-idle">${art(media ? backdrop(media) : "", "dlc-stage-art")}
    <div class="dlc-stage-body">
      <p class="dlc-state">${icon(arrival ? "download_done" : "bedtime")}<span>${esc(arrival ? P("lastArrival", { when: agoText(arrival.at) }) : P("idle"))}</span></p>
      <h2>${title}</h2>
      <p class="dlc-stage-sub">${esc(arrival ? partsText(arrival.media, arrival.episodes) : P("idleHint"))}</p>
    </div>
    <div class="dlc-stage-foot">${next ? `<p class="dlc-stage-next">${icon("event_upcoming")}<span>${esc(next)}</span></p>` : ""}</div></article>`;
}

export function film(groups, active) {
  if (groups.length < 2) return "";
  return `<ol class="dlc-film dlc-scroll" data-scroll="film" aria-label="${esc(P("allDownloads"))}">${groups.slice(0, FILM).map((group) => `<li><button type="button" class="dlc-frame is-${esc(group.state)}" data-hold data-act="lead" data-group="${esc(group.key)}" data-key="film-${esc(group.key)}" aria-pressed="${group.key === active}">
    <span class="dlc-frame-art">${cover(group.media, "w185", ' class="is-grey"')}${cover(group.media, "w185", ' class="is-colour"')}${group.state === "downloading" ? "" : icon((STATE[group.state] || STATE.queued)[0])}</span>
    <strong>${esc(group.media.title || group.transfers[0].name)}</strong><small data-frame></small></button></li>`).join("")}${groups.length > FILM ? `<li class="dlc-frame-more">${esc(P("moreCount", { count: groups.length - FILM }))}</li>` : ""}</ol>`;
}

const PROBLEM_ICONS = { dangerous: "gpp_maybe", space: "hard_drive", path: "folder_off", client: "cloud_off", already: "check_circle", match: "help", waiting: "hourglass_top", files: "draft", metadata: "link_off", stalled: "signal_disconnected", failed: "error", import: "drive_file_move", unknown: "error" };

export function problemRow({ server, transfer }, { busy }) {
  const { media, problem } = transfer;
  const name = media.title || transfer.name;
  const values = { server: server.id, id: transfer.id };
  const key = `${server.id}|${transfer.id}`;
  const working = ["retry", "remove", "cancel"].some((op) => busy(`${op}|${key}`));
  const main = problem.fix === "retry" ? button("retry", "autorenew", P("getAnother"), values, { busy: working, key: `fix-${key}` })
    : problem.fix === "remove" ? button("remove", "delete", P("remove"), values, { busy: working, key: `fix-${key}` }) : "";
  return `<li class="dlc-need" data-hold><span class="dlc-need-art">${cover(media, "w154")}${icon(PROBLEM_ICONS[problem.code] || "error")}</span>
    <div class="dlc-need-text"><strong>${titleButton(media, name, transfer.episodes?.[0], "dlc-link", `need-${key}`)}</strong><small>${esc([partsText(media, transfer.episodes), askedBy([transfer])].filter(Boolean).join(" · "))}</small>
      <p>${esc(P(`problem.${problem.code}`, { name: server.label }))}</p>
      ${problem.text ? `<details><summary data-key="why-${esc(key)}">${esc(P("saidBy", { name: server.label }))}</summary><p>${esc(problem.text)}</p></details>` : ""}</div>
    <div class="dlc-need-tools">${main}${button("problem-menu", "more_horiz", `${name}: ${PANEL("more")}`, values, { quiet: true, only: true, menu: true, key: `menu-${key}` })}</div></li>`;
}

export function noticeRow({ server, symbol, title, text = "", action = "", notes = [] }) {
  const link = (row, cls = "") => HELP.test(row.help) ? `<a class="${cls}" href="${esc(row.help)}" target="_blank" rel="noopener noreferrer">${icon("open_in_new")}<span>${esc(P("howToFix"))}</span></a>` : "";
  const lines = notes.length > 1 ? `<ul class="dlc-notes">${notes.map((row) => `<li>${esc(row.text)} ${link(row)}</li>`).join("")}</ul>` : `<p>${esc(text || notes[0]?.text)}</p>`;
  return `<li class="dlc-need is-notice"><span class="dlc-need-mark">${server ? logoOf(server) : icon(symbol)}</span><div class="dlc-need-text"><strong>${esc(title)}</strong>${lines}</div><div class="dlc-need-tools">${action}${notes.length === 1 ? link(notes[0], "dlc-btn is-quiet") : ""}</div></li>`;
}

export function needs(rows, fixable, total, { busy }) {
  if (!rows.length) return "";
  const all = fixable > 1 ? button("fix-all", "auto_fix_high", P("fixAll", { count: fixable }), {}, { busy: busy("fix-all"), key: "fix-all" }) : "";
  return `${heading(P("needsYou"), all)}<ul class="dlc-needs" data-scroll="needs">${rows.join("")}</ul>${total > rows.length ? button("needs-more", "expand_more", P("showAll", { count: total }), {}, { quiet: true, key: "needs-more" }) : ""}`;
}

export function ready({ groups, hidden }, { fresh, watched }) {
  if (!groups.length && !hidden) return "";
  const toggle = hidden || watched ? button("watched", watched ? "visibility_off" : "visibility", watched ? P("hideWatched") : P("showWatched", { count: hidden }), {}, { quiet: true, key: "watched" }) : "";
  if (!groups.length) return `${heading(P("ready"), toggle)}<p class="dlc-quiet">${esc(P("readyDone"))}</p>`;
  return `${heading(P("ready"), toggle)}<ol class="dlc-shelf dlc-scroll" data-scroll="ready">${groups.map((group) => `<li class="${fresh.has(group.key) ? "is-fresh" : ""}${group.watched ? " is-watched" : ""}"><button type="button" class="dlc-poster" data-act="open"${data({ ...openData(group.media, group.episodes[0]), key: `ready-${group.key}` })}>
    <span class="dlc-poster-art">${cover(group.media)}${group.episodes.length > 1 ? `<b>${number(group.episodes.length)}</b>` : ""}</span><strong>${esc(group.media.title)}</strong><small>${esc(readyText(group))}</small><small>${esc(agoText(group.at))}</small></button></li>`).join("")}</ol>`;
}

function readyText({ media, episodes }) {
  if (media.type === "movie") return media.year ? String(media.year) : "";
  const range = episodeRange(episodes);
  if (!range) return "";
  return range.count === 1 ? code(range.first) : range.unbroken ? `${code(range.first)}-E${range.last.episode}` : T("profile.media.count.episode", { count: range.count });
}

export function dayName(day, today, inline = false) {
  const at = new Date(`${day}T12:00:00Z`);
  const distance = Math.round((at - new Date(`${today}T12:00:00Z`)) / 86400000);
  if (distance === 0 || distance === 1) {
    const text = new Intl.RelativeTimeFormat(I18N()?.locale || undefined, { numeric: "auto" }).format(distance, "day");
    return inline ? text : text.charAt(0).toLocaleUpperCase() + text.slice(1);
  }
  return new Intl.DateTimeFormat(I18N()?.locale || undefined, { weekday: "long", timeZone: "UTC" }).format(at);
}

const STEPS = { cinema: ["theaters", "stepCinema"], digital: ["devices", "stepDigital"], disc: ["album", "stepDisc"] };

export function comingUp(days, today) {
  if (!days.some((entry) => entry.rows.length)) return "";
  const card = (row) => {
    const { media } = row;
    const step = STEPS[row.step];
    const time = row.step === "episode" && row.at.length > 10 ? when({ hour: "numeric", minute: "2-digit" }).format(new Date(row.at)) : "";
    const text = step ? PANEL(step[1]) : row.count > 1 ? T("profile.media.count.episode", { count: row.count }) : code(media);
    return `<li class="${row.have ? "is-have" : ""}"><button type="button" class="dlc-date" data-act="open"${data({ ...openData(media, row.episodes[0]), key: `day-${row.step}-${mediaKey(media)}-${media.season ?? ""}-${media.episode ?? ""}` })}>${cover(media, "w154")}<span><strong>${esc(media.title)}</strong><small>${step ? icon(step[0]) : ""}${esc(text)}</small>${row.have ? `<small>${icon("download_done")}${esc(P("have"))}</small>` : time ? `<small>${esc(time)}</small>` : ""}</span></button></li>`;
  };
  return `${heading(P("comingUp"), `<a class="dlc-btn is-quiet" href="/calendar">${icon("calendar_month")}<span>${esc(P("fullCalendar"))}</span></a>`)}<ol class="dlc-days dlc-scroll" data-scroll="days">${days.map(({ day, rows }) => {
    const at = new Date(`${day}T12:00:00Z`);
    const short = new Intl.DateTimeFormat(I18N()?.locale || undefined, { weekday: "short", timeZone: "UTC" }).format(at);
    return `<li class="dlc-day${rows.length ? "" : " is-empty"}${day === today ? " is-today" : ""}"><div class="dlc-day-head"><b>${at.getUTCDate()}</b><span>${esc(rows.length ? dayName(day, today) : short)}</span></div>${rows.length ? `<ul>${rows.map(card).join("")}</ul>` : ""}</li>`;
  }).join("")}</ol>`;
}

export function worth(shows, watchlist, { busy, follows }) {
  const next = shows.map((show) => {
    const { media, episodes } = show;
    const first = episodes[0];
    const key = `episodes|${show.server}|${media.tmdb}`;
    return `<li class="dlc-next">${art(backdrop(media, "w780"), "dlc-next-art")}<div class="dlc-next-text"><strong>${titleButton(media, media.title, first, "dlc-link", `next-${media.tmdb}`)}</strong><span>${esc(P("nextEpisode", { episode: `${code(first)}${first.title ? ` · ${first.title}` : ""}` }))}</span><small>${esc(P("watchedUpTo", { episode: code(media) }))}</small></div>${button("episodes", "download", P("getEpisodes", { count: episodes.length }), { server: show.server, tmdb: media.tmdb }, { primary: true, busy: busy(key), key: `get-${media.tmdb}` })}</li>`;
  }).join("");
  const wanted = watchlist.map((item) => `<li><div class="dlc-poster"><span class="dlc-poster-art">${cover(item)}${button("request", "download", `${T("library.downloads.action")}: ${item.title}`, openData(item), { only: true, key: `want-${item.type}-${item.tmdb}` })}</span><strong>${titleButton(item, item.title, null, "dlc-link", `wanttitle-${item.type}-${item.tmdb}`)}</strong><small>${esc(item.year || "")}</small></div></li>`).join("");
  return `${next ? `<section>${heading(P("keepWatching"))}<p class="dlc-quiet">${esc(follows ? P("keepWatchingFor", { name: follows }) : P("keepWatchingHint"))}</p><ul class="dlc-nexts" data-scroll="nexts">${next}</ul></section>` : ""}
    ${wanted ? `<section>${heading(P("fromWatchlist"), `<a class="dlc-btn is-quiet" href="/hub#watchlist">${icon("bookmark")}<span>${esc(P("wholeWatchlist"))}</span></a>`)}<ol class="dlc-shelf dlc-scroll" data-scroll="wanted">${wanted}</ol></section>` : ""}`;
}

export function storage(rows) {
  if (!rows.length) return "";
  return `${heading(P("storage"))}<ul class="dlc-disks">${rows.map((row) => {
    const used = row.total ? Math.max(0, Math.min(100, ((row.total - row.free) * 100) / row.total)) : 0;
    const coming = row.total ? Math.min(100 - used, (row.coming * 100) / row.total) : 0;
    const names = [...new Set(row.servers.map((server) => server.label))].join(", ");
    const text = !row.reachable ? P("diskGone") : row.total ? P("diskFree", { free: sizeText(row.free) || "0", total: sizeText(row.total) }) : P("diskFreeOnly", { free: sizeText(row.free) || "0" });
    return `<li class="${row.low || !row.reachable ? "is-low" : ""}"><div><strong title="${esc(row.folders.join("\n"))}">${esc(row.folders.length === 1 ? row.folders[0] : row.path)}</strong><small>${esc(names)}</small></div>${row.total ? `<span class="dlc-disk" aria-hidden="true"><i style="width:${used.toFixed(2)}%"></i><i class="is-coming" style="width:${coming.toFixed(2)}%"></i></span>` : ""}<p>${esc(text)}${row.coming ? ` ${esc(P("diskComing", { size: sizeText(row.coming) }))}` : ""}</p></li>`;
  }).join("")}</ul>`;
}

export function serverChips(servers, { only, errors, loading }) {
  return servers.map((server) => {
    const error = errors.get(server.id);
    const text = error ? T("library.downloads.unavailable") : server.setup_needed ? T("library.downloads.setupNeeded") : loading(server.id) ? P("connecting") : P("connected");
    return `<button type="button" class="dlc-server${error ? " is-down" : ""}" data-act="server" data-server="${esc(server.id)}" data-key="server-${esc(server.id)}" aria-pressed="${only === server.id}" title="${esc(`${server.label}: ${text}`)}">${logoOf(server)}<span>${esc(server.label)}</span>${error || server.setup_needed ? icon("error") : ""}<span class="dlc-sr">${esc(text)}</span></button>`;
  }).join("");
}

const WHY = { watching: ["play_circle", "whyWatching"], watchlist: ["bookmark", "whyWatchlist"] };

export function missing({ groups, mode, total, shown, more, loading, errors, picked, busy, follow, picking, can }) {
  const free = groups.some((group) => group.coming < group.items.length);
  const all = button("pick-all", "select_all", P("selectAll"), {}, { quiet: true, key: "pick-all" });
  const segment = (value, label) => can(value) ? `<button type="button" data-act="mode" data-mode="${value}" data-key="mode-${value}" aria-pressed="${mode === value}">${esc(label)}</button>` : "";
  const tools = `<div class="dlc-tools"><div class="dlc-seg" role="group" aria-label="${esc(P("tabMissing"))}">${segment("missing", P("notThere"))}${segment("upgrades", P("betterQuality"))}</div><div class="dlc-tools-end">${free ? `${all}${button("picking", "checklist", P("select"), {}, { quiet: true, key: "picking" })}` : ""}${button("follow", follow ? "check_box" : "check_box_outline_blank", P("onlyFollowed"), {}, { quiet: true, key: "follow" })}</div></div>`;
  const hint = `<p class="dlc-quiet">${esc(P(mode === "upgrades" ? "upgradesHint" : "missingHint"))}</p>`;
  const list = groups.map((group) => {
    const { media, items, coming } = group;
    const on = picked.has(group.key);
    const why = WHY[group.why];
    const chips = media.type === "show" ? items.slice(0, EPISODE_CHIPS).map((item) => titleButton(item.media, code(item.media), item.media, "dlc-chip", `chip-${item.id}`)).join("") + (items.length > EPISODE_CHIPS ? `<span class="dlc-chip is-more">+${number(items.length - EPISODE_CHIPS)}</span>` : "") : "";
    const text = media.type === "movie" ? [media.year, items[0].released ? "" : T("library.downloads.waiting")].filter(Boolean).join(" · ") : T("profile.media.count.episode", { count: items.length });
    return `<li class="dlc-miss${on ? " is-on" : ""}"${coming === items.length ? "" : ` data-hold data-group="${esc(group.key)}"`}>${coming === items.length ? `<span></span>` : `<label class="dlc-pick"><input type="checkbox" data-pick="${esc(group.key)}" data-key="pick-${esc(group.key)}" aria-label="${esc(media.title)}"${on ? " checked" : ""}></label>`}${cover(media, "w154")}
      <div class="dlc-miss-text"><strong>${titleButton(media, media.title, null, "dlc-link", `miss-${group.key}`)}</strong><small>${chips ? `<span class="is-wide">${esc(text)}</span><span class="is-phone">${esc(partsText(media, items.map((item) => item.media)))}</span>` : esc(text)}${why ? `<span class="dlc-why">${icon(why[0])}${esc(P(why[1]))}</span>` : ""}</small>${chips ? `<div class="dlc-chips">${chips}</div>` : ""}</div>
      ${coming === items.length ? `<span class="dlc-why">${icon("downloading")}${esc(P("onItsWay"))}</span>` : button("search", "search", P("search"), { group: group.key }, { busy: busy(`search|${group.key}`), key: `search-${group.key}` })}</li>`;
  }).join("");
  const empty = loading ? emptyState("progress_activity", P("reading"), true) : errors.length ? emptyState("cloud_off", errors[0]) : emptyState("task_alt", P(follow && total ? "nothingFollowed" : mode === "upgrades" ? "nothingUpgrades" : "nothingMissing"));
  const bar = picked.size || picking ? `<div class="dlc-bar" role="region" aria-label="${esc(P("selected", { count: picked.size }))}"><span>${esc(P("selected", { count: picked.size }))}</span>${button("pick-none", "close", P("clear"), {}, { quiet: true, key: "pick-none" })}${picking && free ? all.replace('data-key="pick-all"', 'data-key="pick-all-bar"') : ""}${picked.size ? button("search-picked", "search", P(picking ? "search" : "searchPicked"), {}, { primary: true, busy: busy("search-picked"), key: "search-picked" }) : ""}</div>` : "";
  return `${tools}${hint}${groups.length && errors.length ? `<p class="dlc-quiet" role="status">${esc(errors.join(" "))}</p>` : ""}${list ? `<ul class="dlc-misses${picking ? " is-picking" : ""}">${list}</ul>` : empty}
    ${groups.length ? `<div class="dlc-more"><span>${esc(P("shownOf", { shown: number(shown), total: number(total) }))}</span>${more ? button("missing-more", "expand_more", P("loadMore"), {}, { busy: loading, key: "missing-more" }) : ""}</div>` : more && !loading ? `<div class="dlc-more">${button("missing-more", "expand_more", P("loadMore"), {}, { key: "missing-more" })}</div>` : ""}${bar}`;
}

const EVENTS = { grabbed: ["download", "eventGrabbed"], imported: ["download_done", "eventImported"], failed: ["error", "eventFailed"], ignored: ["block", "eventIgnored"], deleted: ["delete", "eventDeleted"] };

export function activity({ rows, filter, more, loading, errors, today, many }) {
  const chips = ["all", "imported", "grabbed", "failed", "deleted"].map((value) => `<button type="button" data-act="filter" data-filter="${value}" data-key="filter-${value}" aria-pressed="${filter === value}">${esc(value === "all" ? P("all") : P(EVENTS[value][1]))}</button>`).join("");
  let day = "";
  const list = rows.map((row) => {
    const at = new Date(row.at);
    const key = window.CW?.ProfileDateTime?.dayKey?.(at / 1000) || isoDay(at);
    const head = key === day ? "" : `<li class="dlc-log-day">${esc(key === today ? dayName(today, today) : when({ weekday: "long", day: "numeric", month: "long" }).format(at))}</li>`;
    day = key;
    const [symbol, label] = EVENTS[row.event] || EVENTS.grabbed;
    const facts = [row.event === "imported" || row.event === "grabbed" ? row.quality : "", row.event === "grabbed" ? row.indexer : "", many ? row.server.label : ""].filter(Boolean);
    return `${head}<li class="dlc-log is-${esc(row.event)}"><time>${esc(when({ hour: "numeric", minute: "2-digit" }).format(at))}</time>${cover(row.media, "w92")}<div><strong>${titleButton(row.media, row.media.title || row.name, row.episodes[0], "dlc-link", `log-${row.server.id}-${row.id}`)}</strong><small>${esc(partsText(row.media, row.episodes))}</small>${row.reason && row.event !== "grabbed" && row.event !== "imported" ? `<p>${esc(row.reason)}</p>` : ""}</div><span class="dlc-log-what"><span>${icon(symbol)}${esc(P(label))}</span><small>${esc(facts.join(" · "))}</small></span></li>`;
  }).join("");
  const empty = loading ? emptyState("progress_activity", P("reading"), true) : errors.length ? emptyState("cloud_off", errors[0]) : emptyState("history", P("nothingHappened"));
  return `<div class="dlc-tools"><div class="dlc-seg" role="group" aria-label="${esc(P("tabActivity"))}">${chips}</div></div>${rows.length && errors.length ? `<p class="dlc-quiet" role="status">${esc(errors.join(" "))}</p>` : ""}${list ? `<ol class="dlc-logs">${list}</ol>` : empty}${more ? `<div class="dlc-more">${button("activity-more", "expand_more", P("loadMore"), {}, { busy: loading, key: "activity-more" })}</div>` : ""}`;
}

export function emptyState(symbol, text, loading = false, action = "") {
  return `<div class="cw-page-empty${loading ? " is-loading" : ""}"${loading ? ' role="status"' : ""}><span class="cw-page-empty-art">${icon(symbol)}</span><span class="cw-page-empty-text">${esc(text)}</span>${action}</div>`;
}

const RULES = { stuck: "autorenew", next: "live_tv", watchlist: "bookmark_add", missing: "manage_search" };
const OUTCOME = { failed: "error", already_there: "check" };

const options = (from, to, current, step = 1) => Array.from({ length: Math.floor((to - from) / step) + 1 }, (_, index) => from + index * step);

function sentence(rule, values, limits) {
  const pick = (name, list, label) => `<select data-rule="${rule}" data-field="${name}" data-key="${rule}-${name}" data-cw-native-select="true" aria-label="${esc(P(`field.${name}`))}">${[...new Set([...list, values[name]])].sort((a, b) => a - b).map((value) => `<option value="${value}"${value === values[name] ? " selected" : ""}>${esc(label(value))}</option>`).join("")}</select>`;
  const hours = (value) => (value % 24 || value < 48 ? P("hours", { count: value }) : P("days", { count: value / 24 }));
  const fits = (list, [low, high]) => list.filter((value) => value >= low && value <= high);
  const slots = {
    hours: limits.hours[rule] ? pick("hours", fits([1, 2, 3, 6, 12, 24, 48, 72, 168], limits.hours[rule]), hours) : "",
    episodes: limits.episodes[rule] ? pick("episodes", options(...limits.episodes[rule]), (value) => T("profile.media.count.episode", { count: value })) : "",
    count: limits.count[rule] ? pick("count", fits([1, 3, 5, 10, 15, 25], limits.count[rule]), (value) => P("titles", { count: value })) : "",
  };
  return esc(P(`rule.${rule}.text`, { hours: "\u0001", episodes: "\u0002", count: "\u0003" })).replace("\u0001", slots.hours).replace("\u0002", slots.episodes).replace("\u0003", slots.count);
}

function previewList(preview, now) {
  if (!preview) return "";
  if (preview.loading) return `<p class="dlc-quiet" role="status">${esc(P("previewing"))}</p>`;
  if (preview.error) return `<p class="dlc-quiet" role="status">${esc(preview.error)}</p>`;
  const unread = preview.unread.length ? `<p class="dlc-quiet">${esc(T("library.downloads.unread", { name: preview.unread.join(", ") }))}</p>` : "";
  if (preview.note === "baseline") return `<p class="dlc-quiet">${esc(P("previewBaseline", { count: preview.count }))}</p>${unread}`;
  if (preview.note === "settling") return `<p class="dlc-quiet">${esc(P("previewSettling"))}</p>`;
  if (!preview.steps.length) return `${unread || `<p class="dlc-quiet">${esc(P("previewNothing"))}</p>`}`;
  const shown = preview.steps.slice(0, 12);
  return `<ul class="dlc-steps">${shown.map((step) => {
    const wait = step.due - now / 1000;
    return `<li>${cover(step.media, "w92")}<span><strong>${esc(step.media.title)}</strong><small>${esc([stepText(step.media), wait > 60 ? P("inTime", { time: timeText(wait) }) : ""].filter(Boolean).join(" · "))}</small></span></li>`;
  }).join("")}${preview.steps.length > shown.length ? `<li class="is-more">${esc(P("moreCount", { count: preview.steps.length - shown.length }))}</li>` : ""}</ul>${unread}`;
}

function stepText(media) {
  if (media.type === "movie") return media.year ? String(media.year) : "";
  const first = media.season != null && media.episode ? code(media) : "";
  return media.count > 1 ? [first, T("profile.media.count.episode", { count: media.count })].filter(Boolean).join(" · ") : first;
}

export function autopilot({ data: found, profiles, previews, busy, now, error }) {
  if (error) return emptyState("cloud_off", error);
  if (!found) return emptyState("progress_activity", P("reading"), true);
  const { settings, limits, running, log } = found;
  const who = profiles.length > 1 || settings.profile ? `<label class="dlc-who"><span>${esc(P("follows"))}</span><select data-field="profile" data-key="profile" data-cw-native-select="true"><option value="">${esc(P("everyone"))}</option>${profiles.map((row) => `<option value="${esc(row.id)}"${row.id === settings.profile ? " selected" : ""}>${esc(row.label)}</option>`).join("")}</select></label>` : "";
  const cards = Object.entries(RULES).map(([rule, symbol]) => {
    const values = settings[rule];
    const works = running.includes(rule);
    const preview = previews.get(rule);
    return `<li class="dlc-rule${values.enabled ? " is-on" : ""}"><span class="dlc-rule-icon">${icon(symbol)}</span><div class="dlc-rule-text"><h3 id="dlc-rule-${rule}">${esc(P(`rule.${rule}.title`))}</h3><p>${sentence(rule, values, limits)}</p><small>${esc(P(`rule.${rule}.note`))}</small></div>
      <label class="dlc-switch"><input type="checkbox" role="switch" data-rule="${rule}" data-field="enabled" data-key="switch-${rule}" aria-labelledby="dlc-rule-${rule}"${values.enabled ? " checked" : ""}${busy(`rule|${rule}`) ? " disabled" : ""}><span></span></label>
      <div class="dlc-rule-tools">${button("preview", preview ? "expand_less" : "visibility", P(preview ? "previewHide" : "preview"), { rule }, { quiet: true, key: `preview-${rule}` })}${values.enabled ? button("run", "play_arrow", works ? P("running") : P("runNow"), { rule }, { quiet: true, busy: works || busy(`run|${rule}`), key: `run-${rule}` }) : ""}</div>${preview ? `<div class="dlc-rule-preview">${previewList(preview, now)}</div>` : ""}</li>`;
  }).join("");
  const history = groupLog(log).map((row) => `<li class="dlc-log${row.outcome === "failed" ? " is-failed" : ""}"><time>${esc(agoText(row.at * 1000, now))}</time>${cover(row.media, "w92")}<div><strong>${titleButton(row.media, row.media.title || row.label, row.episodes[0] || row.media, "dlc-link", `auto-${row.id}`)}</strong><small>${esc(row.episodes.length ? partsText(row.media, row.episodes) : stepText(row.media))}</small></div><span class="dlc-log-what"><span>${icon(OUTCOME[row.outcome] || RULES[row.rule] || "check")}${esc(P(row.outcome === "failed" ? "didFail" : row.outcome === "already_there" ? "didNothing" : `rule.${row.rule}.did`))}</span><small>${esc(row.label)}</small></span></li>`).join("");
  return `<div class="dlc-pilot-head"><p>${esc(P("autopilotHint"))}</p>${who}</div><ul class="dlc-rules">${cards}</ul>${heading(P("whatItDid"))}${history ? `<ol class="dlc-logs">${history}</ol>` : `<p class="dlc-quiet">${esc(P("didNothingYet"))}</p>`}`;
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
