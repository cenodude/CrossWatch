/* assets/js/requests/view.js */
/* CrossWatch - My requests page markup */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { T, agoText, art, backdrop, button, chips, code, cover, data, dayName, dayOf, emptyState, esc, filterButton, heading, icon, logo, markText, noMatch, openData, partsText, searchText, serverName, timeText, titleButton, toolbar, typeChips, wishCard, worth } from "../downloads/view.js";
import { partOf, progressOf, titleKey } from "./model.js";

export const R = (key, vars) => T(`library.requests.${key}`, vars);
export { T, backdrop, button, dayOf, emptyState, esc, filterButton, icon, noMatch, searchText, serverName, toolbar, typeChips };

const FILM = 24;
const SHELF = 60;
const SYMBOL = { downloading: "downloading", importing: "drive_file_move", queued: "schedule", paused: "pause_circle", delayed: "hourglass_top" };
const locale = () => (window.CW?.I18n || window.__cwI18n)?.locale || undefined;
const ago = (at) => agoText(at * 1000);
export const percentText = (percent) => T("library.downloads.percent", { percent: Math.floor(percent) });
export const stateText = (state) => R(`state.${state}`);

function dayText(date, today) {
  const day = dayOf(date);
  const distance = Math.round((new Date(`${day}T12:00:00Z`) - new Date(`${today}T12:00:00Z`)) / 86400000);
  if (distance >= 0 && distance < 7) return dayName(day, today, true);
  const far = distance > 300 || distance < 0;
  return new Intl.DateTimeFormat(locale(), { day: "numeric", month: far ? "long" : "short", ...(far ? { year: "numeric" } : { weekday: "short" }), timeZone: "UTC" }).format(new Date(`${day}T12:00:00Z`));
}

function scopeText({ media, row, live }) {
  if (live?.episodes?.length) return partsText(media, live.episodes);
  if (media.type === "movie") return media.year ? String(media.year) : "";
  const singles = row.episodes.map(([season, episode]) => ({ season, episode }));
  if (row.seasons.length === 1 && !singles.length) return T("profile.media.seasonN", { n: row.seasons[0] });
  if (row.seasons.length) return [R("seasons", { count: row.seasons.length }), singles.length ? T("profile.media.count.episode", { count: singles.length }) : ""].filter(Boolean).join(" · ");
  return singles.length ? partsText(media, singles) : R("whole");
}

function readyText(group) {
  const { media, row, seen } = group;
  if (media.type === "movie") return media.year ? String(media.year) : "";
  if (row.state === "partly_available") return R("partReady", { have: row.have, count: row.total });
  if (seen?.left && seen.left < row.have) return R("leftToWatch", { count: seen.left });
  return scopeText(group);
}

function whenText(row, today) {
  if (!row.date) return R("noDate");
  return R(row.media.type === "show" && row.have ? "newOn" : "outOn", { day: dayText(row.date, today) });
}

function people(group, V) {
  const names = group.owners.map((owner) => V.people.get(owner)).filter(Boolean);
  return names.map((row) => row.label).join(", ");
}

const askedText = (group, V) => {
  const names = V.everyone ? people(group, V) : "";
  if (names) return R("askedBy", { name: names, when: ago(group.asked) });
  return group.row.via === "autopilot" ? R("byAutopilot") : R("askedAgo", { when: ago(group.asked) });
};

function faces(group, V) {
  if (!V.everyone) return "";
  const names = group.owners.map((owner) => V.people.get(owner)).filter(Boolean);
  return `<span class="req-faces" title="${esc(names.map((row) => row.label).join(", "))}">${names.slice(0, 3).map(face).join("")}</span>`;
}

export function face(person) {
  return person.avatar ? `<img class="req-face" src="${esc(person.avatar)}" alt="" loading="lazy">` : `<span class="req-face" aria-hidden="true">${esc([...String(person.label || "?")][0].toLocaleUpperCase())}</span>`;
}

function path(kind, live) {
  const at = { looking: 1, soon: 1, coming: 2, ready: 3 }[kind];
  const labels = [R("step.asked"), R(kind === "looking" ? "step.looking" : kind === "soon" ? "step.release" : "step.found"), kind === "coming" && live.state !== "downloading" ? stateText(live.state) : R("step.downloading"), R("step.ready")];
  return `<ol class="req-path" aria-label="${esc(R("path"))}">${labels.map((label, index) => `<li class="${index < at || kind === "ready" ? "is-done" : index === at ? "is-now" : ""}"${index === at ? ' aria-current="step"' : ""}><i>${index < at || kind === "ready" ? icon("check") : ""}</i><span>${esc(label)}</span></li>`).join("")}</ol>`;
}

const more = (group) => button("menu", "more_horiz", `${group.media.title}: ${T("common.cardActions.actions")}`, { group: group.key }, { quiet: true, only: true, menu: true, key: `menu-${group.key}` });

export function stage({ kind, group }, V, swipe) {
  const { media, row, live } = group;
  const part = partOf(group);
  const next = kind === "ready" && group.seen?.season != null && group.seen.left < row.have ? R("nextForYou", { episode: code(group.seen) }) : "";
  const sub = kind === "ready" ? next || readyText(group) : kind === "soon" ? whenText(row, V.today) : scopeText(group);
  const head = { coming: [SYMBOL[live?.state], live && stateText(live.state)], ready: ["play_circle", R("ready")], soon: ["event_upcoming", R("soon")], looking: ["search", R("looking")] }[kind];
  const facts = [askedText(group, V), V.many(row.server) ? V.serverName(row.server) : ""].filter(Boolean);
  return `<article class="dlc-stage req-stage is-${kind === "coming" ? `live is-${esc(live.state)}` : `idle is-${kind}`}"${swipe ? " data-no-swipe" : ""}>${art(backdrop(media), "dlc-stage-art")}
    <div class="dlc-stage-body">
      <p class="dlc-state">${icon(head[0])}<span>${esc(head[1])}</span></p>
      <h2>${titleButton(media, media.title, part, "dlc-title", "stage-title")}</h2>
      ${sub ? `<p class="dlc-stage-sub">${esc(sub)}</p>` : ""}
      <p class="dlc-facts">${facts.map((text) => `<span>${esc(text)}</span>`).join("")}</p>
    </div>
    <div class="dlc-stage-foot">
      ${kind === "coming" ? '<div class="dlc-figures"><strong data-percent></strong><span data-left></span></div>' : kind === "ready" && media.tmdb ? `<div class="req-act">${button("open", "info", R("open"), openData(media, part), { primary: true, key: "stage-open" })}</div>` : "<span></span>"}
      <div class="dlc-stage-tools">${more(group)}</div>
      ${path(kind, live)}
      ${kind === "coming" ? `<div class="dlc-track is-main" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-label="${esc(media.title)}"><i></i></div>` : ""}
    </div></article>`;
}

export function welcome(scenery, write) {
  return `<article class="dlc-stage req-stage is-idle is-welcome">${art(scenery ? backdrop(scenery) : "", "dlc-stage-art")}
    <div class="dlc-stage-body"><h2><span class="dlc-title">${esc(R("emptyTitle"))}</span></h2><p class="dlc-stage-sub">${esc(R(write ? "emptyHint" : "emptyRead"))}</p></div>
    <div class="dlc-stage-foot">${write ? `<div class="req-act">${button("ask", "search", R("ask"), {}, { primary: true, key: "welcome-ask" })}</div>` : ""}</div></article>`;
}

const score = (value) => new Intl.NumberFormat(locale(), { minimumFractionDigits: 1, maximumFractionDigits: 1 }).format(value);
const light = () => document.documentElement.dataset.cwTheme === "flat-light";
export const ahead = (media) => [backdrop(media), ...(light() ? [] : [logo(media)])].forEach((src) => { new Image().src = src; });
const scene = (media, last) => `<img class="is-colour" src="${esc(backdrop(media))}" alt="" decoding="async" onload="this.dataset.on=1" onerror="${last ? "this.parentNode.replaceChildren()" : "this.remove()"}">`;

export function spotlight(items, item, V, { before = null, still = false } = {}) {
  const facts = [item.year ? esc(item.year) : "", item.score ? `${icon("star")}${esc(score(item.score))}` : ""].filter(Boolean);
  const many = items.length > 1;
  return `<article class="dlc-stage req-stage req-spot is-idle${still ? " is-still" : ""}"${many ? " data-no-swipe" : ""}><div class="dlc-stage-art" aria-hidden="true">${before ? scene(before, false) : ""}${scene(item, true)}</div>
    <div class="dlc-stage-body">
      <p class="dlc-state">${icon(item.rank ? "trending_up" : "bookmark")}<span>${esc(item.rank ? R(item.type === "movie" ? "topMovie" : "topShow", { rank: item.rank }) : R("watchlist"))}</span></p>
      <h2><button type="button" class="dlc-title" data-act="open"${data({ ...openData(item), key: "stage-title" })}>${light() ? "" : `<img class="req-logo" src="${esc(logo(item))}" alt="" decoding="async" onload="this.dataset.on=1" onerror="this.remove()">`}<span>${esc(item.title)}</span></button></h2>
      ${facts.length ? `<p class="req-facts">${facts.map((text) => `<span>${text}</span>`).join("")}</p>` : ""}
      ${item.overview ? `<p class="req-about">${esc(item.overview)}</p>` : ""}
      <div class="req-act">${V.write ? button("request", "download", R("askThis"), openData(item), { primary: true, key: "spot-ask" }) : ""}${button("open", "info", T("dashboard.details.view"), openData(item), { quiet: true, key: "spot-open" })}</div>
    </div>
    ${many ? `<ol class="req-picks dlc-scroll" data-no-swipe aria-label="${esc(R(item.rank ? "popular" : "watchlist"))}">${items.map((one) => `<li><button type="button" data-act="spot" data-spot="${esc(titleKey(one))}" data-key="spot-${esc(titleKey(one))}" aria-pressed="${one === item}" aria-label="${esc(one.title)}" title="${esc(one.title)}">${cover(one, "w185")}<i></i></button></li>`).join("")}</ol>` : ""}</article>`;
}

const noteOf = (item) => item.asked && !["available", "partly_available"].includes(item.download)
  ? `<span class="cw-dl-label">${icon("check")}<span>${esc(R("step.asked"))}</span></span>` : window.CW?.ItemActions?.downloadLabel?.(item) || "";

export function popular(titles, V) {
  return ["movie", "show"].map((type) => {
    const rows = titles.filter((item) => item.type === type);
    return rows.length ? `<section>${heading(R(type === "movie" ? "popularMovies" : "popularShows"))}<ol class="dlc-shelf dlc-scroll req-top" data-scroll="popular-${type}">${rows.map((item) => wishCard(item, { write: V.write, name: "top", rank: item.rank, ask: item.free, note: noteOf(item) })).join("")}</ol></section>` : "";
  }).join("");
}

export function film(groups, active) {
  if (groups.length < 2) return "";
  return `<ol class="dlc-film dlc-scroll" data-scroll="film" aria-label="${esc(R("coming"))}">${groups.slice(0, FILM).map((group) => `<li><button type="button" class="dlc-frame is-${esc(group.live.state)}" data-hold data-act="lead" data-group="${esc(group.key)}" data-key="film-${esc(group.key)}" aria-pressed="${group.key === active}">
    <span class="dlc-frame-art">${cover(group.media, "w185", ' class="is-grey"')}${cover(group.media, "w185", ' class="is-colour"')}${group.live.state === "downloading" ? "" : icon(SYMBOL[group.live.state])}</span>
    <strong>${esc(group.media.title)}</strong><small data-frame></small></button></li>`).join("")}${groups.length > FILM ? `<li class="dlc-frame-more">${esc(T("library.downloads.page.moreCount", { count: groups.length - FILM }))}</li>` : ""}</ol>`;
}

export function wrong(groups, V) {
  if (!groups.length) return "";
  return `${heading(R("wrong"))}<ul class="dlc-needs" data-scroll="wrong">${groups.map((group) => {
    const { media, row, live } = group;
    const why = live ? (V.admin ? "problemAdmin" : "problem") : row.state === "not_requested" ? "gone" : "stopped";
    const main = live ? (V.admin ? `<a class="cw-btn" href="/#downloads?returnTo=%2Frequests">${icon("build")}<span>${esc(R("solve"))}</span></a>` : "") : V.write ? button("again", "autorenew", R("again"), { group: group.key }, { busy: V.busy(group.key), key: `again-${group.key}` }) : "";
    return `<li class="dlc-need" data-hold data-group="${esc(group.key)}"><span class="dlc-need-art">${cover(media, "w154")}${icon(live ? "error" : row.state === "not_requested" ? "link_off" : "pause")}</span>
      <div class="dlc-need-text"><strong>${titleButton(media, media.title, partOf(group), "dlc-link", `wrong-${group.key}`)}</strong><small>${esc([scopeText(group), askedText(group, V)].filter(Boolean).join(" · "))}</small><p>${esc(R(`why.${why}`))}</p></div>
      <div class="dlc-need-tools">${main}${more(group)}</div></li>`;
  }).join("")}</ul>`;
}

function shelf(name, groups, V, text) {
  const card = (group) => {
    const { media, row } = group;
    const share = name === "ready" || name === "done" ? (row.state === "partly_available" && row.total ? Math.round((row.have * 100) / row.total) : 100) : 0;
    const [line, sub] = text(group);
    const mark = V.marks.get(group.key) || V.marks.get(`next|${group.row.server}|${group.media.tmdb}`);
    const open = media.tmdb ? ` data-act="open"${data(openData(media, partOf(group)))}` : ' data-act="menu"';
    return `<li class="req-card${V.fresh.has(group.key) ? " is-fresh" : ""}"><button type="button" class="dlc-poster" data-hold${open} data-group="${esc(group.key)}" data-key="${name}-${esc(group.key)}">
      <span class="dlc-poster-art dlc-frame-art" style="--done:${share}%">${cover(media, "w342", ' class="is-grey"')}${share ? cover(media, "w342", ' class="is-colour"') : ""}${faces(group, V)}</span>
      <strong>${esc(media.title)}</strong><small>${esc(line)}</small>${mark ? `<small class="dlc-verdict">${esc(markText(mark))}</small>` : sub ? `<small>${esc(sub)}</small>` : ""}</button>${more(group)}</li>`;
  };
  return `<ol class="dlc-shelf dlc-scroll" data-scroll="${name}">${groups.slice(0, SHELF).map(card).join("")}${groups.length > SHELF ? `<li class="dlc-frame-more">${esc(T("library.downloads.page.moreCount", { count: groups.length - SHELF }))}</li>` : ""}</ol>`;
}

const place = (group, V) => (V.many(group.row.server) ? V.serverName(group.row.server) : "");

export function ready(groups, V) {
  return groups.length ? `${heading(R("ready"))}${shelf("ready", groups, V, (group) => [readyText(group), [V.everyone ? people(group, V) : "", place(group, V)].filter(Boolean).join(" · ") || (group.row.done_at ? ago(group.row.done_at) : "")])}` : "";
}

export function soon(groups, V) {
  return groups.length ? `${heading(R("soon"))}${shelf("soon", groups, V, (group) => [whenText(group.row, V.today), V.everyone ? people(group, V) : scopeText(group)])}` : "";
}

export function looking(groups, V) {
  return groups.length ? `${heading(R("looking"))}${shelf("looking", groups, V, (group) => [group.row.state === "partly_available" ? R("partReady", { have: group.row.have, count: group.row.total }) : scopeText(group), V.everyone ? askedText(group, V) : R("since", { when: ago(group.asked) })])}` : "";
}

export function done(groups, V, shown) {
  if (!groups.length) return "";
  const toggle = button("done", shown ? "visibility_off" : "visibility", shown ? R("doneHide") : R("doneShow", { count: groups.length }), {}, { quiet: true, key: "done" });
  return `${heading(R("done"), toggle)}${shown ? shelf("done", groups, V, (group) => [scopeText(group), ago(group.asked)]) : ""}`;
}

export const ideas = (shows, wanted, V) => worth(shows, wanted, { busy: V.busy, marks: V.marks, from: "/requests", title: R("nexts"), wantedTitle: R("watchlist"), write: V.write }).trim();

export const scope = (everyone) => chips("scope", ["mine", "everyone"].map((value) => ({ value, text: R(value) })), everyone ? "everyone" : "mine", R("show"));

export function summary(found, any) {
  if (!any) return "";
  const parts = [];
  if (found.coming.length) parts.push(R("sumComing", { count: found.coming.length }));
  if (found.ready.length) parts.push(R("sumReady", { count: found.ready.length }));
  return parts.join(" ") || R("sumNone");
}

export function liveText(entry, now) {
  const { percent, seconds } = progressOf(entry, now);
  return { percent, left: entry.state === "downloading" && seconds ? T("library.downloads.page.timeLeft", { time: timeText(seconds) }) : "" };
}
