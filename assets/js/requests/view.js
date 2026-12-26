/* assets/js/requests/view.js */
/* CrossWatch - My requests page markup */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { T, agoText, art, backdrop, button, code, cover, data, dayName, dayOf, emptyState, esc, heading, icon, openData, partsText, timeText, titleButton } from "../downloads/view.js";
import { partOf, progressOf } from "./model.js";

export const R = (key, vars) => T(`library.requests.${key}`, vars);
export { T, button, dayOf, emptyState, esc, icon };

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
    const main = live ? (V.admin ? `<a class="dlc-btn" href="/#downloads">${icon("build")}<span>${esc(R("solve"))}</span></a>` : "") : V.write ? button("again", "autorenew", R("again"), { group: group.key }, { busy: V.busy(group.key), key: `again-${group.key}` }) : "";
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
    const open = media.tmdb ? ` data-act="open"${data(openData(media, partOf(group)))}` : ' data-act="menu"';
    return `<li class="req-card${V.fresh.has(group.key) ? " is-fresh" : ""}"><button type="button" class="dlc-poster" data-hold${open} data-group="${esc(group.key)}" data-key="${name}-${esc(group.key)}">
      <span class="dlc-poster-art dlc-frame-art" style="--done:${share}%">${cover(media, "w342", ' class="is-grey"')}${share ? cover(media, "w342", ' class="is-colour"') : ""}${faces(group, V)}</span>
      <strong>${esc(media.title)}</strong><small>${esc(line)}</small>${sub ? `<small>${esc(sub)}</small>` : ""}</button>${more(group)}</li>`;
  };
  return `<ol class="dlc-shelf dlc-scroll" data-scroll="${name}">${groups.slice(0, SHELF).map(card).join("")}${groups.length > SHELF ? `<li class="dlc-frame-more">${esc(T("library.downloads.page.moreCount", { count: groups.length - SHELF }))}</li>` : ""}</ol>`;
}

const place = (group, V) => (V.many(group.row.server) ? V.serverName(group.row.server) : "");

export function ready(groups, V) {
  return groups.length ? `${heading(R("ready"))}${shelf("ready", groups, V, (group) => [readyText(group), [V.everyone ? people(group, V) : "", place(group, V)].filter(Boolean).join(" · ") || (group.row.done_at ? ago(group.row.done_at) : "")])}` : "";
}

export function soon(groups, V) {
  return groups.length ? `${heading(R("soon"))}<p class="dlc-quiet">${esc(R("soonHint"))}</p>${shelf("soon", groups, V, (group) => [whenText(group.row, V.today), V.everyone ? people(group, V) : scopeText(group)])}` : "";
}

export function looking(groups, V) {
  return groups.length ? `${heading(R("looking"))}<p class="dlc-quiet">${esc(R("lookingHint"))}</p>${shelf("looking", groups, V, (group) => [group.row.state === "partly_available" ? R("partReady", { have: group.row.have, count: group.row.total }) : scopeText(group), V.everyone ? askedText(group, V) : R("since", { when: ago(group.asked) })])}` : "";
}

export function done(groups, V, shown) {
  if (!groups.length) return "";
  const toggle = button("done", shown ? "visibility_off" : "visibility", shown ? R("doneHide") : R("doneShow", { count: groups.length }), {}, { quiet: true, key: "done" });
  return `${heading(R("done"), toggle)}${shown ? shelf("done", groups, V, (group) => [scopeText(group), ago(group.asked)]) : ""}`;
}

export function ideas(shows, wanted, V) {
  const next = V.write ? shows.map(({ server, media, episodes }) => {
    const first = episodes[0];
    return `<li class="dlc-next">${art(backdrop(media, "w780"), "dlc-next-art")}<div class="dlc-next-text"><strong>${titleButton(media, media.title, first, "dlc-link", `next-${media.tmdb}`)}</strong><span>${esc(T("library.downloads.page.nextEpisode", { episode: `${code(first)}${first.title ? ` · ${first.title}` : ""}` }))}</span><small>${esc(T("library.downloads.page.watchedUpTo", { episode: code(media) }))}</small></div>${button("episodes", "download", T("library.downloads.page.getEpisodes", { count: episodes.length }), { server, tmdb: media.tmdb }, { primary: true, busy: V.busy(`next|${server}|${media.tmdb}`), key: `get-${media.tmdb}` })}</li>`;
  }).join("") : "";
  const list = wanted.map((item) => `<li><div class="dlc-poster"><span class="dlc-poster-art">${cover(item)}${V.write ? button("request", "download", `${T("library.downloads.action")}: ${item.title}`, openData(item), { only: true, key: `want-${item.type}-${item.tmdb}` }) : ""}</span><strong>${titleButton(item, item.title, null, "dlc-link", `wanttitle-${item.type}-${item.tmdb}`)}</strong><small>${esc(item.year || "")}</small></div></li>`).join("");
  return `${next ? `<section>${heading(R("nexts"))}<p class="dlc-quiet">${esc(R("nextsHint"))}</p><ul class="dlc-nexts" data-scroll="nexts">${next}</ul></section>` : ""}
    ${list ? `<section>${heading(R("watchlist"), `<a class="dlc-btn is-quiet" href="/hub#watchlist">${icon("bookmark")}<span>${esc(T("library.downloads.page.wholeWatchlist"))}</span></a>`)}<p class="dlc-quiet">${esc(R("watchlistHint"))}</p><ol class="dlc-shelf dlc-scroll" data-scroll="wanted">${list}</ol></section>` : ""}`;
}

export function who(everyone, chosen, list) {
  const seg = `<div class="dlc-seg" role="group" aria-label="${esc(R("show"))}">${[[false, "mine"], [true, "everyone"]].map(([value, key]) => `<button type="button" data-act="scope" data-everyone="${value}" data-key="scope-${key}" aria-pressed="${everyone === value}">${esc(R(key))}</button>`).join("")}</div>`;
  const chips = everyone && list.length > 1 ? `<div class="req-people dlc-scroll" data-scroll="people">${list.map((person) => `<button type="button" class="dlc-server" data-act="person" data-person="${esc(person.id)}" data-key="person-${esc(person.id)}" aria-pressed="${chosen === person.id}">${face(person)}<span>${esc(person.label)}</span></button>`).join("")}</div>` : "";
  return seg + chips;
}

export function summary(found, any) {
  if (!any) return R("sumEmpty");
  const parts = [];
  if (found.coming.length) parts.push(R("sumComing", { count: found.coming.length }));
  if (found.ready.length) parts.push(R("sumReady", { count: found.ready.length }));
  return parts.join(" ") || R("sumNone");
}

export function liveText(entry, now) {
  const { percent, seconds } = progressOf(entry, now);
  return { percent, left: entry.state === "downloading" && seconds ? T("library.downloads.page.timeLeft", { time: timeText(seconds) }) : "" };
}
