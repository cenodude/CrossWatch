/* assets/js/downloads/library-view.js */
/* CrossWatch - Library tab markup */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { T, P, button, chips, cover, data, emptyState, esc, icon, markText, number, sizeText, when } from "./view.js";

export const L = (key, vars) => P(`lib.${key}`, vars);
export const ORDERS = { title: false, added: true, year: true, size: true, rating: true, watched: true };
export const PRESETS = {
  done: { watched: "yes", monitored: "yes" },
  ended: { run: "ended", status: "complete", monitored: "yes" },
  unseen: { watched: "no", status: "complete,partly", added: "older", order: "size", down: true },
  large: { order: "size", down: true },
};
export const PERSONAL = ["watched", "wanted", "rating", "dropped"];
const SHOWS = ["run", "seasons"];
const VALUES = {
  monitored: ["yes", "no"], status: ["complete", "partly", "complete,partly", "missing", "soon"], added: ["month", "year", "older"], run: ["ended", "running"], seasons: ["yes", "no"],
  watched: ["yes", "partly", "no"], wanted: ["yes", "no"], rating: ["high", "middle", "low", "none"], dropped: ["yes", "no"],
};
const FROM_SERVER = ["monitored", "status", "added", "quality", "tag", "folder", ...SHOWS];
export const FIELDS = [...FROM_SERVER, ...PERSONAL];
const STATUS = { complete: "check_circle", partly: "timelapse", missing: "search", soon: "schedule" };

const LABEL = { quality: () => T("library.downloads.panel.quality"), tag: () => T("tracker.filters.tag") };
export const fieldText = (name) => LABEL[name]?.() || L(`field.${name}`);

export function valueText(name, value) {
  if (!VALUES[name]) return name === "tag" && value === "-" ? L("noTag") : value;
  return L(`${name}.${value === "complete,partly" ? "have" : value}`);
}

export const orderText = (order) => (order === "title" ? P("sort.title") : order === "size" ? P("detail.size") : L(`order.${order}`));
const dayText = (epoch) => (epoch ? when({ year: "numeric", month: "short", day: "numeric" }).format(new Date(epoch * 1000)) : "");

function statusText(row) {
  if (row.type === "show" && (row.status === "complete" || row.status === "partly")) return L("parts", { have: number(row.have), total: number(row.total) });
  return valueText("status", row.status);
}

export const sizeOf = (bytes) => (bytes > 0 ? sizeText(bytes) : "");
const watchedText = (row) => (row.watched === "no" ? "" : valueText("watched", row.watched));
const facts = { size: (row) => sizeText(row.size), added: (row) => dayText(row.added), watched: (row) => dayText(row.last_at), rating: (row) => (row.rating ? `★ ${number(row.rating, 1)}` : "") };

const pick = (key, name, on) => `<label class="cw-tl-select" title="${esc(T("common.selection.select"))}"><input type="checkbox" data-pick="${esc(key)}" data-key="pick-${esc(key)}" aria-label="${esc(`${T("common.selection.select")}: ${name}`)}"${on ? " checked" : ""}>${icon("check")}</label>`;
const badge = (symbol, label) => `<b title="${esc(label)}">${icon(symbol)}<span class="dlc-sr">${esc(label)}</span></b>`;

export function tile(row, { key, on, mark, place, order }) {
  const badges = `${row.watched === "yes" ? badge("visibility", watchedText(row)) : ""}${row.monitored ? "" : badge("bookmark_remove", T("library.downloads.notMonitored"))}`;
  const say = mark ? `<span class="dlc-tile-say">${mark.state === "searching" ? icon("progress_activity") : ""}<span>${esc(markText(mark))}</span></span>` : row.status === "complete" ? "" : `<span class="dlc-tile-say">${icon(STATUS[row.status])}<span>${esc(statusText(row))}</span></span>`;
  return `<li class="dlc-tile${mark ? ` is-${mark.state}` : ""}${on ? " is-on" : ""}" data-hold data-cell="${esc(key)}"><div class="dlc-tile-art"><button type="button" class="dlc-tile-open" data-act="lib-open" data-cell="${esc(key)}" data-key="lib-${esc(key)}" aria-label="${esc(row.title)}">${cover(row)}</button>${pick(key, row.title, on)}${badges ? `<span class="dlc-tile-tags">${badges}</span>` : ""}${say}</div>
    <strong>${esc(row.title)}</strong><small>${esc([place, row.year || "", (facts[order] || facts.size)(row)].filter(Boolean).join(" · "))}</small></li>`;
}

const COLUMNS = [["status", ""], ["quality", ""], ["size", "size"], ["added", "added"], ["watched", "watched"], ["rating", "rating"]];
const columnText = (name) => ({ status: fieldText("status"), quality: P("detail.quality"), size: P("detail.size"), added: fieldText("added") }[name] || orderText(name));

export function line(row, { key, on, mark, place }) {
  const status = mark ? `${mark.state === "searching" ? icon("progress_activity") : ""}<span>${esc(markText(mark))}</span>` : `${icon(STATUS[row.status])}<span>${esc(statusText(row))}</span>`;
  const off = row.monitored ? "" : `<span class="dlc-lib-off" title="${esc(T("library.downloads.notMonitored"))}">${icon("bookmark_remove")}<span class="dlc-sr">${esc(T("library.downloads.notMonitored"))}</span></span>`;
  const cells = {
    status: `<span class="dlc-lib-status is-${mark ? mark.state : row.status}">${status}</span>`, quality: esc(row.profile), size: esc(facts.size(row)), added: esc(facts.added(row)),
    watched: esc([watchedText(row), facts.watched(row)].filter(Boolean).join(" · ")), rating: esc(facts.rating(row)),
  };
  return `<tr class="${on ? "is-on" : ""}" data-hold data-cell="${esc(key)}"><td class="is-pick">${pick(key, row.title, on)}</td><td class="is-title"><button type="button" class="dlc-lib-title" data-act="lib-open" data-cell="${esc(key)}" data-key="lib-${esc(key)}">${cover(row, "w92")}<span><strong>${esc(row.title)}</strong><small>${esc([place, row.year || ""].filter(Boolean).join(" · "))}</small></span></button>${off}</td>${COLUMNS.map(([name]) => `<td class="is-${name}">${cells[name]}</td>`).join("")}</tr>`;
}

export function shell(mode, { order, down }) {
  if (mode !== "list") return `<ul class="dlc-tiles" data-rows></ul>`;
  const head = (name, sort) => {
    const on = sort === order;
    return `<th scope="col" class="is-${name}"${on ? ` aria-sort="${down ? "descending" : "ascending"}"` : ""}>${sort ? `<button type="button" data-act="lib-column" data-value="${sort}" data-key="column-${sort}">${esc(columnText(name))}${on ? icon(down ? "arrow_downward" : "arrow_upward") : ""}</button>` : esc(columnText(name))}</th>`;
  };
  return `<table class="dlc-lib-table"><thead><tr><td class="is-pick"></td>${head("title", "title").replace(esc(columnText("title")), esc(P("sort.title")))}${COLUMNS.map(([name, sort]) => head(name, sort)).join("")}</tr></thead><tbody data-rows></tbody></table>`;
}

export function presets(current, saved, personal) {
  const fixed = Object.keys(PRESETS).filter((name) => personal || !PERSONAL.some((field) => PRESETS[name][field])).map((name) => ({ value: name, text: L(`preset.${name}`) }));
  return chips("lib-preset", [...fixed, ...saved.map((row) => ({ value: `saved-${row.id}`, text: row.name }))], current, T("common.labels.filters"));
}

export function head({ total, size, updating, filters, order, down, mode, canSave, saved }) {
  const on = Object.entries(filters).map(([name, value]) => `<button type="button" class="active" data-act="lib-drop" data-name="${esc(name)}" data-key="drop-${esc(name)}" aria-label="${esc(`${T("common.actions.remove")}: ${fieldText(name)}: ${valueText(name, value)}`)}" title="${esc(fieldText(name))}"><span>${esc(valueText(name, value))}</span>${icon("close")}</button>`).join("");
  const keep = saved ? button("lib-forget", "delete", L("forget"), {}, { quiet: true, key: "lib-forget" }) : canSave ? button("lib-save", "bookmark_add", L("save"), {}, { quiet: true, key: "lib-save" }) : "";
  const views = [["covers", "grid_view"], ["list", "view_list"]].map(([name, symbol]) => `<button type="button" class="${mode === name ? "active" : ""}" data-act="lib-mode" data-value="${name}" data-key="lib-mode-${name}" aria-pressed="${mode === name}" aria-label="${esc(L(name))}" title="${esc(L(name))}">${icon(symbol)}</button>`).join("");
  return `<div class="cw-hub-records dlc-lib-head"><p role="status"><strong>${esc(L("count", { count: total, n: number(total) }))}</strong>${size ? `<span>${esc(sizeText(size))}</span>` : ""}${updating ? `<span class="dlc-spin" title="${esc(L("updating"))}">${icon("progress_activity")}<span class="dlc-sr">${esc(L("updating"))}</span></span>` : ""}</p>
    ${on || keep ? `<div class="cw-hub-records-chips dlc-lib-on">${on}${keep}</div>` : ""}
    <div class="dlc-lib-tools">${button("lib-sort", down ? "arrow_downward" : "arrow_upward", orderText(order), {}, { key: "lib-sort", menu: true })}<div class="cw-hub-records-views" role="group">${views}</div></div></div>`;
}

function field(name, current, choices) {
  const known = choices.some(([value]) => value === current) || !current ? choices : [...choices, [current, valueText(name, current)]];
  return `<label class="cw-hub-field"><span>${esc(fieldText(name))}</span><select data-lib-field="${name}" data-key="lib-field-${name}" data-cw-native-select="true"><option value="">${esc(L("any"))}</option>${known.map(([value, text]) => `<option value="${esc(value)}"${value === current ? " selected" : ""}>${esc(text)}</option>`).join("")}</select></label>`;
}

const unique = (names) => [...new Map(names.filter(Boolean).map((name) => [name.toLowerCase(), name])).values()].sort((a, b) => a.localeCompare(b)).map((name) => [name, name]);

export function filterSheet({ filters, choices, shows, personal, total }) {
  const found = {
    quality: unique(choices.flatMap((row) => row.quality.map((entry) => entry.name))), tag: unique(choices.flatMap((row) => row.tags)), folder: unique(choices.flatMap((row) => row.folders)),
  };
  if (found.tag.length) found.tag.push(["-", L("noTag")]);
  const group = (title, names) => `<section class="dlc-lib-fields"><h3>${esc(title)}</h3>${names.filter((name) => !found[name] || found[name].length > 1 || filters[name]).map((name) => field(name, filters[name] || "", found[name] || VALUES[name].map((value) => [value, valueText(name, value)]))).join("")}</section>`;
  return `<article class="dlc-sheet"><div class="dlc-sheet-head"><h2 tabindex="-1">${esc(T("common.labels.filters"))}</h2><button type="button" class="cw-tool-close" data-act="sheet-close" aria-label="${esc(T("common.actions.close"))}">${icon("close")}</button></div>
    <div class="dlc-sheet-body">${group(L("onServers"), FROM_SERVER.filter((name) => shows || !SHOWS.includes(name)))}${personal ? group(L("fromYou"), PERSONAL) : ""}</div>
    <footer class="dlc-sheet-foot">${button("lib-clear", "filter_alt_off", T("tracker.filters.clear"), {}, { cls: "is-first" })}<button type="button" class="cw-btn primary" data-act="sheet-close"><span data-lib-total>${esc(L("show", { count: total, n: number(total) }))}</span></button></footer></article>`;
}

export function saveSheet() {
  return `<form class="dlc-sheet" data-lib-form><div class="dlc-sheet-head"><h2 tabindex="-1">${esc(L("save"))}</h2><button type="button" class="cw-tool-close" data-act="sheet-close" aria-label="${esc(T("common.actions.close"))}">${icon("close")}</button></div>
    <div class="dlc-sheet-body"><label class="cw-hub-field"><span>${esc(T("tracker.fields.name"))}</span><input type="text" name="name" maxlength="60" required autocomplete="off"></label></div>
    <footer class="dlc-sheet-foot"><button type="submit" class="cw-btn primary">${icon("bookmark_add")}<span>${esc(T("common.actions.save"))}</span></button></footer></form>`;
}

export function bar({ count, total, work }) {
  const act = (name, symbol, label, values = {}, menu = false) => `<button class="cw-selection-button" type="button" data-act="${name}" data-key="${name}${values.op || ""}"${data(values)}${work || !count ? " disabled" : ""}${menu ? ' aria-haspopup="menu"' : ""}>${icon(symbol)}${esc(label)}</button>`;
  return `<div class="cw-selection-bar dlc-selection" role="group" aria-label="${esc(T("common.selection.label"))}"><button class="cw-selection-pick" type="button" data-key="pick-menu" aria-haspopup="menu"><span class="cw-selection-count" aria-live="polite">${work ? `${icon("progress_activity")}<strong>${esc(P("shownOf", { shown: number(work.done), total: number(work.total) }))}</strong>` : `${icon("check_box")}<strong>${number(count)}</strong><span>${esc(T("common.selection.selected"))}</span>`}</span><span class="material-symbols-rounded cw-selection-caret" aria-hidden="true">expand_more</span></button>
    <span class="cw-selection-picks" hidden><button type="button" class="cw-selection-button" data-act="pick-all">${icon("checklist")}${esc(L("selectAll", { count: total, n: number(total) }))}</button></span>
    <span class="cw-selection-actions">${act("lib-act", "bookmark_add", T("library.downloads.panel.monitorStart"), { op: "monitor" })}${act("lib-act", "bookmark_remove", T("library.downloads.panel.monitorStop"), { op: "unmonitor" })}${act("lib-act", "search", P("search"), { op: "search" })}${act("lib-more", "more_horiz", T("library.card.more"), {}, true)}</span>
    <button class="cw-selection-button cw-selection-clear" type="button" data-act="pick-none" data-key="pick-none" title="${esc(T("common.actions.clear"))}" aria-label="${esc(T("common.actions.clear"))}"${work ? " disabled" : ""}>${icon("close")}</button></div>`;
}

export function undoBar({ count, work }) {
  return `<div class="cw-selection-bar dlc-selection dlc-undo" role="status"><span class="cw-selection-count">${icon(work ? "progress_activity" : "check_circle")}<strong>${esc(work ? P("shownOf", { shown: number(work.done), total: number(work.total) }) : L("changed", { count, n: number(count) }))}</strong></span>
    <button class="cw-selection-button" type="button" data-act="lib-undo" data-key="lib-undo"${work ? " disabled" : ""}>${icon("undo")}${esc(T("library.actions.undo"))}</button>
    <button class="cw-selection-button cw-selection-clear" type="button" data-act="lib-undo-close" data-key="lib-undo-close" aria-label="${esc(T("common.actions.close"))}"${work ? " disabled" : ""}>${icon("close")}</button></div>`;
}

export function nothing({ reading, error, filtered, query }) {
  if (error) return emptyState("cloud_off", error);
  if (reading) return emptyState("progress_activity", reading, true);
  if (filtered) return emptyState("filter_alt_off", L("noneMatch"), false, button("lib-clear", "close", T("tracker.filters.clear"), {}, { key: "lib-clear" }));
  return query ? emptyState("search_off", P("noMatch", { text: query }), false, button("query-clear", "close", T("common.actions.clear"), {}, { key: "query-clear" })) : emptyState("video_library", L("empty"));
}
