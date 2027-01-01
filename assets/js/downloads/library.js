/* assets/js/downloads/library.js */
/* CrossWatch - Library tab: every title on Radarr and Sonarr, with filters and changes for many at once */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { searchParts } from "./finder.js";
import * as ui from "./library-view.js";
import { P, T, searchText } from "./view.js";

const { L } = ui;
const E = (key, vars) => T(`library.downloads.delete.${key}`, vars);
const PAGE = 60;
const MOST = 500;
const AHEAD = 900;
const AGAIN = 2000;
const AT_ONCE = 100;
const DELETE_AT_ONCE = 10;
const CONFIRM_FROM = 25;
const SEARCH_MOST = { movie: 100, show: 25 };
const MODE = "cw.downloads.library";

export const keyOf = (row) => `${row.server}|${row.id}`;
export const markKey = (key) => `library|${key}`;

function savedMode() {
  try { return localStorage.getItem(MODE) === "list" ? "list" : "covers"; } catch { return "covers"; }
}

export function queryOf(filters, order, down) {
  return new URLSearchParams([...ui.FIELDS.filter((name) => filters[name]).map((name) => [name, filters[name]]), ...(order === "title" && !down ? [] : [["order", order], ["down", String(!!down)]])]).toString();
}

export function fromQuery(text) {
  const query = new URLSearchParams(text);
  const order = Object.hasOwn(ui.ORDERS, query.get("order") || "") ? query.get("order") : "title";
  return { filters: Object.fromEntries(ui.FIELDS.filter((name) => query.get(name)).map((name) => [name, query.get(name)])), order, down: query.get("down") === "true" };
}

export function splitIds(keys, most = AT_ONCE) {
  const servers = new Map();
  for (const key of keys) {
    const at = key.lastIndexOf("|");
    const name = key.slice(0, at);
    if (!servers.has(name)) servers.set(name, []);
    servers.get(name).push(Number(key.slice(at + 1)));
  }
  return [...servers].flatMap(([server, ids]) => Array.from({ length: Math.ceil(ids.length / most) }, (_, index) => ({ server, ids: ids.slice(index * most, (index + 1) * most) })));
}

export function createLibrary(page) {
  const { slot, paint, read, send, toast, sure, phone, alive, shown, finder } = page;
  let rows = [];
  let cells = new Map();
  let drawn = "";
  let total = 0;
  let size = 0;
  let info = { servers: [], choices: [], filters: [], personal: false, reading: false };
  let filters = {};
  let order = "title";
  let down = false;
  let mode = savedMode();
  let asked = false;
  let loading = false;
  let failed = "";
  let turn = 0;
  let timer = 0;
  let work = null;
  let undo = [];
  let picking = null;
  let turning = "";
  const picked = new Set();

  const query = () => ({ ...page.scope(), ...filters, order, down: down ? "true" : "", profile: page.profile() });
  const current = () => queryOf(filters, order, down);
  const saved = () => info.filters.find((row) => row.query === current());
  const updating = () => info.reading || info.servers.some((row) => row.refreshing);
  const changed = () => undo.reduce((count, row) => count + row.ids.length, 0);

  async function load({ next = false, quiet = false, wait = false, force = false } = {}) {
    const mine = ++turn;
    clearTimeout(timer);
    asked = true;
    loading = true;
    if (!quiet) draw();
    const offset = next ? rows.length : 0;
    const limit = quiet ? Math.min(MOST, Math.max(PAGE, rows.length)) : PAGE;
    const found = await read("library", { ...query(), offset, limit, wait: wait ? "true" : "", force: force ? "true" : "" });
    if (!alive() || mine !== turn) return;
    loading = false;
    failed = found.ok ? "" : found.error === "not_saved" ? P("failed") : page.errorText(found.error, "");
    if (found.ok && next) {
      const known = new Set(rows.map(keyOf));
      rows = [...rows, ...found.items.filter((row) => !known.has(keyOf(row)))];
      if (!found.items.length) total = rows.length;
    } else if (found.ok) {
      ({ total, size } = found);
      rows = found.items;
      info = { servers: found.servers, choices: found.choices, filters: found.filters, personal: found.personal, reading: found.reading };
      if (updating()) timer = setTimeout(() => { if (alive() && page.open() && shown() && !work) void load({ quiet: true, wait: true }); }, AGAIN);
    }
    page.redraw();
    more();
  }

  function errors() {
    const names = new Set(page.servers().map((server) => server.id));
    return info.servers.filter((row) => row.error && names.has(row.server)).map((row) => page.errorText(row.error, row.label));
  }

  function draw() {
    if (!alive() || !page.open()) return;
    const count = Object.keys(filters).length;
    paint("library-head", rows.length || count || total ? ui.head({ total, size, updating: updating(), filters, order, down, mode, canSave: count > 0, saved: saved() }) : "");
    const wrong = errors();
    paint("library-errors", rows.length ? page.trouble([failed, ...wrong].filter(Boolean)) : "");
    const reading = loading || info.servers.some((row) => row.refreshing) ? P("reading") : !info.personal && info.reading && ui.PERSONAL.some((name) => filters[name]) ? L("readingYou") : "";
    paint("library-empty", rows.length ? "" : ui.nothing({ reading, error: failed || (total ? "" : wrong[0]), filtered: count > 0, query: page.scope().q }));
    drawRows();
    paint("library-foot", rows.length && (rows.length < total || loading) ? `<div class="dlc-more">${loading && rows.length < total ? page.spin() : ""}</div>` : "");
    paint("library-bar", picked.size || picking ? ui.bar({ count: picked.size, total, work }) : undo.length ? ui.undoBar({ count: changed(), work }) : "");
    const label = document.querySelector("[data-lib-total]");
    if (label) label.textContent = L("show", { count: total, n: page.number(total) });
  }

  function drawRows() {
    const host = slot("library-rows");
    if (!host) return;
    host.hidden = !rows.length;
    const shape = `${mode}|${mode === "list" ? `${order}|${down}` : ""}`;
    if (drawn !== shape || !host.firstElementChild) {
      host.innerHTML = ui.shell(mode, { order, down });
      cells = new Map([...cells].map(([key, { img }]) => [key, { img }]));
      drawn = shape;
    }
    host.classList.toggle("has-selection", picked.size > 0 || !!picking);
    host.firstElementChild.classList.toggle("has-selection", picked.size > 0 || !!picking);
    const body = host.querySelector("[data-rows]");
    const make = document.createElement("template");
    const focus = body.contains(document.activeElement) ? document.activeElement.dataset.key : "";
    const seen = new Map();
    let place = body.firstElementChild;
    for (const row of rows) {
      const key = keyOf(row);
      const html = (mode === "list" ? ui.line : ui.tile)(row, { key, on: picked.has(key), mark: finder().marks.get(markKey(key)), place: page.placeOf(row.server), order, busy: turning === key });
      const old = cells.get(key);
      let { node, img } = old || {};
      let spot = null;
      if (old?.html !== html) {
        make.innerHTML = html;
        const next = make.content.firstElementChild;
        const fresh = next.querySelector("img");
        if (img?.getAttribute("src") === fresh.getAttribute("src")) fresh.replaceWith(spot = document.createComment(""));
        else img = fresh;
        if (node) {
          if (place === node) place = next;
          node.replaceWith(next);
        }
        node = next;
      }
      if (node === place) place = place.nextElementSibling;
      else body.insertBefore(node, place);
      spot?.replaceWith(img);
      seen.set(key, { html, node, img });
    }
    while (place) { const gone = place; place = place.nextElementSibling; gone.remove(); }
    cells = seen;
    if (focus && !body.contains(document.activeElement)) [...body.querySelectorAll("[data-key]")].find((node) => node.dataset.key === focus)?.focus({ preventScroll: true });
  }

  function more() {
    if (!asked || loading || work || !shown() || !page.open() || failed || rows.length >= total) return;
    const end = slot("library-foot");
    if (end && end.getBoundingClientRect().top <= window.innerHeight + AHEAD) void load({ next: true });
  }

  function restart() {
    unpick();
    void load();
  }

  function set(next) {
    ({ filters, order, down } = next);
    restart();
  }

  function unpick() {
    if (picking) void picking.dismiss();
    picked.clear();
  }

  function startPicking(key = "") {
    undo = [];
    if (!picking && phone()) picking = window.CW.MobileUI.layer(() => {
      picking = null;
      picked.clear();
      draw();
    });
    if (key) picked.add(key);
    draw();
  }

  function endPicking() {
    if (picking) return void picking.dismiss();
    picked.clear();
    return draw();
  }

  function togglePick(key) {
    if (work) return draw();
    if (!picked.delete(key)) return startPicking(key);
    return picked.size ? draw() : endPicking();
  }

  async function pickAll() {
    if (rows.length >= total) rows.forEach((row) => picked.add(keyOf(row)));
    else {
      const mine = turn;
      const found = await read("library/ids", query());
      if (!alive() || mine !== turn) return;
      if (!found.ok) return void toast(P("failed"), false);
      for (const [server, ids] of Object.entries(found.ids)) for (const id of ids) picked.add(`${server}|${id}`);
    }
    draw();
  }

  async function each(steps) {
    const out = [];
    const stopped = new Set();
    let wrong = null;
    work = { done: 0, total: steps.reduce((count, step) => count + step.ids.length, 0) };
    draw();
    for (const step of steps) {
      if (stopped.has(step.server)) continue;
      const found = await send("library/act", step);
      if (found.ok) {
        out.push({ ...step, ...found });
        work.done += step.ids.length;
        draw();
      } else {
        wrong ||= { ...found, server: step.server };
        work.done += found.done || 0;
        if (found.done != null) out.push({ ...step, ...found });
        if (found.stopped !== false) stopped.add(step.server);
      }
    }
    const { done, total: count } = work;
    work = null;
    if (wrong && alive()) {
      const text = (["rejected", "server_error"].includes(wrong.error) && wrong.message) || page.errorText(wrong.error, page.labelOf(wrong.server));
      toast(done ? `${P("partly", { done, count })} ${text}` : text, false);
    }
    return { out, wrong };
  }

  async function change(op, value, label, keys = [...picked]) {
    if (work || !keys.length) return;
    if (op === "search") return void search(keys);
    if (keys.length >= CONFIRM_FROM && !(await sure(label, L("ask", { count: keys.length, n: page.number(keys.length) })))) return;
    if (!alive() || work) return;
    const { out, wrong } = await each(splitIds(keys).map((step) => ({ ...step, op, value })));
    if (!alive()) return;
    unpick();
    undo = out.flatMap((row) => row.undo);
    if (!undo.length && !wrong) toast(L("same"));
    page.touched();
    await load({ quiet: true });
  }

  async function toggleWatch(key) {
    const row = rows.find((one) => keyOf(one) === key);
    if (!row || work) return;
    turning = key;
    const { out } = await each([{ server: row.server, ids: [row.id], op: row.monitored ? "unmonitor" : "monitor", value: "" }]);
    if (!alive()) return;
    undo = out.flatMap((step) => step.undo);
    page.touched();
    await load({ quiet: true });
    turning = "";
    draw();
  }

  async function erase(op, keys = [...picked]) {
    if (work || !keys.length) return;
    const ids = Object.fromEntries(splitIds(keys, keys.length).map((step) => [step.server, step.ids]));
    const about = await send("library/size", { ids });
    if (!alive() || work) return;
    if (!about.ok) return void toast(P("failed"), false);
    const count = op === "remove" ? keys.length : about.held;
    if (!count) return void toast(E("nothing"));
    const one = keys.length === 1 ? rows.find((row) => keyOf(row) === keys[0]) : null;
    const name = placesText(keys);
    const chosen = await window.CW.ItemActions.askDelete({ op, count, n: page.number(count), name, size: ui.sizeOf(about.size), ...(one ? { title: one.title, files: one.type === "show" } : {}) });
    if (!chosen || !alive() || work) return;
    undo = [];
    const { out, wrong } = await each(splitIds(keys, DELETE_AT_ONCE).map((step) => ({ ...step, op, value: chosen })));
    if (!alive()) return;
    unpick();
    const sum = (key) => out.reduce((total, row) => total + (row[key] || 0), 0);
    const done = sum("done");
    const freed = ui.sizeOf(sum("size"));
    if (!wrong) toast(!done ? E("nothing") : [E(op === "remove" ? "removed" : "deleted", { count: done, n: page.number(done), name }), freed ? E("freed", { size: freed }) : ""].filter(Boolean).join(" "));
    page.touched();
    await load({ quiet: true });
  }

  async function search(keys) {
    const over = Object.entries(SEARCH_MOST).some(([type, most]) => keys.filter((key) => page.typeOf(key.slice(0, key.lastIndexOf("|"))) === type).length > most);
    if (over) return void toast(L("tooMany", { movies: SEARCH_MOST.movie, shows: SEARCH_MOST.show }), false);
    if (keys.length >= CONFIRM_FROM && !(await sure(P("search"), P("searchAsk", { count: keys.length })))) return;
    if (!alive() || work) return;
    const titles = new Map(rows.map((row) => [keyOf(row), row.title]));
    const { out } = await each(splitIds(keys).map((step) => ({ ...step, op: "search" })));
    if (!alive() || !out.length) return void draw();
    unpick();
    const sent = new Set(out.flatMap((row) => row.ids.map((id) => `${row.server}|${id}`)));
    toast(P("searchingCount", { count: sent.size }));
    const parts = searchParts(out);
    const found = parts.length ? await finder().follow(parts, [...sent].map((key) => ({ key: markKey(key), title: titles.get(key) || "", items: [key], whole: page.typeOf(key.slice(0, key.lastIndexOf("|"))) === "show" }))) : null;
    if (found) toast(searchText(found));
  }

  async function goBack() {
    if (work || !undo.length) return;
    const steps = undo.flatMap((row) => splitIds(row.ids.map((id) => `${row.server}|${id}`)).map((step) => ({ ...step, op: row.op, value: row.value })));
    const { wrong } = await each(steps);
    if (!alive()) return;
    undo = [];
    if (!wrong) toast(L("undone"));
    page.touched();
    await load({ quiet: true });
  }

  function menu(node, entries, title) {
    window.CW?.CardActions?.open(node, entries, { title });
  }

  function placesText(keys) {
    const names = [...new Set(keys.map((key) => page.labelOf(key.slice(0, key.lastIndexOf("|")))))];
    return new Intl.ListFormat(window.CW?.I18n?.locale || undefined, { type: "conjunction" }).format(names);
  }

  function moreMenu(node) {
    const servers = new Set([...picked].map((key) => key.slice(0, key.lastIndexOf("|"))));
    const choices = info.choices.filter((row) => servers.has(row.server));
    const names = (list) => [...new Map(list.map((name) => [name.toLowerCase(), name])).values()].sort((a, b) => a.localeCompare(b));
    const shows = [...servers].filter((server) => page.typeOf(server) === "show");
    const known = names(info.choices.flatMap((row) => row.tags));
    const theirs = names(choices.flatMap((row) => row.tags));
    const later = (entries, title) => setTimeout(() => { if (alive() && picked.size) menu(slot("library-bar").querySelector('[data-act="lib-more"]') || node, entries, title); }, phone() ? 80 : 0);
    const quality = choices.flatMap((row) => [
      ...(choices.length > 1 ? [{ section: page.nameOf(row.server) }] : []),
      ...row.quality.map((entry) => ({ label: entry.name, icon: "high_quality", run: () => void change("quality", entry.id, entry.name, [...picked].filter((key) => key.startsWith(`${row.server}|`))) })),
    ]);
    const tags = (op, list, symbol) => list.map((name) => ({ label: name, icon: symbol, run: () => void change(op, name, name) }));
    const newer = [...picked].filter((key) => shows.includes(key.slice(0, key.lastIndexOf("|"))));
    menu(node, [
      ...(quality.length ? [{ label: T("library.downloads.panel.quality"), icon: "high_quality", run: () => later(quality, T("library.downloads.panel.quality")) }] : []),
      ...(known.length ? [{ label: L("tagAdd"), icon: "new_label", run: () => later(tags("tag_add", known, "sell"), L("tagAdd")) }] : []),
      ...(theirs.length ? [{ label: L("tagRemove"), icon: "label_off", run: () => later(tags("tag_remove", theirs, "sell"), L("tagRemove")) }] : []),
      ...(shows.length ? [
        { label: L("seasonsOn"), icon: "playlist_add", run: () => void change("new_seasons", "all", L("seasonsOn"), newer) },
        { label: L("seasonsOff"), icon: "playlist_remove", run: () => void change("new_seasons", "none", L("seasonsOff"), newer) },
      ] : []),
      { label: E("files"), icon: "delete", danger: true, run: () => void erase("delete_files") },
      { label: E("from", { name: placesText([...picked]) }), icon: "remove_circle", danger: true, run: () => void erase("remove") },
    ], T("library.card.more"));
  }

  function sortMenu(node) {
    menu(node, Object.keys(ui.ORDERS).filter((name) => info.personal || !["rating", "watched"].includes(name)).map((name) => ({ label: ui.orderText(name), icon: name === order ? (down ? "arrow_downward" : "arrow_upward") : "radio_button_unchecked", run: () => sortBy(name) })), T("common.labels.sort"));
  }

  function sortBy(name) {
    set({ filters, order: name, down: name === order ? !down : ui.ORDERS[name] });
  }

  async function keepFilter(body, dialog) {
    const found = await send("library/filters", body);
    if (!alive()) return;
    if (!found.ok) return void toast(found.error === "too_many" ? L("tooManyFilters") : P("notSaved"), false);
    info.filters = found.filters;
    dialog?.close();
    page.redraw();
  }

  function openFilters() {
    const choices = info.choices.filter((row) => page.servers().some((server) => server.id === row.server));
    page.openSheet(ui.filterSheet({ filters, choices, shows: page.servers().some((server) => server.media_type === "show"), personal: info.personal, pick: phone() && total > 0, total, saved: info.filters, current: saved() }));
  }

  function openSave() {
    page.openSheet(ui.saveSheet());
    const form = document.querySelector("[data-lib-form]");
    form?.addEventListener("submit", (event) => {
      event.preventDefault();
      void keepFilter({ name: form.elements.name.value.trim(), query: current() }, form.closest("dialog"));
    });
    form?.elements.name.focus();
  }

  function useSaved(id) {
    const row = info.filters.find((one) => String(one.id) === id);
    if (row) set(fromQuery(row.query === current() ? "" : row.query));
  }

  function run(what, node) {
    if (what === "lib-open") {
      const row = rows.find((one) => keyOf(one) === node.dataset.cell);
      if (!row) return true;
      if (picked.size || picking) togglePick(node.dataset.cell);
      else page.openTitle(row, null, true);
    } else if (what === "lib-pick") startPicking();
    else if (what === "lib-preset") useSaved(node.dataset.value);
    else if (what === "lib-watch") void toggleWatch(node.dataset.cell);
    else if (what === "lib-drop") { const { [node.dataset.name]: _gone, ...rest } = filters; set({ filters: rest, order, down }); }
    else if (what === "lib-clear") set({ filters: {}, order, down });
    else if (what === "lib-sort") sortMenu(node);
    else if (what === "lib-column") sortBy(node.dataset.value);
    else if (what === "lib-mode") {
      mode = node.dataset.value;
      try { localStorage.setItem(MODE, mode); } catch { }
      draw();
      more();
    } else if (what === "lib-save") openSave();
    else if (what === "lib-forget") { const row = saved(); if (row) void keepFilter({ remove: row.id }); }
    else if (what === "lib-act") void change(node.dataset.op, "", T(`library.downloads.panel.${node.dataset.op === "monitor" ? "monitorStart" : "monitorStop"}`));
    else if (what === "lib-more") moreMenu(node);
    else if (what === "lib-undo") void goBack();
    else if (what === "lib-undo-close") { undo = []; draw(); }
    else return false;
    return true;
  }

  return {
    draw, more, run, restart, unpick, startPicking, endPicking, togglePick, pickAll, openFilters,
    open: () => load({ quiet: asked }),
    wake: () => { if (asked && !work && updating()) void load({ quiet: true, wait: true }); },
    refresh: () => load({ quiet: true, force: true }),
    filterCount: () => Object.keys(filters).length,
    setField: (name, value) => { const { [name]: _old, ...rest } = filters; set({ filters: value ? { ...rest, [name]: value } : rest, order, down }); },
    picking: () => picking,
    forgetDrawn: () => { drawn = ""; cells = new Map(); },
    stop: () => clearTimeout(timer),
  };
}
