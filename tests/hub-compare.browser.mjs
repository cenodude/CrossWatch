/* tests/hub-compare.browser.mjs */
/* CrossWatch - Hub Compare tab in list, cover and side by side view */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import test from "node:test";
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {mkdir, readFile} from "node:fs/promises";
import {chromium} from "playwright";

const template = execFileSync("python", ["-c", "import sys, ui_frontend; sys.stdout.buffer.write(ui_frontend.get_hub_html({'is_admin':True,'username':'compare','display_name':'Compare preview'}).encode())"], {encoding:"utf8",maxBuffer:20e6});
const now = Math.floor(Date.UTC(2026, 10, 29, 18, 36) / 1000);
const ACCOUNTS = {
  "MDBLIST:default":{provider:"MDBLIST", instance:"default"},
  "PLEX:default":{provider:"PLEX", instance:"default", label:"Home"},
  "PLEX:P1":{provider:"PLEX", instance:"P1", label:"Living room"},
  "TRAKT:default":{provider:"TRAKT", instance:"default"},
};
const REFS = Object.keys(ACCOUNTS);
const MORE = ["SIMKL", "EMBY", "JELLYFIN", "PUNCHPLAY", "STREMIO"].map(provider => `${provider}:default`);
for (const ref of MORE) ACCOUNTS[ref] = {provider:ref.split(":")[0], instance:"default"};
const held = (extra = {}) => ({state:"held", diff:[], ...extra});
const gone = {state:"gone", diff:["missing"], reviewable:true};
const show = (have, of = 20) => held({have, of, plays:have, epoch:now, diff:have < of ? ["fewer"] : []});
const watch = (extra = {}) => held({plays:1, epoch:now - 86400 * 9, ...extra});
const TITLES = [
  {key:"show:tmdb:1", type:"show", title:"Lost", group:"fewer", cells:[show(20), show(17), show(20), show(20)]},
  {key:"movie:tmdb:2", type:"movie", title:"Heat", year:1995, group:"date", cells:[watch(), watch({diff:["date"], epoch:now}), watch(), watch()]},
  {key:"movie:tmdb:3", type:"movie", title:"Up", year:2009, group:"missing", cells:[watch(), gone, watch(), watch()]},
  {key:"movie:tmdb:4", type:"movie", title:"Arrival", year:2016, group:"same", cells:[watch(), watch(), watch(), watch()]},
].map((item, index) => ({...item, ids:{tmdb:String(index + 1)}, tmdb:String(index + 1), sort_epoch:now - index * 86400}));
const DEFAULTS = {accounts:[], sides:[], source:"history", view:"list", show:"different", sort:"difference", group:true,
  kinds:{fewer:true, plays:true, date:true, score:true, quality:true, missing:true}, dates:"day", exact:false, servers:true, left_out:[]};

async function fixture(t, {theme = "flat-dark", width = 1600, height = 900, touch = false, settings = {}, write = true, hash = "#compare", refs = REFS, like = {}} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height}, reducedMotion:"reduce", ...(touch ? {hasTouch:true, isMobile:true} : {})});
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const state = {queries:[], sent:[], extra:[], only:{}, settings:{...DEFAULTS, ...settings}, version:1};
  const html = await page.evaluate(({source, theme, write}) => {
    const doc = new DOMParser().parseFromString(source, "text/html");
    doc.querySelectorAll("script").forEach(script => script.remove());
    doc.documentElement.className = theme === "original" ? "cw-theme-original" : `cw-theme-${theme === "flat-light" ? "light" : "dark"}`;
    if (theme !== "original") doc.documentElement.dataset.cwTheme = theme;
    doc.getElementById(theme === "original" ? "cw-theme-flat-css" : "cw-theme-original-css")?.remove();
    if (!write) Object.assign(doc.documentElement.dataset, {cwRole:"user", cwPermWrite:"off"});
    const bootstrap = doc.createElement("script");
    bootstrap.textContent = `window.calls=[];window.CW={AuthState:{read:()=>({isAdmin:${write},permissions:{write:${write}}})},API:{j:async()=>({tmdb_configured:true})},
      Meta:{peek:()=>null,get:async()=>null},ProfileMediaModal:{canOpen:()=>true,open:item=>window.calls.push({opened:item.title})}};
      window.openManualWatchedModal=({rowsCtx})=>{window.calls.push({quick:true,titles:rowsCtx.selectedRowsForSend().map(item=>item.title),to:rowsCtx.preselect});};`;
    doc.body.append(bootstrap);
    for (const path of ["helpers/provider-meta", "helpers/mobile-experience", "helpers/card-actions", "helpers/selection-bar", "helpers/profile-datetime", "helpers/month-bar", "helpers/icon-select", "helpers/view-cache", "js/item-actions", "js/hub-side", "js/hub-compare", "js/profile-page"]) {
      const script = doc.createElement("script");
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return "<!doctype html>" + doc.documentElement.outerHTML;
  }, {source:template, theme, write});
  const compare = params => {
    const wanted = (params.get("accounts") || "").split(",").filter(Boolean);
    const saved = (params.get("view") || state.settings.view) === "slider" ? state.settings.sides : [];
    const known = state.only[params.get("source") || state.settings.source] || refs;
    const on = [wanted, saved, state.settings.accounts, refs].map(list => list.filter(ref => known.includes(ref))).find(list => list.length >= 2) || refs;
    const left = new Set(state.settings.left_out.map(entry => entry.key));
    const all = TITLES.filter(item => !left.has(item.key)).map(item => ({...item, cells:on.map(ref => item.cells[REFS.indexOf(REFS.includes(ref) ? ref : like[ref] || "MDBLIST:default")])}));
    const view = params.get("show") || state.settings.show, missing = params.get("missing"), kind = params.get("kind"), term = (params.get("search") || "").toLowerCase();
    const items = refs.length < 2 ? [] : all.filter(item => (view === "all" || (item.group === "same") === (view === "same")) && item.title.toLowerCase().includes(term)
      && (!missing || item.cells[on.indexOf(missing)].state === "gone") && (!kind || item.cells.some(cell => cell.diff.includes(kind))) && [undefined, "", null, "all", item.type].includes(params.get("type")));
    const same = all.filter(item => item.group === "same").length;
    const row = ref => ({...ACCOUNTS[ref], titles:4, units:100 + refs.indexOf(ref)});
    return {ok:true, source:params.get("source") || state.settings.source, show:view, endpoints:known.map(row), accounts:on.map(ref => ({...row(ref), missing:ref === "PLEX:default" ? 1 : 0})),
      counts:{all:all.length, same, different:all.length - same}, kinds:{fewer:1, date:1, missing:1}, types:{movie:3, show:1, anime:0}, groups:{fewer:1, date:1, missing:1, same:1},
      items, total:items.length, page:1, page_size:48, page_count:1, settings:state.settings, version:String(state.version), settling:false, can_write:write,
      ...(params.get("include_keys") ? {keys:[...items.map(item => item.key), ...state.extra]} : {})};
  };
  await page.route("https://hub-compare.test/**", async route => {
    const request = route.request(), url = new URL(request.url()), path = url.pathname;
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({body:await readFile(new URL(".." + path, import.meta.url)), contentType:path.endsWith(".css") ? "text/css" : path.endsWith(".woff2") ? "font/woff2" : path.endsWith(".svg") ? "image/svg+xml" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (path.startsWith("/art/")) return route.fulfill({contentType:"image/svg+xml", body:'<svg xmlns="http://www.w3.org/2000/svg" width="400" height="600"><rect width="400" height="600" fill="#243c57"/></svg>'});
    if (!path.startsWith("/api/")) return route.fulfill({contentType:"text/html", body:html});
    let json = {ok:true};
    if (request.method() !== "GET") state.sent.push({path, body:request.postDataJSON()});
    if (path === "/api/profile") json = {user:{is_admin:write, username:"compare", permissions:{write, watchlist:true}, preferences:{}, sessions:[]}};
    if (["/api/profile/history", "/api/profile/ratings", "/api/profile/watchlist", "/api/profile/collection"].includes(path)) json = {ok:true, items:[], total:0, page:1, page_size:48, version:"v1", counts:{}, stats:{}, providers:[], endpoints:[], expected:[], months:[]};
    if (path === "/api/profile/compare") {
      state.queries.push(Object.fromEntries(url.searchParams));
      if (state.gate) await state.gate;
      json = url.searchParams.get("known") === String(state.version) ? {ok:true, not_modified:true, settling:false} : compare(url.searchParams);
    }
    if (path === "/api/profile/compare/settings") {
      const before = JSON.stringify(state.settings);
      Object.assign(state.settings, request.postDataJSON());
      if (JSON.stringify(state.settings) !== before) state.version += 1;
      json = {ok:true, settings:state.settings};
    }
    if (path === "/api/profile/history/acknowledge") json = {ok:true, count:request.postDataJSON().keys.length};
    if (path === "/api/profile/compare/left-out") {
      const body = request.postDataJSON();
      if (state.full && body.keys && state.sent.filter(entry => entry.path === path).length > state.full) return route.fulfill({status:400, json:{ok:false, error:"too_many_titles"}});
      if (body.put_back) state.settings.left_out = state.settings.left_out.filter(entry => !body.put_back.includes(entry.key));
      else state.settings.left_out = [...state.settings.left_out, ...TITLES.filter(item => body.keys.includes(item.key)).map(({key, type, title, year, ids}) => ({key, type, title, year, ids}))];
      state.version += 1;
      json = {ok:true, count:(body.put_back || body.keys).length, keys:body.keys};
    }
    if (path === "/api/profile/compare/rows") {
      const body = request.postDataJSON();
      const wanted = [...TITLES, ...state.extra.map(key => ({key, type:"movie", title:key, ids:{}}))];
      const entries = wanted.filter(item => body.keys.includes(item.key)).map(({key, type, title, year, ids}) => ({key, type, title, year, ids, epoch:now, present:[ACCOUNTS["TRAKT:default"]], missing:[ACCOUNTS["PLEX:default"]]}));
      json = body.keys.length > 1000 ? {ok:false, error:"invalid_request"} : {ok:true, entries, total:entries.length};
    }
    if (path === "/api/profile/compare/match") json = {ok:true, pairs:[
      {left:ACCOUNTS["PLEX:default"], right:ACCOUNTS["TRAKT:default"], same:1, total:4}, {left:ACCOUNTS["PLEX:P1"], right:ACCOUNTS["TRAKT:default"], same:4, total:4}]};
    if (path === "/api/profile/compare/title") {
      const refs = url.searchParams.get("accounts").split(",");
      const season = (number, lost) => ({season:number, same:!lost.length, episodes:Array.from({length:10}, (_, index) => ({episode:index + 1, cells:refs.map(ref => ref === "PLEX:default" && lost.includes(index + 1) ? {state:"gone", diff:["missing"]} : watch())}))});
      json = {ok:true, seasons:[season(1, []), season(2, [7, 8, 10])]};
    }
    if (path === "/api/profile/title") json = {ok:true, type:url.searchParams.get("type"), synced:null, scrobble:null, ratings:null, watchlist:null, collection:null, plays:[]};
    if (path === "/api/editor/origin/accounts") json = {ok:true, accounts:{history:[], watchlist:[], ratings:[], collection:[], progress:[]}};
    return route.fulfill({json});
  });
  await page.goto("https://hub-compare.test/hub" + hash);
  const panel = page.locator("#profile-panel-compare"), list = page.locator("#profile-compare-list"), side = page.locator("#profile-side");
  await list.locator(":scope > *").last().waitFor();
  await page.waitForFunction(() => !document.querySelector("#profile-compare-list [aria-busy]") && document.querySelector("#profile-compare-metrics").textContent);
  await page.evaluate(() => document.fonts.ready);
  return {page, state, panel, list, side, last:() => state.queries.at(-1), saved:() => state.sent.filter(entry => entry.path.endsWith("/settings")).map(entry => entry.body)};
}

async function snapshot(page, name) {
  if (!process.env.CW_COMPARE_SCREENSHOTS) return;
  await mkdir(process.env.CW_COMPARE_SCREENSHOTS, {recursive:true});
  await page.screenshot({path:`${process.env.CW_COMPARE_SCREENSHOTS}/${name}.png`});
}

const titles = list => list.locator(".cw-compare-row .cw-tl-title-line strong").allTextContents();
const columns = list => list.locator(".cw-compare-col .cw-compare-name").evaluateAll(nodes => nodes.map(node => [...node.children].slice(0, -1).map(child => child.textContent).join(" · ")));
const until = async (read, wanted) => {
  for (let tries = 0; tries < 60; tries += 1) {
    if (JSON.stringify(await read()) === JSON.stringify(wanted)) return;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  assert.deepEqual(await read(), wanted);
};
const open = (page, name) => page.getByRole("menuitem", {name, exact:true}).click();

for (const theme of ["original", "flat-dark", "flat-light"]) test(`${theme}: list, covers and side by side fit the page`, async t => {
  const {page, panel, list} = await fixture(t, {theme});
  assert.deepEqual(await columns(list), ["MDBList", "Plex · Home", "Plex · Living room", "Trakt"]);
  assert.deepEqual(await titles(list), ["Lost", "Heat", "Up"]);
  for (const view of ["list", "grid", "slider"]) {
    await panel.locator(`[data-compare-view="${view}"]`).click();
    await list.locator(view === "slider" ? ".cw-compare-stage" : view === "grid" ? ".cw-compare-card" : ".cw-compare-row").first().waitFor();
    await snapshot(page, `${theme}-${view}`);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  }
  await panel.locator('[data-compare-view="list"]').click();
  await list.locator(".cw-compare-row").first().waitFor();
  const gaps = await list.evaluate(node => { const left = nodes => [...nodes].map(item => Math.round(item.getBoundingClientRect().left)); const head = left(node.querySelectorAll(".cw-compare-col")), cells = left(node.querySelector(".cw-compare-row").querySelectorAll(".cw-compare-cell")); return head.map((value, index) => Math.abs(value - cells[index])); });
  assert.ok(gaps.every(gap => gap <= 2), String(gaps));
});

test("tiles, chips, type, search and sort choose what is listed", async t => {
  const {page, panel, list, last, saved} = await fixture(t);
  await panel.locator('#profile-compare-shows [data-compare-show="same"]').click();
  await until(() => titles(list), ["Arrival"]);
  assert.deepEqual(saved().at(-1), {show:"same"});
  await panel.locator('#profile-compare-shows [data-compare-show="all"]').click();
  await until(async () => (await titles(list)).length, 4);
  await page.locator("#profile-compare-search").fill("hea");
  await until(() => titles(list), ["Heat"]);
  await page.locator("#profile-compare-search").fill("nothing like this");
  await list.getByText("No titles match your search.").waitFor();
  await page.locator("#profile-compare-search").fill("");
  await until(async () => (await titles(list)).length, 4);
  await panel.locator(".cw-hub-mobile-filter").click();
  await panel.locator('[data-compare-type="movie"]').click();
  await until(async () => (await titles(list)).length, 3);
  assert.equal(last().type, "movie");
  await page.locator("#profile-compare-sort").selectOption("title", {force:true});
  await until(async () => last().sort, "title");
});

test("typing while an answer is on its way still filters the list", async t => {
  const {page, panel, list, state} = await fixture(t);
  let release;
  state.gate = new Promise(resolve => { release = resolve; });
  await panel.locator('#profile-compare-shows [data-compare-show="all"]').click();
  await page.waitForTimeout(100);
  await page.evaluate(() => { const box = document.querySelector("#profile-compare-search"); box.value = "hea"; box.dispatchEvent(new Event("input", {bubbles:true})); });
  state.gate = null;
  release();
  await until(() => titles(list), ["Heat"]);
});

test("a source opens from the link and is remembered", async t => {
  const {page, panel, last, saved} = await fixture(t, {hash:"#compare/ratings"});
  assert.equal(last().source, "ratings");
  await panel.locator('[data-timeline-source="collection"]').click();
  await until(async () => last().source, "collection");
  assert.deepEqual(saved().at(-1), {source:"collection"});
  assert.equal(await page.evaluate(() => location.hash), "#compare/collection");
});

const layout = page => page.evaluate(() => {
  const list = document.querySelector("#profile-compare-list"), body = list.querySelector(".cw-compare-body"), left = nodes => [...nodes].map(node => node.getBoundingClientRect().left);
  const head = left(list.querySelectorAll(".cw-compare-col")), rows = [...list.querySelectorAll(".cw-compare-row")].map(row => left(row.querySelectorAll(".cw-compare-cell")));
  return {scrolls:body.scrollWidth > body.clientWidth, slim:[...list.querySelectorAll(".cw-compare-col")].map(node => node.classList.contains("is-slim") ? 1 : 0).join(""),
    aligned:rows.every(row => row.every((value, index) => Math.abs(value - head[index]) <= 1)), title:Math.round(left([list.querySelector(".cw-tl-title-line")])[0] - left([list])[0]), page:document.documentElement.scrollWidth > innerWidth};
});

test("accounts that agree become narrow when the columns do not fit", async t => {
  const refs = [...REFS, ...MORE], {page, list} = await fixture(t, {refs});
  const now = await layout(page);
  assert.deepEqual([now.scrolls, now.slim, now.aligned, now.page], [false, "000111111", true, false]);
  const cell = list.locator(".cw-compare-row").first().locator(".cw-compare-cell").nth(3);
  assert.equal(await cell.getAttribute("title"), "Trakt: 20 of 20, Episodes");
  assert.equal(await cell.locator(".cw-compare-mark").isVisible(), true);
  await list.locator('[data-compare-column="STREMIO:default"]').click();
  await open(page, "Hide this account");
  await until(async () => (await layout(page)).slim.length, 8);
  await page.setViewportSize({width:2300, height:900});
  await until(async () => (await layout(page)).slim, "00000000");
  await page.setViewportSize({width:390, height:844});
  await until(async () => (await layout(page)).slim, "00000000");
});

test("titles and account names stay in view while columns scroll", async t => {
  const like = Object.fromEntries(MORE.map(ref => [ref, "PLEX:default"]));
  const {page, list} = await fixture(t, {refs:[...REFS, ...MORE], like, width:1300, height:500});
  const before = await layout(page);
  assert.deepEqual([before.scrolls, before.slim, before.aligned, before.page], [true, "001100000", true, false]);
  await list.locator(".cw-compare-body").evaluate(node => { node.scrollLeft = 9999; });
  await until(async () => (await layout(page)).aligned && list.locator(".cw-compare-head").evaluate(node => node.scrollLeft > 0), true);
  assert.ok(Math.abs((await layout(page)).title - before.title) <= 1);
  await page.evaluate(() => scrollTo(0, document.querySelector(".cw-compare-body").getBoundingClientRect().top + scrollY));
  assert.equal(await list.locator(".cw-compare-head").evaluate(node => Math.round(node.getBoundingClientRect().top)), 64);
  const line = list.locator(".cw-compare-row").nth(2);
  await line.hover();
  await line.locator(".cw-tl-select").click();
  assert.equal(await line.locator("input").isChecked(), true);
  await list.locator(".cw-compare-body").evaluate(node => { node.scrollLeft = 0; });
  await list.locator('[data-compare-column="STREMIO:default"]').focus();
  await until(async () => (await layout(page)).aligned && list.locator(".cw-compare-body").evaluate(node => node.scrollLeft > 0), true);
});

test("cards use the History card and show only what differs", async t => {
  const {page, list} = await fixture(t, {settings:{view:"grid"}});
  const card = name => list.locator(".cw-hist-day-body>.cw-hist-card").filter({hasText:name});
  const read = async name => [await card(name).locator(".cw-hist-time").textContent(), await card(name).locator(".cw-compare-cell strong").allInnerTexts()];
  assert.deepEqual(await read("Lost"), ["20 of 20", ["17 of 20"]]);
  assert.deepEqual(await read("Heat"), ["Nov 20, 2026", ["Nov 29, 2026"]]);
  assert.deepEqual(await read("Up"), ["Nov 20, 2026", []]);
  const gap = card("Up").locator('[data-compare-add="PLEX:default"]');
  assert.equal(await gap.locator(".cw-compare-chip>*").evaluate(node => getComputedStyle(node).opacity), "0.32");
  assert.match(await gap.getAttribute("aria-label"), /Not here/);
  await card("Up").locator('[data-compare-add="PLEX:default"]').click();
  await page.waitForFunction(() => window.calls.some(call => call.quick));
  await card("Heat").hover();
  await card("Heat").locator(".cw-tl-select").click();
  assert.equal(await card("Heat").evaluate(node => node.classList.contains("is-selected")), true);
  await card("Heat").locator("[data-compare-actions]").click();
  await page.getByRole("menuitem", {name:"Leave out of Compare", exact:true}).waitFor();
});

test("columns move, hide and filter from their own menu", async t => {
  const {page, list, last, saved} = await fixture(t);
  await list.locator('[data-compare-column="PLEX:P1"]').click();
  await open(page, "Move left");
  await until(() => columns(list), ["MDBList", "Plex · Living room", "Plex · Home", "Trakt"]);
  assert.deepEqual(saved().at(-1), {accounts:["MDBLIST:default", "PLEX:P1", "PLEX:default", "TRAKT:default"]});
  await list.locator('[data-compare-column="MDBLIST:default"]').click();
  await open(page, "Hide this account");
  await until(() => columns(list), ["Plex · Living room", "Plex · Home", "Trakt"]);
  await list.locator('[data-compare-column="PLEX:default"]').click();
  await open(page, "Missing on Plex · Home");
  await until(() => titles(list), ["Up"]);
  assert.equal(last().missing, "PLEX:default");
});

test("the side panel switches accounts, filters and opens pairs", async t => {
  const {page, list, side, last, saved} = await fixture(t);
  const account = name => side.locator(".cw-side-account", {hasText:name}).locator("button");
  await account("Living room").click();
  await until(() => columns(list), ["MDBList", "Plex · Home", "Trakt"]);
  assert.equal(await account("Living room").getAttribute("aria-pressed"), "false");
  await account("Living room").click();
  await until(() => columns(list), ["MDBList", "Plex · Home", "Trakt", "Plex · Living room"]);
  await side.getByRole("button", {name:/Fewer watches/}).click();
  await until(() => titles(list), ["Lost"]);
  await side.getByRole("button", {name:/Fewer watches/}).click();
  await until(async () => last().kind || "", "");
  const pairs = side.locator("[data-compare-pair]");
  assert.match(await pairs.first().textContent(), /Plex · Living room ↔ Trakt.*100%/);
  await pairs.first().click();
  await list.locator(".cw-compare-stage").waitFor();
  assert.deepEqual(saved().at(-1), {view:"slider", sides:["PLEX:P1", "TRAKT:default"]});
  assert.equal(await pairs.count(), 2);
  assert.equal(await page.locator("#profile-compare-metrics").getByText("Accounts").count(), 1);
});

test("a title shows every account and the seasons that differ", async t => {
  const {page, list, side} = await fixture(t);
  await list.locator(".cw-compare-row").first().locator(".cw-tl-title-line strong").click();
  await side.getByText(/^Season 2/).waitFor();
  assert.equal(await side.locator(".cw-compare-fact").count(), 4);
  assert.match(await side.locator(".cw-compare-fact").nth(1).textContent(), /Plex.*Home.*17 of 20.*3 fewer/);
  assert.match(await side.locator(".cw-compare-line.is-diff").textContent(), /Not here: 7–8, 10.*7\/10/);
  await side.getByText("Season 1 is the same").waitFor();
  await snapshot(page, "title");
  await side.locator("[data-compare-add]").click();
  await page.waitForFunction(() => window.calls.some(call => call.quick));
  assert.deepEqual(await page.evaluate(() => window.calls.find(call => call.quick)), {quick:true, titles:["Lost"], to:["PLEX:default"]});
});

test("a gap can be filled from its cell", async t => {
  const {page, list, state} = await fixture(t);
  await list.locator('[data-compare-key="movie:tmdb:3"] [data-compare-add="PLEX:default"]').click();
  await page.waitForFunction(() => window.calls.some(call => call.quick));
  assert.deepEqual(state.sent.at(-1).body, {source:"history", keys:["movie:tmdb:3"], accounts:["PLEX:default"], shown:REFS, review:false});
  assert.equal(await list.locator('[data-compare-key="movie:tmdb:2"] [data-compare-add]').count(), 0);
});

test("the slider reveals either account with keys and dragging", async t => {
  const {page, list, state, last} = await fixture(t, {settings:{view:"slider", sides:["TRAKT:default", "PLEX:default"]}});
  const handle = list.getByRole("slider");
  const value = async () => Number(await handle.getAttribute("aria-valuenow"));
  assert.equal(await value(), 50);
  await handle.focus();
  await page.keyboard.press("ArrowRight");
  assert.equal(await value(), 52);
  await page.keyboard.press("Home");
  assert.equal(await value(), 0);
  await page.keyboard.press("End");
  assert.match(await handle.getAttribute("aria-valuetext"), /Trakt 100%, Plex · Home 0%/);
  const stage = await list.locator(".cw-compare-stage").boundingBox(), grip = await handle.locator(":scope > span").boundingBox();
  await page.mouse.move(grip.x + grip.width / 2, grip.y + grip.height / 2);
  await page.mouse.down();
  await page.mouse.move(stage.x + stage.width * .25, grip.y + 10, {steps:4});
  await page.mouse.up();
  assert.ok(Math.abs(await value() - 25) <= 1);
  await page.mouse.move(stage.x + stage.width * .8, grip.y + 10);
  assert.ok(Math.abs(await value() - 25) <= 1);
  await list.locator("[data-compare-swap]").click();
  await until(async () => last().accounts, "PLEX:default,TRAKT:default");
  await list.locator('[data-compare-side="0"]').click();
  await open(page, "Plex · Living room");
  await until(async () => last().accounts, "PLEX:P1,TRAKT:default");
  assert.deepEqual(state.settings.sides, ["PLEX:P1", "TRAKT:default"]);
});

test("titles are left out, undone and put back", async t => {
  const {page, panel, list, state} = await fixture(t);
  for (const index of [0, 1]) {
    await list.locator(".cw-compare-row").nth(index).hover();
    await list.locator(".cw-compare-row").nth(index).locator(".cw-tl-select").click();
  }
  await page.locator("#profile-compare-bulk [data-compare-leave]").click();
  await until(() => titles(list), ["Up"]);
  await page.getByText("2 titles are no longer compared").waitFor();
  await page.locator("[data-toast-action]").click();
  await until(() => titles(list), ["Lost", "Heat", "Up"]);
  await list.locator("[data-compare-actions]").first().click();
  await open(page, "Leave out of Compare");
  await until(() => titles(list), ["Heat", "Up"]);
  await panel.locator('[data-hub-accounts="compare"]').first().click();
  const dialog = page.locator("#profile-compare-dialog");
  await dialog.getByRole("button", {name:"Compare Lost again"}).click();
  await until(() => titles(list), ["Lost", "Heat", "Up"]);
  assert.deepEqual(state.settings.left_out, []);
  assert.equal(await dialog.locator("[data-compare-put]").count(), 0);
});

test("a selection above the request limit is handled in parts", async t => {
  const {page, list, state} = await fixture(t);
  const bulk = page.locator("#profile-compare-bulk"), sent = path => state.sent.filter(entry => entry.path.endsWith(path)).map(entry => entry.body.keys.length);
  const count = async wanted => until(async () => (await bulk.locator("[data-compare-count]").textContent()).replace(/\D/g, ""), String(wanted));
  state.extra = Array.from({length:1200}, (_, index) => `movie:tmdb:${index + 5000}`);
  await list.locator(".cw-compare-row").first().hover();
  await list.locator(".cw-compare-row").first().locator(".cw-tl-select").click();
  await page.locator("#profile-panel-compare .cw-hub-select-all").first().evaluate(node => node.click());
  await count(1203);
  await bulk.locator("[data-compare-review]").click();
  await count(203);
  assert.deepEqual([sent("/rows"), sent("/acknowledge")], [[1000, 203], [1000]]);
  await bulk.locator("[data-compare-review]").click();
  await until(() => bulk.isVisible(), false);
  assert.deepEqual(sent("/acknowledge"), [1000, 203]);
  await list.locator(".cw-compare-row").first().hover();
  await list.locator(".cw-compare-row").first().locator(".cw-tl-select").click();
  await page.locator("#profile-panel-compare .cw-hub-select-all").first().evaluate(node => node.click());
  await count(1203);
  state.full = 1;
  await bulk.locator("[data-compare-leave]").click();
  await count(203);
  assert.deepEqual(sent("/left-out"), [1000, 203]);
  await until(() => titles(list), []);
});

test("leaving side by side shows every account while the choice is still being saved", async t => {
  const {page, panel, list} = await fixture(t, {settings:{view:"slider", sides:["PLEX:P1", "TRAKT:default"]}});
  await page.route("**/api/profile/compare/settings", () => {});
  await panel.locator('[data-compare-view="list"]').click();
  await until(() => columns(list), ["MDBList", "Plex · Home", "Plex · Living room", "Trakt"]);
});

test("only gaps that can be reviewed offer it", async t => {
  const {page, list} = await fixture(t);
  const item = page.getByRole("menuitem", {name:"Mark missing as reviewed", exact:true});
  await list.locator("[data-compare-actions]").nth(2).click();
  await item.waitFor();
  await page.keyboard.press("Escape");
  await list.locator("[data-compare-actions]").first().click();
  await page.getByRole("menuitem", {name:"Leave out of Compare", exact:true}).waitFor();
  assert.equal(await item.count(), 0);
});

test("side by side returns to the chosen pair after a source without it", async t => {
  const chosen = ["MDBLIST:default", "TRAKT:default"];
  const {page, panel, list, state} = await fixture(t, {settings:{view:"slider", sides:chosen}});
  const names = () => list.locator(".cw-compare-side .cw-compare-name b").allTextContents();
  state.only = {collection:["PLEX:default", "PLEX:P1"]};
  await panel.locator('[data-timeline-source="collection"]').click();
  await until(names, ["Plex", "Plex"]);
  await panel.locator('[data-compare-view="list"]').click();
  await until(() => columns(list), ["Plex · Home", "Plex · Living room"]);
  await panel.locator('[data-compare-view="slider"]').click();
  await until(names, ["Plex", "Plex"]);
  await panel.locator('[data-timeline-source="history"]').click();
  await until(names, ["MDBList", "Trakt"]);
  assert.deepEqual(state.settings.sides, chosen);
});

test("settings can be saved again while the list is still loading", async t => {
  const {page, panel, state} = await fixture(t);
  const dialog = page.locator("#profile-compare-dialog"), gear = panel.locator('[data-hub-accounts="compare"]').first();
  const save = async value => {
    await gear.click();
    await dialog.locator(`[name="compare-dates"][value="${value}"]`).check();
    await dialog.locator('[type="submit"]').click();
    await until(() => dialog.evaluate(node => node.open), false);
  };
  let release;
  state.gate = new Promise(resolve => { release = resolve; });
  await save("week");
  await save("month");
  assert.equal(state.settings.dates, "month");
  release();
});

test("controls follow a choice that is taken back before the answer", async t => {
  const {page, panel, list, state} = await fixture(t);
  const pairs = page.locator("#profile-side [data-compare-pair]"), kind = page.locator("#profile-compare-kind");
  const during = async change => {
    const before = state.queries.length;
    let release;
    state.gate = new Promise(resolve => { release = resolve; });
    await change();
    state.gate = null;
    release();
    await until(() => state.queries.length - before >= 2, true);
    await page.waitForTimeout(200);
  };
  await pairs.first().waitFor();
  await during(async () => {
    await kind.selectOption("kind:fewer", {force:true});
    await panel.locator('#profile-compare-shows [data-compare-show="different"]').click();
  });
  assert.equal(await kind.inputValue(), "");
  assert.deepEqual(await titles(list), ["Lost", "Heat", "Up"]);
  await list.locator(".cw-compare-row").first().hover();
  await list.locator(".cw-compare-row").first().locator(".cw-tl-select").click();
  await during(async () => {
    await panel.locator('[data-timeline-source="ratings"]').click();
    await panel.locator('[data-timeline-source="history"]').click();
  });
  assert.equal(await list.locator("[data-compare-select-item]:checked").count(), 0);
  assert.equal(await page.locator("#profile-compare-bulk").isVisible(), false);
  await pairs.first().waitFor();
});

test("accounts a source does not have stay chosen for the others", async t => {
  const chosen = ["TRAKT:default", "PLEX:P1", "MDBLIST:default", "PLEX:default"];
  const {page, panel, list, state} = await fixture(t, {settings:{accounts:chosen}});
  state.only = {collection:["PLEX:default", "PLEX:P1", "MDBLIST:default"]};
  const dialog = page.locator("#profile-compare-dialog"), gear = panel.locator('[data-hub-accounts="compare"]').first();
  await panel.locator('[data-timeline-source="collection"]').click();
  await until(() => columns(list), ["Plex · Living room", "MDBList", "Plex · Home"]);
  await gear.click();
  await dialog.locator('[name="compare-dates"][value="week"]').check();
  await dialog.locator('[type="submit"]').click();
  await until(() => state.settings.dates, "week");
  assert.deepEqual(state.settings.accounts, chosen);
  await list.locator('[data-compare-column="PLEX:default"]').click();
  await open(page, "Hide this account");
  await until(() => state.settings.accounts, ["PLEX:P1", "MDBLIST:default", "TRAKT:default"]);
  await gear.click();
  await dialog.locator('[data-compare-pick="PLEX:default"]').check();
  await dialog.locator('[type="submit"]').click();
  await until(() => state.settings.accounts, ["PLEX:P1", "MDBLIST:default", "PLEX:default", "TRAKT:default"]);
  await panel.locator('[data-timeline-source="history"]').click();
  await until(() => columns(list), ["Plex · Living room", "MDBList", "Plex · Home", "Trakt"]);
});

test("settings choose the accounts, their order and what counts", async t => {
  const {page, panel, list, saved} = await fixture(t);
  await panel.locator('[data-hub-accounts="compare"]').first().click();
  const dialog = page.locator("#profile-compare-dialog"), pick = ref => dialog.locator(`[data-compare-pick="${ref}"]`);
  assert.match(await dialog.textContent(), /Plex\s*Home.*Plex\s*Living room/s);
  for (const ref of ["MDBLIST:default", "PLEX:default", "PLEX:P1"]) await pick(ref).uncheck();
  await dialog.locator('[type="submit"]').click();
  await until(async () => (await page.locator("#profile-compare-error").textContent()).length > 0, true);
  await pick("PLEX:P1").check();
  await dialog.locator('[data-compare-move="1"][data-ref="PLEX:P1"]').click();
  await dialog.locator('[name="compare-kind"][value="date"]').uncheck();
  await dialog.locator('[name="compare-dates"][value="week"]').check();
  await snapshot(page, "settings");
  await dialog.locator('[type="submit"]').click();
  await until(() => columns(list), ["Trakt", "Plex · Living room"]);
  const sent = saved().at(-1);
  assert.deepEqual([sent.accounts, sent.kinds.date, sent.kinds.fewer, sent.dates], [["TRAKT:default", "PLEX:P1"], false, true, "week"]);
  await panel.locator('[data-hub-accounts="compare"]').first().click();
  await dialog.locator("[data-compare-reset]").click();
  await dialog.locator('[type="submit"]').click();
  await until(async () => (await columns(list)).length, 4);
  assert.deepEqual(saved().at(-1).accounts, []);
});

test("read-only users compare without actions that change accounts", async t => {
  const {page, list, side} = await fixture(t, {write:false});
  assert.equal(await list.locator("[data-compare-add]").count(), 0);
  await list.locator(".cw-compare-row").first().hover();
  await list.locator(".cw-compare-row").first().locator(".cw-tl-select").click();
  const bulk = page.locator("#profile-compare-bulk");
  assert.deepEqual([await bulk.locator("[data-compare-copy]").isVisible(), await bulk.locator("[data-compare-review]").isVisible(), await bulk.locator("[data-compare-leave]").isVisible()], [false, false, true]);
  await bulk.locator(".cw-selection-clear").click();
  await list.locator(".cw-compare-row").first().locator(".cw-tl-title-line strong").click();
  await side.locator(".cw-compare-fact").first().waitFor();
  assert.equal(await side.locator("[data-compare-add]").count(), 0);
});

test("one account asks for a second one", async t => {
  const {page, panel, list} = await fixture(t, {refs:["TRAKT:default"]});
  await list.getByText("Compare needs at least two accounts.").waitFor();
  assert.equal(await list.locator(".cw-compare-row").count(), 0);
  await panel.locator('[data-compare-view="slider"]').click();
  await list.getByText("Compare needs at least two accounts.").waitFor();
  assert.equal(await page.locator("#profile-compare-footer").isVisible(), false);
});

for (const theme of ["original", "flat-light"]) test(`${theme}: Compare works on a phone`, async t => {
  const {page, panel, list, side} = await fixture(t, {theme, width:390, height:844, touch:true});
  const wide = () => page.evaluate(() => document.documentElement.scrollWidth > innerWidth);
  assert.equal(await wide(), false);
  const cells = await list.locator(".cw-compare-row").first().locator(".cw-compare-cell").evaluateAll(nodes => nodes.map(node => Math.round(node.getBoundingClientRect().top)));
  assert.equal(new Set(cells).size, 1);
  await snapshot(page, `${theme}-phone`);
  await list.locator(".cw-compare-row").first().locator(".cw-tl-title-line strong").tap();
  await side.getByText(/^Season 2/).waitFor();
  await snapshot(page, `${theme}-phone-title`);
  await side.locator("[data-side-close]").tap();
  await panel.locator(".cw-hub-mobile-filter").tap();
  await page.locator('[data-compare-view="slider"]').tap();
  await list.locator(".cw-compare-stage").waitFor();
  await snapshot(page, `${theme}-phone-slider`);
  assert.equal(await wide(), false);
});

for (const view of ["list", "grid"]) test(`${view}: a swiped title follows the finger on phones and opens the side panel`, async t => {
  const {page, panel, side} = await fixture(t, {width:390, height:844, touch:true, settings:{view}});
  await panel.locator("article[data-compare-key]").first().waitFor();
  const send = (type, distance) => page.evaluate(({type, distance}) => {
    const node = document.querySelector("#profile-panel-compare article[data-compare-key]");
    const box = (window.swipeBox ||= node.getBoundingClientRect().toJSON());
    const touch = new Touch({identifier:1, target:node, clientX:box.right - 30 + distance, clientY:box.top + 20});
    node.dispatchEvent(new TouchEvent(type, {bubbles:true, cancelable:true, touches:type === "touchend" ? [] : [touch], changedTouches:[touch]}));
    return Math.round(node.getBoundingClientRect().left - box.left);
  }, {type, distance});
  await send("touchstart", 0);
  assert.equal(await send("touchmove", -100), -60);
  await send("touchend", -100);
  await side.waitFor({state:"visible"});
  assert.equal(await panel.locator("article.is-swiping").count(), 0);
});
