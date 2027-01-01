/* tests/hub-side.browser.mjs */
/* CrossWatch - Hub toolbar, side block and their request caching */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import test from "node:test";
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {mkdir, readFile} from "node:fs/promises";
import {chromium} from "playwright";

const template = execFileSync("python", ["-c", "import sys, ui_frontend; sys.stdout.buffer.write(ui_frontend.get_hub_html({'is_admin':True,'username':'side','display_name':'Side preview'}).encode())"], {encoding:"utf8",maxBuffer:20e6});
const ref = (provider, extra = {}) => ({provider, instance:"default", ...extra});
const now = Math.floor(Date.UTC(2026, 10, 29, 18, 36) / 1000);
const items = [
  {key:"tmdb:2190#s29e06", type:"episode", title:"South Park", season:29, episode:6, episode_label:"S29E06", ids:{}, show_ids:{tmdb:"2190"}, tmdb:"2190", art_type:"tv", sort_epoch:now, present:[ref("TRAKT")], missing:[ref("SIMKL"), ref("PLEX")]},
  ...["You Can See Everything", "Apocalypse Z", "Arrival", "The Grand Budapest Hotel", "A very long movie title that needs more than one line", "Heat"].map((title, index) => ({
    key:`movie:tmdb:${index + 1}`, type:"movie", title, year:2014 + index, ids:{tmdb:String(index + 1)}, tmdb:String(index + 1), sort_epoch:now - 86400 * (index + 1),
    present:[ref("TRAKT"), ref("SIMKL")], missing:[ref("PLEX")],
  })),
];
const endpoints = [ref("PLEX", {count:1200, missing:566}), ref("SIMKL", {count:1702, missing:64}), ref("TRAKT", {count:1766, missing:0})];
const titles = {
  movie:{ok:true, type:"movie", synced:{count:2, last_epoch:now - 86400, present:[ref("TRAKT"), ref("SIMKL")], missing:[ref("PLEX")], entry:{key:"movie:tmdb:1", type:"movie", ids:{tmdb:"1"}}},
    scrobble:null, ratings:{rating:8, agree:false, present:[ref("TRAKT", {rating:8}), ref("SIMKL", {rating:7})], missing:[ref("PLEX")]}, watchlist:null, collection:{count:1, present:[ref("PLEX")]}, plays:[{epoch:now - 86400}, {epoch:now - 90 * 86400}]},
  show:{ok:true, type:"show", synced:{count:6, last_epoch:now, present:[ref("TRAKT"), ref("SIMKL")], missing:[ref("PLEX")], episodes:[1, 2, 3, 4, 5, 6].map(episode => ({season:29, episode, epoch:now - (6 - episode) * 86400, present:episode < 5 ? [ref("TRAKT"), ref("SIMKL")] : [ref("TRAKT")]}))},
    scrobble:null, ratings:{rating:null, present:[], missing:[ref("TRAKT")]}, watchlist:{count:1, present:[ref("TRAKT")], missing:[ref("SIMKL")]}, collection:null, plays:[6, 5, 4, 3, 2, 1].map(episode => ({season:29, episode, epoch:now - (6 - episode) * 86400}))},
};

async function fixture(t, {theme = "flat-dark", width = 1600, height = 900, touch = false, motion = false, downloads = [], held = {}, feeds = [ref("SIMKL"), ref("PLEX")]} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height}, reducedMotion:motion ? "no-preference" : "reduce", ...(touch ? {hasTouch:true, isMobile:true} : {})});
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const state = {queries:[], version:"v1", titleGate:null};
  const html = await page.evaluate(({source, theme}) => {
    const doc = new DOMParser().parseFromString(source, "text/html");
    doc.querySelectorAll("script").forEach(script => script.remove());
    doc.documentElement.className = theme === "original" ? "cw-theme-original" : `cw-theme-${theme === "flat-light" ? "light" : "dark"}`;
    if (theme !== "original") doc.documentElement.dataset.cwTheme = theme;
    doc.getElementById(theme === "original" ? "cw-theme-flat-css" : "cw-theme-original-css")?.remove();
    const bootstrap = doc.createElement("script");
    bootstrap.textContent = `window.calls=[];window.CW={AuthState:{read:()=>({isAdmin:true,permissions:{write:true}})},API:{j:async()=>({tmdb_configured:true})},
      Meta:{peek:()=>null,get:async item=>item.type==="movie"?{year:2014,runtime_minutes:113,title:item.title}:{year:1997,title:item.title,detail:{seasons:[27,28,29].map(season=>({season,episode_count:season===29?10:6}))}}},
      ProfileMediaModal:{canOpen:()=>true,open:(item,options)=>window.calls.push({opened:item.title,view:options.view,...(options.downloads?{downloads:options.downloads}:{})})}};
      window.openManualWatchedModal=({onSaved,item,...args})=>{window.calls.push({quick:args.action,item:item?.title||"",...args,changed:onSaved});};`;
    doc.body.append(bootstrap);
    for (const path of ["helpers/provider-meta", "helpers/mobile-experience", "helpers/card-actions", "helpers/selection-bar", "helpers/profile-datetime", "helpers/month-bar", "helpers/icon-select", "helpers/view-cache", "js/item-actions", "js/hub-side", "js/profile-page"]) {
      const script = doc.createElement("script");
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
      if (path !== "js/item-actions") continue;
      const wrap = doc.createElement("script");
      wrap.textContent = `(()=>{const open=CW.ItemActions.openMenu;CW.ItemActions.openMenu=args=>args.focus?window.calls.push({menu:args.feature,focus:args.focus,changed:args.onChanged}):open(args);})();`;
      doc.body.append(wrap);
    }
    return "<!doctype html>" + doc.documentElement.outerHTML;
  }, {source:template, theme});
  await page.route("https://hub-side.test/**", async route => {
    const url = new URL(route.request().url()), path = url.pathname;
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({body:await readFile(new URL(".." + path, import.meta.url)), contentType:path.endsWith(".css") ? "text/css" : path.endsWith(".woff2") ? "font/woff2" : path.endsWith(".svg") ? "image/svg+xml" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (path.startsWith("/art/")) return route.fulfill({contentType:"image/svg+xml", body:'<svg xmlns="http://www.w3.org/2000/svg" width="400" height="600"><rect width="400" height="600" fill="#243c57"/><circle cx="200" cy="200" r="100" fill="#447a89"/></svg>'});
    if (path.startsWith("/api/")) {
      state.queries.push({path, params:Object.fromEntries(url.searchParams)});
      let json = {ok:true};
      if (path === "/api/profile") json = {user:{is_admin:true, username:"side", permissions:{write:true}, preferences:{}, sessions:[]}};
      if (["/api/profile/history", "/api/profile/ratings", "/api/profile/watchlist"].includes(path)) {
        json = {ok:true, items, total:items.length, page:1, page_size:48, version:state.version, counts:{all:1766, movie:302, episode:1464, ratings:{8:3}}, stats:{plays:1766, watches:1800, full:1000, partial:566, endpoints:3, mismatch:path.endsWith("ratings") ? 4 : 0},
          providers:endpoints.map(row => ({provider:row.provider, count:row.count})), endpoints:url.searchParams.get("source") === "scrobble" ? endpoints.map(({missing, ...row}) => row) : endpoints, months:[]};
        if (url.searchParams.get("source") === "scrobble") json.items = items.slice(1).map((item, index) => ({...item, key:`scrobble:${index}`, id:String(index), present:undefined, missing:undefined, source:ref("PLEX"), targets:[ref("TRAKT"), ref("SIMKL")], method:"watcher"}));
        if (url.searchParams.get("include_keys")) json.selection = items.map(item => ({...item}));
        if (url.searchParams.get("background") === "1") json._view = {ready:true, refreshing:false, building:false, version:state.version, revision:state.version, updated_at:now, checked_at:Date.now() / 1000, error:null};
      }
      if (path === "/api/profile/collection") json = {ok:true, items:items.slice(1).map(item => ({...item, sources:["plex"], providers:["plex"]})), total:6, page:1, page_size:24, counts:{all:6, movie:6}, providers:[{provider:"plex", count:6}], months:[]};
      if (path === "/api/playback_progress/items") json = {ok:true, items:url.searchParams.has("tmdb") || url.searchParams.has("show_tmdb") ? [{media_type:"movie", provider:"PLEX", instance_id:"default", progress_percent:45}] : items.slice(1).map((item, index) => ({...item, media_type:"movie", provider:"PLEX", instance_id:"default", remote_id:`r${index}`, progress_percent:45})), total:6, providers:["PLEX", "TRAKT", "SIMKL", "MDBLIST"].map(provider => ({provider, instance_id:"default", configured:true, read:true, included:true})), errors:[], summary:{total:6, movies:6, almost_done:2, stale:1}, accounts:url.searchParams.get("provider") ? [{provider:"PLEX", instance_id:"default", count:4}] : [{provider:"PLEX", instance_id:"default", count:4}, {provider:"TRAKT", instance_id:"default", count:2}], months:[]};
      if (path === "/api/profile/title") { if (state.titleGate) await state.titleGate; json = titles[url.searchParams.get("type")]; }
      if (path === "/api/requests/servers") json = {ok:true, media_types:downloads};
      if (path === "/api/requests/title") json = {ok:true, ...(held[url.searchParams.get("media_type")] || {saved:"", everywhere:false})};
      if (path === "/api/editor/origin/accounts") json = {ok:true, accounts:{history:feeds, watchlist:[ref("TRAKT"), ref("SIMKL")], ratings:[], collection:[ref("TRAKT")], progress:[]}};
      if (path === "/api/editor/origin") { state.origins = [...(state.origins || []), route.request().postDataJSON()]; json = {title:"You Can See Everything", sources:[], pairs:[], import_sources:[]}; }
      if (path === "/api/metadata/tmdb/season") json = {ok:true, episodes:Array.from({length:10}, (_, i) => ({episode:i + 1, name:`Part ${i + 1}`, air_date:"2025-07-0" + (i % 9 + 1), runtime:22, overview:"A long day in the mountains."}))};
      const term = String(url.searchParams.get("search") || "").toLowerCase();
      if (term && path !== "/api/profile/title" && Array.isArray(json.items)) json.items = json.items.filter(item => String(item.title).toLowerCase().includes(term));
      if (path === "/api/profile/title/plays") json ={ok:true, plays:[{epoch:now - 86400, present:[ref("TRAKT"), ref("SIMKL")]}, {epoch:now - 90 * 86400, present:[ref("TRAKT")]}]};
      const feature = url.searchParams.get("feature");
      if (path === "/api/events/feed") json = {ok:true, items:!feature || feature === "collection" ? [] : Array.from({length:3}, (_, index) => ({id:String(index + 1), kind:"sync", title:"Sync run completed", feature, summary:`Sync run completed, Plex -> Trakt (${feature})`, created_at:Math.floor(Date.now() / 1000) - index * 3600, status:"completed"}))};
      return route.fulfill({json});
    }
    return route.fulfill({contentType:"text/html", body:html});
  });
  await page.goto("https://hub-side.test/hub#history");
  const panel = page.locator("#profile-panel-history");
  await panel.locator(".cw-hist-card").first().waitFor();
  await page.evaluate(() => document.fonts.ready);
  const side = page.locator("#profile-side");
  const count = path => state.queries.filter(query => query.path === path).length;
  const last = path => state.queries.filter(query => query.path === path).at(-1).params;
  const request = path => page.waitForResponse(response => new URL(response.url()).pathname === path);
  return {page, state, panel, side, count, last, request};
}

async function snapshot(page, name) {
  if (!process.env.CW_SIDE_SCREENSHOTS) return;
  await mkdir(process.env.CW_SIDE_SCREENSHOTS, {recursive:true});
  await page.screenshot({path:`${process.env.CW_SIDE_SCREENSHOTS}/${name}.png`});
}

const card = (panel, index) => panel.locator(".cw-hist-card").nth(index).locator("[data-profile-poster-key]");
const calls = page => page.evaluate(() => window.calls.map(({changed, ...call}) => call));
const lastCall = async page => (await calls(page)).at(-1);
const PLEX = [ref("PLEX")];

for (const theme of ["original", "flat-dark", "flat-light"]) test(`${theme}: the Hub toolbar and side block fit and stay in view`, async t => {
  const {page, panel, side} = await fixture(t, {theme});
  await side.getByText("Accounts", {exact:true}).waitFor();
  await snapshot(page, `${theme}-overview`);
  await panel.locator(".cw-hub-mobile-filter").click();
  assert.equal(await page.locator("#profile-history-coverage").evaluate(node => !!node.closest(".cw-hub-filterpop:not([hidden])")), true);
  await snapshot(page, `${theme}-filters`);
  await card(panel, 0).click();
  await side.getByRole("button", {name:/Season 29/}).waitFor();
  await snapshot(page, `${theme}-show`);
  await card(panel, 1).click();
  await side.getByText("Scores differ", {exact:false}).waitFor();
  await snapshot(page, `${theme}-movie`);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  const overflow = await side.evaluate(node => [...node.querySelectorAll("*")].filter(child => child.getBoundingClientRect().right > node.getBoundingClientRect().right + 1).map(child => child.className));
  assert.deepEqual(overflow, []);
  await page.evaluate(() => { document.querySelector("#profile-history-list").style.minHeight = "2400px"; window.scrollTo(0, 1200); });
  await page.waitForTimeout(100);
  const box = await side.boundingBox();
  assert.ok(box.y + box.height > 0 && box.y < 900);
});

test("the account list filters on an account and on what is missing there", async t => {
  const {page, panel, side, last, request} = await fixture(t);
  const filtered = request("/api/profile/history");
  await side.getByRole("button", {name:/^Missing on SIMKL/}).click();
  await filtered;
  assert.equal(last("/api/profile/history").missing, "SIMKL:default");
  assert.equal(await page.locator("#profile-history-coverage").inputValue(), "missing:SIMKL:default");
  await side.locator('[data-side-filter="missing"][aria-pressed="true"]').waitFor();
  const provider = request("/api/profile/history");
  await side.getByRole("button", {name:/^TRAKT/i}).click();
  await provider;
  assert.equal(last("/api/profile/history").provider, "trakt");
  const off = request("/api/profile/history");
  await side.locator('[data-side-filter="missing"][aria-pressed="true"]').click();
  await off;
  assert.equal("missing" in last("/api/profile/history"), false);
  assert.equal(await panel.locator(".cw-hist-card").count(), items.length);
});

test("the fix icon on a Missing on row selects what is missing there and opens Copy to for that account", async t => {
  const {page, side, state} = await fixture(t);
  const tool = side.getByRole("button", {name:"Fix missing titles on SIMKL", exact:true});
  assert.equal(await tool.evaluate(node => getComputedStyle(node).opacity), "0");
  await side.locator("li.has-tool").filter({hasText:"Missing on SIMKL"}).hover();
  await tool.click();
  await page.waitForFunction(() => window.calls.some(call => call.mode === "rows"));
  const picked = state.queries.filter(query => query.path === "/api/profile/history" && query.params.include_keys);
  assert.equal(picked.length, 1);
  assert.equal(picked[0].params.missing, "SIMKL:default");
  assert.equal(await page.locator("#profile-history-coverage").inputValue(), "missing:SIMKL:default");
  const sent = await page.evaluate(() => { const ctx = window.calls.find(call => call.mode === "rows").rowsCtx; return {preselect:ctx.preselect, count:ctx.selectedRowsForSend().length}; });
  assert.deepEqual(sent, {preselect:["SIMKL:default"], count:items.length});
});

test("an active Missing on row keeps its close mark next to the fix icon", async t => {
  const {side} = await fixture(t);
  const row = side.locator("li.has-tool").filter({hasText:"Missing on SIMKL"});
  await row.locator(".cw-side-card").click();
  await row.hover();
  const gap = await row.evaluate(li => {
    const card = li.querySelector(".cw-side-card");
    const mark = getComputedStyle(card, "::after");
    const tool = li.querySelector(".cw-side-row-tool").getBoundingClientRect();
    const end = card.getBoundingClientRect().right - parseFloat(getComputedStyle(card).paddingRight);
    return {pressed: card.getAttribute("aria-pressed"), mark: mark.content, opacity: mark.opacity, clear: tool.left - end};
  });
  assert.equal(gap.pressed, "true");
  assert.equal(gap.mark, '"close"');
  assert.equal(gap.opacity, "1");
  assert.ok(gap.clear >= 0, `fix icon overlaps the close mark by ${-gap.clear}px`);
});

test("sorting and clearing filters each ask for the list once", async t => {
  const {page, panel, count, last, request} = await fixture(t);
  assert.equal("sort" in last("/api/profile/history"), false);
  assert.equal("missing" in last("/api/profile/history"), false);
  const sorted = request("/api/profile/history");
  await page.locator("#profile-history-sort").selectOption("title", {force:true});
  await sorted;
  assert.equal(last("/api/profile/history").sort, "title");
  const covered = request("/api/profile/history");
  await page.locator("#profile-history-coverage").selectOption("partial", {force:true});
  await covered;
  await panel.locator(".cw-hub-mobile-filter").click();
  const before = count("/api/profile/history");
  await panel.getByRole("button", {name:"Clear filters", exact:true}).click();
  await page.waitForTimeout(400);
  assert.ok(count("/api/profile/history") - before <= 1);
  assert.equal(await page.locator("#profile-history-sort").inputValue(), "recent");
  assert.equal(await page.locator("#profile-history-coverage").inputValue(), "all");
});

test("selecting titles uses the title cache and never reloads the list", async t => {
  const {page, panel, side, count} = await fixture(t);
  const lists = count("/api/profile/history");
  await card(panel, 1).click();
  await side.getByText("2 plays", {exact:false}).waitFor();
  assert.equal(await panel.locator(".is-side-selected").count(), 1);
  await card(panel, 0).click();
  await side.getByRole("button", {name:/Season 29/}).waitFor();
  await page.waitForTimeout(300);
  assert.equal(count("/api/profile/title"), 2);
  const plays = count("/api/profile/title/plays"), progress = count("/api/playback_progress/items");
  for (const index of [1, 0, 1]) {
    await card(panel, index).click();
    await page.waitForTimeout(250);
  }
  assert.equal(count("/api/profile/title"), 2);
  assert.equal(count("/api/profile/title/plays"), plays);
  assert.equal(count("/api/playback_progress/items"), progress);
  assert.equal(count("/api/profile/history"), lists);
  assert.deepEqual(await calls(page), []);
  for (const from of ["info", "poster"]) {
    await side.locator(`[data-side-act="details"][data-side-from="${from}"]`).click();
    assert.equal((await calls(page)).at(-1).opened, "You Can See Everything");
  }
  assert.equal((await calls(page)).length, 2);
});

test("escape clears the selected title and the ticked titles, but not while a menu is open", async t => {
  const {page, panel, side} = await fixture(t);
  await card(panel, 1).click();
  await side.getByText("2 plays", {exact:false}).waitFor();
  await panel.locator("[data-timeline-select-item]").nth(2).check({force:true});
  await panel.locator("[data-timeline-select-item]").nth(3).check({force:true});
  const bar = page.locator("#profile-history-bulk");
  await bar.waitFor({state:"visible"});
  await panel.locator(".cw-hist-card").nth(4).locator(".cw-card-actions").click();
  await page.locator(":popover-open").waitFor();
  await page.keyboard.press("Escape");
  await page.waitForFunction(() => !document.querySelector(":popover-open"));
  assert.equal(await panel.locator(".is-side-selected").count(), 1);
  assert.equal(await bar.isVisible(), true);
  await page.keyboard.press("Escape");
  await bar.waitFor({state:"hidden"});
  assert.equal(await panel.locator(".is-side-selected").count(), 0);
  assert.equal(await panel.locator("[data-timeline-select-item][aria-pressed=\"true\"], [data-timeline-select-item]:checked").count(), 0);
});

test("quick clicks only load the last title", async t => {
  const {page, panel, side, state, count} = await fixture(t);
  for (const index of [1, 2, 3, 4]) await card(panel, index).click({noWaitAfter:true, delay:0});
  await side.getByText("The Grand Budapest Hotel", {exact:true}).waitFor();
  await side.getByText("2 plays", {exact:false}).waitFor();
  await page.waitForTimeout(300);
  assert.ok(count("/api/profile/title") < 4, `loaded ${count("/api/profile/title")} titles`);
  assert.equal(state.queries.filter(query => query.path === "/api/profile/title").at(-1).params.tmdb, "4");
});

test("a write refreshes the selected title and the list", async t => {
  const {page, panel, side, state, count} = await fixture(t);
  await card(panel, 1).click();
  await side.getByText("2 plays", {exact:false}).waitFor();
  await side.locator('[data-side-cell="synced"][data-side-ref="TRAKT:default"]').click();
  const call = (await calls(page)).at(-1);
  assert.equal(call.menu, "history");
  assert.deepEqual(call.focus, {provider:"TRAKT", instance:"default"});
  const before = {title:count("/api/profile/title"), list:count("/api/profile/history")};
  state.version = "v2";
  await page.evaluate(() => window.calls.at(-1).changed());
  await page.waitForTimeout(500);
  assert.equal(count("/api/profile/title"), before.title + 1);
  assert.ok(count("/api/profile/history") > before.list);
});

test("a show has Continue watching and Next episode, loaded once and never for movies", async t => {
  const {page, panel, side, count} = await fixture(t);
  await card(panel, 0).click();
  await side.locator(".trk-episode-preview").nth(1).waitFor();
  assert.deepEqual(await side.locator(".trk-episode-heading").allTextContents(), ["Continue watching", "Next episode"]);
  assert.deepEqual(await side.locator(".trk-episode-copy>strong").allTextContents(), ["S29E07 · Part 7", "S29E08 · Part 8"]);
  assert.match(await side.locator(".trk-episode-copy small").first().textContent(), /2025.*22 min/);
  assert.deepEqual(await side.locator(".trk-episode-preview").evaluateAll(nodes => nodes.filter(node => node.scrollWidth > node.clientWidth + 1).length), 0);
  assert.equal(count("/api/metadata/tmdb/season"), 1);
  await card(panel, 1).click();
  await side.getByText("Scores differ", {exact:false}).waitFor();
  assert.equal(await side.locator(".trk-episode-preview").count(), 0);
  await card(panel, 0).click();
  await side.locator(".trk-episode-preview").nth(1).waitFor();
  assert.equal(count("/api/metadata/tmdb/season"), 1);
});

test("a change made in the media card refreshes the list and the block once", async t => {
  const {page, panel, side, state, count} = await fixture(t);
  await card(panel, 1).click();
  await side.getByText("2 plays", {exact:false}).waitFor();
  const read = () => ({title:count("/api/profile/title"), list:count("/api/profile/history")});
  for (const name of ["cw:item-changed", "cw:manual-watched-saved", "cw:editor-send-complete"]) {
    const before = read();
    state.version = name;
    await page.evaluate(event => window.dispatchEvent(new CustomEvent(event, {detail:{}})), name);
    await page.waitForTimeout(1200);
    const after = read();
    assert.equal(after.title, before.title + 1, name);
    assert.ok(after.list > before.list, name);
  }
  const quiet = read();
  await page.waitForTimeout(1200);
  assert.deepEqual(read(), quiet);
  await side.locator('[data-side-cell="synced"][data-side-ref="TRAKT:default"]').click();
  state.version = "own";
  await page.evaluate(async () => {
    window.dispatchEvent(new CustomEvent("cw:item-changed", {detail:{}}));
    await window.calls.at(-1).changed();
  });
  await page.waitForTimeout(1200);
  assert.deepEqual(read().title, quiet.title + 1);
});

test("filters sit on one row, split when they need more room and hide empty types", async t => {
  const {page} = await fixture(t);
  const open = async tab => {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    const panel = page.locator(`#profile-panel-${tab}`);
    await panel.locator("article").first().waitFor();
    if (await panel.locator(".cw-hub-filterpop").isHidden()) await panel.locator(".cw-hub-mobile-filter").click();
    return panel;
  };
  for (const tab of ["history", "ratings", "watchlist", "playback", "collection"]) {
    const panel = await open(tab);
    const pop = panel.locator(".cw-hub-filterpop");
    assert.equal(await pop.evaluate(node => node.classList.contains("is-split")), false, tab);
    assert.equal(await pop.getByRole("button", {name:/^Clear/}).count(), 0, tab);
    assert.equal(await panel.locator(".cw-hub-filterfoot .cw-hub-filteractions>.cw-btn:not([hidden])").count(), 1, tab);
    assert.equal(await pop.locator(".cw-hub-records-chips strong").evaluateAll(nodes => nodes.some(node => node.textContent.trim() === "0")), false, tab);
  }
  await page.setViewportSize({width:1330, height:900});
  const pop = (await open("playback")).locator(".cw-hub-filterpop");
  await page.waitForFunction(() => document.querySelector("#profile-panel-playback .cw-hub-filterpop").classList.contains("is-split"));
  assert.equal(await pop.evaluate(node => node.scrollWidth > node.clientWidth + 1), false);
  await page.setViewportSize({width:1600, height:900});
  await page.waitForFunction(() => !document.querySelector("#profile-panel-playback .cw-hub-filterpop").classList.contains("is-split"));
});

test("the scores have their own row outside the filters and still show as an active filter", async t => {
  const {page, request} = await fixture(t);
  await page.locator('[data-profile-tab="ratings"]').click();
  const panel = page.locator("#profile-panel-ratings");
  const scores = panel.locator(".cw-hist-scores");
  await scores.locator('[data-timeline-rating="8"]').waitFor({state:"attached"});
  assert.equal(await scores.isVisible(), false);
  const toggle = panel.locator("[data-timeline-scores]");
  assert.equal(await toggle.getAttribute("aria-pressed"), "false");
  await toggle.click();
  assert.equal(await toggle.getAttribute("aria-pressed"), "true");
  await scores.waitFor();
  assert.equal(await page.locator("[data-timeline-scores]").count(), 1);
  assert.equal(await panel.locator(".cw-hub-filterpop .cw-hist-scores, .cw-hub-tools .cw-hist-scores").count(), 0);
  for (const width of [1330, 1600]) {
    await page.setViewportSize({width, height:900});
    assert.equal(await scores.evaluate(node => node.scrollWidth > node.clientWidth + 1), false);
  }
  if (process.env.CW_HUB_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_HUB_SCREENSHOTS}/scores.png`});
  const filtered = request("/api/profile/ratings");
  await scores.locator('[data-timeline-rating="8"]').click();
  await filtered;
  await panel.locator(".cw-hub-filterfoot").getByText("8/10").waitFor();
  const middle = selector => panel.locator(selector).first().evaluate(node => { const box = node.getBoundingClientRect(); return box.top + box.height / 2; });
  assert.ok(Math.abs(await middle(".cw-hub-filterfoot .cw-hub-mobile-active>button") - await middle(".cw-hub-filterfoot .cw-hub-filteractions>.cw-btn")) <= 2);
  await toggle.click();
  assert.equal(await scores.isVisible(), false);
  await panel.locator(".cw-hub-filterfoot").getByText("8/10").waitFor();
  await toggle.click();
  await page.setViewportSize({width:700, height:900});
  await panel.locator(".cw-hub-mobile-sheet .cw-hist-scores").waitFor({state:"attached"});
  await page.setViewportSize({width:1600, height:900});
  await panel.locator(".cw-hub-tools + .cw-hist-scores").waitFor();
  await page.reload();
  await page.locator("#profile-panel-ratings .cw-hist-scores").waitFor();
});

for (const [name, options] of [["desktop", {width:1600}], ["small desktop", {width:1000}], ["phone", {width:390, height:844, touch:true}], ["small phone", {width:320, height:640, touch:true}]]) test(`${name}: ratings can show movies and shows together`, async t => {
  const {page} = await fixture(t, options);
  const phone = !!options.touch;
  const asked = [];
  let counts = {all:60, movie:20, show:10, season:5, episode:25, ratings:{8:3}};
  await page.route(/\/api\/profile\/ratings\?/, route => {
    asked.push(new URL(route.request().url()).searchParams.get("type"));
    return route.fulfill({json:{ok:true, items, total:items.length, page:1, page_size:48, counts, stats:{plays:counts.all, full:1, partial:1, endpoints:3, mismatch:0, average:8}, providers:[], endpoints, months:[]}});
  });
  const panel = page.locator("#profile-panel-ratings");
  const openFilters = async () => {
    await panel.locator(".cw-hist-card,.cw-hist-row").first().waitFor();
    if (!await panel.locator("#profile-ratings-types").isVisible()) await panel.locator(".cw-hub-mobile-filter").click();
    await panel.locator("#profile-ratings-types").waitFor();
  };
  const pills = () => panel.locator("[data-timeline-type]").evaluateAll(nodes => nodes.map(node => node.dataset.timelineType));
  await page.locator('[data-profile-tab="ratings"]').evaluate(node => node.click());
  await openFilters();
  assert.deepEqual(await pills(), ["all", "movie_show", "movie", "show", "season", "episode"]);
  const pill = panel.locator('[data-timeline-type="movie_show"]');
  assert.equal(await pill.locator("span").nth(1).textContent(), "Movies & shows");
  assert.equal(await pill.locator("strong").textContent(), "30");
  const fit = await panel.locator("#profile-ratings-types").evaluate(node => {
    const host = node.getBoundingClientRect();
    return {page:document.documentElement.scrollWidth <= innerWidth, buttons:[...node.querySelectorAll("button")].every(button => {
      const box = button.getBoundingClientRect();
      return box.left >= host.left - 2 && box.right <= host.right + 2 && box.right <= innerWidth && button.scrollWidth <= button.clientWidth + 1;
    }), height:Math.min(...[...node.querySelectorAll("button")].map(button => button.getBoundingClientRect().height))};
  });
  assert.equal(fit.page, true);
  assert.equal(fit.buttons, true);
  if (phone) assert.ok(fit.height >= 44);
  if (process.env.CW_HUB_SCREENSHOTS) {
    await mkdir(process.env.CW_HUB_SCREENSHOTS, {recursive:true});
    await page.screenshot({path:`${process.env.CW_HUB_SCREENSHOTS}/ratings-types-${options.width}.png`});
  }
  await pill.click();
  await page.waitForFunction(() => document.querySelector('#profile-panel-ratings [data-timeline-type="movie_show"]')?.getAttribute("aria-pressed") === "true");
  assert.equal(asked.at(-1), "movie_show");
  if (phone) await panel.locator("[data-sheet-done]").click();
  const chip = panel.getByRole("button", {name:"Remove Movies & shows filter", exact:true});
  await chip.waitFor();
  await page.reload();
  await page.locator('[data-profile-tab="ratings"]').evaluate(node => node.click());
  await chip.waitFor();
  assert.equal(asked.at(-1), "movie_show");
  await chip.click();
  await chip.waitFor({state:"detached"});
  assert.equal(asked.at(-1), "all");
  for (const plain of [{all:30, movie:20, show:10, season:0, episode:0}, {all:45, movie:20, show:0, season:0, episode:25}]) {
    counts = {...plain, ratings:{8:3}};
    await page.reload();
    await page.locator('[data-profile-tab="ratings"]').evaluate(node => node.click());
    await openFilters();
    assert.equal((await pills()).includes("movie_show"), false);
  }
});

for (const [name, options] of [["desktop", {width:1600}], ["phone", {width:390, height:844, touch:true}], ["small phone", {width:320, height:640, touch:true}]]) test(`${name}: history can show movies with one row per show`, async t => {
  const {page} = await fixture(t, options);
  const phone = !!options.touch;
  const asked = [];
  const show = {key:"show:tmdb:2190", type:"show", title:"South Park", ids:{tmdb:"2190"}, tmdb:"2190", sort_epoch:now, episodes_watched:146, last_season:29, last_episode:6, present:[ref("TRAKT")], missing:[ref("SIMKL")]};
  await page.route(/\/api\/profile\/history\?/, route => {
    const query = new URL(route.request().url()).searchParams, type = query.get("type"), scrobble = query.get("source") === "scrobble";
    asked.push(type);
    const found = (type === "movie_show" ? [show, ...items.slice(1)] : items).map((item, index) => scrobble ? {...item, ...(item.type === "show" ? {} : {id:String(index)}), present:undefined, missing:undefined, source:ref("PLEX"), targets:[ref("TRAKT")], method:"watcher"} : item);
    return route.fulfill({json:{ok:true, source:query.get("source"), items:found, total:found.length, page:1, page_size:48, counts:{all:1766, movie:302, show:41, episode:1464, anime:0}, stats:{plays:1766, watches:1800, full:1, partial:1, endpoints:3, movies:302, episodes:1464, hours:10}, providers:[], endpoints, months:[]}});
  });
  const panel = page.locator("#profile-panel-history"), pill = panel.locator('[data-timeline-type="movie_show"]');
  const card = title => panel.locator("article[data-timeline-key]").filter({hasText:title});
  await page.locator('[data-profile-tab="history"]').evaluate(node => node.click());
  await page.reload();
  await card("Arrival").waitFor();
  if (!await panel.locator("#profile-history-types").isVisible()) await panel.locator(".cw-hub-mobile-filter").click();
  await pill.waitFor();
  assert.deepEqual(await panel.locator("[data-timeline-type]").evaluateAll(nodes => nodes.map(node => node.dataset.timelineType)), ["all", "movie_show", "movie", "show", "episode"]);
  assert.equal(await pill.locator("strong").textContent(), "343");
  if (phone) assert.ok((await pill.boundingBox()).height >= 44);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  if (process.env.CW_HUB_SCREENSHOTS) {
    await mkdir(process.env.CW_HUB_SCREENSHOTS, {recursive:true});
    await page.screenshot({path:`${process.env.CW_HUB_SCREENSHOTS}/history-types-${options.width}.png`});
  }
  await pill.click();
  if (phone) await panel.locator("[data-sheet-done]").click();
  await card("South Park").getByText("146", {exact:false}).first().waitFor();
  assert.equal(asked.at(-1), "movie_show");
  assert.equal(await panel.locator("[data-timeline-select-item]").count(), 0);
  assert.equal(await card("South Park").locator("[data-ia-chip]").count(), 0);
  assert.ok(await card("Arrival").locator("[data-ia-chip]").count() > 0);
  await card("Arrival").locator("[data-ia-chip]").first().evaluate(node => node.click());
  await page.waitForFunction(() => window.calls.at(-1)?.menu === "history");
  if (process.env.CW_HUB_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_HUB_SCREENSHOTS}/history-mixed-${options.width}.png`});
  await page.reload();
  await card("South Park").getByText("146", {exact:false}).first().waitFor();
  assert.equal(asked.at(-1), "movie_show");
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
});

for (const [name, options] of [["desktop", {width:1600}], ["phone", {width:390, height:844, touch:true}], ["small phone", {width:320, height:640, touch:true}]]) test(`${name}: collection can show movies and shows together`, async t => {
  const {page} = await fixture(t, options);
  const phone = !!options.touch;
  const asked = [];
  let counts = {all:61111, movie:7634, show:1709, season:4000, episode:47768};
  await page.route(/\/api\/profile\/collection\?/, route => {
    asked.push(new URL(route.request().url()).searchParams.get("type"));
    return route.fulfill({json:{ok:true, items:items.slice(1).map(item => ({...item, sources:["plex"], providers:["plex"]})), total:6, page:1, page_size:24, counts, providers:[{provider:"plex", count:6}], months:[]}});
  });
  const panel = page.locator("#profile-panel-collection"), pill = panel.locator('[data-collection-type="movie_show"]');
  const show = async () => {
    await page.locator('[data-profile-tab="collection"]').evaluate(node => node.click());
    await panel.locator("article[data-collection-key]").first().waitFor();
  };
  const openFilters = async () => {
    if (!await panel.locator("#profile-collection-types").isVisible()) await panel.locator(".cw-hub-mobile-filter").click();
    await panel.locator("#profile-collection-types").waitFor();
  };
  const pills = () => panel.locator("[data-collection-type]").evaluateAll(nodes => nodes.map(node => node.dataset.collectionType));
  await show();
  await page.reload();
  await show();
  await openFilters();
  assert.deepEqual(await pills(), ["all", "movie_show", "movie", "show", "season", "episode"]);
  assert.equal(await pill.locator("strong").textContent(), "9,343");
  if (phone) assert.ok((await pill.boundingBox()).height >= 44);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  if (process.env.CW_HUB_SCREENSHOTS) {
    await mkdir(process.env.CW_HUB_SCREENSHOTS, {recursive:true});
    await page.screenshot({path:`${process.env.CW_HUB_SCREENSHOTS}/collection-types-${options.width}.png`});
  }
  await pill.click();
  await panel.locator('[data-collection-type="movie_show"][aria-pressed="true"]').waitFor({state:"attached"});
  assert.equal(asked.at(-1), "movie_show");
  if (phone) await panel.locator("[data-sheet-done]").click();
  const chip = panel.getByRole("button", {name:"Remove Movies & shows filter", exact:true});
  await chip.waitFor();
  await page.reload();
  await show();
  await chip.waitFor();
  assert.equal(asked.at(-1), "movie_show");
  await chip.click();
  await chip.waitFor({state:"detached"});
  counts = {all:9343, movie:7634, show:1709, season:0, episode:0};
  await page.reload();
  await show();
  assert.equal((await pills()).includes("movie_show"), false);
});

for (const theme of ["flat-dark", "flat-light", "original"]) test(`${theme}: the phone source menu draws its own surface and arrow`, async t => {
  const {page} = await fixture(t, {theme, width:390, height:844, touch:true});
  for (const tab of ["history", "compare"]) {
    await page.locator(`[data-profile-tab="${tab}"]`).evaluate(node => node.click());
    const menu = page.locator(`#profile-panel-${tab} .cw-hub-mobile-summary select`);
    await menu.waitFor();
    const look = await menu.evaluate(node => {
      const box = node.getBoundingClientRect(), arrow = getComputedStyle(node.parentElement, "::after");
      return {appearance:getComputedStyle(node).appearance, height:box.height, fits:box.right <= innerWidth, arrow:arrow.content, width:arrow.width};
    });
    assert.deepEqual(look, {appearance:"none", height:44, fits:true, arrow:'""', width:"16px"});
  }
  await page.locator('[data-profile-tab="history"]').evaluate(node => node.click());
  await page.locator("#profile-panel-history .cw-hub-mobile-summary select").selectOption("scrobble");
  await page.waitForFunction(() => document.querySelector("#profile-panel-history").dataset.source === "scrobble");
});

test("a watch in the block can be removed on its own", async t => {
  const {page, panel, side} = await fixture(t);
  await card(panel, 0).click();
  await side.locator("[data-side-play]").first().waitFor();
  await side.locator("[data-side-play]").first().click();
  assert.deepEqual(await lastCall(page), {quick:"history", action:"history", mode:"remove", item:"South Park", season:29, episode:6, removeKind:"history", removeEpoch:now});
  await card(panel, 1).click();
  await side.getByText("Scores differ", {exact:false}).waitFor();
  await side.locator("[data-side-play]").nth(1).click();
  assert.deepEqual(await lastCall(page), {quick:"history", action:"history", mode:"remove", item:"You Can See Everything", removeKind:"history", removeEpoch:now - 90 * 86400});
});

test("the block opens the right actions and skips accounts that cannot differ", async t => {
  const {page, panel, side} = await fixture(t);
  await card(panel, 0).click();
  await side.getByText("Some watched episodes are missing on", {exact:false}).waitFor();
  assert.deepEqual((await side.locator(".cw-side-copy>span").allTextContents()).slice(-1), ["S29E06"]);
  assert.equal(await side.locator("h3").getByText("S29E06").count(), 0);
  await side.getByRole("button", {name:"Add watch", exact:true}).click();
  assert.deepEqual(await lastCall(page), {quick:"history", action:"history", mode:"manage", item:"South Park", season:29, episode:6, direct:true, itemAccounts:[ref("TRAKT")]});
  await side.locator('[data-side-act="manage"][data-side-from="tools"]').click();
  assert.deepEqual(await lastCall(page), {quick:"history", action:"history", mode:"manage", item:"South Park", direct:true, start:"details", itemAccounts:[ref("TRAKT")]});
  await side.getByRole("button", {name:"Rate", exact:true}).click();
  assert.deepEqual(await lastCall(page), {quick:"rating", action:"rating", mode:"rate", item:"South Park", itemAccounts:[ref("TRAKT")]});
  await side.locator('[data-side-act="diff:watchlist"]').click();
  assert.deepEqual(await lastCall(page), {quick:"watchlist", action:"watchlist", mode:"manage", item:"South Park", direct:true, accounts:[ref("SIMKL")]});
  await side.getByRole("button", {name:"Remove", exact:true}).click();
  assert.deepEqual(await lastCall(page), {quick:"history", action:"history", mode:"remove", item:"South Park", removeKind:"history"});
  await side.getByRole("button", {name:/Season 28/}).click();
  assert.deepEqual((await calls(page)).at(-1), {opened:"South Park", view:{season:28}});
  assert.equal(await side.getByText("Not rated on", {exact:false}).count(), 0);
  await panel.locator("[data-hub-quick-add]").click();
  assert.equal((await lastCall(page)).quick, "history");
  await card(panel, 1).click();
  await side.getByText("Scores differ", {exact:false}).waitFor();
  assert.equal(await side.locator('[data-side-act="manage"]').count(), 0);
  await side.locator('[data-side-cell="synced"][data-side-ref="PLEX:default"]').click();
  assert.deepEqual(await lastCall(page), {quick:"history", action:"history", mode:"manage", item:"You Can See Everything", direct:true, accounts:PLEX, sameEpoch:now - 86400});
  await side.locator('[data-side-cell="ratings"][data-side-ref="PLEX:default"]').click();
  assert.deepEqual(await lastCall(page), {quick:"rating", action:"rating", mode:"rate", item:"You Can See Everything", rating:8, accounts:PLEX});
});

test("the block can be hidden, is remembered and asks for nothing while hidden", async t => {
  const {page, panel, side, count} = await fixture(t);
  await panel.locator("[data-hub-side-toggle]").click();
  await side.waitFor({state:"hidden"});
  const before = count("/api/profile/title");
  await card(panel, 1).click();
  assert.equal((await calls(page)).at(-1).opened, "You Can See Everything");
  assert.equal(count("/api/profile/title"), before);
  await page.reload();
  await panel.locator(".cw-hist-card").first().waitFor();
  assert.equal(await side.isVisible(), false);
  await panel.locator("[data-hub-side-toggle]").click();
  await side.waitFor();
});

test("the title uses the full width next to the poster and the close button stays clear of it", async t => {
  const {page, panel, side} = await fixture(t);
  await card(panel, 1).click();
  await side.getByText("2 plays", {exact:false}).waitFor();
  await side.locator(".cw-side-head h2").evaluate(node => { node.textContent = "Heart of the Beast"; });
  const line = await side.locator(".cw-side-head h2").evaluate(node => node.getClientRects().length && node.offsetHeight / parseFloat(getComputedStyle(node).lineHeight));
  assert.ok(line < 1.5, `${line} lines`);
  const boxes = await side.evaluate(node => ["[data-side-act=back]", ".cw-side-head", ".cw-side-kind"].map(selector => { const box = node.querySelector(selector).getBoundingClientRect(); return {left:box.left, right:box.right, top:box.top, bottom:box.bottom}; }));
  assert.ok(boxes[0].bottom <= boxes[1].top + 4);
  assert.ok(await side.evaluate(node => node.querySelector("[data-side-from=info]").getBoundingClientRect().right <= node.getBoundingClientRect().right - 10));
});

test("smaller screens keep the full card on click", async t => {
  const {page, panel, side} = await fixture(t, {width:1280});
  assert.equal(await side.isVisible(), false);
  assert.equal(await panel.locator("[data-hub-side-toggle]").isVisible(), false);
  await card(panel, 1).click();
  assert.equal((await calls(page)).at(-1).opened, "You Can See Everything");
});

async function swipe(page, locator, distance) {
  const box = await locator.boundingBox();
  const y = box.y + box.height / 2;
  const x = distance < 0 ? box.x + box.width - 30 : box.x + 30;
  await page.evaluate(({x, y, distance}) => {
    const target = document.elementFromPoint(x, y);
    const fire = (type, cx) => {
      const touch = new Touch({identifier:1, target, clientX:cx, clientY:y});
      target.dispatchEvent(new TouchEvent(type, {bubbles:true, cancelable:true, touches:type === "touchend" ? [] : [touch], changedTouches:[touch]}));
    };
    fire("touchstart", x);
    for (let step = 1; step <= 6; step += 1) fire("touchmove", x + distance * step / 6);
    fire("touchend", x + distance);
  }, {x, y, distance});
}

for (const theme of ["original", "flat-dark", "flat-light"]) test(`${theme}: the phone drawer fits the screen`, async t => {
  const {page, panel, side} = await fixture(t, {theme, width:390, height:844, touch:true});
  await page.locator(".cw-side-grab").click();
  await side.getByText("Accounts", {exact:true}).waitFor();
  await snapshot(page, `${theme}-drawer`);
  const box = await side.boundingBox();
  assert.ok(box.x > 0 && box.x + box.width <= 391 && box.height >= 840);
  const overflow = await side.evaluate(node => [...node.querySelectorAll("*")].filter(child => child.getBoundingClientRect().right > node.getBoundingClientRect().right + 1).map(child => child.className));
  assert.deepEqual(overflow, []);
  await side.getByRole("button", {name:"Close"}).click();
  await side.waitFor({state:"hidden"});
  await panel.locator("article").nth(1).locator("button.cw-card-actions").click();
  await page.locator(".cw-card-action-menu:popover-open").getByRole("menuitem", {name:"Compare accounts", exact:true}).click();
  await side.getByText("Scores differ", {exact:false}).waitFor();
  await snapshot(page, `${theme}-drawer-title`);
});

test("phones open the block as a drawer from the edge tab, a swipe or the card menu, and Back closes it", async t => {
  const {page, panel, side, last, request} = await fixture(t, {width:390, height:844, touch:true});
  const grab = page.locator(".cw-side-grab");
  const backdrop = page.locator(".cw-side-backdrop");
  const hash = await page.evaluate(() => location.hash);
  assert.equal(await side.isVisible(), false);
  await grab.waitFor();
  assert.equal(await grab.evaluate(node => node.classList.contains("has-attention")), true);
  await grab.click();
  await side.getByText("Accounts", {exact:true}).waitFor();
  assert.equal(await side.evaluate(node => node.classList.contains("is-drawer") && node.getAttribute("aria-modal")), "true");
  assert.equal(await backdrop.isVisible(), true);
  assert.equal(await grab.isVisible(), false);
  await snapshot(page, "drawer-overview");
  const filtered = request("/api/profile/history");
  await side.getByRole("button", {name:/Missing on Plex/}).click();
  await filtered;
  await side.waitFor({state:"hidden"});
  assert.equal(last("/api/profile/history").missing, "PLEX:default");
  assert.equal(await page.evaluate(() => location.hash), hash);
  await card(panel, 1).click();
  assert.equal((await calls(page)).at(-1).opened, "You Can See Everything");
  await side.waitFor({state:"hidden"});
  await panel.locator("article").nth(1).locator("button.cw-card-actions").click();
  await page.locator(".cw-card-action-menu:popover-open").getByRole("menuitem", {name:"Compare accounts", exact:true}).click();
  await side.getByRole("button", {name:"Back to accounts"}).waitFor();
  await side.getByText("Scores differ", {exact:false}).waitFor();
  await snapshot(page, "drawer-title");
  await side.getByRole("button", {name:"Back to accounts"}).click();
  await side.getByText("Accounts", {exact:true}).waitFor();
  assert.equal(await side.evaluate(node => node.contains(document.activeElement)), true);
  await page.goBack();
  await side.waitFor({state:"hidden"});
  assert.equal(await page.evaluate(() => location.hash), hash);
  await swipe(page, panel.locator(".cw-hist-card").nth(0), -160);
  await side.getByRole("button", {name:/Season 29/}).waitFor();
  assert.equal((await calls(page)).filter(call => call.opened).length, 1);
  await swipe(page, side, 160);
  await side.waitFor({state:"hidden"});
  await swipe(page, panel.locator(".cw-hist-card").nth(1), -30);
  assert.equal(await side.isVisible(), false);
  await grab.click();
  await side.getByText("Accounts", {exact:true}).waitFor();
  await page.keyboard.press("Escape");
  await side.waitFor({state:"hidden"});
  await backdrop.waitFor({state:"hidden"});
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
});

async function finger(page) {
  const client = await page.context().newCDPSession(page);
  const send = (type, x, y) => client.send("Input.dispatchTouchEvent", {type, touchPoints:type === "touchEnd" ? [] : [{x, y}]});
  return {
    down:(x, y) => send("touchStart", x, y),
    up:() => send("touchEnd"),
    pair:(one, two) => client.send("Input.dispatchTouchEvent", {type:"touchStart", touchPoints:[one, two].map(([x, y], id) => ({x, y, id}))}),
    async move(from, to, steps = 8, wait = 16) {
      for (let step = 1; step <= steps; step += 1) {
        await send("touchMove", from[0] + (to[0] - from[0]) * step / steps, from[1] + (to[1] - from[1]) * step / steps);
        await page.waitForTimeout(wait);
      }
    },
  };
}

const phone = {width:390, height:844, touch:true};
const sideLeft = page => page.evaluate(() => { const node = document.getElementById("profile-side"); return node.hidden ? innerWidth : Math.round(node.getBoundingClientRect().left); });
const resting = page => page.waitForFunction(() => document.getElementById("profile-side").hidden);

test("the side panel follows the finger both ways and a flick back cancels", async t => {
  const {page, panel, side} = await fixture(t, {...phone, motion:true});
  await panel.locator(".cw-hist-card").first().waitFor();
  const touch = await finger(page);
  const box = await panel.locator(".cw-hist-card").nth(0).boundingBox();
  const y = box.y + box.height / 2;
  await touch.down(330, y);
  await touch.move([330, y], [230, y]);
  assert.equal(await sideLeft(page), 290);
  await snapshot(page, "pull");
  assert.equal(await side.evaluate(node => node.inert && node.getAttribute("aria-modal")), null);
  await touch.move([230, y], [300, y], 3, 8);
  await touch.up();
  await resting(page);
  await touch.down(330, y);
  await touch.move([330, y], [180, y]);
  await touch.up();
  await side.getByRole("button", {name:"Back to accounts"}).waitFor();
  await page.waitForFunction(() => !document.getElementById("profile-side").style.transform);
  const left = await sideLeft(page);
  await touch.down(200, 500);
  await touch.move([200, 500], [260, 500]);
  assert.equal(await sideLeft(page), left + 60);
  await touch.move([260, 500], [210, 500], 3, 8);
  await touch.up();
  await page.waitForFunction(() => !document.getElementById("profile-side").style.transform);
  assert.equal(await sideLeft(page), left);
  await touch.down(200, 500);
  await touch.move([200, 500], [320, 500]);
  await touch.up();
  await resting(page);
  assert.equal(await page.evaluate(() => document.documentElement.classList.contains("cw-side-drawer-open")), false);
  assert.deepEqual((await calls(page)).filter(call => call.opened), []);
});

test("a swipe never leaves the panel halfway: second finger, refreshed list, refreshed panel", async t => {
  const {page, panel, side} = await fixture(t, {...phone, motion:true});
  await panel.locator(".cw-hist-card").first().waitFor();
  await page.waitForTimeout(300);
  const touch = await finger(page);
  const settled = (shut) => page.waitForFunction((shut) => { const node = document.getElementById("profile-side"); return shut ? node.hidden && document.querySelector(".cw-side-backdrop").hidden : !node.hidden && !node.inert && !node.style.transform; }, shut, {timeout:2000});
  const box = await panel.locator(".cw-hist-card").nth(0).boundingBox();
  const y = box.y + box.height / 2;
  await touch.down(330, y);
  await touch.move([330, y], [250, y]);
  await touch.pair([250, y], [100, y]);
  await touch.up();
  await settled(true);
  await touch.down(330, y);
  await touch.move([330, y], [250, y]);
  await panel.locator("#profile-history-list").evaluate(node => { node.innerHTML = node.innerHTML; });
  await touch.move([250, y], [240, y], 2);
  await touch.up();
  await settled(true);
  await page.locator(".cw-side-grab").tap();
  await side.getByText("Accounts", {exact:true}).waitFor();
  await page.waitForTimeout(450);
  await touch.down(200, 500);
  await touch.move([200, 500], [230, 500]);
  await side.evaluate(node => { node.innerHTML = node.innerHTML; });
  await touch.move([230, 500], [225, 500], 2);
  await touch.up();
  await settled(false);
});

test("moving the finger after a hold opened the menu does not pull the panel", async t => {
  const {page, panel, side} = await fixture(t, {...phone, motion:true});
  await panel.locator(".cw-hist-card").first().waitFor();
  await page.waitForTimeout(300);
  const touch = await finger(page);
  const box = await panel.locator(".cw-hist-card").nth(1).locator(".cw-hist-art").boundingBox();
  const at = [box.x + box.width / 2, box.y + box.height / 2];
  await touch.down(...at);
  await page.locator(".cw-card-action-menu:popover-open").waitFor();
  await touch.move(at, [at[0] - 120, at[1]]);
  assert.equal(await side.isVisible(), false);
  await touch.up();
  await page.waitForTimeout(350);
  assert.equal(await side.isVisible(), false);
  assert.equal(await page.locator(".cw-card-action-menu:popover-open").isVisible(), true);
});

test("on the Hub lists a left swipe on a title opens it and every other swipe changes the page", async t => {
  const {page, panel, side} = await fixture(t, {...phone, motion:true});
  const touch = await finger(page);
  const path = () => page.evaluate(() => location.pathname);
  const begin = async (tab = "history") => {
    await page.goto("about:blank");
    await page.goto(`https://hub-side.test/hub#${tab}`);
    await page.locator(`#profile-panel-${tab} article`).first().waitFor();
    await page.addScriptTag({url:"/assets/helpers/account-menu.js"});
    await page.waitForFunction(() => document.querySelectorAll("#cw-mobile-bottom-nav a[data-mobile-route]").length === 3);
    const places = () => page.locator(`#profile-panel-${tab} article`).evaluateAll(nodes => JSON.stringify(nodes.map(node => Math.round(node.getBoundingClientRect().top))));
    for (let before = "", same = 0; same < 3;) {
      const next = await places();
      same = next === before ? same + 1 : 0;
      before = next;
      await page.waitForTimeout(150);
    }
    const box = await page.locator(`#profile-panel-${tab} article`).first().boundingBox();
    return box.y + box.height / 2;
  };
  const swipe = async (from, to, y) => {
    await touch.down(from, y);
    await touch.move([from, y], [to, y]);
    await touch.up();
  };
  for (const tab of ["history", "ratings", "collection"]) {
    let y = await begin(tab);
    await swipe(330, 90, y);
    await side.getByRole("button", {name:"Back to accounts"}).waitFor();
    await page.waitForFunction(() => !document.getElementById("profile-side").style.transform);
    await swipe(200, 360, 500);
    await resting(page);
    await page.waitForTimeout(300);
    assert.equal(await path(), "/hub", tab);
    y = await begin(tab);
    await swipe(60, 320, y);
    await page.waitForURL(url => url.pathname === "/");
    await begin(tab);
    const empty = await page.evaluate(() => {
      const free = (x, y) => {
        const node = document.elementFromPoint(x, y);
        return !!node?.closest(".cw-profile-shell") && !node.closest("article,button,a,input,select,summary,header,nav,[aria-haspopup],[data-no-swipe]");
      };
      for (let y = innerHeight - 110; y > 120; y -= 1) if ([-14, 0, 14].every(up => free(286, y + up) && free(300, y + up) && free(314, y + up))) return y;
      return 0;
    });
    assert.ok(empty, tab);
    await swipe(300, 60, empty);
    await page.waitForURL(url => url.pathname === "/calendar");
  }
  let y = await begin();
  const pick = () => panel.locator('.cw-hist-card input[type="checkbox"]').first().evaluate(node => node.click());
  await pick();
  await panel.locator(".has-selection").or(page.locator("#profile-history-list.has-selection")).first().waitFor();
  await swipe(60, 320, y);
  await page.waitForTimeout(700);
  assert.equal(await path(), "/hub");
  assert.equal(await panel.locator(".cw-hist-card input:checked").count(), 1);
  await pick();
  await swipe(60, 320, y);
  await page.waitForURL(url => url.pathname === "/");
  y = await begin();
  await swipe(330, 300, y);
  await swipe(330, 300, y);
  await touch.down(330, y);
  await touch.move([330, y], [300, y], 2, 8);
  await touch.up();
  await swipe(330, 90, y);
  await page.waitForTimeout(700);
  assert.equal(await path(), "/hub");
});

test("the handle moves up and down after a hold, stays in view and is remembered", async t => {
  const {page, panel, side} = await fixture(t, phone);
  const grab = page.locator(".cw-side-grab");
  const middle = async () => { const box = await grab.boundingBox(); return Math.round(box.y + box.height / 2); };
  assert.ok(Math.abs(await middle() - 557) <= 2);
  const touch = await finger(page);
  await touch.down(382, 557);
  await page.waitForTimeout(450);
  assert.equal(await grab.evaluate(node => node.classList.contains("is-moving")), true);
  await touch.move([382, 557], [370, 357]);
  await touch.up();
  assert.ok(Math.abs(await middle() - 357) <= 2);
  assert.equal(await side.isVisible(), false);
  await page.reload();
  await panel.locator(".cw-hist-card").first().waitFor();
  assert.ok(Math.abs(await middle() - 357) <= 2);
  await touch.down(382, 357);
  await page.waitForTimeout(450);
  await touch.move([382, 357], [382, 2]);
  await touch.up();
  assert.ok((await grab.boundingBox()).y >= await page.evaluate(() => document.querySelector("body > header").getBoundingClientRect().bottom));
  await page.waitForTimeout(450);
  await grab.tap();
  await side.getByText("Accounts", {exact:true}).waitFor();
});

test("the card menu and the block tell what is already downloaded", async t => {
  const held = {show:{saved:"available", everywhere:true}, movie:{saved:"available", everywhere:false}};
  const {page, side, panel, count} = await fixture(t, {downloads:["movie", "show"], held});
  assert.equal(count("/api/requests/title"), 0);
  const menu = page.locator(".cw-card-action-menu");
  const open = async index => { await panel.locator("[data-hub-details]").nth(index).click(); await menu.waitFor(); };
  await open(0);
  await menu.getByRole("menuitem", {name:"Downloaded", exact:true}).click();
  assert.deepEqual((await calls(page)).at(-1), {opened:"South Park", view:null, downloads:{season:29, episode:6}});
  assert.equal(count("/api/requests/title"), 1);
  await open(1);
  await page.waitForTimeout(150);
  await menu.getByRole("menuitem", {name:"Download", exact:true}).click();
  assert.equal((await calls(page)).at(-1).quick, "download");
  held.movie = {saved:"partly_available", everywhere:false};
  await open(1);
  await menu.getByRole("menuitem", {name:"Partly downloaded", exact:true}).click();
  assert.equal((await calls(page)).at(-1).quick, "download");
  await card(panel, 0).click();
  await side.getByRole("button", {name:"Downloads: Downloaded", exact:true}).waitFor();
});

test("every Hub tab opens the Downloads tab from the block, only for titles a server can take", async t => {
  const {page, side, panel} = await fixture(t, {downloads:["movie"]});
  const button = side.locator('[data-side-act="downloads"]');
  for (const tab of ["ratings", "watchlist", "collection"]) {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    await page.locator(`#profile-panel-${tab} :is(.cw-hist-card,.cw-collection-card)`).first().waitFor();
    await page.locator(`#profile-panel-${tab} [data-profile-poster-key]`).nth(1).click();
    await button.click();
    assert.deepEqual(((await calls(page)).at(-1)).downloads, {}, tab);
  }
  await page.locator('[data-profile-tab="history"]').click();
  await card(panel, 0).click();
  await side.locator('[data-side-act="manage"]').first().waitFor();
  assert.equal(await button.count(), 0);
});

for (const phone of [false, true]) test(`the block keeps all buttons on one row and opens the chosen episode in Downloads on a ${phone ? "phone" : "desktop"}`, async t => {
  const {page, side, panel} = await fixture(t, {downloads:["movie", "show"], feeds:[ref("TRAKT")], ...(phone ? {width:360, height:780, touch:true} : {})});
  if (phone) await page.evaluate(() => window.CW.HubSide.compare(document.querySelector("#profile-panel-history [data-profile-poster-key]")));
  else await card(panel, 0).click();
  await side.locator('[data-side-act="origin"]').waitFor();
  await side.locator('[data-side-act="remove"]').waitFor();
  const buttons = await side.locator(".cw-side-actions>.cw-btn").evaluateAll(nodes => nodes.map(node => [node.dataset.sideAct, node.offsetTop, node.offsetWidth]));
  assert.deepEqual(buttons.map(([act]) => act), ["watch", "rate", "watchlist", "downloads", "manage", "origin", "remove"]);
  assert.equal(new Set(buttons.map(([, top]) => top)).size, 1, JSON.stringify(buttons));
  const fit = await side.locator(".cw-side-actions").evaluate(row => ({over:row.scrollWidth - row.clientWidth, height:Math.min(...[...row.children].map(node => node.offsetHeight)), width:Math.min(...[...row.children].map(node => node.offsetWidth))}));
  assert.ok(fit.over <= 0 && fit.width >= 34 && fit.height >= (phone ? 44 : 34), JSON.stringify(fit));
  await snapshot(page, `downloads-${phone ? "phone" : "desktop"}`);
  await side.getByRole("button", {name:"Downloads", exact:true}).click();
  assert.deepEqual((await calls(page)).at(-1), {opened:"South Park", view:null, downloads:{season:29, episode:6}});
});

test("the title window tabs scroll on a phone instead of running into each other", async t => {
  const {page} = await fixture(t, {width:384, height:832, touch:true});
  const result = await page.evaluate(() => {
    const dialog = document.createElement("div");
    dialog.setAttribute("role", "dialog");
    dialog.style.width = "340px";
    dialog.innerHTML = `<nav class="cw-mm-tabs">${["Overview", "Episodes", "Downloads", "Cast & Crew", "Media", "Similar"].map(text => `<button type="button">${text}</button>`).join("")}</nav>`;
    document.body.append(dialog);
    const nav = dialog.firstChild;
    return {spills:[...nav.children].filter(node => node.scrollWidth > node.clientWidth + 1).map(node => node.textContent), scrolls:nav.scrollWidth > nav.clientWidth};
  });
  assert.deepEqual(result, {spills:[], scrolls:true});
});

test("every Hub tab has its own block and the overview tab has none", async t => {
  const {page, side, panel} = await fixture(t);
  const tabs = {ratings:"Scores differ", watchlist:"Missing somewhere", playback:"Almost done", collection:"Accounts"};
  for (const [tab, text] of Object.entries(tabs)) {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    await page.locator(`#profile-panel-${tab} :is(.cw-hist-card,.cw-collection-card,.cw-tape)`).first().waitFor();
    await side.getByText(text, {exact:false}).first().waitFor();
    await page.locator(`#profile-panel-${tab} [data-profile-poster-key]`).nth(1).click();
    await side.getByRole("button", {name:"Back to accounts"}).waitFor();
    await side.getByText("2 plays", {exact:false}).waitFor();
    await snapshot(page, `tab-${tab}`);
  }
  await page.locator('[data-profile-tab="overview"]').click();
  await side.waitFor({state:"hidden"});
  await page.locator('[data-profile-tab="history"]').click();
  await panel.locator('[data-timeline-source="scrobble"]').click();
  await panel.locator(".cw-hist-route").first().waitFor();
  await panel.locator("[data-profile-poster-key]").first().click();
  await side.getByText("Scrobble route", {exact:true}).waitFor();
  await snapshot(page, "tab-scrobble");
});

test("recent activity follows the tab and is asked for once per tab", async t => {
  const {page, panel, side, state, count} = await fixture(t);
  const asked = () => state.queries.filter(query => query.path === "/api/events/feed" && query.params.feature).map(query => query.params.feature);
  await side.getByText("History sync").first().waitFor();
  assert.equal(await side.getByText("History sync").count(), 3);
  for (const [tab, text] of [["ratings", "Ratings sync"], ["watchlist", "Watchlist sync"], ["playback", "Progress sync"]]) {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    await side.getByText(text).first().waitFor();
    assert.equal(await side.getByText("History sync").count(), 0);
  }
  await page.locator('[data-profile-tab="collection"]').click();
  await page.locator("#profile-panel-collection .cw-collection-card").first().waitFor();
  await page.waitForTimeout(200);
  assert.equal(await side.getByText("Recent activity").count(), 0);
  await page.locator('[data-profile-tab="history"]').click();
  await panel.locator('[data-timeline-source="scrobble"]').click();
  await panel.locator(".cw-hist-route").first().waitFor();
  await page.locator('[data-profile-tab="ratings"]').click();
  await side.getByText("Ratings sync").first().waitFor();
  assert.deepEqual(asked(), ["history", "ratings", "watchlist", "progress", "collection", "scrobble"]);
  const before = count("/api/events/feed");
  await page.locator("#profile-hub-refresh").click();
  await page.waitForTimeout(400);
  assert.equal(count("/api/events/feed"), before + 1);
  assert.equal(asked().at(-1), "ratings");
});

test("the hero follows the selected title and goes back to the last watched one", async t => {
  const {page, panel, side, state} = await fixture(t);
  const hero = page.locator("#profile-hero-media strong");
  const art = page.locator("#profile-hero-art");
  const idle = await hero.textContent();
  await card(panel, 1).click();
  await page.waitForFunction(() => document.querySelector("#profile-hero-media strong").textContent === "You Can See Everything");
  assert.match(await art.getAttribute("data-url"), /\/art\/tmdb\/movie\/1\?/);
  assert.match(await page.locator("#profile-hero-media").textContent(), /113 min/);
  const before = state.queries.length;
  for (const index of [2, 3, 4, 5, 6]) await card(panel, index).click();
  await card(panel, 0).click();
  await page.waitForFunction(() => document.querySelector("#profile-hero-media strong").textContent === "South Park");
  assert.match(await page.locator("#profile-hero-summary").textContent(), /S29E06/);
  assert.match(await art.getAttribute("data-url"), /\/art\/tmdb\/tv\/2190\?/);
  assert.ok(state.queries.length - before < 12);
  await page.locator('[data-profile-tab="ratings"]').click();
  await page.waitForFunction(text => document.querySelector("#profile-hero-media strong").textContent === text, idle);
  await page.locator('[data-profile-tab="history"]').click();
  await page.waitForFunction(() => document.querySelector("#profile-hero-media strong").textContent === "South Park");
  await side.getByRole("button", {name:"Back to accounts"}).click();
  await page.waitForFunction(text => document.querySelector("#profile-hero-media strong").textContent === text, idle);
  await card(panel, 1).click();
  await page.waitForFunction(() => document.querySelector("#profile-hero-media strong").textContent === "You Can See Everything");
  await panel.locator("[data-hub-side-toggle]").click();
  await page.waitForFunction(text => document.querySelector("#profile-hero-media strong").textContent === text, idle);
  await panel.locator('[data-timeline-source="scrobble"]').click();
  await panel.locator(".cw-hist-route").first().waitFor();
  assert.equal(await page.getByText("caught live", {exact:false}).count(), 0);
});

test("every tab has the same small card menu and each choice opens Quick add on the right step", async t => {
  const {page, count} = await fixture(t);
  const menu = page.locator(".cw-card-action-menu:popover-open");
  const open = async (tab, index) => {
    await page.locator(`#profile-panel-${tab} article`).nth(index).locator("button.cw-card-actions").click();
    await menu.waitFor();
    return (await menu.getByRole("menuitem").allInnerTexts()).map(text => text.split("\n").at(-1).trim());
  };
  const choose = async (tab, index, name) => {
    await open(tab, index);
    await menu.getByRole("menuitem", {name, exact:true}).click();
    return lastCall(page);
  };
  const expected = {
    history:["View media details", "Log a rewatch", "Rate", "Add to watchlist", "Add to missing accounts", "Where does this come from?", "Fix match", "Mark missing as reviewed", "Remove watches"],
    ratings:["View media details", "Rate", "Add watch", "Add to watchlist", "Add to missing accounts", "Fix match", "Mark missing as reviewed", "Remove rating"],
    watchlist:["View media details", "Add watch", "Rate", "Add to missing accounts", "Where does this come from?", "Fix match", "Mark missing as reviewed", "Remove from watchlist"],
    collection:["View media details", "Add watch", "Rate", "Add to watchlist", "Add to my shelf", "Add to other accounts", "Where does this come from?", "Fix match", "Remove from collection"],
  };
  for (const [tab, labels] of Object.entries(expected)) {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    await page.locator(`#profile-panel-${tab} article`).first().waitFor();
    const before = count("/api/profile/title");
    assert.deepEqual(await open(tab, 1), labels, tab);
    await snapshot(page, `menu-${tab}`);
    await page.keyboard.press("Escape");
    assert.equal(count("/api/profile/title"), before);
  }
  await page.locator('[data-profile-tab="history"]').click();
  await open("history", 1);
  const reviewed = menu.getByRole("menuitem", {name:"Mark missing on Plex as reviewed", exact:true});
  assert.equal(await reviewed.locator(".cw-card-action-logos img").count(), 1);
  assert.equal(await reviewed.locator(".cw-card-action-logos img").getAttribute("title"), "Plex");
  await page.keyboard.press("Escape");
  const movie = {item:"You Can See Everything", mode:"manage"};
  assert.deepEqual(await choose("history", 1, "Log a rewatch"), {quick:"history", action:"history", ...movie, direct:true, itemAccounts:[ref("TRAKT"), ref("SIMKL")]});
  assert.deepEqual(await choose("history", 1, "Rate"), {quick:"rating", action:"rating", ...movie, mode:"rate", itemAccounts:[ref("TRAKT"), ref("SIMKL")]});
  assert.deepEqual(await choose("history", 1, "Add to missing accounts"), {quick:"history", action:"history", ...movie, direct:true, accounts:PLEX, sameEpoch:now - 86400});
  assert.deepEqual(await choose("history", 1, "Remove watches"), {quick:"history", action:"history", ...movie, mode:"remove", removeKind:"history"});
  const episode = {item:"South Park", season:29, episode:6};
  assert.deepEqual(await choose("history", 0, "Log a rewatch"), {quick:"history", action:"history", mode:"manage", ...episode, direct:true, itemAccounts:[ref("TRAKT")]});
  assert.deepEqual(await choose("history", 0, "Manage watches"), {quick:"history", action:"history", mode:"manage", item:"South Park", direct:true, start:"details", itemAccounts:[ref("TRAKT")]});
  assert.deepEqual(await choose("history", 0, "Remove watches"), {quick:"history", action:"history", ...episode, mode:"remove", removeKind:"history"});
  assert.deepEqual(await choose("history", 0, "Add to watchlist"), {quick:"watchlist", action:"watchlist", item:"South Park", mode:"manage", direct:true, itemAccounts:[ref("TRAKT")]});
  await page.locator('[data-profile-tab="watchlist"]').click();
  assert.deepEqual(await choose("watchlist", 1, "Remove from watchlist"), {quick:"history", action:"history", ...movie, mode:"remove", removeKind:"watchlist"});
  await page.locator('#profile-panel-watchlist article').nth(1).locator("[data-ia-chip]").first().click();
  assert.deepEqual(await lastCall(page), {menu:"watchlist", focus:ref("TRAKT")});
  await page.evaluate(() => { document.documentElement.dataset.cwRole = "user"; document.documentElement.dataset.cwPermWrite = "off"; });
  assert.deepEqual(await open("watchlist", 1), ["View media details"]);
});

test("the Hub reopens on the last tab, a direct link wins and overview stays possible", async t => {
  const {page, state} = await fixture(t);
  const view = () => page.evaluate(() => document.body.dataset.profileView);
  const visit = async path => {
    await page.goto("about:blank");
    await page.goto(`https://hub-side.test${path}`);
    await page.waitForFunction(() => !!document.body.dataset.profileView);
    return view();
  };
  const tab = async name => {
    await page.locator(`[data-profile-tab="${name}"]`).click();
    await page.waitForFunction(name => document.body.dataset.profileView === name, name);
  };
  for (const name of ["ratings", "collection", "history", "playback", "watchlist"]) {
    await tab(name);
    assert.equal(await visit("/hub"), name);
    assert.ok(new URL(page.url()).hash.startsWith(`#${name}`));
    assert.equal(await page.locator(".cw-profile-tabs .active").getAttribute("data-profile-tab"), name);
  }
  assert.equal(await visit("/hub#ratings"), "ratings");
  assert.equal(await visit("/hub#history/scrobble"), "history");
  assert.equal(await page.locator("#profile-panel-history").getAttribute("data-source"), "scrobble");
  assert.equal(await visit("/hub"), "history");
  await tab("overview");
  assert.equal(await visit("/hub"), "overview");
  await page.evaluate(() => Object.keys(localStorage).filter(key => key.startsWith("cw.hub.tab.")).forEach(key => localStorage.setItem(key, "gone\"tab")));
  assert.equal(await visit("/hub"), "overview");
  assert.ok(state.queries.length > 0);
});

test("a link with a title fills in the search, clears hiding filters and selects a single match", async t => {
  const {page, state, side} = await fixture(t);
  const visit = async path => {
    await page.goto("about:blank");
    await page.goto(`https://hub-side.test${path}`);
    await page.waitForFunction(() => !!document.body.dataset.profileView);
  };
  await page.evaluate(() => localStorage.setItem("cw.profile.history", JSON.stringify({source:"scrobble", type:"show"})));
  state.queries.length = 0;
  await visit("/hub#history/synced?q=Arrival&tracker=work");
  const panel = page.locator("#profile-panel-history");
  await panel.locator(".cw-hist-card.is-side-selected").waitFor();
  assert.equal(new URL(page.url()).hash, "#history/synced");
  assert.equal(await page.evaluate(() => localStorage.getItem("cw.hub.tracker-instance")), "work");
  assert.equal(await page.locator("#profile-history-search").inputValue(), "Arrival");
  const asked = state.queries.filter(query => query.path === "/api/profile/history");
  assert.deepEqual(asked.map(query => [query.params.source, query.params.search, query.params.type]), [["synced", "Arrival", "all"]]);
  assert.equal(await panel.locator(".cw-hist-card").count(), 1);
  assert.match(await side.textContent(), /Arrival/);
  const saved = () => page.evaluate(() => JSON.parse(localStorage.getItem("cw.profile.history")));
  assert.deepEqual([(await saved()).source, (await saved()).type], ["scrobble", "show"]);
  await panel.locator('[data-timeline-type="movie"]').evaluate(node => node.click());
  await page.waitForFunction(() => JSON.parse(localStorage.getItem("cw.profile.history")).type === "movie");
  assert.equal((await saved()).source, "scrobble");
  await page.evaluate(() => localStorage.setItem("cw.profile.history", JSON.stringify({source:"scrobble", type:"show"})));
  state.queries.length = 0;
  await visit("/hub#history/synced?q=South%20Park&type=show");
  await panel.locator(".cw-hist-card.is-side-selected").waitFor();
  assert.equal(new URL(page.url()).hash, "#history/synced");
  assert.deepEqual(state.queries.filter(query => query.path === "/api/profile/history").map(query => [query.params.search, query.params.type]), [["South Park", "show"]]);
  state.queries.length = 0;
  await visit("/hub#history/synced?q=Arrival&type=nonsense");
  await panel.locator(".cw-hist-card.is-side-selected").waitFor();
  assert.deepEqual(state.queries.filter(query => query.path === "/api/profile/history").map(query => query.params.type), ["all"]);
  await visit("/hub#collection?q=a");
  const collection = page.locator("#profile-panel-collection");
  await collection.locator("article[data-collection-key]").first().waitFor();
  assert.equal(await page.locator("#profile-collection-search").inputValue(), "a");
  assert.ok(await collection.locator("article[data-collection-key]").count() > 1);
  assert.equal(await collection.locator(".is-side-selected").count(), 0);
  await visit("/hub#playback?q=heat");
  const playback = page.locator("#profile-panel-playback");
  await playback.locator("article[data-playback-key].is-side-selected").waitFor();
  assert.equal(await page.locator("#profile-playback-search").inputValue(), "heat");
});

test("the accounts show counts without bars and Progress only lists accounts with resume points", async t => {
  const {page, side, request, last} = await fixture(t);
  const rows = async () => (await side.locator(".cw-side-account").allInnerTexts()).map(text => text.split("\n").map(part => part.trim()).filter(Boolean));
  await side.getByText("Accounts", {exact:true}).waitFor();
  assert.equal(await side.locator(".cw-side-account .cw-side-track").count(), 0);
  assert.deepEqual(await side.locator('.cw-side-attention [data-side-filter="missing"] .cw-side-card-name').allInnerTexts(), ["Missing on Plex", "Missing on SIMKL"]);
  assert.deepEqual((await rows()).map(row => row.slice(0, 2)), [["Plex", "1,200"], ["SIMKL", "1,702"], ["Trakt", "1,766"]]);
  await page.locator('[data-profile-tab="playback"]').click();
  await side.getByText("Almost done").waitFor();
  const expected = [["Plex", "4"], ["Trakt", "2"]];
  assert.deepEqual(await rows(), expected);
  const filtered = request("/api/playback_progress/items");
  await side.getByRole("button", {name:/^Plex/}).click();
  await filtered;
  assert.equal(last("/api/playback_progress/items").provider, "PLEX");
  await side.locator('[data-side-filter="provider"][aria-pressed="true"]').waitFor();
  assert.deepEqual(await rows(), expected);
});

test("where it comes from opens per account, only for accounts that something feeds", async t => {
  const {page, panel, side, state, count} = await fixture(t);
  const dialog = page.locator("#profile-origin-dialog");
  const menu = page.locator(".cw-card-action-menu:popover-open");
  await card(panel, 1).click();
  await side.getByText("2 plays", {exact:false}).waitFor();
  await side.locator('[data-side-act="origin"]').click();
  await dialog.getByText("You Can See Everything").waitFor();
  assert.equal(await page.locator("#profile-origin-sub").innerText(), "SIMKL");
  assert.deepEqual(state.origins.at(-1), {provider:"SIMKL", instance:"default", feature:"history", original:{type:"movie", title:"You Can See Everything", ids:{tmdb:"1"}, year:2014}});
  await snapshot(page, "origin");
  await page.keyboard.press("Escape");
  await dialog.waitFor({state:"hidden"});
  await page.locator('[data-profile-tab="watchlist"]').click();
  await page.locator("#profile-panel-watchlist .cw-hist-card").nth(1).locator("[data-profile-poster-key]").click();
  await side.locator('[data-side-act="origin"]').click();
  await menu.waitFor();
  assert.deepEqual((await menu.getByRole("menuitem").allInnerTexts()).map(text => text.split("\n").at(-1).trim()).sort(), ["SIMKL", "Trakt"]);
  await menu.getByRole("menuitem", {name:"Trakt"}).click();
  await dialog.waitFor();
  assert.deepEqual([state.origins.at(-1).provider, state.origins.at(-1).feature], ["TRAKT", "watchlist"]);
  await page.keyboard.press("Escape");
  await page.locator('[data-profile-tab="ratings"]').click();
  await page.locator("#profile-panel-ratings .cw-hist-card").nth(1).locator("[data-profile-poster-key]").click();
  await side.locator('[data-side-act="rate"]').first().waitFor();
  assert.equal(await side.locator('[data-side-act="origin"]').count(), 0);
  assert.equal(count("/api/editor/origin/accounts"), 1);
  await page.reload();
  await page.locator("#profile-panel-ratings .cw-hist-card").first().waitFor();
  assert.equal(count("/api/editor/origin/accounts"), 1);
});

test("selecting all collection titles keeps the active tracker filters", async t => {
  const {page, state} = await fixture(t);
  await page.evaluate(() => localStorage.setItem("cw.profile.collection", JSON.stringify({trackerStatus:"watching", trackerTag:"family"})));
  await page.reload();
  await page.locator('[data-profile-tab="collection"]').click();
  await page.locator("#profile-panel-collection .cw-collection-card").first().waitFor();
  await page.locator("#profile-panel-collection .cw-hub-select-all").evaluate(button => button.click());
  const picked = () => state.queries.filter(query => query.path === "/api/profile/collection" && query.params.include_keys);
  for (let tries = 0; tries < 60 && !picked().length; tries++) await page.waitForTimeout(50);
  const [sent, ...rest] = picked();
  assert.equal(rest.length, 0);
  assert.equal(sent.params.tracker_status, "watching");
  assert.equal(sent.params.tracker_tag, "family");
});
