/* tests/watchlist-downloads.browser.mjs */
/* CrossWatch - Radarr and Sonarr labels, filter and bulk download on the Hub Watchlist */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import {describe, test} from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {execFileSync} from "node:child_process";
import {chromium} from "playwright";

const template = execFileSync("python", ["-c", "import ui_frontend; print(ui_frontend.get_hub_html({'is_admin':True,'username':'preview'}))"], {encoding:"utf8", maxBuffer:4*1024*1024});
const title = (key, type, name, ids, download) => ({key, type, title:name, year:2020, ids, sort_epoch:1790000000, present:[{provider:"TRAKT", instance:"default"}], missing:[], ...(download ? {download} : {})});
const ROWS = [
  title("m1", "movie", "Have Movie", {tmdb:1}, "available"),
  title("m2", "movie", "Soon Movie", {tmdb:2}, "waiting"),
  title("m3", "movie", "New Movie", {tmdb:3}),
  title("m4", "movie", "Anime Movie", {tmdb:4, mal:44}),
  title("s1", "tv", "Part Show", {tmdb:5, tvdb:55}, "partly_available"),
  title("s2", "tv", "New Show", {tmdb:6, tvdb:66}),
  title("a1", "anime", "Unknown Anime", {tmdb:7, mal:77}),
];
const RADARR = {kind:"radarr", instance:"default", label:"Radarr", uses:["standard"], setup_needed:false, media_type:"movie"};
const SONARR = {kind:"sonarr", instance:"default", label:"Sonarr", uses:["standard"], setup_needed:false, media_type:"show"};

async function open(t, {theme = "flat-dark", width = 1440, servers = [RADARR, SONARR], write = true, library = null, job = null, rows = ROWS} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:1000}, reducedMotion:"reduce", timezoneId:"UTC"});
  page.setDefaultTimeout(8000);
  const errors = [], calls = [], lists = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const state = {rows, library:library || (() => servers.map(row => ({server:`${row.kind.toUpperCase()}:${row.instance}`, label:row.label, checked_at:100, refreshing:false, error:""}))), job, version:1};
  const html = await page.evaluate(({source, theme, write}) => {
    const doc = new DOMParser().parseFromString(source, "text/html");
    doc.querySelectorAll("script").forEach(node => node.remove());
    if (theme !== "original") doc.documentElement.dataset.cwTheme = theme;
    else doc.documentElement.removeAttribute("data-cw-theme");
    doc.documentElement.className = theme === "original" ? "cw-theme-original" : `cw-theme-${theme === "flat-light" ? "light" : "dark"}`;
    doc.querySelector(theme === "original" ? "#cw-theme-flat-css" : "#cw-theme-original-css")?.remove();
    if (!write) Object.assign(doc.documentElement.dataset, {cwRole:"user", cwPermWrite:"off"});
    const boot = doc.createElement("script");
    boot.textContent = `window.CW={AuthState:{read:()=>({isAdmin:${write},permissions:{write:${write}}})},ProfileMediaModal:{canOpen:()=>true,open:()=>{}}};`;
    doc.body.append(boot);
    for (const path of ["helpers/view-cache", "helpers/card-actions", "helpers/selection-bar", "helpers/profile-datetime", "helpers/month-bar", "helpers/icon-select", "js/item-actions", "js/hub-side", "js/profile-page"]) {
      const script = doc.createElement("script");
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return "<!doctype html>" + doc.documentElement.outerHTML;
  }, {source:template, theme, write});
  await page.route("https://watchlist-dl.test/**", async route => {
    const url = new URL(route.request().url()), method = route.request().method();
    if (url.pathname.startsWith("/assets/")) {
      try { return await route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : url.pathname.endsWith(".svg") ? "image/svg+xml" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/art/")) return route.fulfill({contentType:"image/svg+xml", body:'<svg xmlns="http://www.w3.org/2000/svg" width="780" height="440"/>'});
    if (!url.pathname.startsWith("/api/")) return route.fulfill({contentType:"text/html", body:html});
    let json = {ok:true};
    if (/\/api\/(requests|editor\/jobs)/.test(url.pathname)) calls.push({call:`${method} ${url.pathname}${url.search}`, body:method === "POST" ? route.request().postDataJSON() : null});
    if (url.pathname === "/api/profile") json.user = {is_admin:write, username:"preview", permissions:{write, watchlist:true}, preferences:{}, sessions:[]};
    if (url.pathname === "/api/requests/servers") json = {ok:true, media_types:[...new Set(servers.map(row => row.media_type))], servers};
    if (url.pathname.startsWith("/api/requests/library")) json = {ok:true, servers:state.library()};
    if (url.pathname === "/api/requests/bulk") json = {ok:true, job:state.job("start")};
    if (url.pathname.startsWith("/api/editor/jobs/")) json = {ok:true, job:state.job(url.pathname.endsWith("/stop") ? "stop" : url.search)};
    if (url.pathname === "/api/profile/watchlist") {
      lists.push(url.search);
      const items = url.searchParams.get("download") === "missing" ? state.rows.filter(row => !row.download && row.type !== "anime") : state.rows;
      json = {ok:true, items, total:items.length, page:1, page_size:48, counts:{all:items.length, movie:4, show:2, anime:1}, stats:{plays:items.length, endpoints:1, full:items.length, partial:0}, providers:[{provider:"TRAKT", count:7}], endpoints:[{provider:"TRAKT", instance:"default", count:7, missing:0}], months:[], version:`v${state.version}`,
        ...(url.searchParams.get("include_keys") ? {selection:items} : {_view:{ready:true, refreshing:false, version:`v${state.version}${url.search}`}})};
    }
    return route.fulfill({json});
  });
  await page.goto("https://watchlist-dl.test/hub#watchlist");
  await page.locator("#profile-panel-watchlist .cw-tl-card").first().waitFor();
  await page.waitForLoadState("networkidle");
  const label = name => page.locator("#profile-panel-watchlist article", {hasText:name}).locator(".cw-dl-label");
  const filter = value => page.locator("#profile-watchlist-coverage").selectOption(value, {force:true});
  const selectAll = async () => {
    for (const box of await page.locator("#profile-panel-watchlist [data-timeline-select-item]").all()) await box.check({force:true});
  };
  return {page, state, calls, lists, label, filter, selectAll, bulk:page.locator("#profile-watchlist-bulk [data-timeline-download]"), dialog:page.locator("#cw-bulk-download-dialog")};
}

const sent = calls => calls.find(row => row.call === "POST /api/requests/bulk").body;
const jobs = (steps) => {
  const seen = [];
  const run = kind => { seen.push(kind); return {id:"job1", op:"download", state:"running", status:0, accounts:[], ...steps(kind, seen)}; };
  return Object.assign(run, {seen});
};

describe("Watchlist downloads", {concurrency:2}, () => {
for (const theme of ["original", "flat-dark", "flat-light"]) for (const width of [390, 1440]) {
  test(`${theme} ${width}: labels stay inside the card and the window fits`, async t => {
    const {page, label, selectAll, bulk, dialog} = await open(t, {theme, width});
    assert.match(await label("Have Movie").getAttribute("title"), /^Radarr: Downloaded$/);
    assert.match(await label("Part Show").getAttribute("title"), /^Sonarr: Partly downloaded$/);
    assert.equal(await label("New Movie").count(), 0);
    const inside = await page.locator("#profile-panel-watchlist .cw-hist-card").evaluateAll(cards => cards.every(card => {
      const own = card.getBoundingClientRect(), mark = card.querySelector(".cw-dl-label")?.getBoundingClientRect();
      return !mark || mark.right <= own.right && mark.left >= own.left && mark.width > 0;
    }));
    assert.equal(inside, true);
    const heights = await page.locator("#profile-panel-watchlist .cw-hist-card").evaluateAll(cards => new Set(cards.map(card => Math.round(card.querySelector(".cw-hist-info").getBoundingClientRect().height))).size);
    assert.equal(heights, 1);
    await selectAll();
    await bulk.click();
    await dialog.locator("[data-dl-start]:not(:disabled)").waitFor();
    const box = await dialog.boundingBox();
    assert.ok(box.x >= 0 && box.x + box.width <= width + 1);
    assert.equal(await dialog.evaluate(node => node.scrollWidth <= node.clientWidth), true);
  });
}

test("filter shows what is on neither server and can be cleared", async t => {
  const {page, lists, filter} = await open(t);
  assert.equal(await page.locator('#profile-watchlist-coverage option[value="download:missing"]').innerText(), "Not on Radarr or Sonarr");
  await filter("download:missing");
  await page.waitForFunction(() => document.querySelectorAll("#profile-panel-watchlist article[data-timeline-key]").length === 3);
  assert.ok(lists.some(query => query.includes("download=missing")));
  await filter("all");
  await page.waitForFunction(() => document.querySelectorAll("#profile-panel-watchlist article[data-timeline-key]").length === 7);
});

test("without a server nothing changes and nothing extra is asked", async t => {
  const {page, calls, selectAll, bulk} = await open(t, {servers:[], rows:ROWS.map(({download, ...row}) => row)});
  assert.deepEqual(calls.map(row => row.call), ["GET /api/requests/servers"]);
  assert.equal(await page.locator('#profile-watchlist-coverage option[value="download:missing"]').count(), 0);
  await selectAll();
  assert.equal(await bulk.isVisible(), false);
  assert.equal(await page.locator(".cw-dl-label").count(), 0);
});

test("read-only users see labels but cannot send or force a read", async t => {
  const {page, calls, label} = await open(t, {write:false, servers:[RADARR]});
  assert.equal(await label("Have Movie").count(), 1);
  assert.equal(await page.locator("#profile-panel-watchlist [data-timeline-select-item]").count(), 0);
  assert.equal(await page.locator('#profile-watchlist-coverage option[value="download:missing"]').innerText(), "Not on Radarr");
  await page.locator("#profile-hub-refresh").click();
  await page.waitForTimeout(400);
  assert.equal(calls.some(row => row.call.startsWith("POST")), false);
});

test("a first read fills the labels in and then stops asking", async t => {
  let reads = 0;
  const library = () => [{server:"RADARR:default", label:"Radarr", checked_at:reads++ ? 200 : 0, refreshing:reads < 2, error:""}];
  const {page, state, calls, label} = await open(t, {servers:[RADARR], library, rows:ROWS.map(({download, ...row}) => row)});
  state.rows = ROWS;
  state.version = 2;
  await label("Have Movie").waitFor();
  const before = calls.length;
  await page.waitForTimeout(2500);
  assert.equal(calls.length, before);
});

test("an unreachable server is named and the empty filter does not claim everything is there", async t => {
  const library = () => [{server:"RADARR:default", label:"Radarr", checked_at:0, refreshing:false, error:"unreachable"}];
  const {page, state, filter} = await open(t, {servers:[RADARR], library});
  await page.locator(".cw-side-attention", {hasText:"Radarr could not be read"}).waitFor();
  state.rows = [ROWS[0]];
  await filter("download:missing");
  await page.locator("#profile-watchlist-list", {hasText:"Radarr could not be read, so"}).waitFor();
});

test("titles go to the right servers and problems are listed", async t => {
  const job = jobs((kind, seen) => seen.length < 3 ? {accounts:[{provider:"RADARR", instance:"default", state:"running", done:1, total:3}, {provider:"SONARR", instance:"default", state:"waiting", done:0, total:0}]}
    : {state:"done", status:200, result:{ok:false, results:[{provider:"RADARR", instance:"default", ok:false, added:2, already:1, failed:1, left:0, reason:"", problems:[{title:"New <b>Movie", year:2020, reason:"rejected"}]}, {provider:"SONARR", instance:"default", ok:false, added:0, already:0, failed:1, left:1, reason:"unreachable", problems:[{title:"Part Show", year:2020, reason:"unreachable"}]}]}});
  const {page, calls, selectAll, bulk, dialog, lists} = await open(t, {job});
  await selectAll();
  await bulk.click();
  await dialog.getByText("Download 6 titles").first().waitFor();
  assert.match(await dialog.innerText(), /1 title is skipped/);
  await dialog.locator("[data-dl-start]").click();
  await dialog.getByText("1 of 3 sent").waitFor();
  await dialog.getByText("Download finished").waitFor();
  const body = sent(calls);
  assert.deepEqual(body.groups.map(group => [group.servers, group.titles.map(row => row.tmdb)]), [[["RADARR:default"], [1, 2, 3, 4]], [["SONARR:default"], [5, 6]]]);
  assert.deepEqual([body.background.op, body.background.count, body.background.accounts.length], ["download", 6, 2]);
  const text = await dialog.innerText();
  assert.match(text, /2 added, 1 already there, 1 failed/);
  assert.match(text, /New <b>Movie \(2020\)/);
  assert.match(text, /1 failed, 1 not sent/);
  assert.equal((text.match(/Sonarr could not be reached/g) || []).length, 1);
  await dialog.locator(".primary[data-dl-close]").click();
  assert.equal(await page.locator("#profile-watchlist-bulk").isVisible(), false);
  assert.ok(lists.length >= 2);
});

test("anime goes to its own servers and a server without settings cannot be picked", async t => {
  const servers = [{...RADARR, setup_needed:true}, {...RADARR, instance:"RADARR-P01", label:"Radarr anime", uses:["anime"]}, SONARR];
  const {selectAll, bulk, dialog} = await open(t, {servers});
  await selectAll();
  await bulk.click();
  await dialog.locator("[data-dl-server]").first().waitFor();
  assert.equal(await dialog.locator('[data-dl-group="movie"][data-dl-server="RADARR:default"]').isDisabled(), true);
  assert.equal(await dialog.locator('[data-dl-group="anime_movie"][data-dl-server="RADARR:RADARR-P01"]').getAttribute("aria-pressed"), "true");
  for (let left = await dialog.locator('[data-dl-server][aria-pressed="true"]').count(); left; left--) await dialog.locator('[data-dl-server][aria-pressed="true"]').first().click();
  assert.equal(await dialog.locator("[data-dl-start]").isDisabled(), true);
});

test("a running download can be left, found back and stopped", async t => {
  let stopped = false;
  const job = jobs(kind => {
    if (kind === "stop") stopped = true;
    return stopped && kind !== "stop" ? {state:"done", status:200, result:{ok:false, results:[{provider:"RADARR", instance:"default", ok:false, added:1, already:0, failed:0, left:3, reason:"stopped", problems:[]}]}}
      : {accounts:[{provider:"RADARR", instance:"default", state:"running", done:1, total:4}]};
  });
  const {page, calls, selectAll, bulk, dialog} = await open(t, {servers:[RADARR], job});
  await selectAll();
  await bulk.click();
  await dialog.getByText("Sonarr is not connected").waitFor();
  await dialog.locator("[data-dl-start]").click();
  await dialog.getByText("1 of 4 sent").waitFor();
  await dialog.locator(".cw-tool-close").click();
  await page.waitForTimeout(900);
  assert.ok(calls.some(row => row.call.endsWith("?away=1")));
  const quiet = calls.length;
  await page.waitForTimeout(1000);
  assert.equal(calls.length, quiet);
  await bulk.click();
  await dialog.locator("[data-dl-stop]").click();
  await dialog.getByText("1 added, 3 not sent").waitFor();
  assert.match(await dialog.innerText(), /Stopped\./);
  assert.equal(calls.filter(row => row.call === "POST /api/requests/bulk").length, 1);
});
});
