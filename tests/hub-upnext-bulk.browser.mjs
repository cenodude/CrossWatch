/* tests/hub-upnext-bulk.browser.mjs */
/* CrossWatch - Up next multi-select, bulk status and last watched filter */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import {describe, test} from "node:test";
import assert from "node:assert/strict";
import {readFile, mkdir} from "node:fs/promises";
import {execFileSync} from "node:child_process";
import {chromium} from "playwright";

const template = execFileSync("python", ["-c", "import ui_frontend; print(ui_frontend.get_hub_html({'is_admin':True,'username':'preview'}))"], {encoding:"utf8", maxBuffer:4*1024*1024});
const DAY = 86400000, NOW = Date.parse("2026-11-22T12:00:00Z");
const ago = days => new Date(NOW - days * DAY).toISOString();
const show = (id, title, days, status = "", extra = {}) => ({key:`tmdb:${id}:1:2`, type:"episode", title, year:2015, season:1, episode:2, episode_title:"Next one", air_date:"2015-01-08",
  date:days == null ? null : ago(days), show_ids:{tmdb:String(id)}, art:{kind:"tv", tmdb:String(id)}, accounts:[{provider:"TRAKT", instance:"default"}],
  series:{aired:10, watched:1, left:9, minutes_left:400, runtime:45, status:"ended", new_seasons:[], seasons:[]}, cw_note:{key:`show:tmdb:${id}`, title, year:2015, status}, ...extra});

async function open(t, {theme = "flat-dark", width = 1440, tracker = true, fail = false, stale = false, gate = null} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:1000}, reducedMotion:"reduce", timezoneId:"UTC"});
  page.setDefaultTimeout(8000);
  await page.clock.install({time:new Date(NOW)});
  const errors = [], posts = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  let outdated = null;
  let rows = [show(1, "Going Show", 5), show(2, "Stalled Recent", 200), show(3, "Stalled Year", 400), show(4, "Stalled Old", 900), show(5, "Held Show", 800, "on_hold"), show(6, "Undated Show", null)];
  const html = await page.evaluate(({source, theme}) => {
    const doc = new DOMParser().parseFromString(source, "text/html");
    doc.querySelectorAll("script").forEach(node => node.remove());
    if (theme !== "original") doc.documentElement.dataset.cwTheme = theme;
    else doc.documentElement.removeAttribute("data-cw-theme");
    doc.documentElement.className = theme === "original" ? "cw-theme-original" : `cw-theme-${theme === "flat-light" ? "light" : "dark"}`;
    doc.querySelector(theme === "original" ? "#cw-theme-flat-css" : "#cw-theme-original-css")?.remove();
    const boot = doc.createElement("script");
    boot.textContent = "window.opened=0;window.CW={AuthState:{read:()=>({isAdmin:true,permissions:{write:true}})},ProfileMediaModal:{canOpen:()=>true,open:()=>window.opened++}};";
    doc.body.append(boot);
    for (const path of ["helpers/view-cache", "helpers/card-actions", "helpers/airing-card", "helpers/selection-bar", "helpers/profile-datetime", "helpers/month-bar", "helpers/icon-select", "js/profile-page"]) {
      const script = doc.createElement("script");
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return "<!doctype html>" + doc.documentElement.outerHTML;
  }, {source:template, theme});
  await page.route("https://hub-upnext.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      try { return await route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : url.pathname.endsWith(".svg") ? "image/svg+xml" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/art/")) return route.fulfill({contentType:"image/svg+xml", body:'<svg xmlns="http://www.w3.org/2000/svg" width="780" height="440"><rect width="780" height="440" fill="#294353"/></svg>'});
    if (url.pathname.startsWith("/api/")) {
      let json = {ok:true};
      if (url.pathname === "/api/profile") json.user = {is_admin:true, username:"preview", permissions:{write:true}, preferences:{}, sessions:[]};
      if (url.pathname === "/api/profile/airing") json = {ok:true, metadata_available:true, airing:[], returning:[], seasons:{}, next:outdated || rows, ...(tracker ? {cw_tracker:{instance:"default", instances:[]}} : {}), _view:{ready:true, refreshing:!!outdated, retry_after:2, version:outdated ? "old" : `v${posts.length}`}};
      if (url.pathname === "/api/profile/tracker-status") {
        const body = route.request().postDataJSON();
        posts.push(body);
        if (fail) return route.fulfill({status:409, json:{ok:false, error:"changed_since"}});
        if (gate) await gate;
        if (stale) outdated = structuredClone(rows);
        const ids = new Set(body.items.map(item => item.ids.tmdb));
        rows = rows.map(row => ids.has(row.show_ids.tmdb) ? {...row, cw_note:{...row.cw_note, status:body.status}} : row).filter(row => !["dropped", "completed"].includes(row.cw_note.status));
        json = {ok:true, count:ids.size};
      }
      return route.fulfill({json});
    }
    return route.fulfill({contentType:"text/html", body:html});
  });
  await page.goto("https://hub-upnext.test/hub#upnext");
  await page.locator('#profile-upnext-list article[data-upnext-key="4"]').waitFor();
  return {page, posts, settle:() => { outdated = null; }, bar:page.locator("#profile-upnext-bulk"), group:name => page.locator(`[data-upnext-section="${name}"]`)};
}

describe("Hub Up next selection", {concurrency:3}, () => {
for (const theme of ["original", "flat-dark", "flat-light"]) for (const width of [390, 1440]) {
  test(`${theme} ${width}: Up next selects a group and sets one status for all`, async t => {
    const {page, posts, bar, group} = await open(t, {theme, width});
    assert.equal(await bar.isVisible(), false);
    const pick = group("stalled").locator("[data-upnext-select-group]");
    await pick.click();
    assert.equal(await bar.locator("strong").textContent(), "3");
    assert.equal(await pick.textContent(), "Select none");
    assert.equal(await group("stalled").locator("article.is-selected").count(), 3);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), true);
    await mkdir(".tmp/hub-upnext", {recursive:true});
    await page.screenshot({path:`.tmp/hub-upnext/${theme}-${width}.png`, fullPage:true});
    await bar.locator("[data-hub-bulk-status]").click();
    await page.getByRole("menuitem", {name:"Completed", exact:true}).click();
    await group("stalled").waitFor({state:"detached"});
    assert.equal(await bar.isVisible(), false);
    assert.equal(posts.length, 1);
    assert.equal(posts[0].status, "completed");
    assert.deepEqual(posts[0].items.map(item => [item.type, item.ids.tmdb, item.title, item.year]), [["show", "2", "Stalled Recent", 2015], ["show", "3", "Stalled Year", 2015], ["show", "4", "Stalled Old", 2015]]);
  });
}

test("Last watched filter limits the list and Select all results", async t => {
  const {page, bar} = await open(t);
  await page.locator("#profile-upnext-age").evaluate(node => { node.value = "365"; node.dispatchEvent(new Event("change", {bubbles:true})); });
  const keys = () => page.locator("#profile-upnext-list article").evaluateAll(nodes => nodes.map(node => node.dataset.upnextKey).sort());
  assert.deepEqual(await keys(), ["3", "4", "5"]);
  await page.locator("#profile-panel-upnext .cw-hub-mobile-filter").click();
  await page.locator("#profile-panel-upnext .cw-hub-select-all").click();
  assert.equal(await bar.locator("strong").textContent(), "3");
  await bar.locator("[data-upnext-select=none]").click();
  assert.equal(await bar.isVisible(), false);
  await page.locator("#profile-upnext-age").evaluate(node => { node.value = ""; node.dispatchEvent(new Event("change", {bubbles:true})); });
  await page.locator("#profile-upnext-sort").evaluate(node => { node.value = "oldest"; node.dispatchEvent(new Event("change", {bubbles:true})); });
  assert.deepEqual(await page.locator('[data-upnext-section="stalled"] article').evaluateAll(nodes => nodes.map(node => node.dataset.upnextKey)), ["4", "3", "2"]);
});

test("Series view selects per card, card clicks extend the selection and selecting On hold opens it", async t => {
  const {page, bar, group} = await open(t);
  await page.locator('[data-upnext-view="runway"]').click();
  await page.locator('article[data-upnext-key="1"]').hover();
  await page.locator('article[data-upnext-key="1"] .cw-tl-select').click();
  assert.equal(await bar.locator("strong").textContent(), "1");
  await page.locator('article[data-upnext-key="2"] .cw-un-srow-poster').click();
  assert.equal(await bar.locator("strong").textContent(), "2");
  assert.equal(await page.evaluate(() => window.opened), 0);
  assert.equal(await group("hold").evaluate(node => node.open), false);
  await group("hold").locator("[data-upnext-select-group]").click();
  assert.equal(await group("hold").evaluate(node => node.open), true);
  assert.equal(await bar.locator("strong").textContent(), "3");
});

test("Changed shows stay away while the server still returns the old view", async t => {
  const {page, bar, group, settle} = await open(t, {stale:true});
  await group("stalled").locator("[data-upnext-select-group]").click();
  await bar.locator("[data-hub-bulk-status]").click();
  await page.getByRole("menuitem", {name:"On hold", exact:true}).click();
  await group("stalled").waitFor({state:"detached"});
  await page.waitForTimeout(500);
  assert.equal(await group("stalled").count(), 0);
  assert.equal(await group("hold").locator("article").count(), 4);
  settle();
  await page.clock.runFor(4000);
  await page.waitForTimeout(300);
  assert.equal(await group("hold").locator("article").count(), 4);
});

test("Selecting other shows during an update leaves them selected and unchanged", async t => {
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  const {page, posts, bar, group} = await open(t, {gate});
  await group("stalled").locator("[data-upnext-select-group]").click();
  await bar.locator("[data-hub-bulk-status]").click();
  await page.getByRole("menuitem", {name:"Dropped", exact:true}).click();
  await page.waitForTimeout(100);
  await group("going").locator("[data-upnext-select-group]").click();
  release();
  await group("stalled").waitFor({state:"detached"});
  assert.equal(posts[0].items.length, 3);
  assert.equal(await bar.locator("strong").textContent(), "2");
  assert.equal(await group("going").locator("article.is-selected").count(), 2);
});

test("A failed update keeps the selection", async t => {
  const {page, bar, group} = await open(t, {fail:true});
  await group("stalled").locator("[data-upnext-select-group]").click();
  await bar.locator("[data-hub-bulk-status]").click();
  await page.getByRole("menuitem", {name:"Dropped", exact:true}).click();
  await page.waitForTimeout(300);
  assert.equal(await bar.locator("strong").textContent(), "3");
  assert.equal(await group("stalled").locator("article").count(), 3);
});

test("Without a CrossWatch tracker Up next has no checkboxes", async t => {
  const {page} = await open(t, {tracker:false});
  assert.equal(await page.locator("#profile-upnext-list :is(.cw-tl-select,[data-upnext-select-group])").count(), 0);
});
});
