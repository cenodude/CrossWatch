/* tests/playlist-downloads.browser.mjs */
/* CrossWatch - Radarr and Sonarr labels, filter and downloads on a list */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import {describe, test} from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {chromium} from "playwright";

const styles = ["themes/tokens", "css/base", "crosswatch", "css/layout", "css/components", "css/pages", "css/page-theme", "fonts/material-symbols-rounded", "ui-shell", "themes/flat", "themes/original-coverage"];
const row = (type, id, title, download, extra = {}) => ({type, title, year:2020, ids:{[type === "anime" ? "tvdb" : "tmdb"]:String(id)}, ...(download ? {download} : {}), ...extra});

async function open(t, width, {role = "admin", write = "on", kinds = ["movie", "show"], down = false} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:900}, reducedMotion:"reduce"});
  page.setDefaultTimeout(8000);
  const errors = [], sent = [];
  page.on("pageerror", error => errors.push(error.message));
  const items = [row("movie", 1, "Here", "available"), row("movie", 2, "Gone", "none"), row("show", 3, "Series", "none"), row("anime", 4, "Anime", "none"), row("movie", 5, "Unknown"), row("season", 6, "Season 1", "", {season:1, series_title:"Series", show_ids:{tmdb:"3"}})];
  await page.route("https://playlists.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      try { return await route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : url.pathname.endsWith(".svg") ? "image/svg+xml" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/art/")) return route.fulfill({status:404, body:""});
    if (url.pathname.startsWith("/api/")) {
      let json = {ok:true};
      if (url.pathname.endsWith("/providers")) json.providers = [{provider:"TRAKT", label:"Trakt", instances:[{id:"default", label:"Default", configured:true}]}];
      if (url.pathname.endsWith("/endpoints")) json.endpoints = [{id:"EP-01", name:"Mix", provider:"TRAKT", instance:"default", playlist_id:"1", playlist_name:"Mix", item_count:items.length}];
      if (url.pathname.endsWith("/items")) Object.assign(json, {items, fetched_at:Math.floor(Date.now() / 1000), endpoint:{id:"EP-01"}});
      if (url.pathname === "/api/requests/servers") Object.assign(json, {media_types:kinds, servers:kinds.map(kind => ({kind:kind === "movie" ? "radarr" : "sonarr", instance:"default", label:kind === "movie" ? "Radarr" : "Sonarr", uses:["standard"], media_type:kind}))});
      if (url.pathname.startsWith("/api/requests/library")) json.servers = kinds.map(kind => ({server:kind, label:kind, checked_at:1, refreshing:false, error:down ? "unreachable" : ""}));
      if (url.pathname === "/api/requests/bulk") {
        sent.push(route.request().postDataJSON());
        for (const item of items) if (item.download === "none") item.download = "requested";
        json.job = {id:"j", state:"done", accounts:[], result:{results:[{provider:"RADARR", instance:"default", ok:true, added:1, already:0, failed:0, left:0, problems:[]}]}};
      }
      return route.fulfill({json});
    }
    return route.fulfill({contentType:"text/html", body:`<!doctype html><html data-cw-theme="flat-dark" class="cw-theme-dark" data-tab="playlists" data-cw-role="${role}" data-cw-perm-write="${write}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">${styles.map(file => `<link rel="stylesheet" href="/assets/${file}.css">`).join("")}</head><body><div id="layout"><section id="page-playlists" class="card tab-page cw-themed-page"></section></div><script src="/assets/js/playlists.js"></script><script src="/assets/helpers/selection-bar.js" defer></script><script src="/assets/js/item-actions.js" defer></script></body></html>`});
  });
  await page.goto("https://playlists.test/#playlists?list=EP-01");
  await page.locator("[data-item-index]").first().waitFor();
  return {page, sent, errors, names:() => page.locator(".pl-lib-name").allTextContents()};
}

describe("Downloads from a list", {concurrency:2}, () => {
  for (const width of [390, 1440]) test(`${width}: missing titles are filtered, picked and sent`, async t => {
    const {page, sent, errors, names} = await open(t, width);
    await page.locator('[data-action="list-picking"]').waitFor();
    assert.deepEqual(await page.locator(".cw-dl-label").evaluateAll(nodes => nodes.map(node => node.dataset.download)), ["available"]);
    assert.equal(await page.locator("[data-lib-note]").isVisible(), false);
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await page.locator('[data-action="list-picking"]').click();
    assert.deepEqual(await names(), ["Gone", "Series", "Anime"]);
    const cards = page.locator("[data-item-index]"), bar = page.locator("#pl-lib-bulk");
    assert.equal(await bar.isVisible(), false);
    await cards.nth(0).click();
    await cards.nth(1).click();
    await cards.nth(2).click();
    await cards.nth(1).click();
    assert.deepEqual(await cards.evaluateAll(nodes => nodes.map(node => node.getAttribute("aria-pressed"))), ["true", "false", "true"]);
    assert.equal(await bar.locator("[data-pick-count]").textContent(), "2");
    await bar.locator('[data-action="list-pick-all"]').evaluate(node => node.click());
    assert.equal(await bar.locator("[data-pick-count]").textContent(), "3");
    await cards.nth(1).click();
    await bar.locator('[data-action="list-download"]').click();
    await page.locator("[data-dl-start]:not([disabled])").click();
    await page.locator("footer [data-dl-close].primary").click();
    assert.deepEqual(sent[0].groups.map(group => [group.servers, group.titles.map(title => title.title)]), [[["RADARR:default"], ["Gone"]], [["SONARR:default"], ["Anime"]]]);
    await page.waitForFunction(() => document.querySelectorAll('.cw-dl-label[data-download="requested"]').length === 3);
    assert.equal(await bar.isVisible(), false);
    await page.locator('[data-action="list-missing"]').click();
    assert.equal(await cards.count(), 0);
    assert.equal(await page.locator(".pl-lib .cw-page-empty").count(), 1);
    assert.deepEqual(errors, []);
  });

  test("an unreachable server is named and the labels stay", async t => {
    const {page, errors} = await open(t, 1440, {down:true});
    await page.locator('[data-action="list-picking"]').waitFor();
    const note = page.locator("[data-lib-note]");
    await note.waitFor();
    assert.match(await note.innerText(), /movie, show/);
    await page.locator('[data-action="list-refresh"]').click();
    await page.waitForTimeout(300);
    assert.equal(await note.isVisible(), true);
    assert.equal(await page.locator(".cw-dl-label").count(), 1);
    assert.deepEqual(errors, []);
  });

  test("read-only users only see the labels and filter", async t => {
    const {page} = await open(t, 1440, {role:"user", write:"off"});
    await page.locator('[data-action="list-missing"]').waitFor();
    assert.equal(await page.locator('[data-action="list-picking"]').count(), 0);
  });

  test("without servers nothing is added", async t => {
    const {page, errors} = await open(t, 1440, {kinds:[]});
    await page.waitForTimeout(500);
    assert.equal(await page.locator("[data-lib-downloads] button").count(), 0);
    assert.deepEqual(errors, []);
  });
});
