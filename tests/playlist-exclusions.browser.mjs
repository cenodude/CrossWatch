/* tests/playlist-exclusions.browser.mjs */
/* CrossWatch - Excluded playlist titles multi-select removal */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import {describe, test} from "node:test";
import assert from "node:assert/strict";
import {readFile, mkdir} from "node:fs/promises";
import {chromium} from "playwright";

const styles = ["themes/tokens", "css/base", "crosswatch", "css/layout", "css/components", "css/pages", "css/page-theme", "fonts/material-symbols-rounded", "ui-shell", "themes/flat", "themes/original-coverage"];

const pageHtml = role => `<!doctype html><html data-cw-theme="flat-dark" class="cw-theme-dark" data-tab="playlists" data-cw-role="${role}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">${styles.map(file => `<link rel="stylesheet" href="/assets/${file}.css">`).join("")}</head><body><div id="layout"><section id="page-playlists" class="card tab-page cw-themed-page"></section></div><script>window.answers=[];window.asked=[];window.confirm=text=>{asked.push(text);return answers.shift()}</script><script src="/assets/helpers/auth-state.js"></script><script src="/assets/js/playlists.js"></script></body></html>`;

describe("Excluded titles", {concurrency:3}, () => {
for (const width of [390, 1440]) test(`${width}: selected titles are removed in one request after confirming`, async t => {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:900}, reducedMotion:"reduce"});
  page.setDefaultTimeout(8000);
  const errors = [], removals = [];
  page.on("pageerror", error => errors.push(error.message));
  let exclusions = [1, 2, 3, 4].map(id => ({key:`movie:tmdb:${id}`, type:"movie", tmdb:String(id), title:`Movie ${id}`, year:2020, added_at:id}));
  await page.route("https://playlists.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      try { return await route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/api/")) {
      let json = {ok:true};
      if (url.pathname.endsWith("/providers")) json.providers = [{provider:"TRAKT", label:"Trakt", instances:[{id:"default", label:"Default", configured:true}]}];
      if (url.pathname.endsWith("/exclusions/remove")) {
        const {keys} = route.request().postDataJSON();
        removals.push(keys);
        exclusions = exclusions.filter(row => !keys.includes(row.key));
      }
      if (url.pathname.includes("/exclusions")) json.exclusions = exclusions;
      return route.fulfill({json});
    }
    return route.fulfill({contentType:"text/html", body:pageHtml("admin")});
  });
  await page.goto("https://playlists.test/#playlists");
  await page.locator("#pl-exclusions-btn").evaluate(node => node.click());
  const list = page.locator(".pl-exclusions-list"), bar = list.locator(".pl-exclusions-bar"), boxes = list.locator("[data-exclude-pick]"), all = list.locator("[data-exclude-pick-all]");
  await boxes.first().waitFor();
  assert.equal(await bar.isVisible(), false);
  await boxes.nth(0).check();
  await boxes.nth(1).check();
  assert.equal(await all.evaluate(node => node.indeterminate), true);
  assert.equal(await bar.locator("[data-exclude-picked]").textContent(), "Remove 2 selected titles");
  await mkdir(".tmp/playlist-exclusions", {recursive:true});
  await page.screenshot({path:`.tmp/playlist-exclusions/${width}.png`});
  await page.evaluate(() => answers.push(false, true));
  await bar.locator("button").click();
  assert.equal(removals.length, 0);
  await bar.locator("button").click();
  await page.waitForFunction(() => document.querySelectorAll("[data-exclude-pick]").length === 2);
  assert.deepEqual(removals, [["movie:tmdb:4", "movie:tmdb:3"]]);
  assert.equal(await bar.isVisible(), false);
  await list.locator('[data-action="exclude-remove"]').first().click();
  await page.waitForFunction(() => document.querySelectorAll("[data-exclude-pick]").length === 1);
  assert.deepEqual(removals[1], ["movie:tmdb:2"]);
  await all.check();
  assert.equal(await bar.isVisible(), true);
  await page.locator("[data-modal-close]").click();
  await page.locator(".pl-dialog").waitFor({state:"detached"});
  assert.equal(await page.evaluate(() => asked.length), 2);
  assert.deepEqual(errors, []);
});

for (const width of [390, 1440]) test(`${width}: a managed user has no excluded titles button and does not ask for the list`, async t => {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:900}, reducedMotion:"reduce"});
  page.setDefaultTimeout(8000);
  const errors = [], asked = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.route("https://playlists.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      try { return await route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".js") ? "text/javascript" : "application/octet-stream"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/api/")) {
      asked.push(url.pathname);
      const json = {ok:true};
      if (url.pathname.endsWith("/providers")) json.providers = [{provider:"TRAKT", label:"Trakt", instances:[{id:"default", label:"Default", configured:true}]}];
      if (url.pathname.startsWith("/api/app-auth/")) Object.assign(json, {authenticated:true, user:{id:"u", is_admin:false, permissions:{write:true}}});
      return route.fulfill({json});
    }
    return route.fulfill({contentType:"text/html", body:pageHtml("user")});
  });
  await page.goto("https://playlists.test/#playlists");
  await page.locator('[data-action="sync-wizard"]:not([disabled])').first().waitFor();
  assert.equal(await page.locator("#pl-exclusions-btn").count(), 0);
  assert.equal(await page.locator('[data-action="rulesets-open"]').count(), 1);
  assert.ok(asked.includes("/api/playlists/mappings"));
  assert.equal(asked.some(path => path.endsWith("/exclusions")), false);
  assert.deepEqual(errors, []);
});
});
