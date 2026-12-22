/* tests/hub-tracker-duplicates.browser.mjs */
/* CrossWatch - Tracker duplicates dialog removes every duplicate at once and can undo it */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import test from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {chromium} from "playwright";

const record = (key, date) => ({key, type:"episode", series_title:"Goliath", title:"Pilot", season:1, episode:1, date, ids:{}, show_ids:{tmdb:"68716"}});

test("keep one in every group asks first, sends the count it showed and offers undo", async t => {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width:1200, height:800}});
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  const posts = [];
  let resolved = false;
  await page.route("https://tools.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) return route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : "text/javascript"});
    if (url.pathname === "/api/tracker/duplicates") {
      const groups = resolved ? [] : [[record("a@1", "2026-01-01T23:33:00Z"), record("a@2", "2026-01-01T23:33:32Z")], [record("b@1", "2026-02-01T16:32:00Z"), record("b@2", "2026-02-01T16:37:37Z"), record("b@3", "2026-02-01T16:40:00Z")]];
      return route.fulfill({json:{ok:true, window_hours:12, total:groups.length, removable:groups.reduce((sum, group) => sum + group.length - 1, 0), groups}});
    }
    if (route.request().method() === "POST") {
      posts.push([url.pathname, route.request().postDataJSON()]);
      if (url.pathname === "/api/tracker/duplicates/resolve") { resolved = true; return route.fulfill({json:{ok:true, batch:"batch-1", count:3}}); }
      if (url.pathname === "/api/tracker/undo") { resolved = false; return route.fulfill({json:{ok:true}}); }
    }
    return route.fulfill({contentType:"text/html", body:`<!doctype html><html><head><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"></head><body><script type="module">import {openTrackerDuplicates} from "/assets/js/hub-tracker-tools.js"; window.openDupes = () => openTrackerDuplicates({instance:"default", onChanged:async () => {}, toast:() => {}});</script></body></html>`});
  });
  await page.goto("https://tools.test/");
  await page.waitForFunction(() => typeof window.openDupes === "function");
  await page.evaluate(() => window.openDupes());
  const dialog = page.locator("#profile-tracker-tool-dialog");
  await dialog.locator(".cw-tool-day.is-dupe").nth(1).waitFor();
  if (process.env.CW_SHOT) await page.screenshot({path:process.env.CW_SHOT});
  await dialog.locator("[data-dupe-all]").click();
  assert.deepEqual(posts, []);
  await dialog.locator("[data-dupe-all-confirm]").click();
  await dialog.locator("[data-dupe-undo]").waitFor();
  assert.deepEqual(posts[0], ["/api/tracker/duplicates/resolve", {provider_instance:"default", expected:3}]);
  assert.equal(await dialog.locator(".cw-tool-day.is-dupe").count(), 0);
  await dialog.locator("[data-dupe-undo]").click();
  await dialog.locator(".cw-tool-day.is-dupe").nth(1).waitFor();
  assert.deepEqual(posts[1], ["/api/tracker/undo", {provider_instance:"default", batch:"batch-1"}]);
  assert.deepEqual(errors, []);
});
