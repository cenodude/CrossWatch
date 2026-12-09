/* tests/hub-tracker-tools.browser.mjs */
/* CrossWatch - Tracker tool dialogs keep their place when they refresh */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import test from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {chromium} from "playwright";

const records = Array.from({length:60}, (_, index) => ({key:`k${index}`, title:`Title ${String(index).padStart(2, "0")}`, type:"movie", check:{code:"incomplete", kind:"movie", title:`Fixed ${index}`, year:2020}}));

test("TMDB health keeps the scroll position and the loaded rows after Use TMDB title", async t => {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width:1200, height:800}});
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  const fixed = new Set();
  const asked = [];
  await page.route("https://tools.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) return route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : "text/javascript"});
    if (url.pathname === "/api/tracker/summary") return route.fulfill({json:{ok:true, health:{history:{attention:records.length - fixed.size, unchecked:0, ok:fixed.size}}, check:null, tmdb_key:true}});
    if (url.pathname === "/api/tracker/items") {
      const offset = Number(url.searchParams.get("offset")), limit = Number(url.searchParams.get("limit"));
      asked.push({offset, limit});
      const rows = records.filter(row => !fixed.has(row.key));
      return route.fulfill({json:{ok:true, items:rows.slice(offset, offset + limit), total:rows.length}});
    }
    if (url.pathname === "/api/tracker/edit") { fixed.add(route.request().postDataJSON().key); return route.fulfill({json:{ok:true}}); }
    return route.fulfill({contentType:"text/html", body:`<!doctype html><html><head><link rel="stylesheet" href="/assets/css/pages.css"><style>#profile-tracker-tool-dialog{max-height:500px;padding:0}</style></head><body><script type="module">import {openTrackerCleanup} from "/assets/js/hub-tracker-tools.js"; window.openHealth = () => openTrackerCleanup({instance:"default", onChanged:async () => {}, toast:() => {}, fixMatch:() => {}});</script></body></html>`});
  });
  await page.goto("https://tools.test/");
  await page.waitForFunction(() => typeof window.openHealth === "function");
  await page.evaluate(() => window.openHealth());
  const dialog = page.locator("#profile-tracker-tool-dialog");
  const rows = dialog.locator(".cw-tool-row");
  await rows.nth(39).waitFor();
  await dialog.locator("[data-clean-more]").click();
  await rows.nth(59).waitFor();
  const body = dialog.locator(".cw-tool-body");
  const before = await body.evaluate(node => { node.scrollTop = node.scrollHeight; return node.scrollTop; });
  assert.ok(before > 500);
  await rows.nth(55).locator("[data-clean-tmdb]").click();
  await page.waitForFunction(() => document.querySelectorAll("#profile-tracker-tool-dialog .cw-tool-row").length === 59 && !document.querySelector("#profile-tracker-tool-dialog [data-clean-tmdb][disabled]"));
  const after = await body.evaluate(node => node.scrollTop);
  assert.ok(after > before - 200, `scrolled from ${before} to ${after}`);
  assert.deepEqual(asked.at(-1), {offset:0, limit:60});
  await dialog.locator("[data-clean-health=\"ok\"]").click();
  await page.waitForFunction(() => !document.querySelector("#profile-tracker-tool-dialog .cw-tool-row") || document.querySelector("#profile-tracker-tool-dialog [data-clean-health=\"ok\"]")?.getAttribute("aria-pressed") === "true");
  assert.deepEqual(asked.at(-1), {offset:0, limit:40});
  assert.deepEqual(errors, []);
});
