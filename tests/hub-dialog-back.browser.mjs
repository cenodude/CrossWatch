/* tests/hub-dialog-back.browser.mjs */
/* CrossWatch - Back button, Escape and keyboard focus for dialogs on the Hub pages */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import {describe, test} from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {execFileSync} from "node:child_process";
import {chromium, devices} from "playwright";

const USER = {is_admin:true, username:"preview", permissions:{write:true, watchlist:true}, preferences:{}, sessions:[]};
const [HUB, CALENDAR] = JSON.parse(execFileSync("python", ["-c", "import json, ui_frontend as u; user={'is_admin':True,'username':'preview'}; print(json.dumps([u.get_hub_html(user), u.get_calendar_html(user)]))"], {encoding:"utf8", maxBuffer:16*1024*1024}));
const PROVIDER = {provider:"TRAKT", instance:"default", label:"Trakt", display:"Trakt", history_enabled:true, watchlist_enabled:true, ratings_enabled:true, rating_scale:{values:[1,2,3,4,5,6,7,8,9,10], max:10, display_factor:1}};
const META = {title:"First Movie", year:2020, overview:"The full description.", ids:{tmdb:"11"}, detail:{vote_average:8.1}, videos:[]};
const JSONS = {
  "/api/app-auth/status":{ok:true, enabled:true, configured:true, authenticated:true, is_admin:true, user:USER},
  "/api/profile":{ok:true, user:USER},
  "/api/metadata/search":{ok:true, results:[{tmdb:11, type:"movie", title:"First Movie", year:2020, overview:"Text"}]},
  "/api/metadata/bulk":{ok:true, results:{"movie:11":{ok:true, meta:META}}},
  "/api/manual/providers":{providers:[PROVIDER]},
  "/api/profile/title":{ok:true, watchlist:{present:[], missing:[]}, synced:{present:[], missing:[]}, ratings:{present:[], missing:[]}},
};

async function open(t, {phone = true, path = "/hub#watchlist"} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const {defaultBrowserType, ...device} = devices["Pixel 5"];
  const page = await browser.newPage({reducedMotion:"reduce", serviceWorkers:"block", ...(phone ? device : {viewport:{width:1280, height:900}})});
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  await page.route("**/*", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      const contentType = url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".svg") ? "image/svg+xml" : url.pathname.endsWith(".woff2") ? "font/woff2" : "text/javascript";
      try { return await route.fulfill({contentType, body:await readFile(new URL(".." + url.pathname, import.meta.url))}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/art/")) return route.fulfill({contentType:"image/svg+xml", body:'<svg xmlns="http://www.w3.org/2000/svg" width="180" height="270"/>'});
    if (url.pathname.startsWith("/api/")) return route.fulfill({json:JSONS[url.pathname] || {ok:true, items:[], pairs:[]}});
    return route.fulfill({contentType:"text/html; charset=utf-8", body:url.pathname === "/calendar" ? CALENDAR : HUB});
  });
  await page.goto(`https://hub-back.test${path}`, {waitUntil:"load"});
  await page.waitForFunction(() => window.openManualWatchedModal && window.CW?.ProfileMediaModal);
  await page.waitForTimeout(500);
  const url = page.url();
  const back = async () => { await page.evaluate(() => history.back()); await page.waitForTimeout(500); };
  const quickAdd = async () => {
    await page.evaluate(() => void window.openManualWatchedModal({query:"first movie"}));
    await page.locator("[data-result-info]").first().waitFor();
    await page.waitForTimeout(200);
  };
  return {page, url, back, quickAdd, dialog:page.locator(".cx-backdrop"), popup:page.locator("#cw-media-modal")};
}

describe("Hub dialogs", {concurrency:3}, () => {
  for (const path of ["/hub#watchlist", "/calendar"]) test(`back closes Quick add and stays on ${path}`, async t => {
    const {page, url, back, quickAdd, dialog} = await open(t, {path});
    for (let i = 0; i < 2; i += 1) {
      await quickAdd();
      await back();
      assert.equal(await dialog.count(), 0);
      assert.equal(page.url(), url);
    }
  });

  test("closing Quick add with its button leaves no extra back step", async t => {
    const {page, url, quickAdd, dialog} = await open(t);
    await quickAdd();
    await page.locator(".cx-backdrop [data-role=close]").first().tap();
    await dialog.waitFor({state:"detached"});
    await page.waitForTimeout(300);
    assert.equal(page.url(), url);
    assert.equal(await page.evaluate(() => history.state?.cwMobileLayer), undefined);
  });

  test("back steps through the details, Quick add and then the page", async t => {
    const {page, url, back, quickAdd, dialog, popup} = await open(t);
    await quickAdd();
    await page.locator("[data-result-info]").first().tap();
    await popup.locator(".cw-mm-close").waitFor();
    await page.waitForTimeout(300);
    await back();
    assert.equal(await popup.isVisible(), false);
    assert.equal(await dialog.count(), 1);
    await back();
    assert.equal(await dialog.count(), 0);
    assert.equal(page.url(), url);
  });

  test("Quick add opened from the details closes with back", async t => {
    const {page, url, back, quickAdd, dialog, popup} = await open(t);
    await quickAdd();
    await page.locator("[data-result-info]").first().tap();
    await popup.locator("[data-mm-rate]").first().tap();
    await page.locator(".cw-mw-flow[data-step=details]").waitFor();
    await page.waitForTimeout(500);
    assert.equal(await dialog.count(), 1);
    await back();
    assert.equal(await dialog.count(), 0);
    assert.equal(page.url(), url);
  });

  for (const [name, button, panel] of [["artwork picker", "[data-mm-artwork]", "ArtworkPicker"], ["collection editor", "[data-mm-shelf]", "ShelfEditor"]]) test(`back closes the ${name} before the details`, async t => {
    const {page, url, back, popup} = await open(t);
    await page.evaluate(() => void window.CW.ProfileMediaModal.open({type:"movie", tmdb:"11", ids:{tmdb:"11"}, title:"First Movie"}));
    await popup.locator(button).first().tap();
    await page.waitForFunction(key => window.CW[key]?.isOpen(), panel);
    await page.waitForTimeout(300);
    await back();
    assert.equal(await page.evaluate(key => window.CW[key].isOpen(), panel), false);
    assert.equal(await popup.isVisible(), true);
    await back();
    assert.equal(await popup.isVisible(), false);
    assert.equal(page.url(), url);
  });

  test("on desktop Escape closes Quick add and Tab stays inside it", async t => {
    const {page, url, quickAdd, dialog} = await open(t, {phone:false});
    await quickAdd();
    for (let i = 0; i < 20; i += 1) {
      await page.keyboard.press("Tab");
      assert.equal(await page.evaluate(() => !!document.activeElement.closest(".cx-backdrop")), true);
    }
    await page.keyboard.press("Escape");
    await dialog.waitFor({state:"detached"});
    assert.equal(page.url(), url);
  });
});
