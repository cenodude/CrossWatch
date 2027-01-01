/* tests/app-start.browser.mjs */
/* CrossWatch - Moving logo when the installed app starts */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import "./i18n-browser-setup.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {mkdir, readFile} from "node:fs/promises";
import {chromium} from "playwright";

const HOST = "https://app-start.test";
const source = (name) => execFileSync("python", ["-c", `import sys, ui_frontend; sys.stdout.buffer.write(ui_frontend.${name}(user={'is_admin':True,'username':'start'}).encode())`], {encoding:"utf8", maxBuffer:10 * 1024 * 1024});
const pages = {"/":source("get_index_html"), "/hub":source("get_hub_html")};
for (const [path, html] of Object.entries(pages)) {
  pages[path] = html.replace(/<script\b[^>]*\bsrc=[^>]*><\/script>/g, "");
  assert.equal(html.split('node.id = "cw-app-start"').length, 2);
  assert.equal(html.includes("__CW_APP_START__"), false);
}

async function fixture(t, {app = true, touch = true, slow = 0, motion = true} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width:384, height:760}, screen:{width:384, height:848}, isMobile:touch, hasTouch:touch, reducedMotion:motion ? "no-preference" : "reduce"});
  page.setDefaultTimeout(8000);
  await page.addInitScript((app) => {
    const match = window.matchMedia.bind(window);
    window.matchMedia = (query) => query === "(display-mode: standalone)" ? {matches:app, addEventListener() {}} : match(query);
    window.starts = [];
    new MutationObserver((changes) => changes.forEach((change) => {
      for (const node of change.addedNodes) if (node.id === "cw-app-start") window.starts.push({at:performance.now()});
      for (const node of change.removedNodes) if (node.id === "cw-app-start") window.starts.at(-1).gone = performance.now();
    })).observe(document, {childList:true, subtree:true});
  }, app);
  await page.route(`${HOST}/**`, async (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path === "/slow.js") {
      await new Promise((done) => setTimeout(done, slow));
      return route.fulfill({contentType:"text/javascript", body:""});
    }
    if (pages[path]) return route.fulfill({contentType:"text/html", body:slow ? pages[path].replace("</body>", '<script src="/slow.js" defer></script></body>') : pages[path]});
    if (!path.startsWith("/assets/")) return route.fulfill({json:{}});
    try { return route.fulfill({body:await readFile(new URL(`..${path}`, import.meta.url)), contentType:path.endsWith(".css") ? "text/css" : path.endsWith(".js") ? "text/javascript" : path.endsWith(".svg") ? "image/svg+xml" : "application/octet-stream"}); }
    catch { return route.fulfill({status:404, body:""}); }
  });
  const gone = () => page.waitForFunction(() => window.starts.at(-1)?.gone);
  const starts = () => page.evaluate(() => window.starts);
  return {page, gone, starts};
}

for (const path of ["/", "/hub"]) test(`${path}: the installed app starts with the moving logo once`, async (t) => {
  const {page, gone, starts} = await fixture(t);
  await page.goto(HOST + path, {waitUntil:"commit"});
  await page.waitForFunction(() => document.querySelector("#cw-app-start.is-on"));
  const box = await page.locator("#cw-app-start svg").boundingBox();
  assert.ok(Math.abs(box.width - 218) < 1);
  assert.equal(box.x + box.width / 2, 192);
  assert.equal(Math.round(box.y + box.height / 2), 384);
  if (process.env.CW_START_SCREENSHOTS) {
    await mkdir(process.env.CW_START_SCREENSHOTS, {recursive:true});
    for (const at of [0, 180, 300]) {
      await page.evaluate((at) => document.getAnimations().filter((move) => move.effect.target.closest("#cw-app-start")).forEach((move) => { move.pause(); move.currentTime = at; }), at);
      await page.screenshot({path:`${process.env.CW_START_SCREENSHOTS}/start${path === "/" ? "-sync" : "-hub"}-${at}.png`});
    }
  }
  await gone();
  await page.reload();
  await page.waitForTimeout(300);
  assert.deepEqual(await starts(), []);
});

test("the logo is gone within a second and stays longer while the page still loads, but never stuck", async (t) => {
  const quick = await fixture(t);
  await quick.page.goto(`${HOST}/hub`);
  await quick.gone();
  const [fast] = await quick.starts();
  assert.ok(fast.gone - fast.at >= 650 && fast.gone - fast.at < 1600, `${fast.gone - fast.at}`);
  const late = await fixture(t, {slow:4000});
  await late.page.goto(`${HOST}/hub`, {waitUntil:"commit"});
  await late.gone();
  const [held] = await late.starts();
  assert.ok(held.gone - held.at >= 2400 && held.gone - held.at < 3600, `${held.gone - held.at}`);
});

test("browser tabs, a mouse and pages opened inside the app do not show the logo", async (t) => {
  for (const options of [{app:false}, {touch:false}]) {
    const {page, starts} = await fixture(t, options);
    await page.goto(`${HOST}/hub`);
    assert.deepEqual(await starts(), []);
  }
  const inside = await fixture(t);
  await inside.page.goto(`${HOST}/hub`, {referer:`${HOST}/login`});
  assert.deepEqual(await inside.starts(), []);
});

test("without motion the logo only fades away", async (t) => {
  const {page, gone} = await fixture(t, {motion:false});
  await page.goto(`${HOST}/hub`, {waitUntil:"commit"});
  await page.waitForFunction(() => document.querySelector("#cw-app-start.is-on"));
  assert.equal(await page.evaluate(() => document.getAnimations().filter((move) => move.effect.target.closest("#cw-app-start") && move.animationName).length), 0);
  await gone();
});
