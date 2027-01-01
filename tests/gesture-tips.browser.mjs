/* tests/gesture-tips.browser.mjs */
/* CrossWatch - Animated card with the touch gestures on a phone */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import "./i18n-browser-setup.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {mkdir, readFile} from "node:fs/promises";
import {chromium} from "playwright";

const HOST = "https://gesture-tips.test";
const KEEP = ["mobile-experience", "ui-layout", "account-menu", "mobile-settings", "gesture-tips"];
const source = (name) => execFileSync("python", ["-c", `import sys, ui_frontend; sys.stdout.buffer.write(ui_frontend.${name}(user={'is_admin':True,'username':'tips'}).encode())`], {encoding:"utf8", maxBuffer:10 * 1024 * 1024});
const pages = Object.fromEntries([["/", "get_index_html"], ["/hub", "get_hub_html"], ["/calendar", "get_calendar_html"]].map(([path, name]) => {
  const html = source(name);
  assert.equal(html.split("/assets/helpers/gesture-tips.js").length, 2, path);
  return [path, html.replace(/<script\b[^>]*\bsrc="([^"]*)"[^>]*><\/script>/g, (tag, src) => KEEP.some((name) => src.includes(`/${name}.js`)) ? tag : "")];
}));
const shots = process.env.CW_TIPS_SCREENSHOTS;
const TITLES = ["Swipe between pages", "Swipe a title", "Press and hold", "Pull to refresh"];

async function fixture(t, {path = "/hub", width = 390, height = 844, touch = true, motion = true, theme = "flat-dark", block = ""} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height}, isMobile:touch, hasTouch:touch, reducedMotion:motion ? "no-preference" : "reduce"});
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  t.after(() => assert.deepEqual(errors.filter((text) => /tip|gesture/i.test(text)), []));
  await page.addInitScript((block) => {
    if (block) document.addEventListener("DOMContentLoaded", () => { const node = document.createElement("dialog"); node.id = "other"; document.body.append(node); node.showModal(); });
  }, block);
  await page.route(`${HOST}/**`, async (route) => {
    const path = new URL(route.request().url()).pathname;
    if (pages[path]) return route.fulfill({contentType:"text/html", body:pages[path]});
    if (!path.startsWith("/assets/")) return route.fulfill({json:{}});
    try { return route.fulfill({body:await readFile(new URL(`..${path}`, import.meta.url)), contentType:path.endsWith(".css") ? "text/css" : path.endsWith(".js") ? "text/javascript" : path.endsWith(".svg") ? "image/svg+xml" : "application/octet-stream"}); }
    catch { return route.fulfill({status:404, body:""}); }
  });
  await page.goto(HOST + path);
  await page.evaluate((theme) => {
    const root = document.documentElement;
    root.classList.remove("cw-theme-dark", "cw-theme-light", "cw-theme-original");
    root.classList.add(`cw-theme-${theme.replace("flat-", "")}`);
    root.dataset.cwTheme = theme;
  }, theme);
  const card = page.locator("dialog.cw-tips");
  const seen = () => page.evaluate(() => localStorage.getItem("cw.gestures.seen.v1"));
  const title = () => card.locator("section.is-on h2").textContent();
  const shown = (name) => card.locator("section.is-on h2").getByText(name, {exact:true}).waitFor();
  const snap = async (name) => { if (shots) { await mkdir(shots, {recursive:true}); await page.screenshot({path:`${shots}/${name}.png`}); } };
  return {page, card, seen, title, shown, snap};
}

async function swiper(page) {
  const client = await page.context().newCDPSession(page);
  return async (from, to, y = 400) => {
    await client.send("Input.dispatchTouchEvent", {type:"touchStart", touchPoints:[{x:from, y}]});
    for (let step = 1; step <= 10; step += 1) {
      await client.send("Input.dispatchTouchEvent", {type:"touchMove", touchPoints:[{x:from + (to - from) * step / 10, y}]});
      await page.waitForTimeout(16);
    }
    await client.send("Input.dispatchTouchEvent", {type:"touchEnd", touchPoints:[]});
  };
}

for (const path of ["/", "/hub", "/calendar"]) test(`${path}: the card shows all gestures once`, async (t) => {
  const {page, card, seen, shown, snap} = await fixture(t, {path});
  await card.waitFor();
  const box = await card.boundingBox();
  assert.ok(box.x >= 10 && box.x + box.width <= 380 && Math.abs(box.y + box.height / 2 - 422) < 3, JSON.stringify(box));
  for (const [index, name] of TITLES.entries()) {
    await shown(name);
    assert.equal(await card.locator(".cw-tips-dots .is-on").count(), 1);
    assert.equal(await card.locator("section.is-on .cw-tip-hand").evaluate((node) => node.getAnimations().length), 1);
    assert.equal(await card.locator("section:not(.is-on)").evaluateAll((nodes) => nodes.flatMap((node) => node.getAnimations({subtree:true})).length), 0);
    if (path === "/hub") await snap(`card-${index}`);
    assert.equal(await seen(), null);
    await card.getByRole("button", {name:index === 3 ? "Got it" : "Next", exact:true}).tap();
    await page.waitForTimeout(700);
  }
  await card.waitFor({state:"detached"});
  assert.equal(await seen(), "1");
  await page.reload();
  await page.waitForTimeout(1900);
  assert.equal(await card.count(), 0);
});

test("swiping goes through the card and back closes it", async (t) => {
  const {page, card, seen, shown} = await fixture(t);
  await card.waitFor();
  const swipe = await swiper(page);
  await swipe(320, 80);
  await shown(TITLES[1]);
  await page.waitForTimeout(500);
  await swipe(80, 320);
  await shown(TITLES[0]);
  await page.goBack();
  await card.waitFor({state:"detached"});
  assert.equal(new URL(page.url()).pathname, "/hub");
  assert.equal(await seen(), "1");
});

test("swiping left and right goes round the pages in the bottom bar", async (t) => {
  const {page, card} = await fixture(t, {path:"/"});
  await card.getByRole("button", {name:"Close", exact:true}).tap();
  await card.waitFor({state:"detached"});
  const swipe = await swiper(page);
  const next = ["/hub", "/calendar", "/"];
  for (const [from, to, paths] of [[320, 70, next], [70, 320, ["/calendar", "/hub", "/"]]]) for (const path of paths) {
    await swipe(from, to, 430);
    await page.waitForURL((url) => url.pathname === path);
    await page.waitForFunction(() => document.querySelectorAll("#cw-mobile-bottom-nav a[data-mobile-route]").length === 3);
    await page.waitForTimeout(200);
  }
});

test("it waits for another window and never shows on a desktop or a tablet", async (t) => {
  const busy = await fixture(t, {block:"dialog"});
  await busy.page.waitForTimeout(2000);
  assert.equal(await busy.card.count(), 0);
  await busy.page.evaluate(() => document.getElementById("other").close());
  await busy.card.waitFor();
  for (const options of [{width:1280, height:900, touch:false}, {width:820, height:1180}]) {
    const {page, card, seen} = await fixture(t, options);
    await page.waitForTimeout(1900);
    assert.equal(await card.count(), 0);
    assert.equal(await seen(), null);
  }
});

test("tapping Next quickly never closes the card before the last page was seen", async (t) => {
  const {page, card, shown} = await fixture(t);
  await card.waitFor();
  for (let tap = 0; tap < 3; tap += 1) {
    await card.locator(".cw-tips-next").tap();
    await shown(TITLES[tap + 1]);
  }
  await card.locator(".cw-tips-next").tap();
  await page.waitForTimeout(700);
  assert.equal(await card.count(), 1);
  await card.getByRole("button", {name:"Got it", exact:true}).tap();
  await card.waitFor({state:"detached"});
});

test("This phone opens the card again", async (t) => {
  const {page, card, shown} = await fixture(t);
  await card.getByRole("button", {name:"Close", exact:true}).tap();
  await card.waitFor({state:"detached"});
  await page.locator("#cw-mobile-more").tap();
  await page.locator("#cw-mobile-widgets > summary").tap();
  await page.getByRole("button", {name:"Touch gestures", exact:true}).tap();
  await shown(TITLES[0]);
  await card.getByRole("button", {name:"Next", exact:true}).tap();
  await shown(TITLES[1]);
  await card.getByRole("button", {name:"Close", exact:true}).tap();
  await card.waitFor({state:"detached"});
  await page.getByRole("button", {name:"Touch gestures", exact:true}).waitFor();
});

test("the card stands still without motion and fits small phones in every theme", async (t) => {
  for (const [theme, width, height] of [["original", 320, 568], ["flat-light", 390, 844], ["flat-dark", 360, 640]]) {
    const {page, card, snap} = await fixture(t, {theme, width, height, motion:false});
    await card.waitFor();
    for (let index = 0; index < 4; index += 1) {
      assert.equal(await card.evaluate((node) => node.getAnimations({subtree:true}).filter((move) => move.animationName).length), 0);
      assert.equal(await card.locator("section.is-on .cw-tip-hand").evaluate((node) => getComputedStyle(node).opacity), "1");
      await snap(`still-${theme}-${index}`);
      const size = await card.evaluate((node) => [node.scrollHeight - node.clientHeight, node.getBoundingClientRect().top, innerHeight - node.getBoundingClientRect().bottom]);
      assert.ok(size[0] <= 1 && size[1] >= 0 && size[2] >= 0, `${theme} ${size}`);
      const middle = await card.locator("section.is-on h2").evaluate((node) => { const box = node.getBoundingClientRect(); return Math.abs(box.left + box.width / 2 - innerWidth / 2); });
      assert.ok(middle < 2, `${theme} ${middle}`);
      const contrast = await card.locator(".cw-tips-next").evaluate((node) => {
        const canvas = document.createElement("canvas").getContext("2d");
        const light = (color) => {
          canvas.fillStyle = color;
          canvas.fillRect(0, 0, 1, 1);
          const [r, g, b] = [...canvas.getImageData(0, 0, 1, 1).data].map((value) => value / 255).map((value) => value <= 0.03928 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4);
          return 0.2126 * r + 0.7152 * g + 0.0722 * b + 0.05;
        };
        const style = getComputedStyle(node);
        return light(style.color) / light(style.backgroundColor);
      });
      assert.ok(contrast > 4.5, `${theme} ${contrast}`);
      if (index < 3) await card.locator(".cw-tips-next").tap();
      await page.waitForTimeout(150);
    }
  }
});
