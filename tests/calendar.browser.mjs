/* tests/calendar.browser.mjs */
/* CrossWatch - Calendar month tiles, season drops, quiet weeks and summary cards */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import test from "node:test";
import assert from "node:assert/strict";
import {readFile, mkdir} from "node:fs/promises";
import {execFileSync} from "node:child_process";
import {chromium} from "playwright";

const template = execFileSync("python", ["-c", "import ui_frontend; print(ui_frontend.get_calendar_html({'is_admin':True,'username':'viewer','display_name':'Viewer'}))"], {encoding:"utf8", maxBuffer:1024*1024});

const episode = (tmdb, title, season, number, day) => ({key:`tmdb:${tmdb}:${season}:${number}`, title, season, episode:number, episode_title:`Episode ${number}`, air_date:day, show_ids:{tmdb}, art:{tmdb}, has_still:true});
const airing = [
  episode("12", "The Institute", 2, 6, "2026-12-13"),
  episode("13", "South Park", 28, 3, "2026-12-16"),
  episode("14", "The Pitt", 2, 1, "2026-12-16"),
  episode("15", "Slow Horses", 5, 2, "2026-12-16"),
  episode("16", "Severance", 3, 1, "2026-12-16"),
  episode("17", "Pluribus", 1, 4, "2026-12-23"),
  episode("20", "Andor", 2, 9, "2026-12-23"),
  episode("18", "Drop Show", 1, 1, "2026-12-26"),
];
const seasons = {
  "12:2": {episodes:[5, 6, 7, 8].map(number => ({episode:number, title:`Episode ${number}`, air_date:number === 5 ? "2026-12-06" : number === 6 ? "2026-12-13" : "2026-12-20", status:number < 7 ? "watched" : "", finale:number === 8, runtime:46}))},
  "18:1": {episodes:Array.from({length:8}, (_, index) => ({episode:index + 1, title:`Drop ${index + 1}`, air_date:"2026-12-26", runtime:50}))},
};

async function fixture(t, theme, width) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:1300}, reducedMotion:"reduce", timezoneId:"UTC"});
  page.setDefaultTimeout(8000);
  await page.clock.install({time:new Date("2026-12-18T12:00:00Z")});
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const html = await page.evaluate(({source, theme}) => {
    const doc = new DOMParser().parseFromString(source, "text/html");
    doc.querySelectorAll("script").forEach(node => node.remove());
    if (theme !== "original") doc.documentElement.dataset.cwTheme = theme;
    else doc.documentElement.removeAttribute("data-cw-theme");
    doc.documentElement.className = theme === "original" ? "cw-theme-original" : `cw-theme-${theme === "flat-light" ? "light" : "dark"}`;
    doc.querySelector(theme === "original" ? "#cw-theme-flat-css" : "#cw-theme-original-css")?.remove();
    const boot = doc.createElement("script");
    boot.textContent = 'window.CW={AuthState:{read:()=>({isAdmin:true,permissions:{write:true}})},Meta:{peek:()=>null,batch:async()=>null}};';
    doc.body.append(boot);
    for (const path of ["helpers/view-cache", "helpers/media-meta", "helpers/mobile-experience", "helpers/card-actions", "helpers/airing-card", "helpers/selection-bar", "helpers/profile-datetime", "helpers/month-bar", "helpers/icon-select", "helpers/account-menu", "js/profile-page"]) {
      const script = doc.createElement("script");
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return "<!doctype html>" + doc.documentElement.outerHTML;
  }, {source:template, theme});
  const art = [];
  await page.route("https://calendar.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      try { return route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : url.pathname.endsWith(".svg") ? "image/svg+xml" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/art/")) {
      const kind = url.searchParams.get("kind");
      const id = Number(url.pathname.split("/").pop());
      art.push(`${kind}:${id}`);
      if (kind === "logo") return id % 2 ? route.fulfill({status:404, body:""}) : route.fulfill({contentType:"image/svg+xml", body:`<svg xmlns="http://www.w3.org/2000/svg" width="500" height="140"><text x="10" y="105" font-size="96" font-weight="bold" fill="#f3e9d2">LOGO${id}</text></svg>`});
      const color = ["#3b5b6e", "#6e4b3b", "#3b6e4f", "#5b3b6e"][id % 4];
      return route.fulfill({contentType:"image/svg+xml", body:kind === "poster" ? `<svg xmlns="http://www.w3.org/2000/svg" width="400" height="600"><rect width="400" height="600" fill="${color}"/></svg>` : `<svg xmlns="http://www.w3.org/2000/svg" width="780" height="440"><rect width="780" height="440" fill="${color}"/><circle cx="560" cy="120" r="160" fill="#e8c37a"/></svg>`});
    }
    if (url.pathname === "/api/profile/airing") return route.fulfill({json:{ok:true, metadata_available:true, airing, seasons, _view:{ready:true}}});
    if (url.pathname.startsWith("/api/")) return route.fulfill({json:{ok:true}});
    return route.fulfill({contentType:"text/html", body:html});
  });
  await page.goto("https://calendar.test/calendar");
  await page.locator(".cw-journal-period").waitFor();
  await page.evaluate(() => document.fonts.ready);
  return {page, art};
}

async function openMonth(page) {
  await page.locator('[data-calendar-view="month"]').click();
  await page.locator(".cw-cal-grid").waitFor();
  await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
  await page.evaluate(() => window.scrollTo(0, 0));
}

for (const theme of ["original", "flat-dark", "flat-light"]) test(`${theme}: Calendar month shows tiles, season drops and quiet weeks`, async t => {
  const {page, art} = await fixture(t, theme, 1600);
  await openMonth(page);
  const cell = day => page.locator(`.cw-cal-cell[data-journal-day="${day}"]`);

  const solo = cell("2026-12-13").locator(".cw-cal-chip");
  assert.equal(await solo.count(), 1);
  assert.match(await solo.getAttribute("class"), /is-tile is-solo.*is-watched/);
  assert.match(await solo.locator("small").textContent(), /^S02E06 · Episode 6$/);
  await solo.locator(".cw-cal-still[src]").waitFor({state:"attached"});
  await cell("2026-12-13").locator(".cw-cal-chip.has-logo").waitFor();
  assert.equal(await solo.locator(".cw-cal-logo strong").isVisible(), false);
  assert.match(await solo.locator(".cw-cal-still").evaluate(img => getComputedStyle(img).filter), /grayscale/);

  const pair = cell("2026-12-23").locator(".cw-cal-chip");
  assert.equal(await pair.count(), 2);
  assert.deepEqual(await pair.evaluateAll(nodes => nodes.map(node => node.classList.contains("is-pair"))), [true, true]);
  const heights = await pair.evaluateAll(nodes => nodes.map(node => Math.round(node.getBoundingClientRect().height)));
  assert.ok(Math.abs(heights[0] - heights[1]) <= 1, `Pair heights ${heights}`);
  await page.waitForFunction(() => document.querySelectorAll('.cw-cal-cell[data-journal-day="2026-12-23"] .cw-cal-logo img').length === 1);
  assert.equal(await pair.filter({hasText:"Pluribus"}).locator(".cw-cal-logo strong").isVisible(), true);

  const drop = cell("2026-12-26").locator(".cw-cal-chip");
  assert.equal(await drop.count(), 1);
  assert.match(await drop.getAttribute("class"), /is-solo is-drop/);
  assert.equal(await drop.locator("small").textContent(), "S01E01–E08 · 8 episodes");
  assert.match(await drop.getAttribute("aria-label"), /Drop Show · S01E01–E08 · 8 episodes · Series premiere/);

  const finale = cell("2026-12-20").locator(".cw-cal-chip");
  assert.equal(await finale.count(), 1);
  assert.equal(await finale.locator("small").textContent(), "S02E07–E08 · 2 episodes");
  assert.equal(await finale.locator('[data-mark="flag"]').count(), 1);
  assert.doesNotMatch(await finale.getAttribute("class"), /is-watched/);

  const busy = cell("2026-12-16");
  assert.equal(await busy.locator(".cw-cal-chip:not(.is-tile)").count(), 3);
  assert.equal(await busy.locator(".cw-cal-more").textContent(), "+1 more");

  assert.equal(await page.locator(".cw-cal-cell.is-quiet").count(), 14);
  const quiet = await cell("2026-12-02").boundingBox();
  const full = await cell("2026-12-09").boundingBox();
  assert.ok(quiet.height < 70 && full.height >= 132, `Row heights ${quiet.height} ${full.height}`);
  assert.match(await cell("2026-12-18").getAttribute("class"), /is-today/);
  assert.match(await cell("2026-12-17").getAttribute("class"), /is-past/);
  assert.doesNotMatch(await cell("2026-12-19").getAttribute("class"), /is-past/);

  await page.locator(".cw-journal-period.has-art .cw-journal-period-art.is-ready").waitFor();
  assert.match(await page.locator(".cw-journal-period-art").getAttribute("src"), /tv\/18\?.*kind=backdrop/);
  const cards = await page.locator(".cw-journal-rail > .cw-journal-card").evaluateAll(nodes => nodes.map(node => Math.round(node.getBoundingClientRect().height)));
  assert.equal(new Set(cards).size, 1, `Card heights ${cards}`);
  const halves = await page.locator(".cw-journal-period-switch button").evaluateAll(nodes => nodes.map(node => Math.round(node.getBoundingClientRect().width)));
  assert.equal(halves.length, 2);
  assert.ok(Math.abs(halves[0] - halves[1]) <= 1, `Switch widths ${halves}`);

  const tileText = await solo.locator("small").evaluate(node => getComputedStyle(node).color);
  assert.match(tileText, /rgba?\(255, 255, 255/);
  assert.ok(art.filter(entry => entry.startsWith("still:") || entry.startsWith("backdrop:")).length >= 1);
  if (process.env.CW_CALENDAR_SCREENSHOTS) {
    await mkdir(process.env.CW_CALENDAR_SCREENSHOTS, {recursive:true});
    await page.screenshot({path:`${process.env.CW_CALENDAR_SCREENSHOTS}/calendar-month-${theme}.png`, fullPage:true});
  }
});

test("Calendar week title keeps the year on its own line", async t => {
  const {page} = await fixture(t, "flat-dark", 1100);
  const title = page.locator(".cw-journal-period-title");
  assert.equal(await title.locator("strong").textContent(), "Dec 13 – Dec 19");
  assert.equal(await title.locator("small").textContent(), "2026");
  assert.equal(await title.locator("strong").evaluate(node => node.scrollWidth <= node.clientWidth), true);
  await page.locator('[data-calendar-step="1"]').click();
  await page.locator(".cw-journal-period-title strong").filter({hasText:"Dec 20 – Dec 26"}).waitFor();
  await page.locator('[data-calendar-step="1"]').click();
  await page.locator(".cw-journal-period-title strong").filter({hasText:"Dec 27 – Jan 2"}).waitFor();
  assert.equal(await page.locator(".cw-journal-period-title small").textContent(), "2026 – 2027");
});

test("Calendar header artwork stays in place while the period changes", async t => {
  const {page} = await fixture(t, "flat-dark", 1100);
  const artwork = page.locator(".cw-journal-period-art.is-ready");
  await artwork.waitFor();
  assert.match(await artwork.getAttribute("src"), /tv\/12\?/);
  await artwork.evaluate(node => { node.dataset.marker = "kept"; });
  await page.locator('[data-calendar-step="1"]').click();
  await page.locator(".cw-journal-period-title strong").filter({hasText:"Dec 20 – Dec 26"}).waitFor();
  const swapped = page.locator(".cw-journal-period-art");
  assert.equal(await swapped.count(), 1);
  assert.equal(await swapped.getAttribute("data-marker"), "kept");
  await page.waitForFunction(() => /tv\/18\?/.test(document.querySelector(".cw-journal-period-art")?.getAttribute("src") || ""));
  assert.equal(await swapped.evaluate(node => node.classList.contains("is-ready")), true);
  await page.locator('[data-calendar-step="1"]').click();
  await page.locator(".cw-journal-period-title strong").filter({hasText:"Dec 27 – Jan 2"}).waitFor();
  assert.equal(await page.locator(".cw-journal-period-art").count(), 0);
  assert.equal(await page.locator(".cw-journal-period.has-art").count(), 0);
  await page.locator('[data-calendar-step="-1"]').click();
  await page.locator(".cw-journal-period-art.is-ready").waitFor();
  assert.equal(await page.locator(".cw-journal-period-art").getAttribute("data-marker"), "kept");
});
