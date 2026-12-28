/* tests/calendar.browser.mjs */
/* CrossWatch - Calendar month tiles, week list, season drops, quiet weeks and summary cards */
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
  episode("19", "Bluey", 4, 2, "2026-12-16"),
  episode("17", "Pluribus", 1, 4, "2026-12-23"),
  episode("20", "Andor", 2, 9, "2026-12-23"),
  episode("18", "Drop Show", 1, 1, "2026-12-26"),
  episode("22", "Late Show", 1, 3, "2027-01-08"),
];
const seasons = {
  "12:2": {episodes:[5, 6, 7, 8].map(number => ({episode:number, title:`Episode ${number}`, air_date:number === 5 ? "2026-12-06" : number === 6 ? "2026-12-13" : "2026-12-20", status:number < 7 ? "watched" : "", finale:number === 8, runtime:46}))},
  "18:1": {episodes:Array.from({length:8}, (_, index) => ({episode:index + 1, title:`Drop ${index + 1}`, air_date:"2026-12-26", runtime:50}))},
};

async function fixture(t, theme, width, requests = null) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:1300}, reducedMotion:"reduce", timezoneId:"UTC"});
  page.setDefaultTimeout(8000);
  await page.clock.install({time:new Date("2026-12-18T12:00:00Z")});
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const html = await page.evaluate(({source, theme, write}) => {
    const doc = new DOMParser().parseFromString(source, "text/html");
    doc.querySelectorAll("script").forEach(node => node.remove());
    if (theme !== "original") doc.documentElement.dataset.cwTheme = theme;
    else doc.documentElement.removeAttribute("data-cw-theme");
    doc.documentElement.className = theme === "original" ? "cw-theme-original" : `cw-theme-${theme === "flat-light" ? "light" : "dark"}`;
    doc.querySelector(theme === "original" ? "#cw-theme-flat-css" : "#cw-theme-original-css")?.remove();
    const boot = doc.createElement("script");
    boot.textContent = 'window.CW={AuthState:{read:()=>({isAdmin:true,permissions:{write:true}})},Meta:{peek:()=>null,batch:async()=>null}};';
    doc.body.append(boot);
    if (write !== null) Object.assign(doc.documentElement.dataset, {cwRole:"user", cwPermWrite:write ? "on" : "off"});
    for (const path of [...(write !== null ? ["js/item-actions"] : []), "helpers/view-cache", "helpers/media-meta", "helpers/mobile-experience", "helpers/card-actions", "helpers/airing-card", "helpers/selection-bar", "helpers/profile-datetime", "helpers/month-bar", "helpers/icon-select", "helpers/account-menu", "js/profile-page"]) {
      const script = doc.createElement("script");
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return "<!doctype html>" + doc.documentElement.outerHTML;
  }, {source:template, theme, write:requests ? requests.write !== false : null});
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
    if (requests && url.pathname.startsWith("/api/requests/")) {
      requests.calls.push(`${route.request().method()} ${url.pathname.split("/").pop()}${url.search}`);
      if (url.pathname.endsWith("/servers")) return route.fulfill({json:{ok:true, media_types:requests.types}});
      if (url.pathname.endsWith("/calendar")) return route.fulfill({json:requests.calendar()});
      requests.sent = route.request().postDataJSON();
      return route.fulfill({json:requests.reply});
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
  const soloCell = await cell("2026-12-13").boundingBox();
  const soloTile = await solo.boundingBox();
  assert.ok(soloTile.y - soloCell.y <= 5 && soloCell.y + soloCell.height - soloTile.y - soloTile.height <= 5, `Tile ${JSON.stringify(soloTile)} in ${JSON.stringify(soloCell)}`);
  const number = await cell("2026-12-13").locator(".cw-cal-num").boundingBox();
  assert.ok(number.y > soloTile.y && number.x > soloTile.x, "number sits on the tile");
  assert.match(await cell("2026-12-13").locator(".cw-cal-num").evaluate(node => getComputedStyle(node).color), /rgb\(255, 255, 255\)/);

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
  assert.equal(await busy.locator(".cw-cal-mosaic .cw-cal-chip.is-mini").count(), 3);
  assert.equal(await busy.locator(".cw-cal-mosaic .cw-cal-more.is-tile").textContent(), "+2 more");
  await busy.locator(".cw-cal-mosaic .cw-cal-still[src]").first().waitFor({state:"attached"});
  const mosaic = await busy.locator(".cw-cal-mosaic").boundingBox();
  const busyBox = await busy.boundingBox();
  assert.ok(mosaic.height > busyBox.height - 12, `Mosaic ${mosaic.height} in ${busyBox.height}`);

  const hint = cell("2026-12-18").locator(".cw-cal-hint");
  assert.match(await hint.textContent(), /^Next\s*The Institute\s*In 2 days$/);
  assert.equal(await page.locator(".cw-journal-facts .cw-cal-fact-art img").count(), 2);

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

for (const [theme, width] of [["original", 1600], ["flat-dark", 1600], ["flat-light", 1600], ["flat-dark", 390]]) test(`${theme} ${width}: Calendar week folds quiet days and shows artwork rows`, async t => {
  const {page} = await fixture(t, theme, width);
  const gaps = page.locator(".cw-cal-day.is-gap");
  await gaps.first().waitFor();
  assert.deepEqual(await gaps.evaluateAll(nodes => nodes.map(node => node.dataset.journalDays)), ["2026-12-14 2026-12-15", "2026-12-17", "2026-12-19"]);
  assert.equal((await gaps.first().textContent()).trim(), "14 Mon – 15 Tue · No episodes");
  assert.ok((await gaps.first().boundingBox()).height < 40);
  const today = page.locator('.cw-cal-day.is-today[data-journal-day="2026-12-18"]');
  assert.equal(await today.locator(".cw-cal-empty").textContent(), "No episodes");
  assert.equal(await today.evaluate(node => getComputedStyle(node).outlineStyle), "solid");

  const rows = page.locator(".cw-cal-row");
  assert.equal(await rows.count(), 6);
  await page.waitForFunction(() => document.querySelectorAll(".cw-cal-row-still[src]").length === 6);
  const box = await rows.first().locator(".cw-hist-cell--art").boundingBox();
  assert.ok(box.width > box.height * 1.6, `Art ${box.width}x${box.height}`);
  await page.locator('.cw-cal-row[data-calendar-key$="12:2:6"] .cw-cal-logo img.is-fit').waitFor();
  assert.equal(await page.locator('.cw-cal-row[data-calendar-key$="13:28:3"] .cw-cal-logo').count(), 0);
  const watched = page.locator(".cw-cal-row.is-watched");
  assert.equal(await watched.count(), 1);
  assert.match(await watched.locator(".cw-hist-cell--art>img").evaluate(img => getComputedStyle(img).filter), /grayscale/);
  assert.equal(await page.locator(".cw-cal-ahead").count(), 0);
  if (width > 760) assert.equal(await page.locator(".cw-journal-bar-art").count(), 2);
  if (process.env.CW_CALENDAR_SCREENSHOTS) {
    await mkdir(process.env.CW_CALENDAR_SCREENSHOTS, {recursive:true});
    await page.screenshot({path:`${process.env.CW_CALENDAR_SCREENSHOTS}/calendar-week-${theme}-${width}.png`, fullPage:true});
  }

  await page.locator('[data-calendar-step="1"]').click();
  await page.locator('[data-calendar-step="1"]').click();
  await page.locator(".cw-journal-period-title strong").filter({hasText:"Dec 27 – Jan 2"}).waitFor();
  assert.equal(await page.locator(".cw-cal-day.is-gap").count(), 1);
  const next = page.locator(".cw-cal-ahead .cw-cal-next");
  assert.equal(await next.count(), 1);
  assert.match(await next.textContent(), /Fri, Jan 8 · In 21 days\s*Late Show\s*S01E03 · Episode 3/);
  if (process.env.CW_CALENDAR_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_CALENDAR_SCREENSHOTS}/calendar-quiet-${theme}-${width}.png`, fullPage:true});
  await next.click();
  await page.locator(".cw-journal-period-title strong").filter({hasText:"Jan 3 – Jan 9"}).waitFor();
  assert.equal(await page.locator('.cw-cal-day[data-journal-day="2027-01-08"] .cw-cal-row').count(), 1);
  if (width <= 760) {
    await page.locator('[data-calendar-view="month"]').click();
    await page.locator('.cw-cal-day[data-journal-day="2027-01-08"] .cw-cal-row .cw-cal-row-still').waitFor({state:"attached"});
  }
});

test("Calendar Today button works in the phone month list when today has no episodes", async t => {
  const {page} = await fixture(t, "flat-dark", 390);
  await page.locator('[data-calendar-view="month"]').click();
  await page.locator(".cw-cal-day").first().waitFor();
  await page.locator("#my-calendar-today").click();
  const today = page.locator('.cw-cal-day.is-today[data-journal-day="2026-12-18"]');
  await today.and(page.locator(".is-flash")).waitFor();
  assert.ok(await page.evaluate(() => window.scrollY) > 0);
  assert.ok(await today.evaluate(node => node.getBoundingClientRect().top >= (document.querySelector("body>header")?.getBoundingClientRect().bottom || 0)));
  await page.locator('[data-calendar-step="1"]').click();
  assert.equal(await today.count(), 0);
  await page.locator("#my-calendar-today").click();
  await today.and(page.locator(".is-flash")).waitFor();
});

test("Calendar today hint opens the week of the next episode", async t => {
  const {page} = await fixture(t, "flat-dark", 1600);
  await openMonth(page);
  await page.locator('.cw-cal-cell[data-journal-day="2026-12-18"] .cw-cal-hint').click();
  await page.locator(".cw-journal-period-title strong").filter({hasText:"Dec 20 – Dec 26"}).waitFor();
  assert.equal(await page.locator('.cw-cal-day[data-journal-day="2026-12-20"] .cw-cal-row').count(), 2);
});

const sonarr = (extra = {}) => ({
  types:["show"], calls:[], sent:null, reply:{ok:true, results:[{provider:"SONARR", instance:"default", ok:true, outcome:"updated", searching:true}]},
  servers:[{server:"SONARR:default", label:"Sonarr", error:""}],
  rows:[
    {tmdb:12, season:2, episode:6, date:"2026-12-12", state:"available", on:[{server:"SONARR:default", id:1}]},
    {tmdb:13, season:28, episode:3, date:"2026-12-16", state:"missing", on:[{server:"SONARR:default", id:2}]},
    {tmdb:14, season:2, episode:1, date:"2026-12-16", state:"not_monitored", on:[{server:"SONARR:default", id:3}]},
    {tmdb:15, season:5, episode:2, date:"2026-12-16", state:"requested", on:[{server:"SONARR:default", id:4}]},
    {tmdb:16, season:3, episode:1, date:"2025-01-01", state:"missing", on:[{server:"SONARR:default", id:5}]},
  ],
  calendar() { return {ok:true, servers:this.servers, episodes:this.rows}; },
  ...extra,
});
const download = (page, key) => page.locator(`[data-calendar-download="${key}"]`);
const shot = async (page, name) => {
  if (!process.env.CW_CALENDAR_SCREENSHOTS) return;
  await mkdir(process.env.CW_CALENDAR_SCREENSHOTS, {recursive:true});
  await page.screenshot({path:`${process.env.CW_CALENDAR_SCREENSHOTS}/${name}.png`, fullPage:true});
};

for (const [theme, width] of [["original", 1600], ["flat-dark", 1000], ["flat-light", 1600], ["flat-dark", 390]]) test(`${theme} ${width}: Calendar shows what Sonarr has and gets the rest`, async t => {
  const requests = sonarr();
  const {page} = await fixture(t, theme, width, requests);
  await download(page, "12:2:6").getByText("Downloaded").waitFor();
  assert.deepEqual(requests.calls, ["GET servers", "GET calendar?start=2026-12-13&end=2026-12-19"]);
  assert.match(await download(page, "13:28:3").textContent(), /Missing.*Search$/);
  assert.match(await download(page, "14:2:1").textContent(), /Not monitored.*Monitor$/);
  assert.match(await download(page, "15:5:2").textContent(), /Will be downloaded$/);
  assert.match(await download(page, "16:3:1").textContent(), /^\s*download\s*Download$/);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
  await shot(page, `downloads-week-${theme}-${width}`);

  const filter = page.locator('[data-calendar-filter="missing"]');
  assert.equal(await filter.locator("[data-calendar-count]").textContent(), "1");
  await filter.click();
  assert.deepEqual(await page.locator(".cw-cal-row").evaluateAll(nodes => nodes.map(node => node.dataset.calendarKey)), ["13:28:3"]);
  await download(page, "13:28:3").getByRole("button", {name:"Search"}).click();
  await download(page, "13:28:3").getByText("Search started").waitFor();
  assert.deepEqual(requests.sent, {episodes:[{server:"SONARR:default", id:2}]});
  assert.equal(await download(page, "13:28:3").getByRole("button").count(), 0);
  await page.locator('[data-calendar-filter="all"]').click();
  await page.evaluate(() => { window.openManualWatchedModal = props => { window.asked = props; }; });
  await download(page, "16:3:1").getByRole("button", {name:"Download"}).click();
  const asked = await page.evaluate(() => JSON.parse(JSON.stringify(window.asked)));
  assert.deepEqual([asked.action, asked.item.tmdb, asked.item.type, asked.season, asked.episode], ["download", "16", "show", 3, undefined]);
  assert.equal(requests.calls.length, 3);
});

test("Calendar tells what a search did", async t => {
  const requests = sonarr();
  Object.assign(requests.reply.results[0], {search:{commands:[4], items:[2], since:"2026-12-16T12:00:00Z"}});
  const {page} = await fixture(t, "flat-dark", 1100, requests);
  await page.route("**/api/requests/mine/search?*", route => route.fulfill({json:{ok:true, done:true, broken:false, found:[]}}));
  assert.equal(await page.evaluate(() => typeof window.cxToast), "undefined");
  await download(page, "13:28:3").getByRole("button", {name:"Search"}).click();
  await page.locator(".cw-ia-toast").filter({hasText:/Nothing found for .*S28\.E3/}).waitFor();
  await download(page, "13:28:3").getByRole("button", {name:"Search"}).waitFor();
});

test("Calendar month tiles carry the download icon", async t => {
  const requests = sonarr();
  requests.rows.push({tmdb:19, season:4, episode:2, date:"2026-12-16", state:"missing", on:[{server:"SONARR:default", id:6}]});
  const {page} = await fixture(t, "flat-dark", 1600, requests);
  await openMonth(page);
  const tile = key => page.locator(`.cw-cal-chip[data-calendar-group="${key}"]`);
  await tile("12:2:6").locator('[data-mark="download_done"]').waitFor();
  assert.equal(await tile("19:4:2").locator('[data-mark="file_download_off"]').count(), 1);
  assert.match(await tile("19:4:2").getAttribute("aria-label"), /Missing$/);
  assert.equal(requests.calls.at(-1), "GET calendar?start=2026-12-01&end=2026-12-31");
  assert.equal(requests.calls.length <= 3, true);
  await shot(page, "downloads-month");
});

test("Calendar stays complete when Sonarr does not answer", async t => {
  const requests = sonarr({rows:[], servers:[{server:"SONARR:default", label:"Sonarr", error:"unreachable"}]});
  const {page} = await fixture(t, "flat-dark", 1100, requests);
  await page.locator("#my-calendar-notice").filter({hasText:"Sonarr could not be reached"}).waitFor();
  assert.equal(await page.locator(".cw-cal-row").count(), 6);
  assert.equal(await page.locator(".cw-cal-get").count(), 0);
  const filter = page.locator('[data-calendar-filter="missing"]');
  assert.equal(await filter.locator("[data-calendar-count]").textContent(), "");
  await filter.click();
  assert.match(await page.locator("#my-calendar-feed").textContent(), /Sonarr could not be reached/);
  requests.servers = [{server:"SONARR:default", label:"Sonarr", error:""}];
  await page.locator('[data-calendar-step="1"]').click();
  await page.locator("#my-calendar-feed").filter({hasText:"No missing episodes in this period."}).waitFor();
});

test("Calendar only shows icons without write access and nothing without a server", async t => {
  const viewer = await fixture(t, "flat-dark", 1100, sonarr({write:false}));
  await download(viewer.page, "13:28:3").getByText("Missing").waitFor();
  assert.equal(await viewer.page.locator(".cw-cal-get").count(), 0);
  const requests = sonarr({types:["movie"]});
  const {page} = await fixture(t, "flat-dark", 1100, requests);
  await page.locator(".cw-cal-row").first().waitFor();
  await page.waitForTimeout(500);
  assert.deepEqual(requests.calls, ["GET servers"]);
  assert.equal(await page.locator('[data-calendar-filter="missing"]').isVisible(), false);
  assert.equal(await page.locator('.cw-cal-row [data-download], .cw-cal-get').count(), 0);
});
