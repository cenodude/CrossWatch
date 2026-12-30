/* tests/tablet-layout.browser.mjs */
/* CrossWatch - Home, Settings, Captures and window layouts between phone and desktop widths */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import './i18n-browser-setup.mjs';
import test from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {chromium} from "playwright";
import {englishFrontendSource} from './i18n-test-helper.mjs';

const source = englishFrontendSource();
const start = source.indexOf("<!doctype html>");
const html = source.slice(start, source.indexOf("</html>", start) + 7);
const types = {css: "text/css", js: "text/javascript", svg: "image/svg+xml", woff2: "font/woff2"};
const widths = [768, 820, 1024, 1180];

async function open(t, theme, show) {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport: {width: 1024, height: 900}, hasTouch: true});
  const markup = await page.evaluate(({html, theme, show}) => {
    const doc = new DOMParser().parseFromString(html, "text/html");
    doc.querySelectorAll("script,style,#cw-main-loading").forEach(el => el.remove());
    doc.querySelectorAll("*").forEach(el => [...el.attributes].filter(attr => attr.name.startsWith("on")).forEach(attr => el.removeAttribute(attr.name)));
    if (theme !== "original") doc.documentElement.dataset.cwTheme = theme;
    doc.documentElement.className = `cw-theme-${{original: "original", "flat-dark": "dark", "flat-light": "light"}[theme]}`;
    doc.documentElement.dataset.tab = show === "ops-card" ? "main" : show.replace("page-", "");
    doc.querySelector(theme === "original" ? "#cw-theme-flat-css" : "#cw-theme-original-css")?.remove();
    doc.querySelector("#layout").classList.toggle("full", show !== "ops-card");
    for (const el of doc.querySelector("#layout").children) el.classList.toggle("hidden", el.id !== show);
    return `<!doctype html>${doc.documentElement.outerHTML}`;
  }, {html, theme, show});
  await page.route("https://tablet.test/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.startsWith("/api/")) return route.fulfill({json: {ok: true}});
    if (!path.startsWith("/assets/")) return route.fulfill({contentType: "text/html", body: markup});
    try { return route.fulfill({body: await readFile(new URL(`..${path}`, import.meta.url)), contentType: types[path.split(".").pop()] || "application/octet-stream"}); }
    catch { return route.fulfill({status: 404, body: ""}); }
  });
  await page.goto("https://tablet.test/");
  await page.evaluate(() => document.fonts.ready);
  return page;
}

const boxes = (page, selector) => page.locator(selector).evaluateAll(nodes => nodes.filter(el => el.getClientRects().length).map(el => {
  const {left, right, top, bottom, width, height} = el.getBoundingClientRect();
  return {left, right, top, bottom, width, height};
}));
const rows = list => new Set(list.map(box => Math.round(box.top + box.height / 2))).size;

for (const theme of ["original", "flat-dark", "flat-light"]) {
  test(`${theme}: Home keeps the desktop header, cards and buttons on tablets`, async t => {
    const page = await open(t, theme, "ops-card");
    await page.addScriptTag({url: "/assets/js/schedulerbanner.js"});
    await page.waitForFunction(() => document.querySelector("#sched-banner-css"));
    await page.evaluate(() => {
      const badges = document.querySelector("#conn-badges");
      badges.classList.add("vip-badges");
      badges.innerHTML = '<div class="conn-item"><div class="conn-pill ok"><span class="conn-provider-visual"></span></div></div>'.repeat(15);
      document.querySelector("#ux-lanes").innerHTML = `<div class="lanes lanes-count-6">${'<div class="lane lane-size-small"><div class="lane-h"><div class="lane-title">Watchlist</div></div></div>'.repeat(6)}</div>`;
    });
    for (const width of widths) {
      await page.setViewportSize({width, height: 900});
      const [title] = await boxes(page, "#sync-heading .sb-title");
      const [side] = await boxes(page, "#ops-card .cw-main-card-head-side");
      const [copy] = await boxes(page, "#sync-heading");
      const [card] = await boxes(page, "#ops-card");
      assert.ok(side.left >= copy.right - 1 && side.top < title.bottom, `${width}: providers beside the title`);
      assert.ok(copy.width >= 240 && card.right - side.right < 40, `${width}: header uses both sides`);
      assert.equal(rows(await boxes(page, "#ops-card .lane")), 2, `${width}: three cards in a row`);
      assert.equal(rows(await boxes(page, "#ops-card .action-buttons>*")), 1, `${width}: buttons on one line`);
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), `${width}: no sideways scrolling`);
    }
  });

  test(`${theme}: Settings menu and page titles fit on tablets`, async t => {
    const page = await open(t, theme, "page-settings");
    for (const width of widths) {
      await page.setViewportSize({width, height: 900});
      for (const pane of ["providers", "sync", "scrobbler", "scheduling"]) {
        await page.evaluate(pane => document.querySelectorAll(".cw-settings-pane,.cw-settings-nav-btn").forEach(el => el.classList.toggle("active", el.dataset.pane === pane)), pane);
        const menu = await boxes(page, ".cw-settings-nav-btn");
        assert.equal(menu.length, 7);
        assert.equal(rows(menu), 1, `${width}: menu on one line`);
        assert.ok(menu.every(box => box.left >= 0 && box.right <= width && box.height >= 44 && box.height < 70), `${width}: every menu item visible`);
        assert.deepEqual(await page.locator(".cw-settings-nav-btn strong").evaluateAll(nodes => nodes.filter(el => el.scrollWidth > el.clientWidth + 1).map(el => el.textContent)), [], `${width}: full menu labels`);
        const [nav] = await boxes(page, ".cw-settings-nav-list");
        const [hero] = await boxes(page, ".cw-settings-pane.active .cw-settings-hero");
        const [copy] = await boxes(page, ".cw-settings-pane.active .cw-settings-hero>div:first-child");
        assert.ok(hero.top - nav.bottom <= 24, `${width} ${pane}: no empty space under the menu`);
        assert.ok(copy.width >= 240, `${width} ${pane}: title has room (${Math.round(copy.width)}px)`);
      }
    }
  });

  test(`${theme}: Captures totals leave no empty spot on tablets`, async t => {
    const page = await open(t, theme, "page-snapshots");
    await page.evaluate(() => {
      const root = document.querySelector("#page-snapshots");
      root.innerHTML = `<div class="ss-topstats">${'<div class="ss-summary-card"><div class="ss-summary-icon"></div><div class="ss-summary-copy"><div class="ss-summary-label">Total captures</div><div class="ss-summary-value">0</div><div class="ss-summary-sub">Across all providers</div></div></div>'.repeat(5)}</div>`;
    });
    for (const width of widths) {
      await page.setViewportSize({width, height: 900});
      const cards = await boxes(page, ".ss-summary-card");
      assert.equal(rows(cards), 2);
      assert.ok(Math.abs(cards[2].right - cards[4].right) < 1.5, `${width}: both rows end at the same edge`);
    }
  });

  test(`${theme}: Settings windows use the tablet width`, async t => {
    const page = await open(t, theme, "page-settings");
    await page.evaluate(() => {
      const choices = (count, compact) => `<div class="cw-ai-choices${compact}">${'<button class="cw-ai-choice"><strong>Claude Desktop</strong><small>Cloud, free tier, recommended</small></button>'.repeat(count)}</div>`;
      const ai = document.createElement("div");
      ai.id = "test-ai";
      ai.className = "cw-ai-grid";
      ai.innerHTML = `<div class="cw-ai-panel">${choices(6, "")}</div><div class="cw-ai-panel">${choices(8, " cw-ai-choices-compact")}</div>`;
      document.querySelector("#page-settings").prepend(ai);
      const shell = document.createElement("div");
      shell.innerHTML = `<div class="cx-modal-shell cx-shell-scrm" data-scrm-tab="filters"><div class="cx-card scrm-modal"><div class="scrm-body"><div class="scrm-panel-shell"><nav class="scrm-nav"></nav><div class="scrm-content"><section class="scrm-panel active" data-panel="filters"><div class="scrm-filter-row"><div class="scrm-filter-row-copy"><strong>Username whitelist</strong></div><textarea class="input scrm-filter-text"></textarea><div class="scrm-filter-tools"><button>+</button></div></div></section></div></div></div></div></div>
        <div class="cx-modal-shell tls-modal-shell"><div class="cw-tls"><div class="cx-head"><div class="head-left"><div class="titles"><div class="title">TLS / HTTPS</div></div></div><div class="head-actions"><button class="btn">Close</button></div></div></div></div>`;
      document.body.append(shell);
    });
    for (const width of widths) {
      await page.setViewportSize({width, height: 768});
      const cut = await page.locator("#test-ai strong,#test-ai small").evaluateAll(nodes => nodes.filter(el => el.scrollWidth > el.clientWidth + 1).length);
      assert.equal(cut, 0, `${width}: AI help choices are readable`);
      const [filter] = await boxes(page, ".scrm-filter-text");
      assert.ok(filter.width >= 260, `${width}: filter box has room (${Math.round(filter.width)}px)`);
      const [title] = await boxes(page, ".cw-tls .titles");
      const [close] = await boxes(page, ".cw-tls .head-actions");
      assert.ok(title.left < width / 4 && close.left > title.right && close.top < title.bottom, `${width}: title and Close on one line`);
    }
  });

  test(`${theme}: Sync direction stays inside the pair window on tablets`, async t => {
    const page = await open(t, theme, "page-settings");
    await page.addStyleTag({url: "/assets/js/modals/pair-config/styles.css"});
    await page.evaluate(() => {
      const shell = document.createElement("div");
      shell.innerHTML = `<div class="cx-modal-shell pair-config-modal"><div id="cx-modal" class="cx-card"><div class="cx-body"><div class="flow-card"><div class="flow-head">
        <div class="flow-copy"><div class="flow-title">Synchronisatie <span>Eenrichting</span></div></div>
        <div class="flow-control-row"><div class="cx-user-profile-slot"><div class="cx-user-profile-row"></div></div><div class="flow-mode-inline"><div class="seg"><input type="radio" name="m" id="m1" checked><label for="m1">Eenrichting</label><input type="radio" name="m" id="m2"><label for="m2">Tweezijdig</label></div></div></div>
      </div></div></div></div></div>`;
      document.body.append(shell);
    });
    for (const profile of ["", "Alexandra and the children in the living room upstairs"]) {
      await page.evaluate(name => {
        document.querySelector(".cx-user-profile-slot").innerHTML = name ? `<div class="cx-user-profile-row"><div class="cx-user-profile-display"><span class="material-symbols-rounded">account_circle</span><span>${name}</span></div></div>` : "";
      }, profile);
      for (const width of widths) {
        await page.setViewportSize({width, height: 900});
        const [card] = await boxes(page, ".flow-card");
        const [mode] = await boxes(page, ".flow-mode-inline");
        const [copy] = await boxes(page, ".flow-copy");
        assert.ok(mode.left >= card.left - 1 && mode.right <= card.right + 1, `${width} ${profile}: direction buttons fit (${Math.round(mode.right - card.right)}px)`);
        if (!profile && width <= 980) assert.ok(mode.top < copy.bottom, `${width}: one line without a profile`);
      }
    }
  });

  test(`${theme}: Advanced schedule stays inside its card on tablets`, async t => {
    const page = await open(t, theme, "page-settings");
    await page.addScriptTag({url: "/assets/js/scheduler.js"});
    await page.evaluate(() => window.loadScheduling());
    await page.waitForSelector("#sched_advanced_mount .sch-adv", {state: "attached"});
    await page.evaluate(() => {
      document.querySelectorAll(".cw-settings-pane").forEach(el => el.classList.toggle("active", el.dataset.pane === "scheduling"));
      document.querySelector("#sched-provider-raw").classList.remove("hidden");
    });
    for (const width of widths) {
      await page.setViewportSize({width, height: 900});
      const [card] = await boxes(page, "#sched_advanced_mount .sch-adv");
      const tables = await boxes(page, "#sched_advanced_mount table,#sched_advanced_mount td>*");
      assert.ok(tables.length > 0, `${width}: tables are shown`);
      assert.ok(tables.every(box => box.right <= card.right + 1 && box.left >= card.left - 1), `${width}: nothing sticks out`);
      const heads = await boxes(page, "#sched_advanced_mount td>.sch-cell-head");
      assert.equal(heads.length > 0, width <= 980, `${width}: field names move into the row only when it is stacked`);
    }
  });
}
