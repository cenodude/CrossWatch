/* tests/downloads-library.browser.mjs */
/* CrossWatch - Library tab behaviour with large libraries, changes for many titles and outages */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import "./i18n-browser-setup.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { chromium } from "playwright";
import { fromQuery, queryOf, splitIds } from "../assets/js/downloads/library.js";

const HOST = "https://downloads-library.test";
const features = ["queue", "health", "missing", "activity"];
const films = { id: "FILMS:default", kind: "films", name: "Films", label: "Films", media_type: "movie", features, setup_needed: false };
const shows = { id: "SHOWS:default", kind: "shows", name: "Shows", label: "Shows", media_type: "show", features, setup_needed: false };
const film = (id, extra = {}) => ({
  server: films.id, id, type: "movie", tmdb: id, tvdb: 0, title: `Film ${String(id).padStart(4, "0")}`, year: 2000, monitored: true, status: "complete", have: 1, total: 1, size: 1024 ** 3, added: 1700000000,
  quality: "", profile: "HD", tags: [], watched: "no", last_at: 0, rating: 0, wanted: false, dropped: false, ...extra,
});
const show = (id, extra = {}) => film(id, { server: shows.id, type: "show", title: `Show ${id}`, status: "partly", have: 3, total: 9, ended: false, new_seasons: true, ...extra });

async function fixture(t, { titles = [film(1, { title: "<b>Heat</b>" }), film(2, { monitored: false }), show(3)], phone = false, overview = {}, answer = null } = {}) {
  const browser = await chromium.launch({ headless: true });
  t.after(() => browser.close());
  const page = await browser.newPage({ viewport: { width: phone ? 390 : 1400, height: phone ? 760 : 900 }, isMobile: phone, hasTouch: phone, reducedMotion: "reduce" });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const state = { titles, reads: [], posts: [], filters: [], overview, answer, info: { reading: false, personal: true } };
  await page.route(`${HOST}/**`, async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    if (path === "/") {
      return route.fulfill({ contentType: "text/html", body: `<!doctype html><html class="cw-theme-dark" data-cw-theme="flat-dark"><head><meta name="viewport" content="width=device-width,initial-scale=1"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>*{box-sizing:border-box}body{margin:0;padding:0 14px}.material-symbols-rounded{width:20px;overflow:hidden}</style></head><body><section id="page-downloads"></section>
        <script>window.calls=[];window.cxToast=(text,ok)=>calls.push({toast:text,ok:ok!==false});window.confirm=(text)=>{calls.push({ask:text});return window.agree!==false};window.CW=Object.assign(window.CW||{},{ProfileMediaModal:{canOpen:()=>true,open:(item)=>calls.push({opened:item.title})},CardActions:{open:(node,entries,options)=>{window.menu=entries;calls.push({menu:options.title,entries:entries.map((row)=>row.section?"# "+row.section:row.label)})}}});</script>
        <script type="module">import "/assets/js/downloads/index.js";await window.DownloadsPage.mount(document.getElementById("page-downloads"));window.ready=true;</script></body></html>` });
    }
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({ body: await readFile(new URL(`..${path}`, import.meta.url)), contentType: path.endsWith(".css") ? "text/css" : path.endsWith(".svg") ? "image/svg+xml" : "text/javascript" }); }
      catch { return route.fulfill({ status: 404, body: "" }); }
    }
    if (!path.startsWith("/api/")) return route.fulfill({ contentType: "image/svg+xml", body: '<svg xmlns="http://www.w3.org/2000/svg" width="2" height="3"/>' });
    const name = path.split("/center/")[1] || "watchlist";
    const ask = Object.fromEntries(url.searchParams);
    const hits = () => state.titles.filter((row) => (!ask.monitored || row.monitored === (ask.monitored === "yes")) && (!ask.type || row.type === ask.type) && (!ask.q || row.title.toLowerCase().includes(ask.q.toLowerCase())));
    if (request.method() === "POST") {
      const body = request.postDataJSON();
      state.posts.push([name, body]);
      if (name === "library/filters") {
        if (body.remove) state.filters = state.filters.filter((row) => row.id !== body.remove);
        else state.filters.push({ id: state.filters.length + 1, name: body.name, query: body.query });
        return route.fulfill({ json: { ok: true, filters: state.filters } });
      }
      const special = state.answer?.(body);
      if (special) return route.fulfill({ json: special });
      if (!["monitor", "unmonitor"].includes(body.op)) return route.fulfill({ json: { ok: true, error: "", message: "", search: null, undo: [] } });
      const on = body.op === "monitor";
      const changed = state.titles.filter((row) => row.server === body.server && body.ids.includes(row.id) && row.monitored !== on).map((row) => { row.monitored = on; return row.id; });
      return route.fulfill({ json: { ok: true, error: "", message: "", search: null, undo: changed.length ? [{ op: on ? "unmonitor" : "monitor", value: "", server: body.server, ids: changed }] : [] } });
    }
    if (name === "library") {
      state.reads.push(ask);
      const found = hits();
      const from = Number(ask.offset);
      const body = { ok: true, offset: from, items: found.slice(from, from + Number(ask.limit)) };
      if (!from) Object.assign(body, { total: found.length, size: 5 * 1024 ** 3, filters: state.filters, ...state.info, choices: [{ server: films.id, quality: [{ id: 1, name: "HD" }, { id: 2, name: "4K" }], tags: ["keep"], folders: ["/movies"] }, { server: shows.id, quality: [{ id: 4, name: "TV" }], tags: [], folders: ["/tv"] }],
        servers: [films, shows].map((server) => ({ server: server.id, label: server.label, checked_at: 1700000000, refreshing: false, error: "", ...state.overview[server.id] })) });
      if (ask.q === "slow") await new Promise((resolve) => setTimeout(resolve, 700));
      return route.fulfill({ json: body });
    }
    if (name === "library/ids") return route.fulfill({ json: { ok: true, ids: Object.groupBy ? Object.fromEntries(Object.entries(Object.groupBy(hits(), (row) => row.server)).map(([key, rows]) => [key, rows.map((row) => row.id)])) : {} } });
    const json = { servers: { servers: [films, shows], profiles: [] }, queue: { transfers: [] }, state: { health: [], storage: [] }, next: { shows: [] }, watchlist: { items: [] }, autopilot: { settings: {}, limits: {}, running: [], log: [], watchlist: { accounts: [], go: 0, wait: 0, waiting: [], per_day: 25 } }, missing: { items: [], page_size: 50, total: 0 }, search: { done: true, broken: false, found: [{ id: 3, quality: "HD" }] } }[name];
    return route.fulfill({ json: { ok: true, ...json } });
  });
  await page.goto(`${HOST}/#downloads?view=library`);
  await page.waitForFunction(() => window.ready);
  await page.waitForSelector("[data-rows] [data-cell]");
  return { page, state, calls: () => page.evaluate(() => window.calls), pick: (title) => page.locator("[data-rows] > [data-cell]", { hasText: title }).locator("input").check({ force: true }), titles: () => page.locator("[data-rows] strong").allTextContents() };
}

const many = (count) => Array.from({ length: count }, (_, index) => film(index + 1));

test("a filter survives being saved as text", () => {
  const text = queryOf({ watched: "yes", status: "complete,partly" }, "size", true);
  assert.deepEqual(fromQuery(text), { filters: { watched: "yes", status: "complete,partly" }, order: "size", down: true });
  assert.deepEqual(fromQuery("order=__proto__&evil=1"), { filters: {}, order: "title", down: false });
  assert.equal(queryOf({}, "title", false), "");
});

test("titles are sent per server and at most a hundred at a time", () => {
  const steps = splitIds([...Array.from({ length: 230 }, (_, index) => `RADARR:default|${index + 1}`), "SONARR:a|b|7"]);
  assert.deepEqual(steps.map((step) => [step.server, step.ids.length]), [["RADARR:default", 100], ["RADARR:default", 100], ["RADARR:default", 30], ["SONARR:a|b", 1]]);
  assert.deepEqual(steps.at(-1).ids, [7]);
});

test("every title is there, escaped, and opens its own window", async (t) => {
  const { page, calls, titles } = await fixture(t);
  assert.deepEqual(await titles(), ["<b>Heat</b>", "Film 0002", "Show 3"]);
  const tag = page.locator(".dlc-tile-tags>b").filter({ hasText: "Not monitored" });
  assert.equal(await tag.count(), 1);
  const width = () => tag.locator(".dlc-sr").evaluate((label) => label.getBoundingClientRect().width);
  assert.equal(await width(), 1);
  await tag.hover();
  assert.equal(await width() > 60, true);
  await page.locator('[data-act="lib-open"]').first().click();
  assert.deepEqual(await calls(), [{ opened: "<b>Heat</b>" }]);
  await page.locator('[data-act="lib-mode"][data-value="list"]').click();
  assert.deepEqual(await titles(), ["<b>Heat</b>", "Film 0002", "Show 3"]);
  await page.locator('[data-act="lib-column"][data-value="size"]').click();
  await page.waitForSelector('th.is-size[aria-sort="descending"]');
});

test("a large library loads while you scroll and can be changed at once", async (t) => {
  const { page, state, calls, pick, titles } = await fixture(t, { titles: many(1230) });
  assert.equal(await page.locator(".dlc-lib-head strong").textContent(), "1,230 titles");
  assert.equal((await titles()).length, 60);
  await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
  await page.waitForFunction(() => document.querySelectorAll("[data-rows] > li").length > 60);
  const shown = await titles();
  assert.equal(new Set(shown).size, shown.length);
  await pick("Film 0001");
  await page.locator('[data-act="pick-all"]').evaluate((node) => node.click());
  await page.waitForFunction(() => document.querySelector(".cw-selection-count strong").textContent === "1,230");
  await page.evaluate(() => { window.agree = false; });
  await page.locator('[data-act="lib-act"][data-op="unmonitor"]').click();
  assert.equal(state.posts.length, 0);
  await page.evaluate(() => { window.agree = true; });
  await page.locator('[data-act="lib-act"][data-op="unmonitor"]').click();
  await page.waitForSelector(".dlc-undo");
  assert.deepEqual((await calls()).at(-1), { ask: "This changes 1,230 titles." });
  assert.equal(state.posts.length, 13);
  assert.ok(state.posts.every(([, body]) => body.ids.length <= 100));
  assert.match(await page.locator(".dlc-undo strong").textContent(), /1,230 titles changed/);
  await page.locator('[data-act="lib-undo"]').click();
  await page.waitForSelector(".dlc-undo", { state: "detached" });
  assert.ok(state.titles.every((row) => row.monitored));
});

test("only titles that really changed are put back", async (t) => {
  const { page, state, pick } = await fixture(t);
  await pick("Heat");
  await pick("Film 0002");
  await page.locator('[data-act="lib-act"][data-op="unmonitor"]').click();
  await page.waitForSelector(".dlc-undo");
  await page.locator('[data-act="lib-undo"]').click();
  await page.waitForFunction(() => window.calls.some((call) => call.toast === "Everything is back as it was."));
  assert.deepEqual(state.posts.map(([, body]) => [body.op, body.ids]), [["unmonitor", [1, 2]], ["monitor", [1]]]);
});

test("one server that fails does not stop the other, and says so", async (t) => {
  const { page, state, calls, pick } = await fixture(t, { answer: (body) => (body.server === films.id ? { ok: false, error: "timeout", undo: [] } : null) });
  for (const title of ["Heat", "Show 3"]) await pick(title);
  await page.locator('[data-act="lib-act"][data-op="unmonitor"]').click();
  await page.waitForSelector(".dlc-undo");
  assert.match((await calls()).at(-1).toast, /^1 of 2 done\./);
  assert.equal((await calls()).at(-1).ok, false);
  assert.match(await page.locator(".dlc-undo strong").textContent(), /1 title changed/);
  assert.deepEqual(state.titles.map((row) => row.monitored), [true, false, false]);
});

test("quality is chosen per server and new seasons only for shows", async (t) => {
  const { page, state, calls, pick } = await fixture(t);
  for (const title of ["Heat", "Show 3"]) await pick(title);
  await page.locator('[data-act="lib-more"]').click();
  assert.deepEqual((await calls()).at(-1).entries, ["Quality profile", "Add a tag", "Remove a tag", "Monitor new seasons", "Do not monitor new seasons", "Delete files", "Remove from Films and Shows"]);
  await page.evaluate(() => window.menu[0].run());
  await page.waitForFunction(() => window.calls.at(-1).entries?.length === 5 && window.calls.at(-1).entries[0].startsWith("#"));
  assert.deepEqual((await calls()).at(-1).entries, ["# Movies", "HD", "4K", "# Shows", "TV"]);
  await page.evaluate(() => window.menu[2].run());
  await page.waitForFunction(() => window.calls.at(-1).toast === "Nothing had to change.");
  assert.deepEqual(state.posts, [["library/act", { server: films.id, ids: [1], op: "quality", value: 2 }]]);
});

async function withConfirm(page, answer) {
  await page.addScriptTag({ url: "/assets/js/item-actions.js" });
  await page.evaluate((value) => { window.CW.MobileUI = { ...window.CW.MobileUI, confirm: async (options) => { calls.push({ confirm: options }); return value; } }; }, answer);
}

test("files and titles are only deleted after a clear yes", async (t) => {
  const { page, state, calls, pick } = await fixture(t, { answer: (body) => (body.ids && !body.op ? { ok: true, held: 1, size: 1024 ** 3 } : body.op ? { ok: true, undo: [], done: body.ids.length, skipped: 0, size: 1024 ** 3, stopped: false } : null) });
  await withConfirm(page, false);
  for (const title of ["Heat", "Show 3"]) await pick(title);
  const choose = async (label) => { await page.locator('[data-act="lib-more"]').click(); await page.evaluate((text) => window.menu.find((entry) => entry.label.startsWith(text)).run(), label); };
  await choose("Remove from");
  await page.waitForFunction(() => window.calls.at(-1).confirm);
  const asked = (await calls()).at(-1).confirm;
  assert.equal(asked.message, "2 titles are removed from Films and Shows.\n\nCrossWatch cannot undo this.");
  assert.deepEqual(asked.checks.map((row) => [row.name, !!row.checked]), [["files", false], ["block", true]]);
  assert.deepEqual(state.posts, [["library/size", { ids: { [films.id]: [1], [shows.id]: [3] } }]]);
  await withConfirm(page, { files: true, block: false });
  await choose("Remove from");
  await page.waitForFunction(() => window.calls.at(-1).toast);
  assert.equal((await calls()).at(-1).toast, "2 titles removed from Films and Shows. 2 GB freed.");
  assert.deepEqual(state.posts.slice(-2).map(([, body]) => body), [films, shows].map((server) => ({ server: server.id, ids: [server === films ? 1 : 3], op: "remove", value: { files: true, block: false } })));
  assert.equal(await page.locator(".dlc-undo").count(), 0);
});

test("titles that could not be deleted are counted and the rest goes on", async (t) => {
  const titles = Array.from({ length: 24 }, (_, index) => film(index + 1));
  const { page, state, calls, pick } = await fixture(t, { titles, answer: (body) => (body.ids && !body.op ? { ok: true, held: 24, size: 1024 ** 3 } : body.op ? body.ids.includes(1) ? { ok: false, error: "server_error", message: "Unable to delete movie file", undo: [], done: 9, skipped: 0, size: 0, stopped: false } : { ok: true, undo: [], done: body.ids.length, skipped: 0, size: 0, stopped: false } : null) });
  await withConfirm(page, true);
  await pick("Film 0001");
  await page.evaluate(() => document.querySelector('[data-act="pick-all"]').click());
  await page.locator('[data-act="lib-more"]').click();
  await page.evaluate(() => window.menu.find((entry) => entry.label === "Delete files").run());
  await page.waitForFunction(() => window.calls.at(-1).toast);
  assert.deepEqual((await calls()).at(-1), { toast: "23 of 24 done. Unable to delete movie file", ok: false });
  assert.deepEqual(state.posts[0], ["library/size", { ids: { [films.id]: titles.map((row) => row.id) } }]);
  assert.deepEqual(state.posts.slice(1).map(([, body]) => body.ids.length), [10, 10, 4]);
});

test("a search has a limit and shows its result on the cover", async (t) => {
  const searched = (body) => (body.op === "search" ? { ok: true, undo: [], search: { commands: [9], items: body.ids, since: "2026-12-27T00:00:00Z", whole: true } } : null);
  const { page, state, calls } = await fixture(t, { titles: [show(3), ...Array.from({ length: 30 }, (_, index) => show(index + 10))], answer: searched });
  await page.locator('[data-cell="SHOWS:default|3"] input').first().check({ force: true });
  await page.locator('[data-act="pick-all"]').evaluate((node) => node.click());
  await page.locator('[data-act="lib-act"][data-op="search"]').click();
  assert.deepEqual((await calls()).at(-1), { toast: "Search for at most 100 movies and 25 shows at a time.", ok: false });
  assert.equal(state.posts.length, 0);
  await page.locator('[data-act="pick-none"]').click();
  await page.locator('[data-cell="SHOWS:default|3"] input').first().check({ force: true });
  await page.locator('[data-act="lib-act"][data-op="search"]').click();
  await page.waitForSelector(".dlc-tile.is-searching");
  await page.waitForSelector(".dlc-tile.is-found", { timeout: 9000 });
  assert.deepEqual((await calls()).at(-1), { toast: "Found Show 3. It is on its way.", ok: true });
});

test("a late answer never replaces a newer search", async (t) => {
  const { page, titles } = await fixture(t);
  await page.locator("[data-query]").fill("slow");
  await page.waitForTimeout(250);
  await page.locator("[data-query]").fill("show");
  await page.waitForFunction(() => document.querySelectorAll("[data-rows] > li").length === 1);
  await page.waitForTimeout(800);
  assert.deepEqual(await titles(), ["Show 3"]);
});

test("the saved list shows at once and fills in when the servers answered", async (t) => {
  const { page, state, titles } = await fixture(t, { overview: { [films.id]: { refreshing: true } } });
  assert.equal(await page.locator(".dlc-lib-head .dlc-spin").count(), 1);
  state.titles.push(film(9));
  state.overview = { [shows.id]: { error: "unreachable" } };
  await page.waitForFunction(() => document.querySelectorAll("[data-rows] > li").length === 4);
  assert.equal(state.reads.at(-1).wait, "true");
  assert.equal(await page.locator(".dlc-lib-head .dlc-spin").count(), 0);
  assert.equal(await page.locator('[data-slot="library-errors"] .dlc-trouble').count(), 1);
  assert.equal((await titles()).length, 4);
  const reads = state.reads.length;
  await page.waitForTimeout(2300);
  assert.equal(state.reads.length, reads);
});

test("a list that was still being read goes on when the window is seen again", async (t) => {
  const { page, state } = await fixture(t, { overview: { [films.id]: { refreshing: true } } });
  const hide = (hidden) => page.evaluate((value) => { Object.defineProperty(document, "hidden", { configurable: true, value }); document.dispatchEvent(new Event("visibilitychange")); }, hidden);
  await hide(true);
  await page.waitForTimeout(2300);
  state.titles.push(film(9));
  state.overview = {};
  await hide(false);
  await page.waitForFunction(() => document.querySelectorAll("[data-rows] > li").length === 4);
  assert.equal(await page.locator(".dlc-lib-head .dlc-spin").count(), 0);
  const reads = state.reads.length;
  await hide(true);
  await hide(false);
  await page.waitForTimeout(200);
  assert.equal(state.reads.length, reads);
});

test("a page that could not be read is said above the titles", async (t) => {
  const { page } = await fixture(t, { titles: many(130) });
  await page.waitForFunction(() => document.querySelectorAll("[data-rows] > li").length === 60);
  await page.route("**/center/library?**", (route) => route.fulfill({ status: 500, body: "" }));
  await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
  await page.waitForSelector('[data-slot="library-errors"] .dlc-trouble');
  assert.equal(await page.locator("[data-rows] > li").count(), 60);
});

test("filters are chosen in one sheet, can be kept and removed", async (t) => {
  const { page, state, titles } = await fixture(t);
  await page.locator('[data-act="lib-filters"]').click();
  await page.locator('[data-lib-field="monitored"]').selectOption("no");
  await page.waitForFunction(() => document.querySelector("[data-lib-total]").textContent === "Show 1 title");
  await page.locator('.dlc-dialog [data-act="sheet-close"].primary').click();
  assert.deepEqual(await titles(), ["Film 0002"]);
  await page.locator('[data-act="lib-save"]').click();
  await page.locator('.dlc-dialog input[name="name"]').fill("Not followed");
  await page.keyboard.press("Enter");
  await page.waitForSelector('[data-act="lib-forget"]');
  assert.deepEqual(state.posts, [["library/filters", { name: "Not followed", query: "monitored=no" }]]);
  await page.locator('[data-act="lib-drop"]').click();
  await page.waitForFunction(() => document.querySelectorAll("[data-rows] > li").length === 3);
  assert.equal(await page.locator('[data-act="lib-preset"]').count(), 0);
  await page.locator('[data-act="lib-filters"]').click();
  await page.locator('.dlc-dialog [data-act="lib-preset"]', { hasText: "Not followed" }).click();
  await page.waitForFunction(() => document.querySelectorAll("[data-rows] > li").length === 1 && !document.querySelector(".dlc-dialog"));
  await page.locator('[data-act="lib-filters"]').click();
  assert.equal(await page.locator('.dlc-dialog [data-act="lib-preset"].active').textContent(), "Not followed");
  assert.equal(await page.locator('[data-lib-field="monitored"]').inputValue(), "no");
  await page.locator('.dlc-dialog [data-act="sheet-close"].primary').click();
  await page.locator('[data-act="lib-forget"]').click();
  await page.waitForSelector('[data-act="lib-save"]');
  await page.locator('[data-act="lib-filters"]').click();
  assert.equal(await page.locator('[data-act="lib-preset"]').count(), 0);
});

test("without watch data nothing asks for it, and no title is hidden on a phone", async (t) => {
  const { page, state } = await fixture(t, { phone: true });
  state.info = { reading: false, personal: false };
  await page.locator('[data-act="type"][data-value="movie"]').click();
  await page.waitForFunction(() => document.querySelectorAll("[data-rows] > li").length === 2);
  await page.locator('[data-act="lib-filters"]').click();
  assert.equal(await page.locator('[data-lib-field="watched"], [data-lib-field="run"]').count(), 0);
  await page.locator('.dlc-dialog [data-act="sheet-close"].primary').click();
  await page.locator('[data-act="lib-mode"][data-value="list"]').click();
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), true);
  assert.equal(await page.locator(".dlc-lib-status").first().isVisible(), true);
});

test("titles that are still being read are not called absent", async (t) => {
  const { page, state } = await fixture(t);
  state.titles = [];
  state.overview = { [films.id]: { refreshing: true } };
  await page.locator('[data-act="refresh"]').click();
  await page.waitForFunction(() => document.querySelector('[data-slot="library-empty"]').textContent.includes("Asking your servers"));
  state.overview = {};
  await page.waitForFunction(() => document.querySelector('[data-slot="library-empty"]').textContent.includes("There are no titles on your servers yet."));
});

test("the list shows year, progress and monitoring in their own columns", async (t) => {
  const { page } = await fixture(t, { titles: [film(1), film(2, { monitored: false, status: "missing", have: 0 }), show(3), show(4, { status: "complete", have: 9 }), show(5, { status: "soon", have: 0, total: 0 })] });
  await page.locator('[data-act="lib-mode"][data-value="list"]').click();
  assert.deepEqual(await page.locator(".dlc-lib-table tbody tr").first().locator("td.is-year").textContent(), "2000");
  assert.deepEqual(await page.locator("td.is-status").evaluateAll((cells) => cells.map((cell) => cell.querySelector(".dlc-track")?.style.getPropertyValue("--done") || "")), ["", "", "33%", "100%", ""]);
  assert.deepEqual(await page.locator(".dlc-lib-watch").evaluateAll((nodes) => nodes.map((node) => node.getAttribute("aria-pressed"))), ["true", "false", "true", "true", "true"]);
  const box = await page.locator(".dlc-lib-pick input").first().boundingBox();
  assert.deepEqual([box.width, box.height], [18, 18]);
  await page.locator("tbody td.is-pick").nth(1).click({ position: { x: 4, y: 6 } });
  assert.equal(await page.locator(".dlc-lib-pick input").nth(1).isChecked(), true);
  await page.locator('[data-act="lib-column"][data-value="year"]').click();
  await page.waitForSelector('th.is-year[aria-sort="descending"]');
});

test("monitoring one title keeps the selection and can be undone", async (t) => {
  const { page, state, pick } = await fixture(t);
  await page.locator('[data-act="lib-mode"][data-value="list"]').click();
  await pick("Show 3");
  await page.locator('[data-act="lib-watch"]').first().click();
  await page.waitForSelector('tbody tr:first-child .dlc-lib-watch[aria-pressed="false"]:not(.is-busy)');
  assert.deepEqual(state.posts, [["library/act", { server: films.id, ids: [1], op: "unmonitor", value: "" }]]);
  assert.equal(await page.locator(".cw-selection-count strong").textContent(), "1");
  await page.locator('[data-act="pick-none"]').click();
  await page.locator('[data-act="lib-undo"]').click();
  await page.waitForSelector('tbody tr:first-child .dlc-lib-watch[aria-pressed="true"]');
  state.answer = () => ({ ok: false, error: "unreachable", message: "", done: 0, undo: [] });
  await page.locator('[data-act="lib-watch"]').first().click();
  await page.waitForFunction(() => window.calls.some((call) => call.ok === false));
  await page.waitForSelector('tbody tr:first-child .dlc-lib-watch[aria-pressed="true"]:not(.is-busy)');
});

test("a cover that is there is used again", async (t) => {
  const { page, pick } = await fixture(t);
  await page.evaluate(() => { window.first = document.querySelector("[data-rows] img"); });
  const same = () => page.evaluate(() => window.first === document.querySelector("[data-rows] img") && window.first.isConnected);
  await pick("Heat");
  assert.equal(await same(), true);
  await page.locator('[data-act="pick-none"]').click();
  for (const mode of ["list", "covers"]) {
    await page.locator(`[data-act="lib-mode"][data-value="${mode}"]`).click();
    assert.equal(await same(), true);
  }
});

test("selecting starts from the filters on a phone and that button stays away on a desktop", async (t) => {
  const { page } = await fixture(t, { phone: true });
  await page.evaluate(() => { window.CW.MobileUI = { mobile: () => true, layer: (close) => ({ dismiss: close }) }; });
  await page.locator('[data-act="lib-filters"]').tap();
  await page.locator('dialog [data-act="lib-pick"]').tap();
  await page.locator("#page-downloads .has-selection").first().waitFor();
  await page.locator(".dlc-tile-open,.dlc-lib-title").first().tap();
  assert.equal(await page.locator("#page-downloads .is-on[data-cell]").count(), 1);
  await page.locator('[data-act="pick-none"]').tap();
  await page.waitForFunction(() => !document.querySelector("#page-downloads .has-selection"));
  const wide = await fixture(t);
  await wide.page.locator('[data-act="lib-filters"]').click();
  await wide.page.locator("dialog[open]").waitFor();
  assert.equal(await wide.page.locator('[data-act="lib-pick"]').count(), 0);
});
