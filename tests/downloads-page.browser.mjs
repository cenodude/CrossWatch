/* tests/downloads-page.browser.mjs */
/* CrossWatch - Downloads page behaviour with several servers, outages and automation */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import "./i18n-browser-setup.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { chromium } from "playwright";

const HOST = "https://downloads-page.test";
const GB = 1024 ** 3;
const features = ["queue", "health", "storage", "arrivals", "upcoming", "missing", "upgrades", "activity"];
const films = { id: "FILMS:default", kind: "films", name: "Films", label: "Films", media_type: "movie", icon: "", features, setup_needed: false };
const shows = { id: "SHOWS:default", kind: "shows", name: "Shows", label: "Shows", media_type: "show", icon: "", features, setup_needed: false };
const movie = (tmdb, title) => ({ type: "movie", tmdb, title, year: 1995 });
const part = (number) => ({ type: "show", tmdb: 7, title: "Silo", season: 1, episode: number, episode_title: `Part ${number}` });
const row = (id, media, extra = {}) => ({ key: `k${id}`, id, media, name: `release.${id}`, episodes: media.type === "show" ? [media] : [], items: [id], state: "downloading", size: 10 * GB, left: 5 * GB, percent: 50, seconds: 500, speed: 10 * 1024 ** 2, quality: "WEBDL-1080p", indexer: "", problem: null, ...extra });
const rule = (enabled = false) => ({ profile: "", stuck: { enabled, hours: 6 }, next: { enabled: false, episodes: 3, season: false }, watchlist: { enabled: false, ask_over: 10, accounts: {} }, missing: { enabled: false, hours: 12, count: 5 } });
const limits = { hours: { stuck: [1, 72], missing: [6, 168] }, episodes: { next: [1, 10] }, count: { missing: [1, 25] }, ask_over: { watchlist: [1, 100] } };

async function fixture(t, { servers = [films, shows], width = 1400, view = "", phone = false, broken = "", storage, lists = {} } = {}) {
  const browser = await chromium.launch({ headless: true });
  t.after(() => browser.close());
  const page = await browser.newPage({ viewport: { width: phone ? 390 : width, height: phone ? 760 : 900 }, isMobile: phone, hasTouch: phone, reducedMotion: "reduce" });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const state = {
    calls: [], posts: [], finds: [], down: new Set(), servers: [...servers], storage, autopilot: rule(), watchlist: { accounts: [], go: 0, wait: 0, waiting: [], per_day: 25, ...lists }, preview: {},
    queue: {
      [films.id]: [row(1, movie(1, "<b>Heat</b>")), row(2, movie(2, "Barbie"), { state: "stuck", problem: { code: "stalled", fix: "retry", text: "No seeds" } })],
      [shows.id]: [row(3, part(2)), row(4, part(1), { state: "stuck", problem: { code: "not_better", fix: "remove", text: "" } })],
    },
  };
  const pilot = () => ({ settings: state.autopilot, limits, running: [], log: [], watchlist: { ...state.watchlist, accounts: state.watchlist.accounts.map((one) => ({ ...one, kinds: state.autopilot.watchlist.accounts[one.id] || [] })) } });
  await page.route(`${HOST}/**`, async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    if (path === "/") {
      return route.fulfill({ contentType: "text/html", body: `<!doctype html><html class="cw-theme-dark" data-cw-theme="flat-dark"><head><meta name="viewport" content="width=device-width,initial-scale=1"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>*{box-sizing:border-box}body{margin:0;padding:0 14px}.material-symbols-rounded{width:20px;overflow:hidden}</style></head><body><section id="page-downloads" class="tab-page cw-page-downloads"></section>${phone ? '<script src="/assets/helpers/mobile-experience.js"></script><script src="/assets/helpers/card-actions.js"></script>' : ""}
        <script>window.calls=[];window.cxToast=(text,ok)=>calls.push({toast:text,ok:ok!==false});window.confirm=(text)=>{calls.push({ask:text});return true};window.CW=Object.assign(window.CW||{},{ProfileMediaModal:{canOpen:()=>true,open:(item,options)=>calls.push({opened:item.title,options})},ItemActions:{openDownload:(args)=>calls.push({add:args}),openHistory:(args)=>calls.push({request:args.item.title,action:args.action})}});</script>
        <script type="module">import "/assets/js/downloads/index.js";await window.DownloadsPage.mount(document.getElementById("page-downloads"));window.ready=true;</script></body></html>` });
    }
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({ body: await readFile(new URL(`..${path}`, import.meta.url)), contentType: path.endsWith(".css") ? "text/css" : path.endsWith(".svg") ? "image/svg+xml" : "text/javascript" }); }
      catch { return route.fulfill({ status: 404, body: "" }); }
    }
    if (!path.startsWith("/api/")) return route.fulfill({ contentType: "image/svg+xml", body: '<svg xmlns="http://www.w3.org/2000/svg" width="2" height="3"/>' });
    const name = path.split("/center/")[1] || "watchlist";
    const server = url.searchParams.get("server");
    state.calls.push(server ? `${name} ${server}` : name);
    if (request.method() === "POST") {
      const body = request.postDataJSON();
      state.posts.push([name, body]);
      if (name === "act") {
        for (const item of body.items) if (state.queue[item.server]) state.queue[item.server] = state.queue[item.server].filter((one) => one.id !== item.id);
        const search = (item) => (["search", "episodes", "retry"].includes(body.op) ? { search: { commands: [item.id], items: [item.id], since: "2026-12-27T00:00:00Z" } } : {});
        return route.fulfill({ json: { ok: true, results: body.items.map((item) => ({ ok: true, server: item.server, ids: [item.id], ...search(item) })) } });
      }
      if (name === "autopilot/preview") return route.fulfill({ json: { ok: true, ...(body.rule === "watchlist" ? state.preview : { steps: [{ media: movie(2, "Barbie"), due: 0 }], unread: [] }) } });
      if (name === "autopilot/waiting") {
        const gone = state.watchlist.waiting.filter((one) => !body.item || one.item === body.item);
        state.watchlist.waiting = state.watchlist.waiting.filter((one) => !gone.includes(one));
        state.watchlist.wait = state.watchlist.waiting.length;
        return route.fulfill({ json: { ok: true, ...pilot(), done: gone.length } });
      }
      if (name === "notes") {
        if (!state.unsaved) for (const note of state.notes[body.server]) if (note.text === body.text) note.hidden = body.hidden;
        return route.fulfill({ json: { ok: !state.unsaved } });
      }
      for (const [key, value] of Object.entries(body)) Object.assign(state.autopilot[key] || {}, value);
    }
    if (name === broken) return route.fulfill({ json: { ok: false, error: "timeout" } });
    if (server && state.down.has(server)) return route.fulfill({ json: { ok: false, error: "unreachable" } });
    const item = (id, media, why = "") => ({ id, media, why });
    const json = {
      servers: { servers: state.servers, profiles: [] },
      queue: { transfers: state.queue[server] || [] },
      state: { health: state.notes?.[server] || [], storage: state.storage?.(server) || [{ path: "/media", folders: ["/media"], total: 1000 * GB, free: 400 * GB, reachable: true }] },
      arrivals: { arrivals: server === films.id ? [{ id: 1, media: movie(5, "Arrival"), at: new Date(Date.now() - 7200000).toISOString(), quality: "", watched: false }, { id: 2, media: movie(6, "Dune"), at: new Date(Date.now() - 7300000).toISOString(), quality: "", watched: true }] : [] },
      upcoming: { upcoming: state.upcoming?.(server) || [] },
      missing: { items: server === films.id ? [item(1, movie(1, "Heat")), item(8, movie(8, "Alien"), "watchlist")] : [item(21, part(5)), item(22, part(6))], page_size: 50, total: 2 },
      activity: { events: server === films.id ? [{ id: 1, event: "imported", media: movie(5, "Arrival"), at: new Date().toISOString(), quality: "", reason: "" }] : [{ id: 1, event: "failed", media: part(1), at: new Date().toISOString(), quality: "", reason: "Broken" }], page_size: 50, total: 1 },
      next: { shows: [{ server: shows.id, media: { ...part(3) }, episodes: [{ id: 31, season: 1, episode: 4, title: "Part 4" }] }] },
      watchlist: { items: [{ type: "movie", tmdb: 9, title: "Your Name.", year: 2016 }] },
      search: { done: true, broken: false, found: state.finds.filter((id) => url.searchParams.get("items") === String(id)).map((id) => ({ id, quality: "WEBDL-1080p" })) },
      autopilot: pilot(),
    }[name];
    return route.fulfill({ json: { ok: true, ...json } });
  });
  await page.goto(`${HOST}/#downloads${view ? `?view=${view}` : ""}`);
  await page.waitForFunction(() => window.ready);
  return { page, state, calls: () => page.evaluate(() => window.calls) };
}

test("a disk is named after everything on it, or after its folders when that is not enough", async (t) => {
  const { page, state } = await fixture(t, { storage: (server) => [{ path: server === films.id ? "/movies" : "/tv", folders: [server === films.id ? "/movies" : "/tv"], total: 8000 * GB, free: 10 * GB, reachable: true }] });
  assert.deepEqual(await page.locator(".dlc-disks strong").allTextContents(), ["Movies, Shows"]);
  assert.equal(await page.locator(".dlc-disks>li").getAttribute("title"), "/movies\n/tv");
  assert.match(await page.locator('[data-slot="needs"]').textContent(), /Movies, Shows/);
  state.storage = () => ["/movies", "/old"].map((path, index) => ({ path, folders: [path], total: 8000 * GB, free: (1000 + index * 500) * GB, reachable: true }));
  state.servers.splice(0, 2, films);
  await page.reload();
  await page.waitForFunction(() => window.ready);
  await page.waitForFunction(() => document.querySelectorAll(".dlc-disks strong").length === 2);
  assert.deepEqual(await page.locator(".dlc-disks strong").allTextContents(), ["/movies", "/old"]);
});

test("a row that does not fit has buttons with a mouse and only swipes on a phone", async (t) => {
  const { page } = await fixture(t, { width: 620 });
  const steps = page.locator('[data-steps="needs"]');
  const left = () => page.locator('[data-scroll="needs"]').evaluate((row) => row.scrollLeft);
  await steps.waitFor();
  const [back, next] = [steps.locator('[data-step="back"]'), steps.locator('[data-step="next"]')];
  assert.deepEqual([await back.isDisabled(), await next.isDisabled(), await left()], [true, false, 0]);
  await next.click();
  await page.waitForFunction(() => document.querySelector('[data-scroll="needs"]').scrollLeft > 0);
  await page.waitForFunction(() => !document.querySelector('[data-steps="needs"] [data-step="back"]').disabled);
  await back.click();
  await page.waitForFunction(() => document.querySelector('[data-scroll="needs"]').scrollLeft === 0);
  await page.setViewportSize({ width: 1400, height: 900 });
  await steps.waitFor({ state: "hidden" });
  const phone = await fixture(t, { phone: true });
  assert.equal(await phone.page.locator('[data-steps="needs"]').isVisible(), false);
});

test("messages of a server can be hidden and brought back", async (t) => {
  const { page, state, calls } = await fixture(t);
  const note = (text) => ({ level: "warning", text, help: "", hidden: false });
  Object.assign(state, { queue: {}, notes: { [films.id]: [note("No <b>indexers</b>"), note("No client")], [shows.id]: [note("No client")] } });
  await page.reload();
  await page.waitForFunction(() => window.ready && document.querySelectorAll(".dlc-need").length === 2);
  const figure = () => page.locator('[data-slot="figures"]').innerText();
  assert.match(await figure(), /2/);
  await page.locator('[data-act="notice"].cw-btn').first().click();
  const rows = page.locator("dialog .dlc-note-row");
  assert.equal(await rows.count(), 2);
  state.unsaved = true;
  await rows.first().getByRole("button", { name: "Hide" }).click();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.deepEqual([await rows.count(), (await calls()).at(-1).ok], [2, false]);
  state.unsaved = false;
  await rows.first().getByRole("button", { name: "Hide" }).click();
  await page.waitForFunction(() => document.querySelectorAll("dialog .dlc-note-row").length === 1);
  assert.match(await rows.first().innerText(), /No client/);
  assert.equal(await page.locator('[data-slot="needs"] [data-act="hidden-notes"]').innerText().then((text) => /Show 1 hidden message$/.test(text)), true);
  await rows.first().getByRole("button", { name: "Hide" }).click();
  await page.waitForFunction(() => !document.querySelector("dialog"));
  assert.equal(await page.locator(".dlc-need").count(), 1);
  assert.match(await figure(), /1/);
  await page.locator('[data-act="notice"].cw-btn').click();
  await rows.getByRole("button", { name: "Hide" }).click();
  await page.waitForFunction(() => document.querySelector('[data-slot="needs"]').hidden);
  await page.reload();
  await page.waitForFunction(() => window.ready);
  await page.locator('[data-slot="storage"] [data-act="hidden-notes"]').click();
  assert.deepEqual([await rows.count(), await page.locator("dialog .dlc-said").count(), await page.locator(".dlc-need").count()], [3, 2, 0]);
  await rows.first().getByRole("button", { name: "Show again" }).click();
  await page.waitForFunction(() => document.querySelectorAll(".dlc-need").length === 1);
  assert.match(await page.locator(".dlc-need").innerText(), /No <b>indexers<\/b>/);
});

test("one page follows every server and escapes what they send", async (t) => {
  const { page, state } = await fixture(t);
  assert.deepEqual(await page.locator(".dlc-frame strong").allTextContents(), ["<b>Heat</b>", "Silo"]);
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "<b>Heat</b>");
  assert.equal(await page.locator(".dlc-need").count(), 2);
  await page.locator(".dlc-frame").nth(1).click();
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "Silo");
  await page.locator('[data-act="type"][data-value="movie"]').click();
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "<b>Heat</b>");
  assert.equal(await page.locator(".dlc-need").count(), 1);
  assert.equal(state.calls.filter((name) => name.startsWith("queue")).length, 2);
});

test("adding a title opens the picker for the chosen kind", async (t) => {
  const { page } = await fixture(t);
  const add = page.locator('.dlc-top [data-act="add"]');
  await add.click();
  await page.locator('[data-act="type"][data-value="show"]').click();
  await add.click();
  assert.deepEqual(await page.evaluate(() => window.calls.map((call) => call.add)), [{ type: "movie", server: "" }, { type: "show", server: "" }]);
});

test("a stuck download can be replaced, and all of them at once", async (t) => {
  const { page, state, calls } = await fixture(t);
  await page.locator('[data-act="fix-all"]').click();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.deepEqual(state.posts, [["act", { op: "retry", items: [{ server: films.id, id: 2 }] }], ["act", { op: "remove", items: [{ server: shows.id, id: 4 }] }]]);
  assert.deepEqual((await calls()).filter((call) => call.toast), [{ toast: "2 downloads handled.", ok: true }]);
  await page.waitForFunction(() => !document.querySelector(".dlc-need"));
});

test("watched arrivals stay away and next episodes can be fetched", async (t) => {
  const { page, state, calls } = await fixture(t);
  assert.deepEqual(await page.locator('[data-slot="ready"] strong').allTextContents(), ["Arrival"]);
  await page.locator('[data-act="watched"]').click();
  assert.equal(await page.locator('[data-slot="ready"] strong').count(), 2);
  await page.locator('[data-act="episodes"]').click();
  await page.waitForSelector(".dlc-next.is-searching");
  assert.equal(await page.locator('[data-act="episodes"]').count(), 0);
  await page.waitForSelector(".dlc-next.is-none");
  assert.deepEqual((await calls()).at(-1), { toast: "Nothing found for Silo.", ok: true });
  assert.deepEqual(state.posts, [["act", { op: "episodes", items: [{ server: shows.id, id: 31 }] }]]);
  await page.locator('[data-act="request"]').click();
  assert.deepEqual((await calls()).at(-1), { request: "Your Name.", action: "download" });
});

test("a server that is down does not hide the others", async (t) => {
  const { page, state } = await fixture(t);
  state.down.add(shows.id);
  await page.locator('[data-act="refresh"]').click();
  await page.waitForFunction(() => /Shows/.test(document.querySelector('[data-slot="needs"]').innerText));
  assert.equal(await page.locator(".dlc-frame").first().isVisible(), true);
  assert.equal(await page.locator('[data-act="again"]').count(), 1);
  state.down.clear();
  await page.locator('[data-act="again"]').click();
  await page.waitForFunction(() => !document.querySelector('[data-act="again"]'));
});

test("the big card does not wait for arrivals that cannot be read", async (t) => {
  const { page, state } = await fixture(t, { broken: "arrivals" });
  state.queue = { [films.id]: [], [shows.id]: [] };
  await page.locator('[data-act="refresh"]').click();
  await page.waitForFunction(() => document.querySelector(".dlc-stage.is-idle"));
  assert.equal(await page.locator(".dlc-stage.is-loading").count(), 0);
});

test("a quiet card shows what comes next and previews a title under the mouse", async (t) => {
  const day = (count) => new Date(Date.now() + count * 86400000).toISOString().slice(0, 10);
  const upcoming = (server) => (server === films.id ? [1, 2, 3, 4, 5, 9, 10].map((count) => ({ media: movie(40 + count, `<i>Film ${count}</i>`), at: day(count), step: "digital", have: false })) : []);
  const quiet = async (options) => {
    const made = await fixture(t, options);
    made.state.queue = { [films.id]: [], [shows.id]: [] };
    made.state.upcoming = upcoming;
    await made.page.reload();
    await made.page.waitForSelector(".dlc-ahead");
    return made;
  };
  const { page, calls } = await quiet();
  const items = page.locator(".dlc-ahead>li");
  assert.equal(await items.count(), 6);
  assert.match(await items.first().locator("button").getAttribute("aria-label"), /<i>Film 1<\/i>/);
  assert.equal(await page.locator(".dlc-peek-art").count(), 0);
  await items.nth(1).hover();
  await page.waitForSelector(".dlc-peek.is-on");
  assert.equal(await page.locator(".dlc-peek.is-on>strong").textContent(), "<i>Film 2</i>");
  assert.equal(await page.locator(".dlc-stage .dlc-title").evaluate((node) => getComputedStyle(node.closest(".dlc-stage-body")).opacity), "0");
  await page.waitForSelector(".dlc-peek-art.is-on", { state: "attached" });
  await page.mouse.move(5, 5);
  await page.waitForFunction(() => !document.querySelector(".is-peeking,.dlc-peek.is-on,.dlc-peek-art.is-on"));
  await page.locator(".dlc-stage .dlc-title").focus();
  await page.keyboard.press("Tab");
  await page.waitForFunction(() => document.querySelector(".dlc-peek.is-on>strong")?.textContent === "<i>Film 1</i>");
  await page.keyboard.press("Enter");
  assert.equal((await calls()).at(-1).opened, "<i>Film 1</i>");
  const small = await quiet({ phone: true });
  await small.page.locator(".dlc-ahead>li").nth(1).tap();
  assert.equal((await small.calls()).at(-1).opened, "<i>Film 2</i>");
  assert.equal(await small.page.locator(".is-peeking").count(), 0);
  assert.equal(await small.page.evaluate(() => document.documentElement.scrollWidth), 390);
});

test("missing titles skip what is on its way and tell what the search found", async (t) => {
  const { page, state } = await fixture(t, { view: "missing" });
  state.finds = [8];
  await page.waitForSelector(".dlc-tile.is-coming");
  assert.deepEqual(await page.locator(".dlc-tile>strong").allTextContents(), ["Heat", "Alien", "Silo"]);
  assert.equal(await page.locator(".dlc-tile input").count(), 2);
  await page.locator(".dlc-tile input").first().check({ force: true });
  await page.locator('[data-act="pick-all"]').evaluate((node) => node.click());
  await page.locator('[data-act="search-picked"]').click();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.deepEqual(state.posts, [["act", { op: "search", items: [{ server: films.id, id: 8 }, { server: shows.id, id: 21 }, { server: shows.id, id: 22 }] }]]);
  assert.equal(await page.locator(".dlc-tile input:checked").count(), 0);
  assert.equal(await page.locator(".dlc-tile.is-searching").count(), 2);
  await page.waitForFunction(() => window.calls.filter((call) => call.toast).length === 2);
  assert.equal(await page.evaluate(() => window.calls.at(-1).toast), "Found 1 of 2 titles.");
  assert.equal(await page.locator(".dlc-tile.is-found>strong").textContent(), "Alien");
  assert.equal(await page.locator('.dlc-tile.is-none [data-act="releases"]').count(), 1);
});

test("a title search works on every tab and says when nothing matches", async (t) => {
  const { page } = await fixture(t);
  await page.locator("[data-query]").fill("silo");
  await page.waitForFunction(() => document.querySelector(".dlc-stage .dlc-title").textContent === "Silo");
  assert.equal(await page.evaluate(() => document.activeElement.matches("[data-query]")), true);
  await page.locator("#dlc-tab-missing").click();
  await page.waitForSelector(".dlc-tile");
  assert.deepEqual(await page.locator(".dlc-tile>strong").allTextContents(), ["Silo"]);
  await page.locator("[data-query]").fill("<b>x</b>");
  await page.waitForSelector('[data-act="query-clear"]');
  assert.match(await page.locator('[data-slot="missing"]').innerText(), /Nothing found for "<b>x<\/b>"/);
  await page.locator('[data-act="query-clear"]').click();
  assert.equal(await page.locator(".dlc-tile").count(), 3);
});

test("a problem opens with everything the server said", async (t) => {
  const { page, state } = await fixture(t);
  await page.locator('.dlc-need [data-act="problem"]').first().click();
  const sheet = page.locator(".dlc-dialog");
  assert.match(await sheet.innerText(), /Barbie[\s\S]*No seeds[\s\S]*release\.2/);
  await sheet.locator('[data-act="retry"]').click();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.equal(await sheet.count(), 0);
  assert.deepEqual(state.posts, [["act", { op: "retry", items: [{ server: films.id, id: 2 }] }]]);
});

test("links to other pages lead back, and a page that links here is named", async (t) => {
  const { page } = await fixture(t, { view: "missing&returnTo=%2Frequests" });
  assert.equal(await page.locator(".dlc-back").getAttribute("href"), "/requests");
  await page.locator("#dlc-tab-overview").click();
  assert.match(page.url(), /#downloads\?returnTo=%2Frequests$/);
  assert.equal(await page.locator('a[href^="/hub"]').getAttribute("href"), "/hub?returnTo=%2F%23downloads#watchlist");
});

test("activity can be narrowed to what failed", async (t) => {
  const { page } = await fixture(t, { view: "activity" });
  await page.waitForFunction(() => document.querySelectorAll(".dlc-log").length === 2);
  await page.locator('[data-act="event"][data-value="failed"]').click();
  assert.deepEqual(await page.locator(".dlc-log strong").allTextContents(), ["Silo"]);
});

test("the next episodes rule can take a new season as a whole", async (t) => {
  for (const phone of [false, true]) {
    const { page, state, calls } = await fixture(t, { view: "autopilot", phone });
    const row = page.locator(".dlc-rule-also");
    await row.waitFor();
    assert.equal(await row.count(), 1);
    assert.equal(await page.getByRole("switch", { name: "If that reaches a new season, get the whole season." }).isChecked(), false);
    await row.locator("span").first().click();
    await page.waitForFunction(() => window.calls.some((call) => call.toast));
    assert.equal(await page.locator('[data-key="switch-next-season"]').isChecked(), true);
    assert.deepEqual(state.posts, [["autopilot", { next: { season: true } }]]);
    assert.deepEqual((await calls()).at(-1), { toast: "Turned on.", ok: true });
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  }
});

test("rules are off, show a preview first and save each change", async (t) => {
  const { page, state } = await fixture(t, { view: "autopilot" });
  await page.waitForSelector(".dlc-rule");
  assert.equal(await page.locator(".dlc-switch input:checked").count(), 0);
  assert.equal(await page.locator('[data-act="run"]').count(), 0);
  await page.locator('[data-act="preview"]').first().click();
  assert.equal(await page.locator(".dlc-steps strong").textContent(), "Barbie");
  await page.locator('[data-key="switch-stuck"]').check({ force: true });
  await page.waitForSelector('[data-act="run"]');
  await page.locator('select[data-rule="missing"][data-field="count"]').selectOption("10");
  await page.waitForFunction(() => document.querySelector('select[data-rule="missing"][data-field="count"]').value === "10");
  assert.deepEqual(state.posts.slice(1), [["autopilot", { stuck: { enabled: true } }], ["autopilot", { missing: { count: 10 } }]]);
});

const account = (id, extra = {}) => ({ id, provider: id.split(":")[0], label: `${id} list`, pairs: ["Trakt → Plex"], ready: true, ...extra });
const waits = (id, title) => ({ media: movie(id, title), reason: "", account: "TRAKT:default", item: `tmdb:${id}`, from: ["TRAKT:default list"] });

test("each watchlist account can be chosen for movies and shows", async (t) => {
  const { page, state } = await fixture(t, { view: "autopilot", lists: { accounts: [account("TRAKT:default"), account("PLEX:home", { ready: false })] } });
  await page.waitForSelector(".dlc-lists li");
  assert.equal(await page.locator('.dlc-lists [aria-pressed="true"]').count(), 0);
  assert.match(await page.locator(".dlc-lists li").nth(1).textContent(), /Not synced yet/);
  await page.locator('[data-key="list-TRAKT:default-movie"]').click();
  await page.locator('[data-key="list-TRAKT:default-show"]').click();
  await page.waitForFunction(() => document.querySelectorAll('.dlc-lists [aria-pressed="true"]').length === 2);
  await page.locator('[data-key="list-TRAKT:default-movie"]').click();
  await page.waitForFunction(() => document.querySelectorAll('.dlc-lists [aria-pressed="true"]').length === 1);
  assert.deepEqual(state.posts.map(([, body]) => body.watchlist.accounts), [{ "TRAKT:default": ["movie"] }, { "TRAKT:default": ["movie", "show"] }, { "TRAKT:default": ["show"] }]);
});

test("without a synced watchlist the card leads to the pairs", async (t) => {
  const { page } = await fixture(t, { view: "autopilot" });
  await page.waitForSelector(".dlc-lists-none");
  assert.equal(await page.locator('.dlc-lists-none a[href="#settings/sync"]').count(), 1);
});

test("the preview says what is left out and why", async (t) => {
  const { page, state } = await fixture(t, { view: "autopilot", lists: { accounts: [account("TRAKT:default")] } });
  state.preview = { steps: [waits(4, "Alien")], held: [], skipped: [{ ...waits(5, "Heat"), reason: "watched" }, { ...waits(6, "Dune"), reason: "rejected" }], accounts: [{ label: "Plex", count: 12, started: false }, { label: "Trakt", count: 3, started: true }] };
  Object.assign(state.watchlist, { wait: 1, waiting: [waits(7, "Tenet")] });
  await page.locator('[data-key="preview-watchlist"]').click();
  await page.waitForSelector(".dlc-rule-preview h4");
  await page.waitForSelector(".dlc-wait");
  assert.deepEqual(await page.locator(".dlc-wait .dlc-steps strong").allTextContents(), ["Tenet"]);
  assert.deepEqual(await page.locator(".dlc-rule-preview .dlc-steps strong").allTextContents(), ["Alien", "Heat", "Dune"]);
  assert.match(await page.locator(".dlc-rule-preview").textContent(), /Plex: the 12 titles.*Already watched.*Did not work/s);
  assert.equal(await page.locator(".dlc-rule-preview .dlc-note").count(), 1);
});

test("a big batch waits for an answer, per title or all at once", async (t) => {
  const { page, state } = await fixture(t, { lists: { accounts: [account("TRAKT:default")], wait: 3, waiting: [waits(4, "Alien"), waits(5, "Heat"), waits(6, "Dune")] } });
  await page.locator('[data-act="go-waiting"]').click();
  await page.waitForSelector(".dlc-wait");
  await page.locator('[data-act="wait-one"][data-op="skip"]').first().click();
  await page.waitForFunction(() => document.querySelectorAll(".dlc-wait li").length === 2);
  await page.locator('[data-act="wait-all"][data-op="download"]').click();
  await page.waitForFunction(() => !document.querySelector(".dlc-wait"));
  assert.deepEqual(state.posts, [["autopilot/waiting", { op: "skip", account: "TRAKT:default", item: "tmdb:4" }], ["autopilot/waiting", { op: "download", account: "", item: "" }]]);
});

test("without a server the page offers to connect one and asks nothing else", async (t) => {
  const { page, state } = await fixture(t, { servers: [] });
  assert.equal(await page.locator('a[href="#settings/providers"]').count(), 1);
  assert.deepEqual(state.calls, ["servers"]);
});

test("the page fits a phone", async (t) => {
  const { page } = await fixture(t, { width: 384 });
  for (const tab of ["overview", "missing", "activity", "autopilot"]) {
    await page.locator(`#dlc-tab-${tab}`).click();
    await page.waitForTimeout(200);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 384, tab);
  }
});

async function finger(page) {
  const client = await page.context().newCDPSession(page);
  const send = (type, x, y) => client.send("Input.dispatchTouchEvent", { type, touchPoints: type === "touchEnd" ? [] : [{ x, y }] });
  return {
    async drag(x, y, dx, dy) {
      await send("touchStart", x, y);
      for (let step = 1; step <= 8; step += 1) await send("touchMove", x + dx * step / 8, y + dy * step / 8);
      await send("touchEnd");
    },
    async hold(selector) {
      const box = await page.locator(selector).first().boundingBox();
      await send("touchStart", box.x + 30, box.y + 30);
      await page.waitForTimeout(650);
      await send("touchEnd");
    },
  };
}

test("on a phone the big card swipes to the next download", async (t) => {
  const { page } = await fixture(t, { phone: true });
  const { drag } = await finger(page);
  const box = await page.locator(".dlc-stage").boundingBox();
  const title = page.locator(".dlc-stage .dlc-title");
  await drag(300, box.y + 60, -35, 2);
  assert.equal(await title.textContent(), "<b>Heat</b>");
  await drag(300, box.y + 60, -160, 4);
  await page.waitForFunction(() => document.querySelector(".dlc-stage .dlc-title").textContent === "Silo");
  await drag(80, box.y + 60, 160, 4);
  await page.waitForFunction(() => document.querySelector(".dlc-stage .dlc-title").textContent === "<b>Heat</b>");
  assert.deepEqual(await page.evaluate(() => window.calls), []);
});

test("on a phone pulling down reads the servers again", async (t) => {
  const { page, state } = await fixture(t, { phone: true });
  const { drag } = await finger(page);
  const reads = () => state.calls.filter((name) => name === "servers").length;
  const before = reads();
  const box = await page.locator(".dlc-stage").boundingBox();
  await drag(190, box.y + 40, 2, 160);
  await page.waitForTimeout(300);
  assert.equal(reads(), before + 1);
});

test("on a phone holding a poster opens its actions and Back closes them", async (t) => {
  const { page } = await fixture(t, { phone: true });
  const { hold } = await finger(page);
  await hold(".dlc-film>li:nth-child(2) .dlc-frame");
  await page.locator(".cw-card-action-menu.is-sheet").waitFor();
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "<b>Heat</b>");
  await page.goBack();
  await page.locator(".cw-card-action-menu").waitFor({ state: "detached" });
  assert.match(page.url(), /#downloads$/);
});

test("on a phone missing titles are selected by holding one", async (t) => {
  const { page, state, calls } = await fixture(t, { phone: true, view: "missing" });
  const { hold } = await finger(page);
  const alien = '.dlc-tile[data-hold]:has(strong:text-is("Alien"))';
  await page.waitForSelector(".dlc-tile.is-coming");
  assert.equal(await page.locator(".dlc-tile .cw-tl-select:visible").count(), 0);
  await page.locator(`${alien} .dlc-tile-open`).tap();
  assert.deepEqual((await calls()).map((call) => call.opened), ["Alien"]);
  await hold(alien);
  await page.locator(".dlc-tile .cw-tl-select:visible").first().waitFor();
  assert.equal(await page.locator(".dlc-tile.is-on").count(), 1);
  await page.goBack();
  await page.waitForFunction(() => !document.querySelector(".dlc-tile.is-on"));
  await hold(alien);
  await page.locator('.dlc-tile[data-hold]:has(strong:text-is("Silo")) .dlc-tile-open').tap();
  assert.equal(await page.locator(".dlc-tile.is-on").count(), 2);
  assert.equal((await calls()).length, 1);
  await page.locator(`${alien} .dlc-tile-open`).tap();
  await page.locator('[data-act="search-picked"]').tap();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.deepEqual(state.posts, [["act", { op: "search", items: [{ server: shows.id, id: 21 }, { server: shows.id, id: 22 }] }]]);
  assert.equal(await page.locator(".cw-selection-bar").count(), 0);
});

test("on a phone selecting missing titles also starts from the filter menu", async (t) => {
  const { page } = await fixture(t, { phone: true, view: "missing" });
  await page.waitForSelector(".dlc-tile.is-coming");
  await page.locator('[data-act="filter-menu"]').tap();
  await page.locator(".cw-card-action-menu").getByRole("menuitem", { name: "Select", exact: true }).tap();
  await page.locator(".dlc-tile .cw-tl-select:visible").first().waitFor();
  assert.equal(await page.locator(".dlc-tile.is-on").count(), 0);
  await page.locator('.dlc-tile[data-hold]:has(strong:text-is("Alien")) .dlc-tile-open').tap();
  assert.equal(await page.locator(".dlc-tile.is-on").count(), 1);
  await page.goBack();
  await page.waitForFunction(() => !document.querySelector(".cw-selection-bar") && !document.querySelector(".dlc-tile.is-on"));
});

test("on a phone the filter menu orders titles and tabs remember their place", async (t) => {
  const second = { ...films, id: "FILMS:4K", label: "Films · 4K" };
  const { page, state } = await fixture(t, { phone: true, view: "missing", servers: [films, second, shows] });
  await page.waitForSelector(".dlc-tile");
  await page.locator('[data-act="filter-menu"]').tap();
  assert.match(await page.locator(".cw-card-action-menu").innerText(), /Movies · 4K/);
  await page.locator(".cw-card-action-menu [role=menuitem]", { hasText: "Title" }).tap();
  await page.waitForFunction(() => document.querySelector('[data-act="filter-menu"]').innerText.includes("1"));
  assert.ok(state.calls.filter((name) => name.startsWith("missing")).length >= 5);
  await page.locator("#dlc-tab-overview").tap();
  await page.waitForTimeout(300);
  await page.evaluate(() => window.scrollTo(0, 420));
  await page.locator("#dlc-tab-autopilot").tap();
  await page.waitForSelector(".dlc-rule");
  await page.locator("#dlc-tab-overview").tap();
  await page.waitForFunction(() => Math.abs(window.scrollY - 420) < 3);
});

test("opening the page again without a view shows the overview", async (t) => {
  const { page } = await fixture(t, { view: "missing" });
  await page.evaluate(async () => {
    history.pushState(null, "", "#downloads");
    await window.DownloadsPage.mount(document.getElementById("page-downloads"));
  });
  assert.equal(await page.locator('.dlc-tabs [aria-selected="true"]').getAttribute("data-tab"), "overview");
  assert.equal(await page.locator('[data-pane="overview"]').isVisible(), true);
});

async function heldCovers(page, slot) {
  await page.waitForFunction((name) => { const all = [...document.querySelectorAll(`[data-slot="${name}"] img`)]; return all.length && all.every((img) => img.complete && img.naturalWidth); }, slot);
  await page.evaluate((name) => {
    window.reloads = 0;
    window.html = document.querySelector(`[data-slot="${name}"]`).innerHTML;
    window.held = [...document.querySelectorAll(`[data-slot="${name}"] img`)];
    for (const img of window.held) img.addEventListener("load", () => { window.reloads += 1; });
  }, slot);
  return async () => {
    await page.waitForFunction((name) => document.querySelector(`[data-slot="${name}"]`).innerHTML !== window.html, slot);
    assert.deepEqual(await page.evaluate((name) => ({
      same: [...document.querySelectorAll(`[data-slot="${name}"] img`)].every((img, at) => img === window.held[at] && img.complete && img.naturalWidth > 0),
      reloads: window.reloads,
    }), slot), { same: true, reloads: 0 });
  };
}

test("covers stay loaded while downloads move on", async (t) => {
  const { page, state } = await fixture(t);
  const check = await heldCovers(page, "stage");
  for (const row of Object.values(state.queue).flat()) row.percent = 60;
  await page.locator('[data-act="refresh"]').click();
  await check();
});

test("covers stay loaded while titles are selected", async (t) => {
  const { page } = await fixture(t, { view: "missing" });
  await page.waitForSelector(".dlc-tile.is-coming");
  const check = await heldCovers(page, "missing");
  await page.locator(".dlc-tile input").first().check({ force: true });
  await check();
});
