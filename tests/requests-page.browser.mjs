/* tests/requests-page.browser.mjs */
/* CrossWatch - My requests page on desktop and phone, for administrators and managed users */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import "./i18n-browser-setup.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { chromium } from "playwright";

const HOST = "https://requests-page.test";
const GB = 1024 ** 3;
const HOUR = 3600;
const FILMS = "FILMS:default";
const SHOWS = "SHOWS:default";
const servers = [{ id: FILMS, kind: "films", label: "Films", media_type: "movie" }, { id: SHOWS, kind: "shows", label: "Shows", media_type: "show" }];
const now = Math.floor(Date.now() / 1000);
const row = (id, type, title, extra = {}) => ({ id, server: type === "movie" ? FILMS : SHOWS, owner: "p:a", mine: true, media: { type, tmdb: id, tvdb: 0, title, year: 2000 }, seasons: [], episodes: [], via: "", asked_at: now - id * HOUR, state: "requested", have: 0, total: 0, more: false, date: "", done_at: 0, checked_at: 0, ...extra });
const live = (id, extra = {}) => ({ id, state: "downloading", size: 10 * GB, left: 5 * GB, speed: 0, seconds: 600, episodes: [], ...extra });

async function fixture(t, { admin = false, write = true, phone = false, list = servers, viewAs = "", rows = null, zone = undefined, popular = null, motion = "reduce" } = {}) {
  const browser = await chromium.launch({ headless: true });
  t.after(() => browser.close());
  const page = await browser.newPage({ viewport: phone ? { width: 390, height: 760 } : { width: 1400, height: 900 }, isMobile: phone, hasTouch: phone, reducedMotion: motion, timezoneId: zone });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const state = {
    calls: [], asked: [], posts: [], down: new Set(), again: { ok: true, reason: "", server: FILMS, search: { commands: [1], items: [4], since: "2026-12-27T00:00:00Z" } },
    rows: rows || [row(1, "movie", "<b>Heat</b>"), row(2, "movie", "Barbie"), row(3, "movie", "Dune", { state: "available", have: 1, total: 1 }), row(4, "movie", "Alien"), row(5, "movie", "Avatar", { state: "waiting", date: "2099-01-02" }), row(6, "show", "Silo", { state: "not_monitored" }), row(7, "movie", "Arrival", { state: "available", have: 1, total: 1 })],
    live: { [FILMS]: rows ? [] : [live(1), live(2, { state: "queued" })], [SHOWS]: [] },
    watched: [{ id: 7, left: 0 }],
  };
  await page.route(`${HOST}/**`, async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    if (path === "/requests") {
      return route.fulfill({ contentType: "text/html", body: `<!doctype html><html class="cw-theme-dark" data-cw-theme="flat-dark" data-cw-perm-write="${write ? "on" : "off"}"><head><meta name="viewport" content="width=device-width,initial-scale=1"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>*{box-sizing:border-box}body{margin:0;--cw-page-control-height:38px}main{padding:0 11px}</style></head><body><header><button id="cw-search-button" onclick="calls.push('search')">Search</button></header><main><section id="my-requests" class="cw-my-requests"></section></main>
        <script>window.calls=[];window.CW=Object.assign(window.CW||{},{ProfileViewAs:{id:${JSON.stringify(viewAs)}},ProfileMediaModal:{canOpen:()=>true,open:(item,options)=>calls.push({opened:item.title,options})},ItemActions:{openDownload:(args)=>calls.push({add:args}),openHistory:(args)=>calls.push({picker:args.item.title}),downloadError:(code)=>code}});</script>
        <script src="/assets/helpers/mobile-experience.js"></script><script src="/assets/helpers/card-actions.js"></script>
        <script type="module">const page=await import("/assets/js/requests/index.js");await page.mount(document.getElementById("my-requests"),{notify:(text,ok=true)=>calls.push({toast:text,ok})});window.ready=true;</script></body></html>` });
    }
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({ body: await readFile(new URL(`..${path}`, import.meta.url)), contentType: path.endsWith(".css") ? "text/css" : path.endsWith(".svg") ? "image/svg+xml" : "text/javascript" }); }
      catch { return route.fulfill({ status: 404, body: "" }); }
    }
    if (!path.startsWith("/api/")) return route.fulfill({ contentType: "image/svg+xml", body: '<svg xmlns="http://www.w3.org/2000/svg" width="2" height="3"/>' });
    const name = path.split("/requests/")[1]?.replace(/^mine\//, "") || "watchlist";
    const server = url.searchParams.get("server");
    const everyone = url.searchParams.get("everyone") === "true";
    state.calls.push([name, server, everyone, url.searchParams.get("user_profile")].filter(Boolean).join(" "));
    const mine = state.rows.filter((one) => everyone || one.mine);
    if (request.method() === "POST") {
      const body = request.postDataJSON();
      state.posts.push([name, body]);
      if (name === "remove") { state.rows = state.rows.filter((one) => !body.ids.includes(one.id)); return route.fulfill({ json: { ok: true, removed: body.ids.length } }); }
      if (name === "again") return route.fulfill({ json: state.again });
      return route.fulfill({ json: { ok: true, results: [{ ok: true }] } });
    }
    if (server && state.down.has(server)) return route.fulfill({ json: { ok: false, error: "unreachable" } });
    const ids = url.searchParams.get("ids")?.split(",").map(Number);
    if (ids) state.asked.push(ids.join());
    if (state.offline) return route.abort();
    const json = {
      mine: { servers: list, admin, now, cut: false, requests: mine, people: admin ? [{ id: "admin", label: "", avatar: "" }, { id: "p:a", label: "Alice", avatar: "" }, { id: "p:b", label: "Bob", avatar: "" }] : [] },
      live: { downloads: state.live[server] },
      check: { requests: mine.filter((one) => one.server === server && (!ids || ids.includes(one.id))), left: 0, error: "" },
      search: { done: true, broken: false, found: [] },
      watched: { requests: state.watched },
      next: { shows: rows ? [] : [{ server: SHOWS, media: { type: "show", tmdb: 70, title: "Severance", season: 1, episode: 3 }, episodes: [{ id: 41, season: 1, episode: 4, title: "Four" }] }] },
      popular: { titles: popular || [] },
      watchlist: { items: rows && !popular ? [] : [{ type: "movie", tmdb: 1, title: "Heat" }, { type: "movie", tmdb: 90, title: "Your Name.", year: 2016 }] },
    }[name];
    return route.fulfill({ json: { ok: true, ...json } });
  });
  await page.goto(`${HOST}/requests`);
  await page.waitForFunction(() => window.ready);
  return { page, state, calls: () => page.evaluate(() => window.calls) };
}

const titles = (page, name) => page.locator(`[data-slot="${name}"] strong`).allTextContents();

test("every request is in the right place and titles are escaped", async (t) => {
  const { page, state } = await fixture(t);
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "<b>Heat</b>");
  assert.equal(await page.locator("[data-percent]").textContent(), "50%");
  assert.equal(await page.locator('.req-path [aria-current="step"]').innerText(), "Downloading");
  assert.deepEqual(await page.locator(".dlc-film strong").allTextContents(), ["<b>Heat</b>", "Barbie"]);
  assert.deepEqual([await titles(page, "ready"), await titles(page, "looking"), await titles(page, "soon"), await titles(page, "wrong")], [["Dune"], ["Alien"], ["Avatar"], ["Silo"]]);
  assert.deepEqual(await titles(page, "ideas"), ["Severance", "Your Name."]);
  assert.equal(await page.locator('[data-act="scope"]').count(), 0);
  assert.equal(state.calls.filter((name) => name.startsWith("live")).length, 2);
  await page.locator('[data-act="done"]').click();
  assert.deepEqual(await titles(page, "done"), ["Arrival"]);
});

test("a new episode is shown on the day it airs for the viewer", async (t) => {
  const rows = [row(8, "show", "Silo", { state: "waiting", date: "2099-01-02T02:00:00Z" }), row(5, "movie", "Avatar", { state: "waiting", date: "2099-01-02" })];
  const { page } = await fixture(t, { rows, zone: "America/New_York" });
  assert.deepEqual(await page.locator('[data-slot="soon"] .dlc-poster small:first-of-type').allTextContents(), ["Out January 2, 2099", "Out January 1, 2099"]);
});

test("a finished download says so and moves to ready", async (t) => {
  const { page, state, calls } = await fixture(t);
  state.live[FILMS] = [live(2)];
  state.rows = state.rows.map((one) => one.id === 1 ? { ...one, state: "available", have: 1, total: 1, done_at: now } : one);
  await page.waitForFunction(() => window.calls.some((call) => call.toast), null, { timeout: 14000 });
  assert.deepEqual((await calls()).at(-1), { toast: "<b>Heat</b> is ready to watch.", ok: true });
  assert.deepEqual(await titles(page, "ready"), ["<b>Heat</b>", "Dune"]);
  assert.equal(await page.locator(".req-card.is-fresh strong").textContent(), "<b>Heat</b>");
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "Barbie");
});

test("opening, asking again and removing a title", async (t) => {
  const { page, state, calls } = await fixture(t);
  await page.locator('[data-slot="looking"] .dlc-poster').click();
  await page.locator('[data-slot="ready"] .dlc-poster').click();
  await page.locator('[data-slot="wrong"] [data-act="again"]').click();
  await page.locator('[data-slot="ideas"] [data-act="request"]').click();
  await page.locator('.dlc-top [data-act="ask"]').click();
  assert.deepEqual(await calls(), [{ opened: "Alien", options: { downloads: {} } }, { opened: "Dune", options: {} }, { picker: "Silo" }, { picker: "Your Name." }, { add: { type: "movie" } }]);
  await page.locator('[data-slot="ideas"] [data-act="episodes"]').click();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.deepEqual(state.posts, [["episodes", { episodes: [{ server: SHOWS, id: 41 }] }]]);
  assert.deepEqual(await titles(page, "ideas"), ["Your Name."]);
  await page.locator('[data-slot="looking"] .req-card').hover();
  await page.locator('[data-slot="looking"] [data-act="menu"]').click();
  await page.getByRole("menuitem", { name: "Search again now" }).click();
  await page.waitForFunction(() => window.calls.filter((call) => call.toast).length === 2);
  assert.deepEqual(state.posts.at(-1), ["again", { id: 4 }]);
  await page.waitForSelector('[data-slot="looking"] .dlc-verdict');
  await page.waitForFunction(() => window.calls.at(-1).toast === "Nothing found for Alien.");
  await page.locator('[data-slot="looking"] .req-card').hover();
  await page.locator('[data-slot="looking"] [data-act="menu"]').click();
  await page.getByRole("menuitem", { name: "Remove from the list" }).click();
  assert.match(await page.getByRole("dialog").innerText(), /Remove Alien from this list/);
  await page.getByRole("dialog").getByRole("button", { name: "Remove from the list" }).click();
  await page.waitForFunction(() => !document.querySelector('[data-slot="looking"] .req-card'));
  assert.deepEqual(state.posts.at(-1), ["remove", { ids: [4] }]);
});

test("a server that does not answer keeps the last known list", async (t) => {
  const { page, state } = await fixture(t);
  state.down.add(FILMS);
  await page.locator('[data-act="refresh"]').click();
  await page.waitForSelector(".req-notice p");
  assert.match(await page.locator(".req-notice").innerText(), /Movies does not answer right now/);
  assert.deepEqual(await titles(page, "ready"), ["Dune"]);
  state.down.clear();
  await page.locator('[data-act="reload"]').click();
  await page.waitForFunction(() => !document.querySelector(".req-notice p"));
  state.offline = true;
  await page.locator('[data-act="refresh"]').click();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.deepEqual(await titles(page, "ready"), ["Dune"]);
});

test("after asking for a title only the new one is looked up", async (t) => {
  const old = [row(1, "movie", "Heat", { checked_at: now }), row(2, "movie", "Dune", { checked_at: now })];
  const { page, state } = await fixture(t, { rows: old });
  state.calls.length = 0;
  state.rows = [...old, row(3, "movie", "Alien")];
  await page.evaluate(() => window.dispatchEvent(new CustomEvent("cw:downloads-changed", { detail: { type: "movie", tmdb: "3", read: true } })));
  await page.waitForFunction(() => document.querySelectorAll('[data-slot="looking"] .req-card').length === 3);
  await page.waitForTimeout(300);
  assert.deepEqual(state.calls.filter((call) => call.startsWith("check")), [`check ${FILMS}`]);
  assert.deepEqual(state.asked, ["3"]);
});

test("an administrator can switch to everyone and pick one person", async (t) => {
  const rows = [row(1, "movie", "Heat", { owner: "admin" }), row(2, "movie", "Dune", { owner: "p:b", mine: false }), row(3, "movie", "Alien", { owner: "p:a", mine: false })];
  const { page, state } = await fixture(t, { admin: true, rows });
  assert.deepEqual(await titles(page, "looking"), ["Heat"]);
  await page.locator('[data-act="scope"][data-value="everyone"]').click();
  await page.waitForFunction(() => document.querySelectorAll('[data-slot="looking"] .req-card').length === 3);
  await page.locator('[data-act="filter-menu"]').click();
  const people = page.getByRole("menuitem");
  assert.deepEqual(await people.allInnerTexts().then((all) => all.map((text) => text.split("\n").at(-1))), ["Everyone", "Administrator", "Alice", "Bob"]);
  assert.equal(await page.locator('[data-slot="ideas"]').isVisible(), false);
  await people.last().click();
  assert.deepEqual(await titles(page, "looking"), ["Dune"]);
  assert.ok(state.calls.includes(`check ${FILMS} true`));
});

test("without write permission there is nothing to ask, search or remove", async (t) => {
  const { page } = await fixture(t, { write: false });
  assert.deepEqual(await page.evaluate(() => ["ask", "again", "request", "episodes"].map((act) => document.querySelectorAll(`[data-act="${act}"]`).length)), [0, 0, 0, 0]);
  await page.locator('[data-slot="looking"] .req-card').hover();
  await page.locator('[data-slot="looking"] [data-act="menu"]').click();
  assert.deepEqual(await page.getByRole("menuitem").allInnerTexts().then((all) => all.map((text) => text.split("\n").at(-1))), ["Open title"]);
});

test("an empty list invites, and no server explains what is missing", async (t) => {
  const empty = await fixture(t, { rows: [], viewAs: "alice" });
  assert.equal(await empty.page.locator(".dlc-stage .dlc-title").textContent(), "What do you want to watch next?");
  assert.ok(empty.state.calls.every((call) => call.endsWith(" alice")));
  assert.equal(empty.state.calls.some((call) => call.startsWith("live")), false);
  const none = await fixture(t, { list: [] });
  assert.match(await none.page.locator("#my-requests").innerText(), /Ask your administrator/);
  assert.equal(none.state.calls.length, 1);
});

const hit = (rank, type, tmdb, title, extra = {}) => ({ rank, type, tmdb, title, year: 2024, overview: `About ${title}`, vote_average: 7.5, ...extra });
const hits = [hit(1, "movie", 81, "<i>Wicked</i>"), hit(2, "movie", 82, "Owned", { download: "available" }), hit(3, "movie", 83, "Later"), hit(1, "show", 84, "Fallout"), hit(2, "show", 85, "Shogun", { download: "not_monitored" })];
const spot = (page) => page.locator(".req-spot .dlc-title span").innerText();

test("an empty list opens with popular titles you can ask for", async (t) => {
  const { page } = await fixture(t, { rows: [], popular: hits });
  assert.equal(await spot(page), "<i>Wicked</i>");
  assert.deepEqual(await page.locator(".req-picks button").evaluateAll((all) => all.map((node) => node.getAttribute("aria-label"))), ["<i>Wicked</i>", "Fallout", "Shogun", "Later"]);
  assert.deepEqual(await page.locator('[data-slot="popular"] [data-act="request"]').evaluateAll((all) => all.map((node) => node.dataset.title)), ["<i>Wicked</i>", "Later", "Fallout", "Shogun"]);
  await page.locator(".req-picks button").nth(1).click();
  assert.equal(await spot(page), "Fallout");
  await page.locator('[data-key="spot-ask"]').click();
  await page.locator('[data-key="spot-open"]').click();
  assert.deepEqual(await page.evaluate(() => window.calls), [{ picker: "Fallout" }, { opened: "Fallout", options: {} }]);
});

test("popular titles stay below your own requests and say what you asked for", async (t) => {
  const { page } = await fixture(t, { popular: [hit(1, "movie", 2, "Barbie"), hit(2, "movie", 3, "Dune"), ...hits.slice(2)] });
  assert.equal(await page.locator(".req-spot").count(), 0);
  const first = page.locator('[data-slot="popular"] li').first();
  assert.match(await first.innerText(), /Asked/);
  assert.doesNotMatch(await page.locator('[data-slot="popular"] li').nth(1).innerText(), /Asked/);
  assert.equal(await first.locator('[data-act="request"]').count(), 0);
  await page.locator('[data-act="type"][data-value="show"]').click();
  assert.equal(await page.locator('[data-scroll="popular-movie"]').count(), 0);
  assert.equal(await page.locator('[data-scroll="popular-show"] li').count(), 2);
});

test("a title without artwork does not borrow the previous one", async (t) => {
  const { page } = await fixture(t, { rows: [], popular: hits });
  await page.route((url) => url.pathname.endsWith("/tv/84") && url.searchParams.get("kind") === "backdrop", (route) => route.fulfill({ status: 404, body: "" }));
  await page.waitForSelector(".req-spot .dlc-stage-art img[data-on]");
  await page.locator(".req-picks button").nth(1).click();
  await page.waitForFunction(() => !document.querySelector(".req-spot .dlc-stage-art img"));
});

test("the banner keeps its height for every title", async (t) => {
  const { page } = await fixture(t, { rows: [], popular: hits.map((item, at) => ({ ...item, title: at ? item.title : "A very long title that needs more room", overview: "Word ".repeat(at * 25) })) });
  assert.equal(await page.locator('[data-slot="summary"]').innerText(), "");
  await page.route((url) => url.pathname.endsWith("/tv/84") && url.searchParams.get("kind") === "logo", (route) => route.fulfill({ status: 404, body: "" }));
  for (const [width, height] of [[360, 640], [844, 390], [1024, 768], [1400, 900]]) {
    await page.setViewportSize({ width, height });
    const seen = new Set();
    for (const pick of await page.locator(".req-picks button").all()) {
      await pick.click();
      await page.waitForFunction(() => !document.querySelector(".req-logo:not([data-on])"));
      seen.add(await page.locator(".req-spot").evaluate((node) => Math.round(node.getBoundingClientRect().height)));
    }
    assert.equal(seen.size, 1, `${width}x${height}: ${[...seen]}`);
  }
});

test("removing the last request keeps the type filter within reach", async (t) => {
  const { page } = await fixture(t, { rows: [row(9, "movie", "Tenet")], popular: hits });
  await page.locator('[data-act="type"][data-value="movie"]').click();
  await page.locator('.dlc-stage [data-act="menu"]').click();
  await page.getByRole("menuitem", { name: /Remove from the list/ }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Remove from the list" }).click();
  await page.waitForSelector(".req-spot");
  await page.locator('[data-act="type"][data-value=""]').click();
  assert.equal(await page.locator('[data-scroll="popular-show"]').count(), 1);
});

test("without write permission popular titles can only be opened", async (t) => {
  const { page } = await fixture(t, { rows: [], popular: hits, write: false });
  assert.equal(await page.locator('[data-act="request"],[data-act="ask"]').count(), 0);
  assert.equal(await page.locator('[data-key="spot-open"]').count(), 1);
});

test("the popular titles take turns once and stop when you pick one", async (t) => {
  const { page } = await fixture(t, { rows: [], popular: hits, motion: "no-preference" });
  const over = () => page.evaluate(() => document.querySelector(".req-picks [aria-pressed=true] i").dispatchEvent(new AnimationEvent("animationend", { animationName: "req-turn", bubbles: true })));
  await over();
  assert.equal(await spot(page), "Fallout");
  for (let turn = 0; turn < 3; turn += 1) await over();
  assert.equal(await spot(page), "<i>Wicked</i>");
  assert.equal(await page.locator(".req-spot.is-still").count(), 1);
  await over();
  assert.equal(await spot(page), "<i>Wicked</i>");
});

test("on a phone the card swipes, posters hold and nothing runs off the screen", async (t) => {
  const { page } = await fixture(t, { phone: true });
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 390);
  const client = await page.context().newCDPSession(page);
  const touch = (type, x, y) => client.send("Input.dispatchTouchEvent", { type, touchPoints: type === "touchEnd" ? [] : [{ x, y }] });
  const box = await page.locator(".dlc-stage").boundingBox();
  await touch("touchStart", 300, box.y + 60);
  for (let step = 1; step < 9; step += 1) await touch("touchMove", 300 - step * 20, box.y + 60);
  await touch("touchEnd");
  await page.waitForFunction(() => document.querySelector(".dlc-stage .dlc-title").textContent === "Barbie");
  const poster = page.locator('[data-slot="ready"] .dlc-poster');
  await poster.scrollIntoViewIfNeeded();
  const spot = await poster.boundingBox();
  await touch("touchStart", spot.x + 30, spot.y + 80);
  await page.waitForSelector(".cw-card-action-menu");
  await touch("touchEnd");
  assert.match(await page.locator(".cw-card-action-menu").innerText(), /Remove from the list/);
  assert.equal(await page.evaluate(() => window.calls.some((call) => call.opened)), false);
});

test("covers stay loaded while a download moves on", async (t) => {
  const { page, state } = await fixture(t);
  await page.waitForFunction(() => { const all = [...document.querySelectorAll('[data-slot="stage"] img')]; return all.length && all.every((img) => img.complete && img.naturalWidth); });
  await page.evaluate(() => {
    window.reloads = 0;
    window.html = document.querySelector('[data-slot="stage"]').innerHTML;
    window.held = [...document.querySelectorAll('[data-slot="stage"] img')];
    for (const img of window.held) img.addEventListener("load", () => { window.reloads += 1; });
  });
  state.live[FILMS][0].left = 2 * GB;
  await page.waitForFunction(() => document.querySelector('[data-slot="stage"]').innerHTML !== window.html, null, { timeout: 14000 });
  assert.deepEqual(await page.evaluate(() => [[...document.querySelectorAll('[data-slot="stage"] img')].every((img, at) => img === window.held[at] && img.naturalWidth > 0), window.reloads]), [true, 0]);
});
