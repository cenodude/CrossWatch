/* tests/downloads-page.browser.mjs */
/* CrossWatch - Downloads page behaviour with several servers, outages and automation */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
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
const rule = (enabled = false) => ({ profile: "", stuck: { enabled, hours: 6 }, next: { enabled: false, episodes: 3 }, watchlist: { enabled: false }, missing: { enabled: false, hours: 12, count: 5 } });
const limits = { hours: { stuck: [1, 72], missing: [6, 168] }, episodes: { next: [1, 10] }, count: { missing: [1, 25] } };

async function fixture(t, { servers = [films, shows], width = 1400, view = "", phone = false, broken = "" } = {}) {
  const browser = await chromium.launch({ headless: true });
  t.after(() => browser.close());
  const page = await browser.newPage({ viewport: { width: phone ? 390 : width, height: phone ? 760 : 900 }, isMobile: phone, hasTouch: phone, reducedMotion: "reduce" });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const state = {
    calls: [], posts: [], down: new Set(), servers, autopilot: rule(),
    queue: {
      [films.id]: [row(1, movie(1, "<b>Heat</b>")), row(2, movie(2, "Barbie"), { state: "stuck", problem: { code: "stalled", fix: "retry", text: "No seeds" } })],
      [shows.id]: [row(3, part(2)), row(4, part(1), { state: "stuck", problem: { code: "not_better", fix: "remove", text: "" } })],
    },
  };
  await page.route(`${HOST}/**`, async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    if (path === "/") {
      return route.fulfill({ contentType: "text/html", body: `<!doctype html><html class="cw-theme-dark" data-cw-theme="flat-dark"><head><meta name="viewport" content="width=device-width,initial-scale=1"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>*{box-sizing:border-box}body{margin:0;padding:0 14px}.material-symbols-rounded{width:20px;overflow:hidden}</style></head><body><section id="page-downloads" class="tab-page cw-page-downloads"></section>${phone ? '<script src="/assets/helpers/mobile-experience.js"></script><script src="/assets/helpers/card-actions.js"></script>' : ""}
        <script>window.calls=[];window.cxToast=(text,ok)=>calls.push({toast:text,ok:ok!==false});window.confirm=(text)=>{calls.push({ask:text});return true};window.CW=Object.assign(window.CW||{},{ProfileMediaModal:{canOpen:()=>true,open:(item,options)=>calls.push({opened:item.title,options})},ItemActions:{openHistory:(args)=>calls.push({request:args.item.title,action:args.action})}});</script>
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
        return route.fulfill({ json: { ok: true, results: body.items.map((item) => ({ ok: true, server: item.server, ids: [item.id] })) } });
      }
      if (name === "autopilot/preview") return route.fulfill({ json: { ok: true, steps: [{ media: movie(2, "Barbie"), due: 0 }], unread: [], note: "", count: 0 } });
      for (const [key, value] of Object.entries(body)) Object.assign(state.autopilot[key] || {}, value);
    }
    if (name === broken) return route.fulfill({ json: { ok: false, error: "timeout" } });
    if (server && state.down.has(server)) return route.fulfill({ json: { ok: false, error: "unreachable" } });
    const item = (id, media, why = "") => ({ id, media, why });
    const json = {
      servers: { servers: state.servers, profiles: [] },
      queue: { transfers: state.queue[server] },
      state: { health: [], storage: [{ path: "/media", folders: ["/media"], total: 1000 * GB, free: 400 * GB, reachable: true }] },
      arrivals: { arrivals: server === films.id ? [{ id: 1, media: movie(5, "Arrival"), at: new Date(Date.now() - 7200000).toISOString(), quality: "", watched: false }, { id: 2, media: movie(6, "Dune"), at: new Date(Date.now() - 7300000).toISOString(), quality: "", watched: true }] : [] },
      upcoming: { upcoming: [] },
      missing: { items: server === films.id ? [item(1, movie(1, "Heat")), item(8, movie(8, "Alien"), "watchlist")] : [item(21, part(5)), item(22, part(6))], page_size: 50, total: 2 },
      activity: { events: server === films.id ? [{ id: 1, event: "imported", media: movie(5, "Arrival"), at: new Date().toISOString(), quality: "", reason: "" }] : [{ id: 1, event: "failed", media: part(1), at: new Date().toISOString(), quality: "", reason: "Broken" }], page_size: 50, total: 1 },
      next: { shows: [{ server: shows.id, media: { ...part(3) }, episodes: [{ id: 31, season: 1, episode: 4, title: "Part 4" }] }] },
      watchlist: { items: [{ type: "movie", tmdb: 9, title: "Your Name.", year: 2016 }] },
      autopilot: { settings: state.autopilot, limits, running: [], log: [] },
    }[name];
    return route.fulfill({ json: { ok: true, ...json } });
  });
  await page.goto(`${HOST}/#downloads${view ? `?view=${view}` : ""}`);
  await page.waitForFunction(() => window.ready);
  return { page, state, calls: () => page.evaluate(() => window.calls) };
}

test("one page follows every server and escapes what they send", async (t) => {
  const { page, state } = await fixture(t);
  assert.deepEqual(await page.locator(".dlc-frame strong").allTextContents(), ["<b>Heat</b>", "Silo"]);
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "<b>Heat</b>");
  assert.equal(await page.locator(".dlc-need").count(), 2);
  await page.locator(".dlc-frame").nth(1).click();
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "Silo");
  await page.locator('[data-act="server"]').first().click();
  assert.equal(await page.locator(".dlc-stage .dlc-title").textContent(), "<b>Heat</b>");
  assert.equal(await page.locator(".dlc-need").count(), 1);
  assert.equal(state.calls.filter((name) => name.startsWith("queue")).length, 2);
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
  await page.waitForFunction(() => !document.querySelector(".dlc-next"));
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

test("missing titles skip what is on its way", async (t) => {
  const { page, state } = await fixture(t, { view: "missing" });
  await page.waitForSelector(".dlc-miss");
  await page.waitForFunction(() => document.querySelectorAll(".dlc-miss .dlc-why").length > 1);
  assert.deepEqual(await page.locator(".dlc-miss-text strong").allTextContents(), ["Alien", "Silo", "Heat"]);
  assert.equal(await page.locator(".dlc-pick").count(), 2);
  await page.locator('[data-act="pick-all"]').click();
  await page.locator('[data-act="search-picked"]').click();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.deepEqual(state.posts, [["act", { op: "search", items: [{ server: films.id, id: 8 }, { server: shows.id, id: 21 }, { server: shows.id, id: 22 }] }]]);
  assert.equal(await page.locator(".dlc-pick input:checked").count(), 0);
});

test("activity can be narrowed to what failed", async (t) => {
  const { page } = await fixture(t, { view: "activity" });
  await page.waitForFunction(() => document.querySelectorAll(".dlc-log").length === 2);
  await page.locator('[data-filter="failed"]').click();
  assert.deepEqual(await page.locator(".dlc-log strong").allTextContents(), ["Silo"]);
});

test("rules are off, show a preview first and save each change", async (t) => {
  const { page, state } = await fixture(t, { view: "autopilot" });
  await page.waitForSelector(".dlc-rule");
  assert.equal(await page.locator(".dlc-switch input:checked").count(), 0);
  assert.equal(await page.locator('[data-act="run"]').count(), 0);
  await page.locator('[data-act="preview"]').first().click();
  assert.equal(await page.locator(".dlc-steps strong").textContent(), "Barbie");
  await page.locator(".dlc-switch input").first().check({ force: true });
  await page.waitForSelector('[data-act="run"]');
  await page.locator('select[data-rule="missing"][data-field="count"]').selectOption("10");
  await page.waitForFunction(() => document.querySelector('select[data-rule="missing"][data-field="count"]').value === "10");
  assert.deepEqual(state.posts.slice(1), [["autopilot", { stuck: { enabled: true } }], ["autopilot", { missing: { count: 10 } }]]);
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
  const { page, state } = await fixture(t, { phone: true, view: "missing" });
  const { hold } = await finger(page);
  await page.waitForFunction(() => document.querySelectorAll(".dlc-miss .dlc-why").length > 1);
  assert.equal(await page.locator(".dlc-pick:visible").count(), 0);
  await hold(".dlc-miss");
  await page.locator(".dlc-pick:visible").first().waitFor();
  assert.equal(await page.locator(".dlc-pick input:checked").count(), 1);
  await page.goBack();
  await page.locator(".dlc-pick:visible").first().waitFor({ state: "hidden" });
  assert.equal(await page.locator(".dlc-pick input:checked").count(), 0);
  await page.locator('[data-act="picking"]').tap();
  await page.locator(".dlc-pick:visible").first().tap();
  await page.locator('[data-act="search-picked"]').tap();
  await page.waitForFunction(() => window.calls.some((call) => call.toast));
  assert.deepEqual(state.posts, [["act", { op: "search", items: [{ server: films.id, id: 8 }] }]]);
  assert.equal(await page.locator(".dlc-pick:visible").count(), 0);
});

test("on a phone one button chooses the server and tabs remember their place", async (t) => {
  const { page } = await fixture(t, { phone: true });
  await page.locator('[data-act="choose-server"]').tap();
  await page.locator(".cw-card-action-menu [role=menuitem]").nth(1).tap();
  await page.waitForFunction(() => document.querySelectorAll(".dlc-frame").length !== 2);
  await page.locator('[data-act="choose-server"]').tap();
  await page.locator(".cw-card-action-menu [role=menuitem]").first().tap();
  await page.waitForFunction(() => document.querySelectorAll(".dlc-frame").length === 2);
  await page.evaluate(() => window.scrollTo(0, 420));
  await page.locator("#dlc-tab-autopilot").tap();
  await page.waitForSelector(".dlc-rule");
  await page.locator("#dlc-tab-overview").tap();
  await page.waitForFunction(() => Math.abs(window.scrollY - 420) < 3);
});

test("on a phone a whole row opens its title, or ticks it while selecting", async (t) => {
  const { page, calls } = await fixture(t, { phone: true, view: "missing" });
  await page.waitForFunction(() => document.querySelectorAll(".dlc-miss .dlc-why").length > 1);
  const tap = async () => {
    const box = await page.locator(".dlc-miss").first().boundingBox();
    await page.touchscreen.tap(box.x + 60, box.y + box.height - 8);
  };
  await tap();
  assert.deepEqual((await calls()).map((call) => call.opened), ["Alien"]);
  await page.locator('[data-act="picking"]').tap();
  await tap();
  assert.equal(await page.locator(".dlc-pick input:checked").count(), 1);
  assert.equal((await calls()).length, 1);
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
