/* tests/media-detail-navigation.test.mjs */
/* CrossWatch - Media details episode navigation, exact rating targets and single watch controls */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

const source = readFileSync(new URL("../assets/js/profile-media-modal.js", import.meta.url), "utf8");
const tick = () => new Promise((resolve) => setImmediate(resolve));
const plain = (value) => JSON.parse(JSON.stringify(value ?? null));
const tag = (html, attr) => {
  const at = html.indexOf(attr);
  return at < 0 ? "" : html.slice(html.lastIndexOf("<", at), html.indexOf(">", at) + 1);
};
const SHOW = { type: "show", tmdb: "95396", title: "Severance" };
const META = { title: "Severance", year: "2022", detail: { number_of_seasons: 2, number_of_episodes: 5, seasons: [{ season: 1, episode_count: 3, name: "Season 1" }, { season: 2, episode_count: 2, name: "Season 2" }] } };
const EPISODES = {
  1: [{ episode: 1, name: "Good News About Hell" }, { episode: 2, name: "Half Loop", vote_average: 8.1, vote_count: 40, has_still: true, crew: [{ name: "Ben Stiller", job: "Director" }, { name: "Dan Erickson", job: "Writer" }], guest_stars: [{ id: 5, name: "Guest Person", character: "Visitor" }] }, { episode: 3, name: "In Perpetuity" }],
  2: [{ episode: 1, name: "Hello, Ms. Cobel" }, { episode: 2, name: "Goodbye, Mrs. Selvig" }],
};

function harness({ presence = { ok: true }, actions, dataset = {} } = {}) {
  const requests = [];
  const body = { innerHTML: "", scrollTop: 0, querySelector: () => null };
  const panel = { innerHTML: "", contains: () => false };
  const focusable = { style: {}, focus() {} };
  const root = {
    hidden: true,
    classList: { toggle() {} },
    addEventListener() {},
    contains: () => true,
    querySelector: (selector) => (selector === ".cw-mm-body" ? body : selector === ".cw-mm-panel" ? panel : selector === "[data-mm-status-picker][open]" ? null : focusable),
    querySelectorAll: () => [],
  };
  const json = (data) => ({ ok: true, json: async () => data });
  const context = {
    window: {
      addEventListener() {},
      requestAnimationFrame: (callback) => queueMicrotask(callback),
      CW: { ItemActions: actions, Meta: { get: async () => META, tmdbId: (item) => String(item?.show_ids?.tmdb || item?.tmdb || item?.ids?.tmdb || "") }, ProfileDateTime: { format: (date) => date.toISOString().slice(0, 10) } },
    },
    navigator: { language: "en-US" },
    document: { createElement: () => root, body: { appendChild() {} }, addEventListener() {}, documentElement: { dataset: { cwPermPlayback: "off", ...dataset }, classList: { add() {}, remove() {} } } },
    fetch: async (url) => {
      requests.push(url);
      if (url.startsWith("/api/metadata/tmdb/season")) return json({ ok: true, episodes: EPISODES[new URL(url, "http://x").searchParams.get("season")] || [] });
      if (url.startsWith("/api/profile/title")) return json(presence);
      return json({ ok: true });
    },
  };
  vm.runInNewContext(source.replace("  (window.CW ||= {}).ProfileMediaModal =", "  patchContent = (host, html) => { host.innerHTML = html; };\n  window.testNav = { state, onClick, go, step, updateTracker };\n  (window.CW ||= {}).ProfileMediaModal ="), context);
  const x = context.window.testNav;
  const click = async (attr, dataset = {}) => {
    const node = { dataset, disabled: false };
    node.closest = (selector) => (selector.split(",").includes(attr) ? node : null);
    x.onClick({ target: node });
    await tick();
    await tick();
  };
  return { api: context.window.CW.ProfileMediaModal, window: context.window, x, body, requests, click };
}

function trackerData(extra = {}) {
  return {
    provider_instance: "default",
    title: { art: { tmdb: "95396" } },
    plays: [
      { key: "tmdb:95396#s01e02", season: 1, episode: 2, date: "2026-03-01T20:00:00Z" },
      { key: "tmdb:95396#s01e02@1775070000", season: 1, episode: 2, date: "2026-04-01T20:00:00Z" },
      { key: "tmdb:95396#s01e03", season: 1, episode: 3, date: "2026-03-02T20:00:00Z" },
    ],
    ratings: [
      { key: "tmdb:95396#s01e02", type: "episode", season: 1, episode: 2, rating: 6 },
      { key: "tmdb:95396#show", type: "show", rating: 8 },
    ],
    watchlist: [],
    collection: [],
    progress: [],
    ...extra,
  };
}

test("an episode item opens that episode instead of its show", async () => {
  const f = harness();
  await f.api.open({ type: "episode", series_title: "Severance", season: 1, episode: 2, show_ids: { tmdb: "95396" } });
  await tick();

  assert.deepEqual(plain(f.x.state.episode), { season: 1, episode: 2 });
  assert.equal(f.x.state.item.type, "show");
  assert.ok(f.requests.some((url) => url.startsWith("/api/profile/title?type=show&tmdb=95396")));
  assert.ok(f.requests.some((url) => url.includes("tmdb/season?tmdb=95396&season=1")));
  assert.match(f.body.innerHTML, /Half Loop/);
  assert.ok(f.body.innerHTML.includes('data-mm-crumb="title">Severance</button>'));
  assert.ok(f.body.innerHTML.includes('data-mm-crumb="season">Season 1</button>'));
});

test("a season item opens the season with its episode list", async () => {
  const f = harness();
  await f.api.open({ type: "season", series_title: "Severance", season: 2, show_ids: { tmdb: "95396" } });
  await tick();

  assert.equal(f.x.state.seasonView, 2);
  assert.equal(f.x.state.episode, null);
  assert.match(f.body.innerHTML, /data-mm-episode="2:1"/);
  assert.match(f.body.innerHTML, /data-mm-episode="2:2"/);
  assert.doesNotMatch(f.body.innerHTML, /data-mm-episode="1:/);
});

test("back and forward walk the visited views and restore the scroll position", async () => {
  const f = harness();
  await f.api.open(SHOW);
  assert.doesNotMatch(f.body.innerHTML, /data-mm-nav=/);
  f.body.scrollTop = 420;

  await f.click("[data-mm-episode]", { mmEpisode: "1:2" });
  assert.deepEqual(plain(f.x.state.episode), { season: 1, episode: 2 });
  assert.equal(f.body.scrollTop, 0);
  assert.equal(tag(f.body.innerHTML, 'data-mm-nav="back"').includes("disabled"), false);
  assert.equal(tag(f.body.innerHTML, 'data-mm-nav="forward"').includes("disabled"), true);

  await f.click("[data-mm-episode]", { mmEpisode: "1:3" });
  assert.deepEqual(plain(f.x.state.episode), { season: 1, episode: 3 });
  await f.click("[data-mm-crumb]", { mmCrumb: "season" });
  assert.equal(f.x.state.seasonView, 1);
  assert.equal(f.x.state.episode, null);

  await f.click("[data-mm-nav]", { mmNav: "back" });
  assert.deepEqual(plain(f.x.state.episode), { season: 1, episode: 3 });
  await f.x.step(-1);
  await f.x.step(-1);
  assert.equal(f.x.state.episode, null);
  assert.equal(f.x.state.seasonView, null);
  assert.equal(f.body.scrollTop, 420);
  assert.equal(await f.x.step(-1), false);

  await f.click("[data-mm-nav]", { mmNav: "forward" });
  assert.deepEqual(plain(f.x.state.episode), { season: 1, episode: 2 });
  await f.click("[data-mm-crumb]", { mmCrumb: "title" });
  assert.equal(f.x.state.episode, null);
  assert.equal(f.x.state.trail.length, 3);
  assert.equal(await f.x.step(1), false);
});

test("the last episode of a season steps into the next season", async () => {
  const f = harness();
  await f.api.open(SHOW, { view: { season: 1, episode: 3 } });
  await tick();

  const pair = f.body.innerHTML.split('class="cw-mm-episodes-pair"')[1];
  assert.match(pair, /data-mm-episode="1:2"/);
  assert.match(pair, /data-mm-episode="2:1"/);
});

test("the episode view uses the show layout with the still, crew details and season context", async () => {
  const f = harness();
  await f.api.open(SHOW, { view: { season: 1, episode: 2 } });
  await tick();

  const html = f.body.innerHTML;
  assert.ok(tag(html, 'class="cw-mm-top is-still"'));
  assert.ok(tag(html, 'class="cw-mm-poster"').replaceAll("&amp;", "&").includes("kind=still&season=1&episode=2&size=w780"));
  assert.ok(html.includes('class="cw-mm-kicker" data-mm-crumb="title">Severance</button>'));
  assert.ok(tag(html, 'class="cw-mm-show-cover"').includes('data-mm-crumb="title"'));
  assert.ok(html.includes('href="https://www.themoviedb.org/tv/95396/season/1/episode/2"'));
  assert.ok(html.includes("Ben Stiller") && html.includes("Dan Erickson"));
  assert.ok(!html.includes("Guest Person") && !html.includes("data-mm-person"));
  assert.ok(html.includes("More in Season 1"));
  assert.ok(tag(html, 'aria-current="true"').includes('class="cw-mm-eprow is-current'));
  const strip = html.split('class="cw-mm-seasons-progress cw-mm-season-strip"')[1];
  assert.ok(strip.includes('class="cw-mm-eplist"') && strip.includes('<button type="button" class="cw-mm-eprow'));
  assert.ok(!html.includes("cw-mm-season-episode"));
  assert.ok(html.split('class="cw-mm-episodes-pair"')[1].includes('data-mm-episode="1:1"'));
});

test("the season view shows the season poster, score and only that season's watches", async () => {
  const tracker = { label: "Default", data: trackerData(), onAction() {} };
  const f = harness();
  await f.api.open(SHOW, { tracker, view: { season: 1 } });
  await tick();

  const html = f.body.innerHTML;
  assert.ok(html.includes('href="https://www.themoviedb.org/tv/95396/season/1"'));
  assert.ok(html.includes("2/3 watched"));
  assert.ok(html.includes("data-mm-trk-delete=\"tmdb:95396#s01e03\""));
  assert.ok(!html.includes('class="cw-mm-episodes-pair"'));
  assert.ok(!html.includes('class="cw-mm-show-cover"'));
});

test("tracker ratings target the exact episode, season or title and never edit the show for an episode", async () => {
  const calls = [];
  const tracker = { label: "Default", data: trackerData(), onAction: (action, key) => calls.push([action, plain(key)]) };
  const f = harness();
  await f.api.open(SHOW, { tracker, view: { season: 1, episode: 2 } });
  await tick();

  assert.ok(tag(f.body.innerHTML, 'data-mm-rate="episode:1:2"').includes('title="Change rating (6/10)"'));
  assert.doesNotMatch(f.body.innerHTML, /Change rating \(8\/10\)/);
  assert.ok(f.body.innerHTML.split('class="cw-mm-trk-plays')[1].includes("<b>S1 E2</b>"));
  await f.click("[data-mm-rate]", { mmRate: "episode:1:2" });
  assert.deepEqual(calls.pop(), ["rate", { type: "episode", season: 1, episode: 2, community: { score: 8.1, votes: 40 } }]);

  await f.click("[data-mm-crumb]", { mmCrumb: "season" });
  assert.ok(tag(f.body.innerHTML, 'data-mm-rate="season:1"').includes('title="Rate"'));
  await f.click("[data-mm-rate]", { mmRate: "season:1" });
  assert.deepEqual(calls.pop(), ["rate", { type: "season", season: 1, community: null }]);

  await f.click("[data-mm-crumb]", { mmCrumb: "title" });
  assert.ok(!f.body.innerHTML.includes("data-mm-rate="));
  assert.ok(tag(f.body.innerHTML, 'data-mm-trk="rate"').includes('aria-label="Change rating (8/10)"'));
  await f.click("[data-mm-trk]", { mmTrk: "rate" });
  assert.deepEqual(calls.pop(), ["rate", ""]);
});

test("the episode view lists only that episode's watches and hands single watch edits back by key", async () => {
  const calls = [];
  const tracker = { label: "Default", data: trackerData(), onAction: (action, key) => calls.push([action, plain(key)]) };
  const f = harness();
  await f.api.open(SHOW, { tracker, view: { season: 1, episode: 2 } });
  await tick();

  const watches = f.body.innerHTML.split('class="cw-mm-box cw-ep-watches"')[1];
  assert.match(watches, /data-mm-trk-delete="tmdb:95396#s01e02"/);
  assert.match(watches, /data-mm-trk-delete="tmdb:95396#s01e02@1775070000"/);
  assert.match(watches, /data-mm-trk-edit="tmdb:95396#s01e02@1775070000"/);
  assert.doesNotMatch(watches, /s01e03/);
  assert.match(watches, /Add rewatch/);

  await f.click("[data-mm-watch-add]", { mmWatchAdd: "1:2" });
  assert.deepEqual(calls.pop(), ["watch", { season: 1, episode: 2 }]);
  await f.click("[data-mm-trk-delete]", { mmTrkDelete: "tmdb:95396#s01e02@1775070000" });
  assert.deepEqual(calls.pop(), ["delete", "tmdb:95396#s01e02@1775070000"]);
  await f.click("[data-mm-trk-edit]", { mmTrkEdit: "tmdb:95396#s01e02" });
  assert.deepEqual(calls.pop(), ["edit", "tmdb:95396#s01e02"]);

  await f.click("[data-mm-crumb]", { mmCrumb: "season" });
  await f.click("[data-mm-watch-manage]", { mmWatchManage: "season:1" });
  assert.deepEqual(calls.pop(), ["watches", { season: 1 }]);
});

test("a saved tracker change refreshes the open episode", async () => {
  const tracker = { label: "Default", data: trackerData(), onAction() {} };
  const f = harness();
  await f.api.open(SHOW, { tracker, view: { season: 1, episode: 2 } });
  await tick();

  f.x.updateTracker(trackerData({ ratings: [{ key: "tmdb:95396#s01e02", type: "episode", season: 1, episode: 2, rating: 9 }], plays: [] }));
  await tick();

  assert.match(f.body.innerHTML, /Change rating \(9\/10\)/);
  assert.doesNotMatch(f.body.innerHTML.split('class="cw-mm-box cw-ep-watches"')[1], /data-mm-trk-delete/);
});

test("without write access rating and watch controls stay read only", async () => {
  const calls = [];
  const tracker = { label: "Default", data: trackerData(), onAction: (...args) => calls.push(args) };
  const f = harness({ dataset: { cwViewAs: "1" } });
  await f.api.open(SHOW, { tracker, view: { season: 1, episode: 2 } });
  await tick();

  assert.doesNotMatch(f.body.innerHTML, /data-mm-rate=|data-mm-watch-add|data-mm-trk-delete/);
  assert.match(f.body.innerHTML, /Your rating/);
  await f.click("[data-mm-rate]", { mmRate: "episode:1:2" });
  await f.click("[data-mm-watch-add]", { mmWatchAdd: "1:2" });
  assert.equal(calls.length, 0);
  await f.click("[data-mm-crumb]", { mmCrumb: "title" });
  assert.doesNotMatch(f.body.innerHTML, /data-mm-trk-delete|data-mm-trk-edit|data-mm-watch-manage/);
  assert.match(f.body.innerHTML, /S1 E2/);
});

test("shared ratings send the exact episode or season to compatible destinations", async () => {
  const menus = [];
  const histories = [];
  const actions = {
    canWrite: () => true,
    openMenu: (options) => { menus.push(options); },
    openHistory: (options) => { histories.push(options); },
    targets: async () => ({ rows: [{ provider: "TRAKT", instance: "default" }], others: [], hasPair: true }),
    targetQuery: () => ({}),
  };
  const presence = { ok: true, ratings: {
    rating: 8, present: [{ provider: "TRAKT", instance: "default", rating: 8 }], missing: [],
    seasons: [{ season: 1, rating: 7, epoch: 1, present: [{ provider: "TRAKT", instance: "default", rating: 7 }] }],
    episodes: [{ season: 1, episode: 2, epoch: 1, rating: 6, present: [{ provider: "SIMKL", instance: "default", rating: 6 }] }],
  }, plays: [] };
  const f = harness({ presence, actions });
  await f.api.open(SHOW, { view: { season: 1, episode: 2 } });
  await tick();

  assert.ok(f.body.innerHTML.includes('data-mm-rate="episode:1:2" data-mm-rate-ref="SIMKL:default"'));
  await f.click("[data-mm-rate]", { mmRate: "episode:1:2" });
  const menu = menus.pop();
  assert.equal(menu.feature, "ratings");
  assert.deepEqual(plain(menu.item), { type: "episode", title: "Severance", season: 1, episode: 2, show_ids: { tmdb: "95396" } });
  assert.deepEqual(plain(menu.refs.present), [{ provider: "SIMKL", instance: "default", rating: 6 }]);
  assert.equal(menu.rating, 6);
  assert.equal(menu.focus, null);

  await f.click("[data-mm-rate]", { mmRate: "episode:1:2", mmRateRef: "SIMKL:default" });
  assert.deepEqual(plain(menus.pop().focus), { provider: "SIMKL", instance: "default" });

  const quickAdds = [];
  f.window.openManualWatchedModal = (props) => quickAdds.push(props);
  await f.click("[data-mm-watch-manage]", { mmWatchManage: "episode:1:2" });
  assert.equal(histories.length, 0);
  const opened = quickAdds.pop();
  assert.equal(typeof opened.onSaved, "function");
  assert.deepEqual(plain(opened), { mode: "manage", action: "history", direct: true, start: "details", item: { tmdb: "95396", type: "show", title: "Severance", year: "2022" }, season: 1, episode: 2 });

  await f.click("[data-mm-crumb]", { mmCrumb: "season" });
  await f.click("[data-mm-rate]", { mmRate: "season:1" });
  const season = menus.pop();
  assert.deepEqual(plain(season.item), { type: "season", title: "Severance", season: 1, show_ids: { tmdb: "95396" } });
  assert.equal(season.rating, 7);
});

test("the hub offers rating on every view and leaves the accounts to the rating menu", async () => {
  const menus = [];
  const actions = {
    canWrite: () => true,
    openMenu: (options) => { menus.push(options); },
    openHistory() {},
    targetQuery: (item) => ({ media_type: item.type }),
    targets: async () => ({ rows: [], others: [], hasPair: false }),
  };
  const f = harness({ presence: { ok: true, plays: [], ratings: { rating: null, present: [], missing: [], seasons: [], episodes: [] } }, actions });
  await f.api.open(SHOW, { view: { season: 1, episode: 2 } });
  await tick();

  assert.ok(f.body.innerHTML.includes('data-mm-rate="episode:1:2"'));
  await f.click("[data-mm-rate]", { mmRate: "episode:1:2" });
  assert.equal(menus.length, 1);
  assert.equal(menus[0].feature, "ratings");
  assert.equal(menus[0].item.type, "episode");

  await f.click("[data-mm-crumb]", { mmCrumb: "season" });
  assert.ok(f.body.innerHTML.includes('data-mm-rate="season:1"'));
  await f.click("[data-mm-crumb]", { mmCrumb: "title" });
  assert.ok(f.body.innerHTML.includes('data-mm-rate="title"'));
});

test("seasons and episodes show resume points last, like the show", async () => {
  const f = harness();
  await f.api.open(SHOW, { view: { season: 1 } });
  await tick();
  f.x.state.progress = [
    { provider: "CROSSWATCH", instance: "default", season: 1, episode: 2, pct: 15, rid: "a" },
    { provider: "CROSSWATCH", instance: "default", season: 1, episode: 3, pct: 40, rid: "b" },
  ];
  await f.x.go({ view: { season: 1 } });
  await tick();
  let html = f.body.innerHTML;
  assert.ok(html.indexOf("cw-mm-eplist") < html.indexOf("cw-mm-resume"));
  assert.equal((html.match(/class="cw-mm-resume-episode"/g) || []).length, 2);

  await f.x.go({ view: { season: 1, episode: 2 } });
  await tick();
  html = f.body.innerHTML;
  assert.ok(html.indexOf("cw-mm-season-strip") < html.indexOf("cw-mm-resume"));
  assert.equal((html.match(/class="cw-mm-resume-episode"/g) || []).length, 1);
  assert.equal((html.match(/class="cw-mm-progress-row"/g) || []).length, 1);
  assert.ok(html.includes('data-mm-key="resume:1:2"'));
});

test("hub provider tiles cover only the open episode or season", async () => {
  const actions = { canWrite: () => true, openMenu() {}, openHistory() {}, targets: async () => ({ rows: [], others: [], hasPair: true }), targetQuery: () => ({}) };
  const trakt = { provider: "TRAKT", instance: "default" };
  const presence = { ok: true, plays: [],
    synced: { present: [trakt], missing: [], episodes: [{ season: 1, episode: 2, epoch: 1767225600, present: [trakt] }, { season: 1, episode: 3, epoch: 1767312000, present: [{ provider: "SIMKL", instance: "default" }] }, { season: 2, episode: 1, epoch: 1767398400, present: [{ provider: "PLEX", instance: "default" }] }] },
    scrobble: { present: [], missing: [], episodes: [] },
    ratings: { rating: null, present: [], missing: [], seasons: [], episodes: [{ season: 1, episode: 2, epoch: 1, rating: 6, present: [{ provider: "SIMKL", instance: "default", rating: 6 }] }] },
  };
  const f = harness({ presence, actions });
  await f.api.open(SHOW, { view: { season: 1, episode: 2 } });
  await tick();

  const history = f.body.innerHTML.split('data-mm-ep-live="synced"')[1].split("<strong>Ratings</strong>")[0];
  assert.ok(history.includes('data-ia-ref="TRAKT:default"'));
  assert.ok(!history.includes("SIMKL") && !history.includes("PLEX"));
  assert.ok(f.body.innerHTML.includes("★ 6"));
  assert.ok(f.body.innerHTML.includes('data-mm-rate="episode:1:2" data-mm-rate-ref="SIMKL:default"'));
  assert.ok(f.body.innerHTML.includes('data-mm-ep-live="scrobble"'));

  await f.click("[data-mm-crumb]", { mmCrumb: "season" });
  const grid = f.body.innerHTML.split('class="cw-mm-live-grid"')[1].split('class="cw-mm-grid-2"')[0];
  assert.ok(grid.includes("2 episodes") && grid.includes("TRAKT") && grid.includes("SIMKL") && !grid.includes("PLEX"));
  assert.ok(!grid.includes("data-mm-ep-live") && !grid.includes("data-ia-chip"));
});

test("a cast member reached from a show can step forward again", async () => {
  const f = harness();
  await f.api.open(SHOW);
  await f.click("[data-mm-person]", { mmPerson: "12" });
  assert.equal(f.x.state.trail.at(-1).person, "12");
  await f.x.go({ item: { type: "movie", tmdb: "949", title: "Heat" }, tracker: null, view: null });
  await tick();
  await f.x.step(-1);
  await tick();

  assert.equal(f.x.state.trail[f.x.state.trailAt].person, "12");
  assert.equal(tag(f.body.innerHTML, 'data-mm-nav="forward"').includes("disabled"), false);
  assert.doesNotMatch(f.body.innerHTML, /data-mm-crumb=/);
});

test("returning to a cast member restores the filmography scroll once it has rendered", async () => {
  const f = harness();
  let top = 0;
  Object.defineProperty(f.body, "scrollTop", { get: () => top, set: (value) => { top = f.body.innerHTML.includes("Loading filmography") ? 0 : value; } });
  await f.api.open(SHOW);
  await f.click("[data-mm-person]", { mmPerson: "12" });
  await tick();
  f.body.scrollTop = 720;

  await f.x.go({ item: { type: "movie", tmdb: "949", title: "Heat" }, tracker: null, view: null });
  await tick();
  await f.x.step(-1);
  await tick();
  assert.equal(f.x.state.trail[f.x.state.trailAt].person, "12");
  assert.equal(f.body.scrollTop, 720);

  await f.x.go({ view: { season: 1, episode: 2 } });
  f.body.scrollTop = 0;
  await f.x.step(-1);
  await tick();
  assert.equal(f.body.scrollTop, 720);
});

test("the Hub card has the watch, rate and remove buttons on movies, shows, seasons and episodes", async () => {
  const opened = [];
  const ref = (provider) => ({ provider, instance: "default" });
  const actions = {
    canWrite: () => true,
    openMenu() {},
    openHistory: (options) => { opened.push(options); },
    targetQuery: () => ({}),
    targets: async () => ({ rows: [], others: [], hasPair: true }),
  };
  const buttons = (html) => [...html.matchAll(/<div class="cw-mm-trk-actions">(.*?)<\/div>/g)].map((match) => [...match[1].matchAll(/data-mm-(watch-add|watch-manage|rate)="([^"]+)"/g)].map((row) => `${row[1]} ${row[2]}`));
  const presence = { ok: true, ratings: { rating: null, present: [], missing: [], seasons: [], episodes: [] },
    synced: { present: [ref("TRAKT"), ref("CROSSWATCH")], episodes: [{ season: 1, episode: 2, present: [ref("CROSSWATCH")] }] },
    plays: [{ epoch: 1775070000, season: 1, episode: 2 }, { epoch: 1775060000, season: 1, episode: 3 }] };
  const f = harness({ presence, actions });
  await f.api.open(SHOW, { view: { season: 1, episode: 2 } });
  await tick();
  assert.deepEqual(buttons(f.body.innerHTML), [["watch-add 1:2", "rate episode:1:2"]]);
  assert.doesNotMatch(f.body.innerHTML, /cw-mm-btn-label">Rate<|cw-mm-btn-label">Manage watches</);
  assert.match(f.body.innerHTML, /data-mm-play-remove="1:2:1775070000"/);
  await f.click("[data-mm-watch-add]", { mmWatchAdd: "1:2" });
  const add = plain(opened.pop());
  assert.deepEqual([add.action, add.direct, add.item.season, add.item.episode, add.itemAccounts], ["history", true, 1, 2, [ref("CROSSWATCH")]]);
  await f.click("[data-mm-play-remove]", { mmPlayRemove: "1:2:1775070000" });
  const remove = plain(opened.pop());
  assert.deepEqual([remove.mode, remove.removeKind, remove.removeEpoch, remove.item.type, remove.item.season, remove.item.episode], ["remove", "history", 1775070000, "episode", 1, 2]);

  await f.click("[data-mm-crumb]", { mmCrumb: "season" });
  assert.deepEqual(buttons(f.body.innerHTML), [["watch-manage season:1", "rate season:1"]]);
  assert.match(f.body.innerHTML, /data-mm-play-remove="1:2:1775070000"/);
  assert.doesNotMatch(f.body.innerHTML, /data-mm-play-remove="1:3/);
  await f.click("[data-mm-crumb]", { mmCrumb: "title" });
  assert.deepEqual(buttons(f.body.innerHTML), [["watch-manage title", "rate title"]]);

  const movie = harness({ presence: { ok: true, synced: { present: [ref("TRAKT")] }, ratings: { rating: 8, present: [ref("TRAKT")] }, plays: [{ epoch: 1775070000 }] }, actions });
  await movie.api.open({ type: "movie", tmdb: "1", title: "Michael", year: "2026" });
  await tick();
  assert.deepEqual(buttons(movie.body.innerHTML), [["watch-add title", "rate title"]]);
  assert.match(movie.body.innerHTML, /cw-mm-trk-plays is-movie is-removable/);
  await movie.click("[data-mm-watch-add]", { mmWatchAdd: "title" });
  assert.deepEqual(plain(opened.pop().itemAccounts), [ref("TRAKT")]);
  await movie.click("[data-mm-play-remove]", { mmPlayRemove: "::1775070000" });
  const gone = plain(opened.pop());
  assert.deepEqual([gone.mode, gone.item.type, gone.removeEpoch], ["remove", "movie", 1775070000]);

  const reader = harness({ presence, actions: { ...actions, canWrite: () => false } });
  await reader.api.open(SHOW, { view: { season: 1, episode: 2 } });
  await tick();
  assert.doesNotMatch(reader.body.innerHTML, /cw-mm-trk-actions|data-mm-play-remove/);
});
