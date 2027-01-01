/* tests/quick-add-flow.test.mjs */
/* CrossWatch - Quick add step flow for adding, rating, removing and sending editor rows */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

const source = readFileSync(new URL("../assets/js/modals/manual-watched/index.js", import.meta.url), "utf8");
const settle = async (times = 6) => { for (let i = 0; i < times; i += 1) await new Promise((resolve) => setTimeout(resolve, 0)); };
const half = { values: Array.from({ length: 20 }, (_, i) => (i + 1) / 2), max: 10, display_factor: 1 };
const whole = { values: Array.from({ length: 10 }, (_, i) => i + 1), max: 10, display_factor: 1 };
const account = (provider, extra = {}) => ({ provider, instance: "default", display: provider[0] + provider.slice(1).toLowerCase(), label: provider[0] + provider.slice(1).toLowerCase(), history_enabled: true, ratings_enabled: true, watchlist_enabled: true, collection_enabled: true, rating_scale: half, rewatch_write: true, ...extra });
const movie = { tmdb: "1", type: "movie", title: "Michael", year: 2026 };
const show = { tmdb: "655", type: "show", title: "Star Trek", year: 1966 };
const episodes = { seasons: [{ season: 1, name: "Season 1", episode_count: 6, episodes: [1, 2, 3, 4, 5, 6].map((episode) => ({ episode, name: `Part ${episode}`, air_date: `2002-06-0${episode}` })) }] };

async function mountQuickAdd(props, providers, { remembered = [], memory = null, held = null, plays = null, itemActions = null, extra = null, mobile = false } = {}) {
  const posts = [];
  const gets = [];
  const saved = {};
  const root = { innerHTML: "", style: { setProperty() {}, removeProperty() {} }, closest: () => null, addEventListener(name, handler) { this[name] = handler; }, querySelector: () => null, querySelectorAll: () => [] };
  const page = {
    window: { CW: itemActions ? { ItemActions: itemActions } : {}, matchMedia: () => ({ matches: mobile }), addEventListener() {}, removeEventListener() {}, dispatchEvent() {}, setTimeout, clearTimeout },
    document: { getElementById: () => ({}), documentElement: { dataset: {}, clientHeight: 800 }, addEventListener() {}, removeEventListener() {} },
    localStorage: { getItem: (key) => key === "cw.manualWatched.actions" ? (memory ? JSON.stringify(memory) : null) : JSON.stringify(remembered), setItem: (key, value) => { saved[key] = value; } },
    CustomEvent: class { constructor(name, init) { this.type = name; this.detail = init?.detail; } },
    URLSearchParams,
    AbortSignal,
    fetch: async (url, opts = {}) => {
      if (opts.method === "POST") posts.push({ url, body: JSON.parse(opts.body) });
      else gets.push(url);
      const data = extra?.(url, opts) ?? (url.includes("/api/manual/providers") ? { providers }
        : url.includes("/api/manual/episodes") ? episodes
        : url.includes("/api/profile/title/plays") ? { ok: true, plays: plays || [] }
        : url.includes("/api/profile/title") ? (held || { ok: true })
        : { ok: true });
      return { ok: true, json: async () => data };
    },
  };
  vm.runInNewContext(source.replace("export default {", "globalThis.quickAdd = {"), page);
  await page.quickAdd.mount(root, props);
  await settle();
  return { root, posts, gets, page, saved };
}

const tap = (root, attr, value = "") => {
  const target = { getAttribute: () => value, checked: false, closest: (selector) => (selector.includes(`[${attr}]`) || selector.includes(`[${attr}=${value}]`) ? target : null) };
  root.click({ target, preventDefault() {}, stopPropagation() {} });
};
const next = (root) => tap(root, "data-role", "next");
const step = (root) => /data-step="([a-z]+)"/.exec(root.innerHTML)?.[1];

test("a movie watch walks what, details, where and check", async () => {
  const { root } = await mountQuickAdd({ action: "history", item: movie }, [account("TRAKT")], { remembered: ["TRAKT:default"] });
  assert.equal(step(root), "what");
  assert.match(root.innerHTML, /cw-mw-opt on" data-action="history"/);
  next(root);
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /data-date-mode="today"/);
  assert.doesNotMatch(root.innerHTML, /cw-mw-eplist/);
  next(root);
  assert.equal(step(root), "where");
  assert.match(root.innerHTML, /data-provider-key="TRAKT:default" role="switch" aria-checked="true"/);
  next(root);
  assert.equal(step(root), "check");
  assert.match(root.innerHTML, /Marks it watched today/);
  assert.match(root.innerHTML, /data-role="send"/);
});

test("a watchlist add skips the details step", async () => {
  const { root } = await mountQuickAdd({ action: "watchlist", item: movie }, [account("TRAKT")], { remembered: ["TRAKT:default"] });
  next(root);
  assert.equal(step(root), "where");
  next(root);
  assert.match(root.innerHTML, /Adds it to the watchlist/);
});

test("Quick add opened for one episode picks only that episode and a season picks every aired episode", async () => {
  const one = await mountQuickAdd({ action: "history", mode: "manage", item: show, season: 1, episode: 3 }, [account("TRAKT")]);
  next(one.root);
  await settle();
  assert.match(one.root.innerHTML, /data-ep="1:3" aria-pressed="true"/);
  assert.equal((one.root.innerHTML.match(/data-ep="[^"]+" aria-pressed="true"/g) || []).length, 1);
  assert.match(one.root.innerHTML, /Manage watches/);
  const season = await mountQuickAdd({ action: "history", item: show, season: 1 }, [account("TRAKT")]);
  next(season.root);
  await settle();
  assert.equal((season.root.innerHTML.match(/data-ep="[^"]+" aria-pressed="true"/g) || []).length, 6);
});

test("an episode score overrides the shared score and both reach the server", async () => {
  const noSeason = account("SIMKL", { ratings_types: { show: true, season: false, episode: true } });
  const { root, posts } = await mountQuickAdd({ action: "history", item: show, season: 1 }, [account("TRAKT", { ratings_types: { show: true, season: true, episode: true } }), noSeason], { remembered: ["TRAKT:default", "SIMKL:default"] });
  tap(root, "data-action", "rating");
  next(root);
  await settle();
  tap(root, "data-rating", "8");
  tap(root, "data-ep-score", "1:2");
  tap(root, "data-ep-pick", "9");
  tap(root, "data-season-score", "1");
  tap(root, "data-season-pick", "7");
  assert.match(root.innerHTML, /data-ep-score="1:2"[^>]*>.*?9<\/button>/s);
  next(root);
  next(root);
  assert.equal(step(root), "check");
  assert.match(root.innerHTML, /Rates E01, E03, E04, E05 and E06 8\/10, E02 9\/10/);
  assert.match(root.innerHTML, /Rates Season 1 7\/10/);
  assert.match(root.innerHTML, /Can&#39;t take season ratings|Can't take season ratings/);
  tap(root, "data-role", "send");
  await settle();
  const body = posts.find((row) => row.url === "/api/manual/watched").body;
  assert.equal(body.rating, null);
  assert.deepEqual(body.ratings.find((row) => row.episode === 2), { season: 1, episode: 2, rating: 9 });
  assert.deepEqual(body.ratings.find((row) => row.episode == null), { season: 1, episode: null, rating: 7 });
  assert.equal(body.episodes.length, 6);
});

for (const rating_scale of [undefined, null, {}]) {
  test(`Quick add does not guess choices for ${JSON.stringify(rating_scale)} scale metadata`, async () => {
    const { root } = await mountQuickAdd({ action: "rating", item: movie }, [{ ...account("MDBLIST"), rating_scale }], { remembered: ["MDBLIST:default"] });
    next(root);
    assert.doesNotMatch(root.innerHTML, /data-rating="/);
    assert.match(root.innerHTML, /Rating choices are unavailable/);
  });
}

test("Quick add offers half points only when the selected account supports them", async () => {
  const halfRoot = (await mountQuickAdd({ action: "rating", item: movie }, [account("MDBLIST")], { remembered: ["MDBLIST:default"] })).root;
  next(halfRoot);
  assert.match(halfRoot.innerHTML, /data-rating="7.5"/);
  const wholeRoot = (await mountQuickAdd({ action: "rating", item: movie }, [account("MDBLIST", { rating_scale: whole })], { remembered: ["MDBLIST:default"] })).root;
  next(wholeRoot);
  assert.doesNotMatch(wholeRoot.innerHTML, /data-rating="7.5"/);
  assert.match(wholeRoot.innerHTML, /data-rating="8"/);
});

for (const [provider, scale] of [
  ["SIMKL", { values: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10], max: 10, display_factor: 1 }],
  ["SILO", { values: [2, 4, 6, 8, 10], max: 5, display_factor: 0.5, round_step: 2 }],
]) {
  test(`Quick add keeps the nearest score when ${provider} is switched on`, async () => {
    const { root } = await mountQuickAdd({ action: "rating", item: movie }, [account("CROSSWATCH"), account(provider, { rating_scale: scale })], { remembered: ["CROSSWATCH:default"] });
    next(root);
    tap(root, "data-rating", "7.5");
    next(root);
    tap(root, "data-provider-key", `${provider}:default`);
    next(root);
    assert.match(root.innerHTML, /Rates it 8\/10/);
  });
}

test("Quick add defaults to a valid Stremio reaction and highlights only that reaction", async () => {
  const stremio = account("STREMIO", { rating_scale: { values: [7, 9.5], labels: { 7: "Liked", 9.5: "Loved" }, bands: [{ min: 6.7, max: 9.2, value: 7 }, { min: 9.2, max: 10.5, value: 9.5 }], max: 10, display_factor: 1 } });
  const { root } = await mountQuickAdd({ action: "rating", item: movie }, [stremio], { remembered: ["STREMIO:default"] });
  next(root);
  assert.match(root.innerHTML, /cw-mw-reaction active" data-rating="7"/);
  tap(root, "data-rating", "9.5");
  assert.match(root.innerHTML, /cw-mw-reaction active" data-rating="9.5"/);
  assert.doesNotMatch(root.innerHTML, /cw-mw-reaction active" data-rating="7"/);
});

const watchedAndRated = { actions: { history: true, rating: true }, date_mode: "release" };

test("Quick add opens on the actions saved last time without picking a score", async () => {
  const { root } = await mountQuickAdd({ item: movie }, [account("MDBLIST")], { remembered: ["MDBLIST:default"], memory: watchedAndRated });
  assert.match(root.innerHTML, /cw-mw-opt on" data-action="history"/);
  assert.match(root.innerHTML, /cw-mw-opt on" data-action="rating"/);
  next(root);
  assert.match(root.innerHTML, /class="on" data-date-mode="release"/);
  assert.doesNotMatch(root.innerHTML, /is-lit/);
  next(root);
  assert.equal(step(root), "details");
  tap(root, "data-rating", "7");
  next(root);
  assert.equal(step(root), "where");
});

test("Quick add opens on the requested action alone when saved actions leave it out", async () => {
  const { root } = await mountQuickAdd({ action: "watchlist", item: movie }, [account("MDBLIST")], { remembered: ["MDBLIST:default"], memory: watchedAndRated });
  assert.match(root.innerHTML, /cw-mw-opt on" data-action="watchlist"/);
  assert.doesNotMatch(root.innerHTML, /cw-mw-opt on" data-action="(history|rating)"/);
});

test("account rows show the custom account name or the instance id", async () => {
  const named = { ...account("MDBLIST"), instance: "CW-P01", instance_label: "Living room" };
  const { root } = await mountQuickAdd({ action: "watchlist", item: movie }, [account("TRAKT"), named], { remembered: ["MDBLIST:CW-P01"] });
  next(root);
  tap(root, "data-role", "more-accounts");
  assert.match(root.innerHTML, /<small>Living room<\/small>/);
  const plain = (await mountQuickAdd({ action: "watchlist", item: movie }, [account("TRAKT"), { ...account("MDBLIST"), instance: "CW-P01" }], { remembered: ["MDBLIST:CW-P01"] })).root;
  next(plain);
  assert.match(plain.innerHTML, /<small>CW-P01<\/small>/);
});

test("synced and one-off accounts are told apart", async () => {
  const { root } = await mountQuickAdd({ action: "history", item: movie }, [account("TRAKT", { in_pair: { history: true } }), account("SIMKL", { in_pair: { history: false } })], { remembered: ["TRAKT:default"] });
  next(root);
  next(root);
  assert.match(root.innerHTML, /<b>Trakt<\/b><small>Synced<\/small>/);
  assert.match(root.innerHTML, /<b>Simkl<\/b><small>Not synced · added once<\/small>/);
});

test("Quick add offers a date range only while picking episodes and refuses a reversed range", async () => {
  const movieRoot = (await mountQuickAdd({ item: movie, action: "history" }, [account("MDBLIST")], { remembered: ["MDBLIST:default"] })).root;
  next(movieRoot);
  assert.doesNotMatch(movieRoot.innerHTML, /data-date-mode="range"/);
  const { root } = await mountQuickAdd({ item: show, action: "history", season: 1 }, [account("MDBLIST")], { remembered: ["MDBLIST:default"] });
  next(root);
  await settle();
  assert.match(root.innerHTML, /data-date-mode="range"/);
  tap(root, "data-date-mode", "range");
  root.input({ target: { matches: (selector) => selector === "[data-role=custom-date]", value: "2024-03-05" } });
  root.input({ target: { matches: (selector) => selector === "[data-role=range-end]", value: "2024-03-01" } });
  next(root);
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /The end date is before the start date\./);
});

test("No date is offered only when an account accepts it and is sent without a date", async () => {
  const plain = (await mountQuickAdd({ item: movie, action: "history" }, [account("PLEX")], { remembered: ["PLEX:default"] })).root;
  next(plain);
  assert.doesNotMatch(plain.innerHTML, /data-date-mode="none"/);
  const { root, posts } = await mountQuickAdd({ item: movie, action: "history" }, [account("TRAKT", { undated_write: true }), account("PLEX")], { remembered: ["TRAKT:default", "PLEX:default"] });
  next(root);
  tap(root, "data-date-mode", "none");
  next(root);
  next(root);
  assert.match(root.innerHTML, /Marks it watched without a date/);
  assert.match(root.innerHTML, /Can&#39;t take a watch without a date|Can't take a watch without a date/);
  tap(root, "data-role", "send");
  await settle();
  assert.equal(posts.find((row) => row.url === "/api/manual/watched").body.date_mode, "none");
});

test("removing a rewatch picks single watches and says when an account clears every watch", async () => {
  const removed = [];
  const itemActions = {
    targets: async () => ({ rows: [account("TRAKT", { rewatch_read: true }), account("PLEX", { rewatch_read: false, rewatch_write: false })], others: [] }),
    targetQuery: () => ({}),
    clearsAllPlays: (play, ref, target) => !(play.present.find((row) => row.provider === ref.provider)?.event && target.rewatch_read && target.rewatch_write),
    playItem: (base, play, ref) => ({ ...base, key: play.present.find((row) => row.provider === ref.provider)?.key }),
    removeItems: async (job) => { removed.push(job); },
  };
  const held = { ok: true, synced: { present: [{ provider: "TRAKT", instance: "default" }, { provider: "PLEX", instance: "default" }] } };
  const plays = [{ epoch: 1795370000, present: [{ provider: "TRAKT", instance: "default", event: true, key: "t1" }, { provider: "PLEX", instance: "default" }] }, { epoch: 1791000000, present: [{ provider: "TRAKT", instance: "default", event: true, key: "t2" }] }];
  const { root } = await mountQuickAdd({ action: "history", mode: "manage", item: movie }, [account("TRAKT"), account("PLEX")], { held, plays, itemActions, remembered: ["TRAKT:default"] });
  assert.match(root.innerHTML, /data-remove-mode/);
  tap(root, "data-remove-mode");
  await settle();
  next(root);
  await settle();
  assert.equal(step(root), "details");
  tap(root, "data-rm-play", "|0");
  next(root);
  assert.match(root.innerHTML, /data-rm-ref="TRAKT:default"/);
  assert.match(root.innerHTML, /data-rm-ref="PLEX:default"/);
  next(root);
  assert.match(root.innerHTML, /Removes the watch of/);
  assert.match(root.innerHTML, /Removes every watch here/);
  assert.match(root.innerHTML, /cw-btn primary danger/);
  tap(root, "data-role", "send");
  await settle();
  assert.equal(removed.length, 1);
  assert.equal(removed[0].feature, "history");
  const keys = [...removed[0].entries].map((entry) => entry.item.key);
  assert.equal(keys.length, 2);
  assert.ok(keys.includes("t1"));
  assert.ok(keys.includes(undefined));
});

const editorRows = [{ title: "Glass Orchard" }, { title: "Harbor Lights" }, { title: "Quiet Meridian" }];
const rowsCtx = (overrides = {}) => ({
  state: { kind: "watchlist", instance: "default", mappingPair: "pair-1" },
  selectedRowsForSend: () => editorRows,
  rowToSendItem: (row) => ({ type: "movie", title: row.title }),
  fetchJSON: async (url, opts) => (await fetch(url, opts)).json(),
  isProviderPickerSource: () => false,
  currentPlaylistEndpoint: () => null,
  setStatusSticky() {},
  clearSelection() {},
  loadState: async () => {},
  ...overrides,
});

test("editor rows can be added to accounts in the same flow", async () => {
  const sent = [];
  const extra = (url, opts) => {
    if (url.includes("/api/editor/send/providers")) return { providers: [account("TRAKT"), account("SIMKL")] };
    if (url.endsWith("/api/editor/send")) { sent.push(JSON.parse(opts.body)); return { ok: true, confirmed: 3, results: [] }; }
    return null;
  };
  let pageRef = null;
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: rowsCtx({ fetchJSON: async (url, opts) => (await pageRef.fetch(url, opts)).json() }) }, [], { extra });
  pageRef = mounted.page;
  const r = mounted.root;
  assert.match(r.innerHTML, /Copy selected rows/);
  assert.match(r.innerHTML, /3 selected Watchlist rows/);
  assert.match(r.innerHTML, /cw-mw-opt on" data-rx-op="add"/);
  next(r);
  await settle();
  tap(r, "data-rx-ref", "TRAKT:default");
  next(r);
  assert.match(r.innerHTML, /Adds 3 Watchlist rows/);
  tap(r, "data-role", "send");
  await settle();
  assert.equal(sent[0].operation, "add");
  assert.deepEqual(sent[0].providers, [{ provider: "TRAKT", instance: "default" }]);
  assert.equal(sent[0].items.length, 3);
});

test("editor rows removal previews first and sends the preview id", async () => {
  const sent = [];
  const extra = (url, opts) => {
    if (url.includes("/api/editor/send/preview")) return { ok: true, preview_id: "pv1", providers: [{ ...account("TRAKT"), matched: 2, count: 2 }] };
    if (url.endsWith("/api/editor/send")) { sent.push(JSON.parse(opts.body)); return { ok: true, confirmed: 2, results: [] }; }
    return null;
  };
  let pageRef = null;
  const ctx = rowsCtx({ fetchJSON: async (url, opts) => (await pageRef.fetch(url, opts)).json(), selectedRowsForSend: (op) => (op === "remove" ? editorRows : []) });
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: ctx }, [], { extra });
  pageRef = mounted.page;
  const r = mounted.root;
  assert.match(r.innerHTML, /cw-mw-opt is-remove on" data-rx-op="remove"/);
  next(r);
  await settle();
  assert.equal(step(r), "check");
  assert.match(r.innerHTML, /Removes 2 matching Watchlist rows/);
  tap(r, "data-role", "send");
  await settle();
  assert.equal(sent[0].operation, "remove");
  assert.equal(sent[0].preview_id, "pv1");
  assert.equal(sent[0].pair_id, "pair-1");
});

const jobAccounts = (trakt, simkl) => [
  { key: "TRAKT:default", provider: "TRAKT", instance: "default", label: "Trakt", state: trakt, done: 0, total: 0 },
  { key: "SIMKL:default", provider: "SIMKL", instance: "default", label: "SIMKL", state: simkl, done: 0, total: 0 },
];
const jobRemoval = async (first = jobAccounts("running", "waiting"), later = jobAccounts("done", "running")) => {
  const sent = [];
  const polls = [];
  const result = { ok: true, confirmed: 4, results: ["TRAKT", "SIMKL"].map((provider) => ({ provider, instance: "default", ok: true, result: { confirmed: 2 } })) };
  const extra = (url, opts) => {
    if (url.includes("/api/editor/send/preview")) return { ok: true, preview_id: "pv1", providers: [{ ...account("TRAKT"), matched: 2, count: 2 }, { ...account("SIMKL"), matched: 2, count: 2 }] };
    if (url.endsWith("/api/editor/send")) {
      sent.push(JSON.parse(opts.body));
      return { ok: true, job: { id: "j1", state: "running", accounts: first } };
    }
    if (url.startsWith("/api/editor/jobs/j1")) {
      polls.push(url);
      return polls.length === 1
        ? { ok: true, job: { id: "j1", state: "running", accounts: later } }
        : { ok: true, job: { id: "j1", state: "done", status: 200, accounts: jobAccounts("done", "done"), result } };
    }
    return null;
  };
  let pageRef = null;
  const ctx = rowsCtx({ fetchJSON: async (url, opts) => (await pageRef.fetch(url, opts)).json(), selectedRowsForSend: (op) => (op === "remove" ? editorRows : []) });
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: ctx }, [], { extra });
  pageRef = mounted.page;
  const r = mounted.root;
  next(r);
  await settle();
  next(r);
  tap(r, "data-role", "send");
  await settle();
  return { r, sent, polls, page: mounted.page };
};
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test("a rows removal shows each account while it runs and the result when it ends", async () => {
  const { r, sent, polls } = await jobRemoval();
  assert.equal(sent[0].background.op, "remove");
  assert.deepEqual(sent[0].background.accounts, [{ provider: "TRAKT", instance: "default" }, { provider: "SIMKL", instance: "default" }]);
  assert.match(r.innerHTML, /data-role="send" disabled aria-busy="true"><span class="material-symbols-rounded cw-mw-spin" aria-hidden="true">progress_activity<\/span>Removing\.\.\./);
  assert.match(r.innerHTML, /cw-mw-job is-running"><span class="material-symbols-rounded" aria-hidden="true">progress_activity<\/span>Working\.\.\./);
  assert.match(r.innerHTML, /cw-mw-job is-waiting"><span class="material-symbols-rounded" aria-hidden="true">schedule<\/span>Waiting/);
  assert.match(r.innerHTML, /Accounts done: 0 of 2/);
  await pause(800);
  await settle();
  assert.match(r.innerHTML, /Accounts done: 1 of 2/);
  await pause(800);
  await settle();
  assert.deepEqual(polls, ["/api/editor/jobs/j1?follow=1", "/api/editor/jobs/j1?follow=1"]);
  assert.match(r.innerHTML, /Removal complete/);
  assert.match(r.innerHTML, /data-role="close">Done/);
});

test("a rows removal shows the phase and a bar per account on one row", async () => {
  const phase = (key, state, phase, done, total) => ({ key: `${key}:default`, provider: key, instance: "default", label: key, state, phase, done, total });
  const { r } = await jobRemoval([phase("TRAKT", "running", "check", 0, 0), phase("SIMKL", "running", "confirm", 2, 2)],
    [phase("TRAKT", "running", "remove", 100, 250), phase("SIMKL", "running", "remove", 0, 3)]);
  assert.match(r.innerHTML, /cw-mw-job-head"><b>Trakt<\/b><span class="cw-mw-job is-running"><span class="material-symbols-rounded" aria-hidden="true">progress_activity<\/span>Checking\.\.\./);
  assert.match(r.innerHTML, /cw-mw-job-bar is-running" aria-hidden="true"><i style="width:10%"><\/i>/);
  assert.match(r.innerHTML, /Confirming\.\.\.<\/span><\/div><span class="cw-mw-job-bar is-running" aria-hidden="true"><i style="width:85%">/);
  await pause(800);
  await settle();
  assert.match(r.innerHTML, /100 of 250 removed<\/span><\/div><span class="cw-mw-job-bar is-running" aria-hidden="true"><i style="width:44%">/);
  assert.match(r.innerHTML, /Removing 3\.\.\.<\/span><\/div><span class="cw-mw-job-bar is-running" aria-hidden="true"><i style="width:85%">/);
  await pause(800);
  await settle();
  assert.match(r.innerHTML, /Removal complete/);
});

test("a run without steps keeps a moving bar until it ends", async () => {
  const { r } = await jobRemoval();
  assert.match(r.innerHTML, /cw-mw-job-bar is-running is-busy" aria-hidden="true">/);
});

test("closing the window keeps following the run without marking it seen", async () => {
  const { polls, page } = await jobRemoval();
  page.quickAdd.unmount();
  await pause(2700);
  await settle();
  assert.deepEqual(polls, ["/api/editor/jobs/j1?away=1", "/api/editor/jobs/j1", "/api/editor/jobs/j1?away=1"]);
});

test("rows removal starts with every matching account on", async () => {
  const extra = (url) => {
    if (url.includes("/api/editor/send/preview")) return { ok: true, preview_id: "pv3", providers: [{ ...account("TRAKT"), matched: 2, count: 2 }, { ...account("SIMKL"), matched: 1, count: 1 }, { ...account("MDBLIST"), matched: 0, count: 0 }] };
    return null;
  };
  let pageRef = null;
  const ctx = rowsCtx({ fetchJSON: async (url, opts) => (await pageRef.fetch(url, opts)).json(), selectedRowsForSend: (op) => (op === "remove" ? editorRows : []) });
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: ctx }, [], { extra });
  pageRef = mounted.page;
  const r = mounted.root;
  next(r);
  await settle();
  assert.equal(step(r), "where");
  assert.match(r.innerHTML, /2 of 3 selected/);
  assert.match(r.innerHTML, /data-rx-ref="TRAKT:default" role="switch" aria-checked="true"/);
  assert.match(r.innerHTML, /data-rx-ref="SIMKL:default" role="switch" aria-checked="true"/);
  assert.match(r.innerHTML, /data-rx-ref="MDBLIST:default" role="switch" aria-checked="false"/);
});

test("hub rows removal with one account goes straight to the check and checks it live", async () => {
  const previews = [];
  const sent = [];
  const extra = (url, opts) => {
    if (url.includes("/api/editor/send/preview")) { previews.push(JSON.parse(opts.body)); return { ok: true, preview_id: "pv2", providers: [{ ...account("TRAKT"), matched: 3, count: 3 }] }; }
    if (url.endsWith("/api/editor/send")) { sent.push(JSON.parse(opts.body)); return { ok: true, confirmed: 3, results: [] }; }
    return null;
  };
  let pageRef = null;
  const live = [{ provider: "TRAKT", instance: "default" }];
  const ctx = rowsCtx({ state: { kind: "watchlist" }, operation: "remove", liveCheck: () => live,
    fetchJSON: async (url, opts) => {
      while (!pageRef) await new Promise((resolve) => setTimeout(resolve, 0));
      return (await pageRef.fetch(url, opts)).json();
    }, selectedRowsForSend: (op) => (op === "remove" ? editorRows : []) });
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: ctx }, [], { extra });
  pageRef = mounted.page;
  await settle();
  const r = mounted.root;
  assert.equal(step(r), "check");
  assert.deepEqual(previews[0].live_check, live);
  tap(r, "data-role", "send");
  await settle();
  assert.equal(sent[0].operation, "remove");
  assert.equal(sent[0].preview_id, "pv2");
  assert.deepEqual(sent[0].live_check, live);
});

const hubCopy = async ({ missing = "", rows = null, check = null, send = null, copyFails = null, more = {} } = {}) => {
  const checks = [];
  const sent = [];
  const copies = [];
  const missingCheck = (body) => {
    checks.push(body);
    const target = body.providers[0];
    return check ? check(target, body) : { ok: true, results: [{ ...target, ok: true, missing: body.items.map((_, index) => index), present: 0 }] };
  };
  const sendBatch = (body) => {
    sent.push(body);
    if (send) return send(body, sent.length);
    return { ok: true, results: [{ ...body.providers[0], ok: true, result: { confirmed: body.items.length } }] };
  };
  const copyAccount = async (acc, body) => {
    const target = { provider: acc.provider, instance: acc.instance };
    const counts = { left_out: acc.left_out || 0, duplicates_left: acc.duplicates_left || 0, not_sent: acc.not_sent || 0 };
    if (acc.error) return { ...target, ok: false, error: acc.error };
    const items = acc.items || [];
    if (!items.length) return { ...target, ok: true, ...counts, sent: [], result: { confirmed: 0, already_present: acc.reviewed || 0 } };
    const found = (await missingCheck({ kind: body.kind, items, providers: [target] }))?.results?.[0];
    if (!found?.ok) return { ...target, ok: false, error: found?.error === "provider_not_allowed" ? "provider_not_allowed" : "live_check_failed" };
    const todo = (found.missing || []).filter((index) => items[index]);
    const merged = { ...target, ok: true, unconfirmed: 0, unsent: 0, ...counts, sent: [], rejected: [], issues: [],
      result: { confirmed: 0, skipped: 0, unresolved: 0, errors: 0, already_present: (acc.reviewed || 0) + (found.present || 0), cloud_results: [] } };
    let failures = 0;
    for (let at = 0; at < todo.length; at += 100) {
      const chunk = todo.slice(at, at + 100);
      let part = null;
      try {
        part = (await sendBatch({ kind: body.kind, operation: "add", providers: [target], items: chunk.map((index) => items[index]), plex_discover_fallback: body.plex_discover_fallback, source: body.source }))?.results?.[0] || {};
      } catch {
        part = null;
      }
      if (part?.error && !["unsupported_rating", "send_failed"].includes(part.error)) {
        Object.assign(merged, { ok: false, error: part.error, unsent: todo.length - at });
        break;
      }
      merged.sent.push(...chunk);
      if (!part || part.error === "send_failed") {
        failures += 1;
        merged.ok = false;
        merged.unconfirmed += chunk.length;
        if (failures >= 2) {
          merged.unsent = todo.length - at - chunk.length;
          break;
        }
        continue;
      }
      failures = 0;
      for (const field of ["confirmed", "skipped", "unresolved", "errors"]) merged.result[field] += Number(part.result?.[field] || 0);
      merged.result.cloud_results.push(...(part.result?.cloud_results || []));
      merged.rejected.push(...(part.rejected || []));
      merged.issues.push(...(Array.isArray(part.issues) ? part.issues : []));
      if (part.ok === false) merged.ok = false;
    }
    return merged;
  };
  const extra = (url, opts) => {
    if (url.includes("/api/editor/send/providers")) return { providers: [account("TRAKT"), account("SIMKL"), account("MDBLIST"), account("PLEX")] };
    if (url.endsWith("/api/editor/send/missing")) return missingCheck(JSON.parse(opts.body));
    if (url.endsWith("/api/editor/send/copy")) {
      const body = JSON.parse(opts.body);
      copies.push(body);
      if (copyFails) return Promise.reject(copyFails);
      return (async () => {
        const results = [];
        for (const acc of body.accounts) results.push(await copyAccount(acc, body));
        return { ok: results.length > 0 && results.every((row) => row.ok), kind: body.kind, results };
      })();
    }
    if (url.endsWith("/api/editor/send")) return sendBatch(JSON.parse(opts.body));
    return null;
  };
  let pageRef = null;
  const titles = rows || [{ title: "Glass Orchard", held: ["TRAKT", "MDBLIST"] }, { title: "Harbor Lights", held: ["MDBLIST"] }];
  const ctx = rowsCtx({ state: { kind: "history" }, operation: "add", source: "hub", onlyMissing: true, dates: true,
    preselect: missing ? [missing] : null,
    missingCount: (row) => (row.provider === "PLEX" ? null : titles.filter((item) => !item.held.includes(row.provider)).length),
    selectedRowsForSend: (op = "add") => (op === "add" ? titles : []),
    rowToSendItem: (row) => row.item || ({ type: "movie", title: row.title, watched_at: "2026-03-11T20:00:00Z" }),
    fetchJSON: async (url, opts) => {
      while (!pageRef) await new Promise((resolve) => setTimeout(resolve, 0));
      return (await pageRef.fetch(url, opts)).json();
    }, ...more });
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: ctx }, [], { extra });
  pageRef = mounted.page;
  await settle();
  return { r: mounted.root, checks, sent, saved: mounted.saved };
};

test("hub copy ticks only known accounts where titles are missing", async () => {
  const { r, saved } = await hubCopy();
  assert.equal(step(r), "where");
  assert.match(r.innerHTML, /Copy to accounts/);
  assert.match(r.innerHTML, /From the Hub/);
  assert.match(r.innerHTML, /data-rx-ref="TRAKT:default" role="switch" aria-checked="true"/);
  assert.match(r.innerHTML, /data-rx-ref="SIMKL:default" role="switch" aria-checked="true"/);
  assert.match(r.innerHTML, /data-rx-ref="MDBLIST:default" role="switch" aria-checked="false" disabled/);
  assert.match(r.innerHTML, /data-rx-ref="PLEX:default" role="switch" aria-checked="false">/);
  assert.match(r.innerHTML, /2 missing here/);
  assert.match(r.innerHTML, /Nothing missing here/);
  assert.match(r.innerHTML, /data-rx-when="same" role="radio" aria-checked="true"/);
  next(r);
  await settle(20);
  assert.match(r.innerHTML, /Check before copying/);
  assert.match(r.innerHTML, /data-rv-acc="TRAKT:default" role="tab" aria-selected="true">Trakt · 2</);
  assert.match(r.innerHTML, /data-rv-acc="SIMKL:default" role="tab" aria-selected="false">Simkl · 2</);
  assert.match(r.innerHTML, /Missing here · 2/);
  assert.match(r.innerHTML, /4 ticked to add/);
  assert.deepEqual(Object.keys(saved), []);
});

const heldBy = (held) => (target, body) => {
  const missing = body.items.flatMap((item, index) => ((held[target.provider] || []).includes(item.title) ? [] : [index]));
  return { ok: true, results: [{ ...target, ok: true, missing, present: body.items.length - missing.length }] };
};

test("hub copy checks each account once and only sends what is missing there", async () => {
  const { r, checks, sent } = await hubCopy({ check: heldBy({ TRAKT: ["Glass Orchard"] }) });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  assert.deepEqual(checks.map((body) => [body.providers[0].provider, body.review === true, body.items.length]), [["TRAKT", true, 2], ["SIMKL", true, 2], ["TRAKT", false, 1], ["SIMKL", false, 2]]);
  assert.deepEqual(sent.map((body) => [body.providers[0].provider, body.items.map((item) => item.title)]), [["TRAKT", ["Harbor Lights"]], ["SIMKL", ["Glass Orchard", "Harbor Lights"]]]);
  assert.ok(sent.every((body) => body.operation === "add" && !("only_missing" in body)));
  assert.deepEqual(sent[0].items[0].watched_at, "2026-03-11T20:00:00Z");
  assert.match(r.innerHTML, /1 already there \(checked just now\)/);
});

test("hub copy skips one failed batch, carries on and never resends it", async () => {
  const rows = Array.from({ length: 350 }, (_, index) => ({ title: `Title ${index}`, held: [] }));
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", rows, send: (body, count) => {
    if (count === 2) throw new Error("gateway timeout");
    return { ok: true, results: [{ ...body.providers[0], ok: true, result: { confirmed: body.items.length } }] };
  } });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(40);
  assert.deepEqual(sent.map((body) => [body.items.length, body.items[0].title]), [[100, "Title 0"], [100, "Title 100"], [100, "Title 200"], [50, "Title 300"]]);
  assert.match(r.innerHTML, /250 sent/);
  assert.match(r.innerHTML, /100 not confirmed\. Check again leaves them unticked, so no watch is added twice\./);
  assert.doesNotMatch(r.innerHTML, /Stopped after/);
});

test("hub copy stops an account after two failed batches in a row", async () => {
  const rows = Array.from({ length: 450 }, (_, index) => ({ title: `Title ${index}`, held: [] }));
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", rows, send: (body, count) => {
    if (count === 2) return { ok: false, results: [{ ...body.providers[0], ok: false, error: "send_failed" }] };
    if (count === 3) throw new Error("gateway timeout");
    return { ok: true, results: [{ ...body.providers[0], ok: true, result: { confirmed: body.items.length } }] };
  } });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(40);
  assert.deepEqual(sent.map((body) => body.items[0].title), ["Title 0", "Title 100", "Title 200"]);
  assert.match(r.innerHTML, /100 sent/);
  assert.match(r.innerHTML, /200 not confirmed/);
  assert.match(r.innerHTML, /Stopped after two failed batches in a row\. 150 not sent\./);
});

test("hub copy from a Missing on filter ticks only that account and can use one picked date", async () => {
  const { r, sent } = await hubCopy({ missing: "SIMKL:default" });
  assert.match(r.innerHTML, /data-rx-ref="SIMKL:default" role="switch" aria-checked="true"/);
  assert.match(r.innerHTML, /data-rx-ref="TRAKT:default" role="switch" aria-checked="false"/);
  tap(r, "data-rx-when", "custom");
  next(r);
  assert.equal(step(r), "where");
  r.change({ target: { matches: (selector) => selector === '[data-role="rx-date"]', value: "2026-02-01" } });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  assert.deepEqual(sent[0].items.map((item) => item.watched_at), ["2026-02-01T12:00:00Z", "2026-02-01T12:00:00Z"]);
});

test("hub copy from a Missing on button opens on the check and Back still offers the date", async () => {
  const { r, checks } = await hubCopy({ missing: "SIMKL:default", more: { skipWhere: true } });
  await settle(20);
  assert.equal(step(r), "check");
  assert.deepEqual(checks.map((body) => body.providers[0].provider), ["SIMKL"]);
  tap(r, "data-role", "prev");
  assert.equal(step(r), "where");
  assert.match(r.innerHTML, /data-rx-when="same"/);
});

test("hub copy never sends to an account whose live check failed", async () => {
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", check: (target) => ({ ok: false, results: [{ ...target, ok: false, error: "live_check_failed" }] }) });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  assert.equal(sent.length, 0);
  assert.doesNotMatch(r.innerHTML, /0 sent/);
  assert.match(r.innerHTML, /could not be checked just now, so nothing was sent/);
});

const monsterRows = () => [
  { title: "Monster", type: "episode", season: 1, episode: 8, held: [], present: [{ provider: "SIMKL", instance: "default" }],
    item: { type: "episode", title: "Monster", season: 1, episode: 8, ids: { tmdb: "113988", tvdb: "389492" }, show_ids: { tmdb: "113988", tvdb: "389492" }, watched_at: "2024-09-19T08:00:00Z" } },
  { title: "Monster", type: "episode", season: 3, episode: 3, held: [], present: [{ provider: "SIMKL", instance: "default" }],
    item: { type: "episode", title: "Monster", season: 3, episode: 3, show_ids: { tmdb: "113988" }, watched_at: "2025-10-03T08:00:00Z" } },
  { title: "Arrival", type: "movie", held: [], item: { type: "movie", title: "Arrival", ids: { tmdb: "329865" }, watched_at: "2026-01-02T20:00:00Z" } },
];
const reviewed = (target, body) => {
  if (!body.review) return heldBy({})(target, body);
  return { ok: true, results: [{ ...target, ok: true, missing: [0, 1, 2], present: 0, cleaned: { 0: ["tmdb", "tvdb"] }, duplicates: { 1: { title: "Monster: The Ed Gein Story", season: 1, episode: 3 } } }] };
};

test("hub copy review shows what needs a look and leaves possible duplicates unticked", async () => {
  const { r } = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check: reviewed });
  next(r);
  await settle(20);
  assert.match(r.innerHTML, /data-rv-filter="needs" role="tab" aria-selected="true">Needs a look · 2</);
  assert.match(r.innerHTML, /Missing here · 3/);
  assert.match(r.innerHTML, /To add: 2 · IDs cleaned: 1 · Possible duplicates: 1/);
  assert.match(r.innerHTML, /<b>Monster<\/b><small>2 episodes · 2 need a look<\/small>/);
  assert.doesNotMatch(r.innerHTML, /Arrival/);
  tap(r, "data-rv-open", "s:113988:monster");
  assert.match(r.innerHTML, /data-rv-item="0" aria-pressed="true">.*Wrong episode IDs left out: TMDb, TVDB/);
  assert.match(r.innerHTML, /data-rv-item="1" aria-pressed="false">.*Maybe the same watch as Monster: The Ed Gein Story S01E03 on this account/);
  tap(r, "data-rv-filter", "add");
  assert.match(r.innerHTML, /Arrival/);
});

test("hub copy sends only ticked rows with the wrong ids left out", async () => {
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check: reviewed });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  assert.deepEqual(sent[0].items.map((item) => [item.title, item.season ?? null, item.ids ?? null]), [["Monster", 1, null], ["Arrival", null, { tmdb: "329865" }]]);
  assert.deepEqual(sent[0].items[0].show_ids, { tmdb: "113988", tvdb: "389492" });
  assert.match(r.innerHTML, /1 possible duplicate left out/);
  assert.doesNotMatch(r.innerHTML, /left out by you/);
});

test("hub copy review can untick everything and then refuses to send", async () => {
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check: reviewed });
  next(r);
  await settle(20);
  tap(r, "data-rv-filter", "add");
  tap(r, "data-rv-all", "off");
  assert.match(r.innerHTML, /To add: 0/);
  assert.match(r.innerHTML, /data-role="send" disabled/);
  tap(r, "data-rv-group", "i:2");
  assert.match(r.innerHTML, /To add: 1/);
  assert.equal(sent.length, 0);
});

test("hub copy review never ticks a row the server cannot send and does not call it already there", async () => {
  const check = (target, body) => ({ ok: true, results: [{ ...target, ok: true, missing: body.review ? [0] : [0], present: 0, invalid: body.review ? [1] : undefined }] });
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", check });
  next(r);
  await settle(20);
  assert.match(r.innerHTML, /Needs a look · 1/);
  assert.match(r.innerHTML, /Already there · 0/);
  assert.match(r.innerHTML, /Harbor Lights<\/b><small>[^<]*too little information to send/);
  tap(r, "data-role", "send");
  await settle(20);
  assert.deepEqual(sent[0].items.map((item) => item.title), ["Glass Orchard"]);
  assert.doesNotMatch(r.innerHTML, /left out by you/);
  assert.match(r.innerHTML, /1 could not be sent/);
});

test("hub copy review keeps your ticks when it checks again after a fixed match", async () => {
  let fixed = null;
  const refreshed = [];
  const rows = monsterRows();
  const more = { fixMatch: (entry, refs, done) => { fixed = done; }, refreshRows: async (picked) => { refreshed.push(picked.map((row) => `${row.season}:${row.episode}`)); return rows; } };
  const { r, checks } = await hubCopy({ missing: "SIMKL:default", rows, check: reviewed, more });
  next(r);
  await settle(20);
  tap(r, "data-rv-filter", "add");
  tap(r, "data-rv-group", "i:2");
  tap(r, "data-rv-item", "1");
  assert.match(r.innerHTML, /To add: 2/);
  tap(r, "data-rv-fix", "s:113988:monster");
  await fixed();
  await settle(20);
  assert.equal(JSON.stringify(refreshed), JSON.stringify([["1:8"]]));
  assert.equal(checks.filter((body) => body.review).length, 2);
  assert.match(r.innerHTML, /To add: 2/);
  assert.match(r.innerHTML, /data-rv-filter="add" role="tab" aria-selected="true"/);
  assert.match(r.innerHTML, /data-rv-group="i:2" aria-pressed="false"/);
  rows.splice(0);
  tap(r, "data-rv-filter", "needs");
  await fixed();
  await settle(20);
  assert.match(r.innerHTML, /To add: 0/);
  assert.doesNotMatch(r.innerHTML, /Monster|Arrival/);
  assert.equal(checks.filter((body) => body.review).length, 2);
});

test("hub copy review that could not check an account offers to check again", async () => {
  let fail = true;
  const check = (target, body) => (fail ? { ok: false, results: [{ ...target, ok: false, error: "live_check_failed" }] } : heldBy({})(target, body));
  const { r, checks } = await hubCopy({ missing: "SIMKL:default", check });
  next(r);
  await settle(20);
  assert.match(r.innerHTML, /could not be checked just now/);
  assert.match(r.innerHTML, /The accounts could not be checked\. Use Check again\./);
  fail = false;
  tap(r, "data-rx-recheck");
  await settle(20);
  assert.equal(checks.length, 2);
  assert.match(r.innerHTML, /2 ticked to add/);
});

test("hub copy check again after a failed history copy never ticks what was already sent", async () => {
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", send: (body) => ({ ok: false, results: [{ ...body.providers[0], ok: false, error: "send_failed" }] }) });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  assert.equal(sent.length, 1);
  assert.match(r.innerHTML, /2 not confirmed/);
  tap(r, "data-rx-recheck");
  await settle(20);
  assert.match(r.innerHTML, /To add: 0/);
  assert.match(r.innerHTML, /data-role="send" disabled/);
});

test("hub copy check again after a copy that was refused before sending ticks those rows again", async () => {
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", send: (body) => ({ ok: false, results: [{ ...body.providers[0], ok: false, error: "auth_failed" }] }) });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  assert.equal(sent.length, 1);
  tap(r, "data-rx-recheck");
  await settle(20);
  assert.match(r.innerHTML, /To add: 2/);
});

test("hub copy that never started names the error and ticks every row again", async () => {
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", copyFails: Object.assign(new Error("Another sync is running. Try again when it finishes."), { status: 409 }) });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  assert.equal(sent.length, 0);
  assert.match(r.innerHTML, /Another sync is running\. Try again when it finishes\./);
  assert.doesNotMatch(r.innerHTML, /not confirmed/);
  tap(r, "data-rx-recheck");
  await settle(20);
  assert.match(r.innerHTML, /To add: 2/);
});

test("hub copy review hides Fix match for rows the Hub cannot fix", async () => {
  const more = { fixMatch: () => {}, refreshRows: async () => [], canFixMatch: (entry) => entry.season !== 1 };
  const { r } = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check: reviewed, more });
  next(r);
  await settle(20);
  assert.doesNotMatch(r.innerHTML, /data-rv-fix=/);
  const other = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check: reviewed, more: { ...more, canFixMatch: () => true } });
  next(other.r);
  await settle(20);
  assert.match(other.r.innerHTML, /data-rv-fix="s:113988:monster"/);
});

test("hub copy review fixes duplicates and missing titles on the account it copies to", async () => {
  const opened = [];
  const missed = [];
  const check = (target, body) => (body.review ? { ok: true, results: [{ ...target, ok: true, missing: [0, 1, 2], present: 0, duplicates: { 1: { title: "Monster", season: 3, episode: 3, show_ids: { simkl: "77" } } } }] } : heldBy({})(target, body));
  const more = { fixMatch: (entry, refs) => opened.push([entry.title, entry.season, entry.episode, entry.show_ids?.simkl, refs.map((ref) => ref.provider).join(",")]),
    fixMissing: (entry, target, _done, siblings) => missed.push([entry.title, target.provider, siblings.length]), refreshRows: async () => [] };
  const { r } = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check, more });
  next(r);
  await settle(20);
  tap(r, "data-rv-filter", "add");
  assert.match(r.innerHTML, /data-rv-fix="i:2"/);
  tap(r, "data-rv-fix", "s:113988:monster");
  tap(r, "data-rv-fix", "i:2");
  assert.equal(JSON.stringify(opened), JSON.stringify([["Monster", 3, 3, "77", "SIMKL"]]));
  assert.equal(JSON.stringify(missed), JSON.stringify([["Arrival", "SIMKL", 0]]));
});

test("hub copy review says which titles the account cannot take and offers no fix for them", async () => {
  const check = (target, body) => (body.review ? { ok: true, results: [{ ...target, ok: true, missing: [0, 1, 2], present: 0, unsupported: [0, 1] }] } : heldBy({})(target, body));
  const more = { fixMatch: () => {}, fixMissing: () => {}, refreshRows: async () => [] };
  const { r } = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check, more });
  next(r);
  await settle(20);
  assert.match(r.innerHTML, /<b>Monster<\/b><small>2 episodes · Not supported on this account<\/small>/);
  assert.match(r.innerHTML, /To add: 1 · IDs cleaned: 0 · Possible duplicates: 0 · Not supported here: 2/);
  assert.doesNotMatch(r.innerHTML, /data-rv-fix="s:113988:monster"/);
});

test("hub copy review fixes a whole show at once on the account it copies to", async () => {
  const missed = [];
  const check = (target, body) => (body.review ? { ok: true, results: [{ ...target, ok: true, missing: [0, 1, 2], present: 0 }] } : heldBy({})(target, body));
  const more = { fixMatch: () => {}, fixMissing: (entry, target, _done, siblings) => missed.push([entry.season, entry.episode, target.provider, siblings.map((row) => `${row.season}:${row.episode}`).join(",")]), refreshRows: async () => [] };
  const { r } = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check, more });
  next(r);
  await settle(20);
  tap(r, "data-rv-filter", "add");
  tap(r, "data-rv-fix", "s:113988:monster");
  assert.equal(JSON.stringify(missed), JSON.stringify([[1, 8, "SIMKL", "3:3"]]));
});

test("hub copy review groups episodes stored under an episode code with their show", async () => {
  const rows = monsterRows();
  rows[1] = { ...rows[1], title: "S03E03", series_title: "Monster" };
  const check = (target, body) => (body.review ? { ok: true, results: [{ ...target, ok: true, missing: [0, 1, 2], present: 0 }] } : heldBy({})(target, body));
  const { r } = await hubCopy({ missing: "SIMKL:default", rows, check });
  next(r);
  await settle(20);
  tap(r, "data-rv-filter", "add");
  assert.equal((r.innerHTML.match(/data-rv-group="s:/g) || []).length, 1);
  assert.doesNotMatch(r.innerHTML, /<b>S03E03<\/b><small>/);
});

test("hub copy result names each title that was not added and why", async () => {
  const send = (body) => ({ ok: true, results: [{ ...body.providers[0], ok: true, result: { confirmed: 1, skipped: 1, unresolved: 1 }, issues: [
    { status: "skipped", type: "episode", series_title: "Monster", season: 1, episode: 8 },
    { status: "unresolved", reason: "not_found", type: "movie", title: "Arrival", year: 2016 },
    { status: "unresolved", reason: "unsupported_type", type: "season", series_title: "Monster", season: 2 },
  ] }] });
  const { r } = await hubCopy({ missing: "SIMKL:default", rows: monsterRows(), check: heldBy({}), send });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  assert.match(r.innerHTML, /Monster S01E08: SIMKL already has this/);
  assert.match(r.innerHTML, /Arrival \(2016\): SIMKL did not find this title/);
  assert.match(r.innerHTML, /: SIMKL does not support this type/);
  assert.doesNotMatch(r.innerHTML, /1 skipped|1 unresolved/);
});

test("hub copy review cannot be changed while the copy is sending", async () => {
  let release = null;
  const send = (body) => new Promise((resolve) => { release = () => resolve({ ok: true, results: [{ ...body.providers[0], ok: true, result: { confirmed: body.items.length } }] }); });
  const { r, sent } = await hubCopy({ missing: "SIMKL:default", send });
  next(r);
  await settle(20);
  tap(r, "data-role", "send");
  await settle(20);
  tap(r, "data-rv-all", "off");
  release();
  await settle(20);
  assert.deepEqual(sent.map((body) => body.items.length), [2]);
  assert.match(r.innerHTML, /2 sent/);
  assert.doesNotMatch(r.innerHTML, /left out by you/);
});

test("hub copy review pages long lists and searches titles", async () => {
  const rows = Array.from({ length: 120 }, (_, index) => ({ title: `Title ${index}`, held: [] }));
  const { r } = await hubCopy({ missing: "SIMKL:default", rows });
  next(r);
  await settle(20);
  assert.match(r.innerHTML, /1–50 of 120/);
  assert.equal((r.innerHTML.match(/data-rv-group=/g) || []).length, 50);
  tap(r, "data-rv-page", "1");
  assert.match(r.innerHTML, /51–100 of 120/);
  assert.match(r.innerHTML, /Title 50/);
  r.input({ isComposing: true, target: { matches: (selector) => selector === "[data-rv-search]", value: "title 11" } });
  assert.match(r.innerHTML, /51–100 of 120/);
  r.compositionend({ target: { matches: (selector) => selector === "[data-rv-search]", value: "title 11" } });
  assert.equal((r.innerHTML.match(/data-rv-group=/g) || []).length, 11);
  assert.doesNotMatch(r.innerHTML, /of 120/);
});

test("Quick add does not report success for a rejected provider rating", async () => {
  const code = source.slice(source.indexOf("const fjson ="), source.indexOf("const loadActionMemory"));
  const request = vm.runInNewContext(code + "fjson", { fetch: async () => ({ ok: true, json: async () => ({ ok: false, results: [{ provider: "SIMKL", rating: { ok: false, error: "unsupported_rating" } }] }) }) });
  await assert.rejects(request("/api/manual/watched"), /Rating not saved on SIMKL/);
});

test("Quick add load failures do not claim a save failed", async () => {
  const code = source.slice(source.indexOf("const fjson ="), source.indexOf("const loadActionMemory"));
  const request = vm.runInNewContext(code + "fjson", { fetch: async () => ({ ok: false, json: async () => ({}) }) });
  await assert.rejects(request("/api/manual/search"), /information could not be loaded/);
  await assert.rejects(request("/api/manual/watched", { method: "POST" }), /changes could not be saved/);
});

const suggestions = (url) => {
  if (url.includes("/api/metadata/trending")) return { ok: true, results: [{ tmdb: 900, type: "movie", title: "Northern Pass", year: 2026 }] };
  if (url.includes("/api/state/wall")) return { ok: true, items: [{ tmdb: 700, type: "movie", title: "Glass Orchard", year: 2025 }, { tmdb: 701, type: "tv", title: "Harbor Lights", year: 2025 }] };
  return null;
};

for (const mobile of [false, true]) test(`${mobile ? "mobile" : "desktop"} search shows your watchlist and trending titles, and a pick opens the flow`, async () => {
  const { root } = await mountQuickAdd({}, [account("TRAKT")], { extra: suggestions, mobile });
  tap(root, "data-type", "movie");
  await settle();
  assert.match(root.innerHTML, /From your watchlist/);
  assert.match(root.innerHTML, /Trending this week/);
  assert.match(root.innerHTML, /data-pick="foryou:0"/);
  assert.doesNotMatch(root.innerHTML, /Harbor Lights/);
  tap(root, "data-pick", "trending:0");
  await settle();
  assert.equal(step(root), "what");
  assert.match(root.innerHTML, /Northern Pass/);
});

test("the score shows the same words as the Tracker rating dialog", async () => {
  const { root } = await mountQuickAdd({ action: "rating", item: movie }, [account("MDBLIST")], { remembered: ["MDBLIST:default"] });
  next(root);
  tap(root, "data-rating", "6.5");
  assert.match(root.innerHTML, /data-rating-word>Worth the popcorn</);
  tap(root, "data-rating", "10");
  assert.match(root.innerHTML, /data-rating-word>Absolute masterpiece</);
});

test("a first-time user gets scores and starts with synced accounts on", async () => {
  const { root } = await mountQuickAdd({ action: "rating", item: movie }, [account("TRAKT", { in_pair: { rating: true } }), account("SIMKL", { in_pair: { rating: false } })]);
  next(root);
  assert.match(root.innerHTML, /data-rating="8"/);
  next(root);
  assert.equal(step(root), "where");
  assert.match(root.innerHTML, /data-provider-key="TRAKT:default" role="switch" aria-checked="true"/);
  assert.match(root.innerHTML, /data-provider-key="SIMKL:default" role="switch" aria-checked="false"/);
});

test("scores are offered even when no account is on yet", async () => {
  const { root } = await mountQuickAdd({ action: "rating", item: movie }, [account("TRAKT")]);
  next(root);
  assert.match(root.innerHTML, /data-rating="8"/);
  next(root);
  assert.equal(step(root), "where");
  next(root);
  assert.equal(step(root), "where");
});

test("accounts that already hold the title start on and a remembered choice wins", async () => {
  const held = { ok: true, synced: { present: [{ provider: "PLEX", instance: "default" }] } };
  const first = (await mountQuickAdd({ action: "history", item: movie }, [account("PLEX"), account("SIMKL")], { held })).root;
  next(first);
  next(first);
  assert.match(first.innerHTML, /data-provider-key="PLEX:default" role="switch" aria-checked="true"/);
  const again = (await mountQuickAdd({ action: "history", item: movie }, [account("PLEX"), account("SIMKL")], { held, remembered: ["SIMKL:default"] })).root;
  next(again);
  next(again);
  assert.match(again.innerHTML, /data-provider-key="PLEX:default" role="switch" aria-checked="false"/);
  assert.match(again.innerHTML, /data-provider-key="SIMKL:default" role="switch" aria-checked="true"/);
});

test("an account that takes only part of it stays listed and says what it skips", async () => {
  const { root } = await mountQuickAdd({ action: "history", item: movie }, [account("TRAKT"), account("SIMKL", { collection_enabled: false })], { remembered: ["TRAKT:default", "SIMKL:default"] });
  tap(root, "data-action", "collection");
  next(root);
  next(root);
  assert.match(root.innerHTML, /data-provider-key="SIMKL:default"/);
  next(root);
  assert.match(root.innerHTML, /Has no collection for this/);
});

test("a season can be rated without picking episodes", async () => {
  const { root, posts } = await mountQuickAdd({ action: "rating", item: show, season: 1 }, [account("TRAKT", { ratings_types: { show: true, season: true, episode: true } })], { remembered: ["TRAKT:default"] });
  next(root);
  await settle();
  tap(root, "data-role", "eps-clear");
  next(root);
  assert.equal(step(root), "details");
  tap(root, "data-season-score", "1");
  tap(root, "data-season-pick", "7");
  next(root);
  next(root);
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(posts.find((row) => row.url === "/api/manual/watched").body.ratings, [{ season: 1, episode: null, rating: 7 }]);
});

test("no date on an already watched movie is named as skipped, not as a rewatch", async () => {
  const held = { ok: true, synced: { present: [{ provider: "TRAKT", instance: "default" }] } };
  const { root } = await mountQuickAdd({ action: "history", item: movie }, [account("TRAKT", { undated_write: true })], { remembered: ["TRAKT:default"], held });
  next(root);
  tap(root, "data-date-mode", "none");
  next(root);
  next(root);
  assert.doesNotMatch(root.innerHTML, /Adds a rewatch/);
  assert.match(root.innerHTML, /second watch without a date/);
});

test("a failed editor removal asks for a fresh preview", async () => {
  let previews = 0;
  let pageRef = null;
  const extra = (url) => {
    if (url.includes("/api/editor/send/preview")) { previews += 1; return { ok: true, preview_id: `pv${previews}`, providers: [{ ...account("TRAKT"), matched: 2, count: 2 }] }; }
    if (url.endsWith("/api/editor/send")) throw new Error("gone");
    return null;
  };
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: rowsCtx({ fetchJSON: async (url, opts) => (await pageRef.fetch(url, opts)).json(), selectedRowsForSend: (op) => (op === "remove" ? editorRows : []) }) }, [], { extra });
  pageRef = mounted.page;
  const r = mounted.root;
  next(r);
  await settle();
  tap(r, "data-role", "send");
  await settle();
  assert.equal(step(r), "check");
  assert.equal(previews, 2);
});

const typeDate = (root, role, value, key = "") => root.input({ target: { matches: (selector) => selector === `[data-role=${role}]`, value, getAttribute: () => key } });
const chip = (root, key) => new RegExp(`data-ep-when="${key}"[^>]*>.*?data-ep-when-label>([^<]*)<`, "s").exec(root.innerHTML)?.[1];
const details = async (accounts, options = {}) => {
  const mounted = await mountQuickAdd({ action: "history", item: show, season: 1 }, accounts, { remembered: accounts.map((row) => `${row.provider}:default`), ...options });
  next(mounted.root);
  await settle();
  return mounted;
};
const sent = async (root, posts) => {
  tap(root, "data-role", "send");
  await settle();
  return posts.find((row) => row.url === "/api/manual/watched").body;
};

test("the shared date and score come before the episode list", async () => {
  const { root } = await details([account("TRAKT")]);
  const html = root.innerHTML;
  assert.ok(html.indexOf("data-scope=") < html.indexOf("data-date-mode="));
  assert.ok(html.indexOf("data-date-mode=") < html.indexOf("data-ep-when="));
});

test("an episode can have its own watch date and the rest follow the shared one", async () => {
  const { root, posts } = await details([account("TRAKT", { undated_write: true }), account("PLEX")]);
  assert.equal(chip(root, "1:2"), "Today");
  tap(root, "data-ep-when", "1:2");
  assert.match(root.innerHTML, /data-ep-when-mode="none"/);
  tap(root, "data-ep-when-mode", "custom");
  typeDate(root, "ep-date", "2024-05-06", "1:2");
  tap(root, "data-ep-when", "1:3");
  tap(root, "data-ep-when-mode", "none");
  tap(root, "data-ep-when", "1:4");
  tap(root, "data-ep-when-mode", "release");
  assert.equal(chip(root, "1:2"), "May 6, 2024");
  assert.equal(chip(root, "1:3"), "No date");
  assert.equal(chip(root, "1:4"), "Jun 4, 2002");
  assert.equal(chip(root, "1:5"), "Today");
  next(root);
  next(root);
  assert.match(root.innerHTML, /Marks E01, E05 and E06 watched today/);
  assert.match(root.innerHTML, /Marks E02 watched on May 6, 2024/);
  assert.match(root.innerHTML, /Marks E03 watched without a date/);
  assert.match(root.innerHTML, /Marks E04 watched on the release date/);
  assert.match(root.innerHTML, /Can(&#39;|')t take E03 without a date/);
  const body = await sent(root, posts);
  assert.deepEqual(body.episodes.map((row) => [row.episode, row.date_mode, row.watched_on]), [
    [1, undefined, undefined], [2, "custom", "2024-05-06"], [3, "none", null], [4, "release", null], [5, undefined, undefined], [6, undefined, undefined],
  ]);
});

test("a chosen date can carry an exact time down to the second", async () => {
  const { root, posts } = await details([account("TRAKT")]);
  const exact = (text) => new Date(text).toISOString().replace(/\.\d{3}Z$/, "Z");
  tap(root, "data-date-mode", "custom");
  assert.match(root.innerHTML, /data-role="custom-time"/);
  typeDate(root, "custom-date", "2024-03-05");
  typeDate(root, "custom-time", "08:15");
  tap(root, "data-ep-when", "1:2");
  tap(root, "data-ep-when-mode", "custom");
  typeDate(root, "ep-date", "2024-05-06", "1:2");
  typeDate(root, "ep-time", "21:45:10", "1:2");
  next(root);
  next(root);
  assert.equal(/Marks E02 watched on ([^<]*)</.exec(root.innerHTML)?.[1], "May 6, 2024, 9:45:10 PM");
  const body = await sent(root, posts);
  assert.equal(body.watched_on, "2024-03-05");
  assert.equal(body.watched_at, exact("2024-03-05T08:15:00"));
  assert.deepEqual(body.episodes.filter((row) => row.watched_at).map((row) => [row.episode, row.watched_on, row.watched_at]), [[2, "2024-05-06", exact("2024-05-06T21:45:10")]]);
});

test("a chosen time in the future blocks the next step", async () => {
  const { root } = await details([account("TRAKT")]);
  const later = new Date(Date.now() + 2 * 86400000);
  const day = `${later.getFullYear()}-${String(later.getMonth() + 1).padStart(2, "0")}-${String(later.getDate()).padStart(2, "0")}`;
  tap(root, "data-date-mode", "custom");
  typeDate(root, "custom-date", day);
  typeDate(root, "custom-time", "10:00:00");
  next(root);
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /not in the future/);
});

test("a date range is spread only over episodes without their own date and can be undone", async () => {
  const { root } = await details([account("TRAKT")]);
  tap(root, "data-date-mode", "range");
  typeDate(root, "custom-date", "2024-03-01");
  typeDate(root, "range-end", "2024-03-06");
  tap(root, "data-ep-when", "1:1");
  tap(root, "data-ep-when-mode", "today");
  assert.equal(chip(root, "1:1"), "Today");
  assert.equal(chip(root, "1:2"), "Mar 1, 2024");
  assert.equal(chip(root, "1:6"), "Mar 6, 2024");
  tap(root, "data-ep-when", "1:1");
  assert.match(root.innerHTML, /Use the shared date/);
  tap(root, "data-ep-when-reset", "1:1");
  assert.equal(chip(root, "1:1"), "Mar 1, 2024");
  assert.equal(chip(root, "1:2"), "Mar 2, 2024");
});

test("an own date left empty is named and blocks the next step", async () => {
  const { root } = await details([account("TRAKT")]);
  tap(root, "data-ep-when", "1:2");
  tap(root, "data-ep-when-mode", "custom");
  typeDate(root, "ep-date", "", "1:2");
  next(root);
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /S01E02: Choose a date\./);
});

test("the shared date is not required when every episode has its own", async () => {
  const { root } = await details([account("TRAKT")]);
  tap(root, "data-date-mode", "custom");
  typeDate(root, "custom-date", "");
  for (let episode = 1; episode <= 6; episode += 1) {
    tap(root, "data-ep-when", `1:${episode}`);
    tap(root, "data-ep-when-mode", "today");
  }
  next(root);
  assert.equal(step(root), "where");
});

test("a watched episode without a date is named as skipped while a dated one is a rewatch", async () => {
  const held = { ok: true, synced: { present: [{ provider: "TRAKT", instance: "default" }], episodes: [2, 3].map((episode) => ({ season: 1, episode, present: [{ provider: "TRAKT", instance: "default" }] })) } };
  const { root } = await details([account("TRAKT", { undated_write: true })], { held });
  tap(root, "data-ep-when", "1:3");
  tap(root, "data-ep-when-mode", "none");
  next(root);
  next(root);
  assert.match(root.innerHTML, /E02 gets a rewatch/);
  assert.match(root.innerHTML, /E03 is already watched there/);
  assert.doesNotMatch(root.innerHTML, /watched without a date/);
});

test("another episode list starts without the dates and scores of the last one", async () => {
  const { root } = await details([account("TRAKT", { episode_list: true })]);
  tap(root, "data-ep-when", "1:2");
  tap(root, "data-ep-when-mode", "release");
  assert.equal(chip(root, "1:2"), "Jun 2, 2002");
  for (const value of ["TRAKT:default", "tmdb"]) root.change({ target: { matches: (selector) => selector === "[data-role=episode-source]", value } });
  await settle();
  tap(root, "data-role", "eps-season-all");
  assert.equal(chip(root, "1:2"), "Today");
});

const rateTypes = { ratings_types: { show: true, season: true, episode: true }, in_pair: { rating: true } };
const trakt = { provider: "TRAKT", instance: "default" };
const rateSend = async (root, posts) => {
  next(root);
  next(root);
  return sent(root, posts);
};

test("Rate opens on the score step with the saved half score and only rates", async () => {
  const held = { ok: true, ratings: { rating: 7.5, present: [trakt] } };
  const { root, posts } = await mountQuickAdd({ mode: "rate", action: "rating", item: movie, rating: 7.5 }, [account("TRAKT", rateTypes)], { held, memory: { actions: { history: true, rating: true }, date_mode: "release" } });
  await settle();
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /<h2>Rate</);
  assert.match(root.innerHTML, /data-rating-value>7.5\/10</);
  assert.doesNotMatch(root.innerHTML, /data-date-mode/);
  const body = await rateSend(root, posts);
  assert.equal(body.rating, 7.5);
  assert.deepEqual({ ...body.actions }, { history: false, watchlist: false, rating: true, collection: false });
});

test("Rate on an episode rates that episode without showing the list, even when TMDB does not list it", async () => {
  const { root, posts } = await mountQuickAdd({ mode: "rate", action: "rating", item: show, season: 1, episode: 25 }, [account("TRAKT", rateTypes)]);
  await settle();
  assert.doesNotMatch(root.innerHTML, /data-scope|data-ep=|data-ep-score/);
  tap(root, "data-rating", "9");
  const body = await rateSend(root, posts);
  assert.deepEqual(body.ratings, [{ season: 1, episode: 25, rating: 9 }]);
});

test("Rate on a season rates only the season and skips accounts without season ratings", async () => {
  const noSeason = account("SIMKL", { ratings_types: { show: true, season: false, episode: true }, in_pair: { rating: true } });
  const held = { ok: true, ratings: { rating: 9, present: [trakt], seasons: [{ season: 1, rating: 6, present: [trakt] }], episodes: [] } };
  const { root, posts } = await mountQuickAdd({ mode: "rate", action: "rating", item: show, season: 1, rating: 6 }, [account("TRAKT", rateTypes), noSeason], { held });
  await settle();
  assert.match(root.innerHTML, /data-rating-value>6\/10</);
  assert.doesNotMatch(root.innerHTML, /data-scope|data-ep=/);
  tap(root, "data-rating", "8");
  const body = await rateSend(root, posts);
  assert.deepEqual(body.ratings, [{ season: 1, episode: null, rating: 8 }]);
  assert.deepEqual(body.providers.map((row) => row.provider), ["TRAKT"]);
});

test("Rate offers removing the saved rating of exactly that episode", async () => {
  const removed = [];
  const itemActions = {
    targets: async () => ({ rows: [trakt], others: [] }),
    targetQuery: () => ({}),
    removeItems: (job) => { removed.push(job); },
    clearsAllPlays: () => false,
    playItem: () => ({}),
  };
  const held = { ok: true, ratings: { rating: 9, present: [trakt], seasons: [], episodes: [{ season: 1, episode: 2, rating: 6, present: [trakt] }, { season: 1, episode: 3, rating: 4, present: [trakt] }] } };
  const { root } = await mountQuickAdd({ mode: "rate", action: "rating", item: show, season: 1, episode: 2 }, [account("TRAKT", rateTypes)], { held, itemActions });
  await settle();
  tap(root, "data-remove-rating");
  await settle();
  next(root);
  next(root);
  assert.equal(step(root), "check");
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(JSON.parse(JSON.stringify(removed[0].entries.map((row) => [row.item.type, row.item.season, row.item.episode]))), [["episode", 1, 2]]);
});

test("Rate has no remove link when that season is not rated", async () => {
  const held = { ok: true, ratings: { rating: 9, present: [trakt], seasons: [], episodes: [] } };
  const { root } = await mountQuickAdd({ mode: "rate", action: "rating", item: show, season: 1 }, [account("TRAKT", rateTypes)], { held, itemActions: { targets: async () => ({ rows: [] }), targetQuery: () => ({}), removeItems() {} } });
  await settle();
  assert.doesNotMatch(root.innerHTML, /data-remove-rating/);
});

test("accounts picked by Quick add itself are not remembered as your choice", async () => {
  const untouched = await mountQuickAdd({ action: "watchlist", item: movie }, [account("TRAKT", { in_pair: { watchlist: true } }), account("SIMKL")]);
  await settle();
  await rateSend(untouched.root, untouched.posts);
  assert.equal(untouched.saved["cw.manualWatched.providers"], undefined);
  const chosen = await mountQuickAdd({ action: "watchlist", item: movie }, [account("TRAKT", { in_pair: { watchlist: true } }), account("SIMKL")]);
  await settle();
  next(chosen.root);
  tap(chosen.root, "data-provider-key", "SIMKL:default");
  next(chosen.root);
  await sent(chosen.root, chosen.posts);
  assert.deepEqual(JSON.parse(chosen.saved["cw.manualWatched.providers"]).sort(), ["SIMKL:default", "TRAKT:default"]);
});

const ref = (provider) => ({ provider, instance: "default" });
const answers = (list) => (url) => url === "/api/manual/watched" ? list.shift() : url.includes("/api/manual/providers") ? { boot_id: "boot-1", providers: [account("TRAKT"), account("SIMKL")] } : null;
const watched = (posts) => posts.filter((row) => row.url === "/api/manual/watched").map((row) => row.body);
const outcome = (provider, history, rating) => ({ ...ref(provider), ok: history === "saved" && rating === "saved", outcome: { history, rating } });
const confirmWatch = async (list) => {
  const mounted = await mountQuickAdd({ action: "history", item: movie }, [account("TRAKT"), account("SIMKL")], { remembered: ["TRAKT:default", "SIMKL:default"], memory: { actions: { history: true, rating: true }, date_mode: "today" }, extra: answers(list) });
  next(mounted.root);
  tap(mounted.root, "data-rating", "8");
  next(mounted.root);
  next(mounted.root);
  tap(mounted.root, "data-role", "send");
  await settle();
  return mounted;
};
const again = async (root) => {
  tap(root, "data-role", "send");
  await settle();
};

test("a retry never sends a saved watch again, only the rating that failed", async () => {
  const { root, posts } = await confirmWatch([
    { ok: false, results: [outcome("TRAKT", "saved", "saved"), outcome("SIMKL", "saved", "failed")] },
    { ok: true, results: [{ ...ref("SIMKL"), ok: true, outcome: { rating: "saved" } }] },
  ]);
  assert.match(root.innerHTML, /Not saved: Rating/);
  assert.match(root.innerHTML, /Try again/);
  assert.doesNotMatch(root.innerHTML, /data-role="prev"|data-role="change"/);
  await again(root);
  const [first, second] = watched(posts);
  assert.deepEqual(second.providers, [{ ...ref("SIMKL"), actions: ["rating"] }]);
  assert.notEqual(second.request_id, first.request_id);
  assert.match(root.innerHTML, /Saved to 2/);
});

test("a watch that may already be saved is not sent again and the window can only be closed", async () => {
  const { root, posts } = await confirmWatch([
    { ok: false, results: [outcome("TRAKT", "saved", "saved"), outcome("SIMKL", "unsure", "saved")] },
  ]);
  assert.match(root.innerHTML, /did not confirm the watch/);
  assert.doesNotMatch(root.innerHTML, /data-role="send"/);
  await again(root);
  assert.equal(watched(posts).length, 1);
});

test("a lost answer asks again with the same request, so nothing is added twice", async () => {
  const { root, posts } = await confirmWatch([
    { ok: false, error: "still_saving" },
    { ok: true, results: [outcome("TRAKT", "saved", "saved"), outcome("SIMKL", "saved", "saved")] },
  ]);
  assert.match(root.innerHTML, /No answer from the server/);
  assert.doesNotMatch(root.innerHTML, /data-role="prev"/);
  await again(root);
  const [first, second] = watched(posts);
  assert.equal(second.retry, true);
  assert.equal(second.boot_id, "boot-1");
  assert.ok(second.retry_age >= 0);
  const { retry, retry_age, ...same } = second;
  assert.deepEqual(same, first);
});

test("when the server cannot say what was saved the watch is never sent again", async () => {
  const { root, posts } = await confirmWatch([
    { ok: false, error: "still_saving" },
    { ok: false, error: "not_verified" },
    { ok: true, results: ["TRAKT", "SIMKL"].map((provider) => ({ ...ref(provider), ok: true, outcome: { rating: "saved" } })) },
  ]);
  await again(root);
  assert.match(root.innerHTML, /did not confirm the watch/);
  await again(root);
  assert.deepEqual(watched(posts).at(-1).providers.sort((a, b) => b.provider.localeCompare(a.provider)), ["TRAKT", "SIMKL"].map((provider) => ({ ...ref(provider), actions: ["rating"] })));
  assert.match(root.innerHTML, /did not confirm the watch/);
  assert.doesNotMatch(root.innerHTML, /data-role="send"/);
});

test("an account that was never contacted gets the watch on a retry", async () => {
  const { root, posts } = await confirmWatch([
    { ok: false, results: [outcome("TRAKT", "saved", "saved"), outcome("SIMKL", "failed", "failed")] },
    { ok: true, results: [outcome("SIMKL", "saved", "saved")] },
  ]);
  await again(root);
  assert.deepEqual(watched(posts)[1].providers, [{ ...ref("SIMKL"), actions: ["history", "rating"] }]);
});

test("a refused request was not sent anywhere and can still be changed", async () => {
  const { root, posts } = await confirmWatch([{ ok: false, error: "invalid_custom_date" }]);
  assert.match(root.innerHTML, /invalid_custom_date/);
  assert.match(root.innerHTML, /data-role="prev"/);
  assert.equal(watched(posts).length, 1);
});

test("confirming again right after a save sends nothing", async () => {
  const { root, posts } = await confirmWatch([{ ok: true, results: [outcome("TRAKT", "saved", "saved"), outcome("SIMKL", "saved", "saved")] }]);
  assert.match(root.innerHTML, /data-role="send" disabled/);
  assert.doesNotMatch(root.innerHTML, /data-role="prev"/);
  await again(root);
  assert.equal(watched(posts).length, 1);
});

const ref2 = (provider) => ({ provider, instance: "default" });
const heldMovie = { ok: true, synced: { present: [ref2("TRAKT")], missing: [ref2("SIMKL")] }, watchlist: { present: [ref2("TRAKT")] }, ratings: { rating: 8, present: [ref2("TRAKT")] } };
const removeActions = { targets: async () => ({ rows: [ref2("TRAKT"), ref2("SIMKL")], others: [] }), targetQuery: () => ({}), removeItems: () => {}, clearsAllPlays: () => false, playItem: (base) => base };

test("a direct watch opens ready to confirm with only that action and the asked account", async () => {
  const { root, posts, saved } = await mountQuickAdd({ action: "history", mode: "manage", item: movie, direct: true, accounts: [ref2("SIMKL")] }, [account("TRAKT"), account("SIMKL")], { remembered: ["TRAKT:default"], memory: { actions: { history: true, watchlist: true }, date_mode: "release" } });
  assert.equal(step(root), "check");
  assert.match(root.innerHTML, /Add watch/);
  assert.match(root.innerHTML, /Marks it watched today/);
  assert.deepEqual(posts, []);
  tap(root, "data-role", "prev");
  assert.equal(step(root), "where");
  assert.match(root.innerHTML, /data-provider-key="SIMKL:default" role="switch" aria-checked="true"/);
  assert.match(root.innerHTML, /data-provider-key="TRAKT:default" role="switch" aria-checked="false"/);
  tap(root, "data-role", "prev");
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /class="on" data-date-mode="today"/);
  next(root);
  next(root);
  tap(root, "data-role", "send");
  await settle();
  const body = posts.find((row) => row.url === "/api/manual/watched").body;
  assert.deepEqual(body.providers.map((row) => row.provider), ["SIMKL"]);
  assert.equal(body.actions.watchlist, false);
  assert.deepEqual(saved, {});
});

test("a direct rewatch asks for the date and the accounts before the confirm", async () => {
  const held = { ok: true, synced: { present: [ref2("TRAKT")], episodes: [{ season: 1, episode: 3, present: [ref2("TRAKT")] }] } };
  const rewatching = account("TRAKT", { rewatch_write: true });
  const film = await mountQuickAdd({ action: "history", mode: "manage", item: movie, direct: true }, [rewatching], { held });
  assert.equal(step(film.root), "details");
  assert.match(film.root.innerHTML, /Add watch/);
  assert.match(film.root.innerHTML, /class="on" data-date-mode="today"/);
  next(film.root);
  assert.equal(step(film.root), "where");
  next(film.root);
  assert.match(film.root.innerHTML, /Adds a rewatch today/);
  tap(film.root, "data-role", "send");
  await settle();
  assert.equal(film.posts.filter((row) => row.url === "/api/manual/watched").length, 1);
  const part = await mountQuickAdd({ action: "history", mode: "manage", item: show, season: 1, episode: 3, direct: true }, [rewatching], { held });
  assert.equal(step(part.root), "details");
  assert.match(part.root.innerHTML, /data-ep="1:3" aria-pressed="true"/);
  next(part.root);
  next(part.root);
  assert.match(part.root.innerHTML, /E03 gets a rewatch/);
  tap(part.root, "data-role", "send");
  await settle();
  const body = part.posts.find((row) => row.url === "/api/manual/watched").body;
  assert.deepEqual(JSON.parse(JSON.stringify(body.episodes)).map((row) => [row.season, row.episode]), [[1, 3]]);
});

test("a direct add without asked accounts starts on its first choice", async () => {
  const noAccount = await mountQuickAdd({ action: "history", mode: "manage", item: movie, direct: true }, [account("TRAKT")]);
  assert.equal(step(noAccount.root), "details");
  next(noAccount.root);
  next(noAccount.root);
  assert.equal(step(noAccount.root), "where");
  const wholeShow = await mountQuickAdd({ action: "history", mode: "manage", item: show, direct: true }, [account("TRAKT")], { remembered: ["TRAKT:default"] });
  assert.equal(step(wholeShow.root), "details");
  const season = await mountQuickAdd({ action: "history", mode: "manage", item: show, season: 1, direct: true }, [account("TRAKT")], { remembered: ["TRAKT:default"] });
  assert.equal(step(season.root), "details");
  for (const mounted of [noAccount, wholeShow, season]) assert.deepEqual(mounted.posts, []);
});

test("a direct watchlist add starts on the accounts and never turns into another action", async () => {
  const fine = await mountQuickAdd({ action: "watchlist", mode: "manage", item: movie, direct: true, itemAccounts: [ref2("TRAKT")] }, [account("TRAKT")]);
  assert.equal(step(fine.root), "where");
  next(fine.root);
  assert.match(fine.root.innerHTML, /Adds it to the watchlist/);
  const none = await mountQuickAdd({ action: "watchlist", mode: "manage", item: movie, direct: true }, [account("TRAKT", { watchlist_enabled: false })], { remembered: ["TRAKT:default"] });
  assert.equal(step(none.root), "what");
  next(none.root);
  next(none.root);
  tap(none.root, "data-role", "send");
  await settle();
  assert.deepEqual(none.posts, []);
});

test("copying a watch keeps the date of the watch it came from", async () => {
  const at = (day) => Date.UTC(2026, 0, day, 20) / 1000;
  const plays = [{ epoch: at(9), present: [ref2("TRAKT")] }, { epoch: at(3), present: [ref2("TRAKT")] }];
  const copy = async (list) => {
    const mounted = await mountQuickAdd({ action: "history", mode: "manage", item: movie, direct: true, accounts: [ref2("SIMKL")], sameEpoch: at(3) }, [account("TRAKT"), account("SIMKL")], { held: heldMovie, plays: list });
    assert.equal(step(mounted.root), "check");
    tap(mounted.root, "data-role", "send");
    await settle();
    return mounted.posts.find((row) => row.url === "/api/manual/watched").body;
  };
  const same = await copy(plays);
  assert.equal(same.date_mode, "same");
  assert.equal(Date.parse(same.watched_at), at(3) * 1000);
  const fallback = await copy([]);
  assert.equal(fallback.date_mode, "custom");
  assert.equal(fallback.watched_on, "2026-01-03");
});

test("copying a watch waits for its date instead of sending today", async () => {
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const { root, posts } = await mountQuickAdd({ action: "history", mode: "manage", item: movie, direct: true, accounts: [ref2("SIMKL")], sameEpoch: 1767384000 }, [account("TRAKT"), account("SIMKL")], {
    held: heldMovie,
    extra: (url) => url.includes("/api/profile/title/plays") ? gate.then(() => ({ ok: true, plays: [{ epoch: 1767384000, present: [ref2("TRAKT")] }] })) : null,
  });
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(posts, []);
  assert.match(root.innerHTML, /Checking/);
  release();
  await settle();
  assert.equal(step(root), "check");
  assert.match(root.innerHTML, /Marks it watched on/);
  tap(root, "data-role", "send");
  await settle();
  assert.equal(Date.parse(posts[0].body.watched_at), 1767384000000);
});

test("remove opens on the remove step with the asked kind and falls back when there is nothing", async () => {
  const held = { ...heldMovie };
  const { root } = await mountQuickAdd({ action: "history", mode: "remove", removeKind: "watchlist", item: movie }, [account("TRAKT"), account("SIMKL")], { held, itemActions: removeActions });
  await settle();
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /class="on" data-remove-kind="watchlist"/);
  next(root);
  assert.equal(step(root), "check");
  assert.match(root.innerHTML, /TRAKT/i);
  const other = await mountQuickAdd({ action: "history", mode: "remove", removeKind: "collection", item: movie }, [account("TRAKT")], { held, itemActions: removeActions });
  assert.match(other.root.innerHTML, /class="on" data-remove-kind="history"/);
  const nothing = await mountQuickAdd({ action: "history", mode: "remove", removeKind: "history", item: movie }, [account("TRAKT")], { held: { ok: true }, itemActions: removeActions });
  assert.equal(step(nothing.root), "what");
});

test("Manage watches opens on the watches of a show or movie and can remove from there", async () => {
  const held = { ok: true, synced: { present: [ref2("TRAKT")], episodes: [{ season: 1, episode: 2, present: [ref2("TRAKT")] }] } };
  const open = (props, options = {}) => mountQuickAdd({ action: "history", mode: "manage", direct: true, start: "details", ...props }, [account("TRAKT")], { held, itemActions: removeActions, remembered: ["TRAKT:default"], memory: { actions: { history: true, watchlist: true }, date_mode: "release" }, ...options });
  const whole = await open({ item: show });
  await settle();
  assert.equal(step(whole.root), "details");
  assert.match(whole.root.innerHTML, /Manage watches/);
  assert.doesNotMatch(whole.root.innerHTML, /data-role="prev"[^>]*disabled/);
  const one = await open({ item: show, season: 1, episode: 3 });
  await settle();
  assert.equal(step(one.root), "details");
  assert.match(one.root.innerHTML, /data-ep="1:3" aria-pressed="true"/);
  assert.equal((one.root.innerHTML.match(/data-ep="[^"]+" aria-pressed="true"/g) || []).length, 1);
  const film = await open({ item: movie });
  assert.equal(step(film.root), "details");
  assert.match(film.root.innerHTML, /data-date-mode="today"/);
  assert.match(film.root.innerHTML, /class="cw-mw-top"[\s\S]*data-remove-watch[\s\S]*cw-mw-progress/);
  assert.match(whole.root.innerHTML, /class="cw-mw-top"[\s\S]*data-remove-watch[\s\S]*cw-mw-progress/);
  tap(film.root, "data-remove-watch");
  await settle();
  assert.equal(step(film.root), "details");
  assert.doesNotMatch(film.root.innerHTML, /data-remove-watch/);
  assert.match(film.root.innerHTML, /class="on" data-remove-kind="history"|data-rm-play|cw-mw-eps-state/);
  const none = await open({ item: movie }, { held: { ok: true } });
  assert.doesNotMatch(none.root.innerHTML, /data-remove-watch/);
  tap(none.root, "data-role", "prev");
  assert.equal(step(none.root), "what");
  for (const mounted of [whole, one, film, none]) assert.deepEqual([mounted.posts, mounted.saved], [[], {}]);
});

test("a show watched as a whole can be removed from the accounts holding it", async () => {
  const whole = { present: [ref2("TRAKT"), ref2("SIMKL")], ids: { tmdb: "stale", imdb: "tt1" }, epoch: 5 };
  const jobs = [];
  const itemActions = { ...removeActions, removeItems: async (job) => { jobs.push(job); } };
  const open = (synced, props = {}) => mountQuickAdd({ action: "history", mode: "remove", removeKind: "history", item: show, ...props }, [account("TRAKT"), account("SIMKL")], { held: { ok: true, synced }, itemActions });
  const only = await open({ present: whole.present, whole });
  await settle();
  assert.match(only.root.innerHTML, /data-rm-whole aria-pressed="true"/);
  for (let i = 0; i < 4 && !jobs.length; i += 1) { tap(only.root, "data-role", step(only.root) === "check" ? "send" : "next"); await settle(); }
  assert.equal(jobs.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(jobs[0].entries.map((entry) => [entry.ref.provider, entry.item.type, entry.item.ids.imdb, entry.item.ids.tmdb === "stale"]))), [["TRAKT", "show", "tt1", false], ["SIMKL", "show", "tt1", false]]);
  const mixed = await open({ present: whole.present, whole, episodes: [{ season: 1, episode: 2, present: [ref2("TRAKT")] }] });
  await settle();
  assert.match(mixed.root.innerHTML, /data-rm-whole aria-pressed="false"/);
  tap(mixed.root, "data-rm-ep", "1:2");
  tap(mixed.root, "data-rm-whole");
  assert.match(mixed.root.innerHTML, /data-rm-whole aria-pressed="true"/);
  assert.match(mixed.root.innerHTML, /data-rm-ep="1:2" aria-pressed="false"/);
  tap(mixed.root, "data-rm-ep", "1:2");
  assert.match(mixed.root.innerHTML, /data-rm-whole aria-pressed="false"/);
});

test("a season watched as a whole can be removed from the accounts holding it", async () => {
  const seasons = [{ season: 1, present: [ref2("TRAKT")], ids: { imdb: "tt1" }, epoch: 5 }, { season: 2, present: [ref2("SIMKL")], ids: {}, epoch: 4 }];
  const jobs = [];
  const queries = [];
  const itemActions = { ...removeActions, targetQuery: (item) => ({ type: item.type }), targets: async (feature, query) => { queries.push(`${feature}:${query.type}`); return { rows: [ref2("TRAKT"), ref2("SIMKL")], others: [] }; }, removeItems: async (job) => { jobs.push(job); } };
  const open = (synced, props = {}) => mountQuickAdd({ action: "history", mode: "remove", removeKind: "history", item: show, ...props }, [account("TRAKT"), account("SIMKL")], { held: { ok: true, synced }, itemActions });
  const one = await open({ present: [], seasons }, { season: 1 });
  await settle();
  assert.match(one.root.innerHTML, /data-rm-season="1" aria-pressed="true"/);
  assert.doesNotMatch(one.root.innerHTML, /data-rm-season="2"/);
  assert.ok(queries.includes("history:season"));
  next(one.root);
  assert.equal(step(one.root), "check");
  assert.match(one.root.innerHTML, /Removes all of Season 1/);
  tap(one.root, "data-role", "send");
  await settle();
  assert.deepEqual(JSON.parse(JSON.stringify(jobs[0].entries.map((entry) => [entry.ref.provider, entry.item.type, entry.item.season, entry.item.show_ids.imdb]))), [["TRAKT", "season", 1, "tt1"]]);
  const all = await open({ present: [], seasons, whole: { present: [ref2("TRAKT")], ids: {}, epoch: 5 }, episodes: [{ season: 1, episode: 2, present: [ref2("TRAKT")] }, { season: 2, episode: 1, present: [ref2("TRAKT")] }] });
  await settle();
  const picked = () => [...all.root.innerHTML.matchAll(/data-rm-(whole|season|ep)(?:="([^"]+)")? aria-pressed="true"/g)].map((match) => match[2] || match[1]);
  assert.deepEqual(picked(), []);
  tap(all.root, "data-rm-ep", "1:2");
  tap(all.root, "data-rm-ep", "2:1");
  tap(all.root, "data-rm-season", "1");
  assert.deepEqual(picked(), ["1", "2:1"]);
  tap(all.root, "data-rm-whole");
  assert.deepEqual(picked(), ["whole"]);
  tap(all.root, "data-rm-season", "2");
  assert.deepEqual(picked(), ["2"]);
  tap(all.root, "data-rm-ep", "2:1");
  assert.deepEqual(picked(), ["2:1"]);
  const episode = await open({ present: [], seasons }, { season: 1, episode: 2 });
  await settle();
  assert.doesNotMatch(episode.root.innerHTML, /data-rm-season/);
});

test("the last remove step warns about other accounts only when a chosen account syncs", async () => {
  const whole = { present: [ref2("TRAKT"), ref2("SIMKL")], ids: {}, epoch: 5 };
  const itemActions = { ...removeActions, targets: async () => ({ rows: [{ ...ref2("TRAKT"), in_pair: true }], others: [{ ...ref2("SIMKL"), in_pair: false }] }) };
  const { root } = await mountQuickAdd({ action: "history", mode: "remove", removeKind: "history", item: show }, [account("TRAKT"), account("SIMKL")], { held: { ok: true, synced: { present: whole.present, whole } }, itemActions });
  await settle();
  next(root);
  assert.equal(step(root), "where");
  assert.doesNotMatch(root.innerHTML, /data-rm-sync-note/);
  next(root);
  assert.equal(step(root), "check");
  assert.match(root.innerHTML, /data-rm-sync-note>If a sync pair has Remove on/);
  tap(root, "data-role", "prev");
  tap(root, "data-rm-ref", "TRAKT:default");
  next(root);
  assert.equal(step(root), "check");
  assert.doesNotMatch(root.innerHTML, /data-rm-sync-note/);
});

test("another title starts with its own accounts and nothing picked to remove", async () => {
  const synced = {
    800: { present: [ref2("TRAKT")], episodes: [{ season: 1, episode: 2, present: [ref2("TRAKT")] }] },
    801: { present: [ref2("TRAKT")], episodes: [{ season: 1, episode: 2, present: [ref2("TRAKT")] }], whole: { present: [ref2("TRAKT")], ids: {}, epoch: 5 } },
  };
  const extra = (url) => url.includes("/api/metadata/trending") ? { ok: true, results: [{ tmdb: 800, type: "tv", title: "Harbor Lights", year: 2025 }, { tmdb: 801, type: "tv", title: "Quiet Meridian", year: 2025 }] }
    : url.includes("/api/profile/title?") ? { ok: true, synced: synced[/tmdb=(\d+)/.exec(url)[1]] } : null;
  const { root } = await mountQuickAdd({}, [account("TRAKT")], { extra, itemActions: removeActions });
  tap(root, "data-type", "show");
  await settle();
  tap(root, "data-pick", "trending:0");
  await settle();
  tap(root, "data-remove-mode");
  await settle();
  next(root);
  tap(root, "data-rm-ep", "1:2");
  assert.match(root.innerHTML, /data-rm-ep="1:2" aria-pressed="true"/);
  tap(root, "data-role", "change");
  await settle();
  tap(root, "data-pick", "trending:1");
  await settle();
  if (!/data-remove-mode aria-pressed="true"/.test(root.innerHTML)) tap(root, "data-remove-mode");
  await settle();
  next(root);
  assert.match(root.innerHTML, /data-rm-ep="1:2" aria-pressed="false"/);
  assert.match(root.innerHTML, /data-rm-whole aria-pressed="false"/);
  tap(root, "data-rm-whole");
  next(root);
  assert.equal(step(root), "check");
  assert.match(root.innerHTML, /Removes the whole show/);
});

test("an action on an item uses the accounts of that item and never the saved Quick add accounts", async () => {
  const all = () => [account("CROSSWATCH", { instance: "Home", instance_label: "Home" }), account("SIMKL"), account("TRAKT", { in_pair: { history: true, rating: true, watchlist: true } })];
  const home = { provider: "CROSSWATCH", instance: "Home" };
  const saved = { remembered: ["SIMKL:default", "TRAKT:default"], memory: { actions: { history: true, watchlist: true }, date_mode: "release" } };
  const ticked = (root) => [...root.innerHTML.matchAll(/data-provider-key="([^"]+)" role="switch" aria-checked="true"/g)].map((match) => match[1]);
  const accounts = async (props, options = {}) => {
    const mounted = await mountQuickAdd({ mode: "manage", item: movie, direct: true, ...props }, all(), { ...saved, ...options });
    await settle();
    for (let i = 0; i < 3 && step(mounted.root) !== "where"; i += 1) next(mounted.root);
    assert.equal(step(mounted.root), "where");
    assert.deepEqual([mounted.posts, mounted.saved], [[], {}]);
    return ticked(mounted.root);
  };
  assert.deepEqual(await accounts({ action: "history", itemAccounts: [home] }), ["CROSSWATCH:Home"]);
  assert.deepEqual(await accounts({ action: "history", itemAccounts: [home], item: show, season: 1, episode: 3 }), ["CROSSWATCH:Home"]);
  assert.deepEqual(await accounts({ action: "watchlist", itemAccounts: [home] }), ["CROSSWATCH:Home"]);
  assert.deepEqual(await accounts({ action: "rating", mode: "rate", direct: false, rating: 8, itemAccounts: [home] }), ["CROSSWATCH:Home"]);
  assert.deepEqual(await accounts({ action: "collection", pickAccounts: true }), []);
  assert.deepEqual(await accounts({ action: "rating", mode: "rate", direct: false, rating: 8 }, { held: { ok: true, synced: { present: [ref2("SIMKL")] } } }), ["SIMKL:default"]);
  assert.deepEqual(await accounts({ action: "history" }, { held: { ok: true } }), ["TRAKT:default"]);
});

test("removing one watch opens with only that watch picked and sends nothing by itself", async () => {
  const plays = [{ epoch: 1767384000, present: [ref2("TRAKT")] }, { epoch: 1766000000, present: [ref2("TRAKT")] }];
  const open = async (removeEpoch) => {
    const mounted = await mountQuickAdd({ mode: "remove", action: "history", removeKind: "history", item: movie, removeEpoch }, [account("TRAKT")], { held: heldMovie, plays, itemActions: removeActions });
    await settle();
    return [[...mounted.root.innerHTML.matchAll(/data-rm-play="([^"]+)" aria-pressed="true"/g)].map((match) => match[1]), mounted.posts];
  };
  assert.deepEqual(await open(1766000030), [["|1"], []]);
  assert.deepEqual(await open(1767384000), [["|0"], []]);
  assert.deepEqual(await open(1700000000), [[], []]);
});

test("removing from one account skips the account step and still asks to confirm", async () => {
  const open = async (present) => {
    const held = { ok: true, synced: { present } };
    const mounted = await mountQuickAdd({ mode: "remove", action: "history", removeKind: "history", item: movie, removeEpoch: 1767384000 }, [account("TRAKT"), account("CROSSWATCH", { instance: "Home", instance_label: "Home" })], { held, plays: [{ epoch: 1767384000, present }], itemActions: { ...removeActions, targets: async () => ({ rows: [account("TRAKT"), account("CROSSWATCH", { instance: "Home" })], others: [] }) } });
    await settle();
    return mounted;
  };
  const home = { provider: "CROSSWATCH", instance: "Home" };
  const one = await open([home]);
  assert.equal(step(one.root), "details");
  next(one.root);
  assert.equal(step(one.root), "check");
  assert.match(one.root.innerHTML, /CROSSWATCH/i);
  assert.doesNotMatch(one.root.innerHTML, /Step \d of 4/);
  tap(one.root, "data-role", "prev");
  assert.equal(step(one.root), "details");
  const two = await open([home, ref2("TRAKT")]);
  next(two.root);
  assert.equal(step(two.root), "where");
  for (const mounted of [one, two]) assert.deepEqual(mounted.posts, []);
});

test("the checking message goes away once the title is loaded", async () => {
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const { root } = await mountQuickAdd({}, [account("TRAKT")], { remembered: ["TRAKT:default"], extra: (url) => url.includes("/api/profile/title?") ? gate.then(() => ({ ok: true })) : suggestions(url) });
  await settle();
  tap(root, "data-pick", "trending:0");
  await settle();
  next(root);
  next(root);
  next(root);
  await settle();
  assert.match(root.innerHTML, /cw-mw-status error"[^>]*>Checking/);
  release();
  await settle();
  assert.doesNotMatch(root.innerHTML, /cw-mw-status error"/);
});

test("SIMKL keeps watched titles off the watchlist and says so", async () => {
  const simkl = () => account("SIMKL", { in_pair: {}, watchlist_excludes_watched: true });
  const held = { ok: true, synced: { present: [ref2("SIMKL")] } };
  const both = await mountQuickAdd({ action: "history", mode: "manage", item: movie }, [simkl(), account("TRAKT")], { remembered: [], memory: { actions: { history: true, watchlist: true }, date_mode: "today" } });
  next(both.root);
  next(both.root);
  for (const key of ["SIMKL:default", "TRAKT:default"]) if (!new RegExp(`data-provider-key="${key}" role="switch" aria-checked="true"`).test(both.root.innerHTML)) tap(both.root, "data-provider-key", key);
  next(both.root);
  assert.match(both.root.innerHTML, /Watched titles stay off the watchlist here/);
  assert.match(both.root.innerHTML, /Adds it to the watchlist/);
  const list = await mountQuickAdd({ action: "watchlist", mode: "manage", item: movie, direct: true, itemAccounts: [ref2("SIMKL")] }, [simkl(), account("TRAKT")], { held });
  assert.equal(step(list.root), "where");
  assert.doesNotMatch(list.root.innerHTML, /data-provider-key="SIMKL:default"/);
  assert.match(list.root.innerHTML, /Watched titles stay off the watchlist here/);
  const fresh = await mountQuickAdd({ action: "watchlist", mode: "manage", item: movie, direct: true, itemAccounts: [ref2("SIMKL")] }, [simkl()], { held: { ok: true } });
  next(fresh.root);
  assert.match(fresh.root.innerHTML, /Adds it to the watchlist/);
});

test("rating an unwatched movie on SIMKL says it is marked as watched too", async () => {
  const check = async (extra = {}, held = { ok: true }, actions = { rating: true }) => {
    const { root } = await mountQuickAdd({ action: "rating", mode: "manage", item: movie, direct: true, accounts: [ref2("SIMKL")] },
      [account("SIMKL", { ratings_enabled: true, rating_marks_watched: true, ...extra })], { held, memory: { actions, date_mode: "today" } });
    await settle();
    for (let tries = 0; tries < 4 && step(root) !== "check"; tries += 1) {
      if (step(root) === "details" && /data-rating="8"/.test(root.innerHTML)) tap(root, "data-rating", "8");
      next(root);
      await settle();
    }
    assert.equal(step(root), "check");
    return /Also marks it as watched here/.test(root.innerHTML);
  };
  assert.equal(await check(), true);
  assert.equal(await check({ rating_marks_watched: false }), false);
  assert.equal(await check({}, { ok: true, synced: { present: [ref2("SIMKL")] } }), false);
});

test("removing every SIMKL watch of a rated movie says the rating goes too", async () => {
  const held = { ok: true, synced: { present: [ref2("SIMKL")] }, ratings: { rating: 8, present: [ref2("SIMKL")] } };
  const open = async (clears, others = []) => {
    const { root } = await mountQuickAdd({ mode: "remove", action: "history", removeKind: "history", item: movie, removeEpoch: 1767384000 }, [account("SIMKL")], { held, plays: [{ epoch: 1767384000, present: [ref2("SIMKL")] }, ...others], itemActions: { ...removeActions, targets: async () => ({ rows: [{ ...ref2("SIMKL"), first_watch_wipes: true }], others: [] }), clearsAllPlays: () => clears } });
    await settle();
    next(root);
    assert.equal(step(root), "check");
    return /Removes your rating here too/.test(root.innerHTML);
  };
  assert.equal(await open(true), true);
  assert.equal(await open(false), true);
  assert.equal(await open(false, [{ epoch: 1760000000, present: [ref2("SIMKL")] }]), false);
});

test("accounts that cannot store a date say what happens instead", async () => {
  const check = async (extra, date_mode, item = movie) => {
    const { root } = await mountQuickAdd({ action: "history", mode: "manage", item, direct: true, accounts: [ref2("PLEX")] }, [account("PLEX", { rewatch_write: false, ...extra })], {});
    assert.equal(step(root), "check");
    if (date_mode) {
      tap(root, "data-role", "prev");
      tap(root, "data-role", "prev");
      tap(root, "data-date-mode", date_mode);
      next(root);
      next(root);
    }
    assert.equal(step(root), "check");
    return root.innerHTML;
  };
  const dateless = { dated_write: false };
  assert.match(await check(dateless, "release"), /Marks it watched now, because it cannot take a date/);
  assert.match(await check(dateless, ""), /Marks it watched today/);
  assert.match(await check({ ...dateless, undated_write: true }, "release"), /Marks it watched without a date/);
  assert.doesNotMatch(await check({ dated_write: true }, "release"), /cannot take a date/);
});

const cloudSend = async (extraFor = () => undefined) => {
  let pageRef;
  const calls = [];
  const extra = (url, opts = {}) => {
    calls.push([opts.method || "GET", url]);
    if (url.includes("/send/providers")) return { providers: [account("PLEX", { cloud_queue: { count: 18, seconds: 183 } }), account("TRAKT")] };
    return extraFor(url, opts) ?? { ok: true };
  };
  const ctx = rowsCtx({ state: { kind: "history", instance: "default", mappingPair: "" }, fetchJSON: async (url, opts) => (await pageRef.fetch(url, opts)).json() });
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: ctx }, [], { extra, remembered: ["PLEX:default"] });
  pageRef = mounted.page;
  tap(mounted.root, "data-rx-op", "add");
  next(mounted.root);
  await settle();
  return { ...mounted, calls };
};

test("sending to Plex shows the waiting cloud queue and the limit warning", async () => {
  const { root } = await cloudSend();
  assert.equal(step(root), "where");
  assert.match(root.innerHTML, /18 titles queued for Plex cloud · about 4 min left/);
  assert.match(root.innerHTML, /data-rx-cloud-warn hidden>Plex allows about 6 titles per minute/);
  const warn = { hidden: true };
  root.querySelector = (selector) => (selector === "[data-rx-cloud-warn]" ? warn : null);
  root.change({ target: { checked: true, matches: (selector) => selector === "[data-rx-discover]" } });
  assert.equal(warn.hidden, false);
});

test("the waiting cloud queue can be cancelled after a confirmation", async () => {
  const { root, page, calls } = await cloudSend();
  let agreed = false;
  page.window.confirm = () => agreed;
  tap(root, "data-rx-queue-cancel", "default");
  await settle();
  assert.equal(calls.some(([method]) => method === "DELETE"), false);
  agreed = true;
  tap(root, "data-rx-queue-cancel", "default");
  await settle();
  assert.deepEqual(calls.at(-1), ["DELETE", "/api/editor/send/cloud-queue?instance=default"]);
  assert.doesNotMatch(root.innerHTML, /queued for Plex cloud/);
});

test("a failed cancel keeps the cloud queue visible", async () => {
  const { root, page } = await cloudSend((url, opts) => (opts.method === "DELETE" ? { ok: false } : undefined));
  page.window.confirm = () => true;
  tap(root, "data-rx-queue-cancel", "default");
  await settle();
  assert.match(root.innerHTML, /18 titles queued for Plex cloud/);
});

test("queued titles are reported with the expected time", async () => {
  const { root } = await cloudSend((url) => (url.endsWith("/api/editor/send") ? { ok: true, confirmed: 6, queued: 14, results: [
    { provider: "PLEX", instance: "default", ok: true, result: { confirmed: 6, queued: 14, queue_seconds: 183, skipped: 0 } }] } : undefined));
  next(root);
  tap(root, "data-role", "send");
  await settle();
  assert.match(root.innerHTML, /14 titles queued for Plex cloud, written in the background in about 4 min/);
  assert.doesNotMatch(root.innerHTML, /skipped/);
});

const shared = (() => {
  const page = { window: { CW: {}, addEventListener() {} }, document: { documentElement: { dataset: {} }, addEventListener() {} } };
  vm.runInNewContext(readFileSync(new URL("../assets/js/item-actions.js", import.meta.url), "utf8"), page);
  return page.window.CW.ItemActions;
})();
const radarr = (extra = {}) => ({ kind: "radarr", instance: "default", label: "Radarr", uses: ["standard"], setup_needed: false, preselected: true, ...extra });
const sonarr = (extra = {}) => radarr({ kind: "sonarr", label: "Sonarr", ...extra });
const withDownloads = (servers, status, { providers = [account("TRAKT")], results = null, watched = null } = {}) => (url, opts) => {
  if (url.includes("/api/manual/providers")) return { ok: true, providers, downloads: url.includes("tmdb=") ? servers : [], download_options: true };
  if (url.includes("/api/requests/title")) return { ok: true, servers: status };
  if (url.includes("/api/requests/seasons")) return { ok: true, seasons: [1, 2].map((number) => ({ number, monitored: false, episodes: 8, available: 0 })) };
  if (url.includes("/api/requests/options")) return { ok: true, options: { root_folders: [{ path: "/a" }, { path: "/b" }], quality_profiles: [{ id: 4, name: "HD" }], tags: [{ id: 2, name: "kids" }] }, chosen: { root_folder: "/a", quality_profile_id: 4, tags: [], search: true } };
  if (url.includes("/api/requests/add")) return results?.(JSON.parse(opts.body)) || { ok: true, results: JSON.parse(opts.body).servers.map((row) => ({ provider: row.server.split(":")[0], instance: row.server.split(":")[1], ok: true, outcome: "added", reason: "", searching: true })) };
  if (url === "/api/manual/watched") return watched?.() || { ok: true, results: [{ provider: "TRAKT", instance: "default", outcome: { history: "saved" } }] };
  return null;
};
const added = (posts) => posts.filter((row) => row.url.includes("/api/requests/add")).map((row) => row.body);

test("Quick add shows no download option without a server", async () => {
  const { root, gets } = await mountQuickAdd({ item: movie }, [], { extra: withDownloads([], []), itemActions: shared });
  assert.doesNotMatch(root.innerHTML, /data-dl-toggle/);
  assert.equal(gets.some((url) => url.includes("/api/requests/")), false);
});

test("the download option is off, asks nothing until it is picked and is never remembered", async () => {
  const { root, gets, posts, saved } = await mountQuickAdd({ item: movie, action: "history" }, [], { extra: withDownloads([radarr()], [radarr({ state: "not_requested" })]), itemActions: shared, remembered: ["TRAKT:default"] });
  assert.match(root.innerHTML, /data-dl-toggle aria-pressed="false"/);
  assert.equal(gets.some((url) => url.includes("/api/requests/")), false);
  tap(root, "data-dl-toggle");
  await settle();
  for (const expected of ["details", "where", "download", "check"]) { next(root); assert.equal(step(root), expected); }
  assert.match(root.innerHTML, /Radarr<\/b><ul><li class="">.*?Adds it/s);
  tap(root, "data-role", "send");
  await settle();
  assert.equal(posts.filter((row) => row.url === "/api/manual/watched").length, 1);
  assert.deepEqual(added(posts).map((body) => [body.media_type, body.tmdb, body.background.op]), [["movie", "1", "download"]]);
  assert.match(root.innerHTML, /looking for a download now/);
  assert.match(root.innerHTML, /data-role="close">Done/);
  assert.doesNotMatch(saved["cw.manualWatched.actions"], /download/);
});

test("only downloading skips the account steps and starts on the server step", async () => {
  const { root, posts } = await mountQuickAdd({ item: movie, action: "download", direct: true, mode: "manage", download: "RADARR:default" }, [], { extra: withDownloads([radarr()], [radarr({ state: "requested", released: true })]), itemActions: shared, remembered: ["TRAKT:default"] });
  assert.equal(step(root), "download");
  assert.match(root.innerHTML, /data-dl-server="RADARR:default" role="switch" aria-checked="true"/);
  tap(root, "data-role", "send");
  await settle();
  assert.equal(posts.some((row) => row.url === "/api/manual/watched"), false);
  assert.deepEqual(added(posts)[0].servers, [{ server: "RADARR:default", op: "search" }]);
});

const searching = (servers, status, { kinds = ["movie", "show"], targets = true } = {}) => (url, opts) => {
  if (url.includes("/api/requests/servers")) return { ok: true, media_types: kinds };
  if (url.includes("/api/metadata/trending")) return { ok: true, results: url.includes("typ=show") ? [show] : [movie, { ...movie, tmdb: "2", title: "Heat" }] };
  if (!targets && url.includes("/api/manual/providers") && url.includes("tmdb=")) throw new Error("offline");
  return withDownloads(servers.filter((server) => !url.includes("tmdb=") || (server.kind === "sonarr") === url.includes("media_type=show")), status)(url, opts);
};

test("downloading without a title goes from search to the server and never touches the tracker actions", async () => {
  const servers = [radarr(), radarr({ instance: "uhd", label: "Radarr 4K", preselected: false })];
  const { root, posts, gets, saved } = await mountQuickAdd({ action: "download", queryType: "movie", download: "RADARR:uhd" }, [], {
    extra: searching(servers, servers.map((server) => ({ ...server, state: "not_requested" }))), itemActions: shared, remembered: ["TRAKT:default"],
    memory: { actions: { history: true, watchlist: true, rating: false, collection: false }, dateMode: "today" },
  });
  assert.equal(step(root), "search");
  assert.match(root.innerHTML, /<h2>Download<\/h2><p>Send it to Radarr/);
  tap(root, "data-pick", "trending:0");
  await settle();
  assert.equal(step(root), "download");
  assert.doesNotMatch(root.innerHTML, /data-action=|data-dl-toggle|data-provider-key|cw-mw-progress/);
  assert.match(root.innerHTML, /data-dl-server="RADARR:default" role="switch" aria-checked="false"/);
  assert.match(root.innerHTML, /data-dl-server="RADARR:uhd" role="switch" aria-checked="true"/);
  tap(root, "data-role", "change");
  assert.equal(step(root), "search");
  tap(root, "data-pick", "trending:1");
  await settle();
  assert.equal(step(root), "download");
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(posts.map((row) => row.url), ["/api/requests/add"]);
  assert.deepEqual(added(posts).map((body) => [body.media_type, body.tmdb, body.servers]), [["movie", "2", [{ server: "RADARR:uhd", op: "add" }]]]);
  assert.match(root.innerHTML, /data-role="close">Done/);
  assert.equal(gets.some((url) => url.startsWith("/api/profile/title?")), false);
  assert.equal(saved["cw.manualWatched.actions"], undefined);
});

test("downloading without a title only offers the types that have a server", async () => {
  const { root, posts } = await mountQuickAdd({ action: "download" }, [], { extra: searching([sonarr()], [sonarr({ state: "not_requested" })], { kinds: ["show"] }), itemActions: shared });
  assert.doesNotMatch(root.innerHTML, /data-type="movie"/);
  assert.match(root.innerHTML, /chip active" data-type="show"/);
  assert.match(root.innerHTML, /Send it to Sonarr/);
  await settle();
  tap(root, "data-pick", "trending:0");
  await settle();
  tap(root, "data-dl-mode", "pick");
  await settle();
  tap(root, "data-dl-season", "2");
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(added(posts)[0].servers, [{ server: "SONARR:default", op: "add", seasons: [2] }]);
});

test("downloading without a title stays on the server step when there is no server", async () => {
  for (const [targets, text] of [[true, /You can(&#39;|')t use Radarr/], [false, /could not be loaded/]]) {
    const { root, posts } = await mountQuickAdd({ action: "download" }, [], { extra: searching([], [], { kinds: [], targets }), itemActions: shared, remembered: ["TRAKT:default"] });
    tap(root, "data-pick", "trending:0");
    await settle();
    assert.equal(step(root), "download");
    assert.match(root.innerHTML, text);
    tap(root, "data-role", "send");
    await settle();
    assert.equal(posts.length, 0);
  }
});

test("a server that has the movie cannot be picked", async () => {
  const { root, posts } = await mountQuickAdd({ item: movie, action: "download", direct: true }, [], { extra: withDownloads([radarr()], [radarr({ state: "available" })]), itemActions: shared });
  assert.match(root.innerHTML, /data-dl-server="RADARR:default" role="switch" aria-checked="false" disabled/);
  tap(root, "data-role", "send");
  await settle();
  assert.equal(added(posts).length, 0);
});

test("a show on the server asks for seasons and skips complete ones", async () => {
  const status = [sonarr({ state: "partly_available", seasons: [{ number: 1, episodes: 8, available: 8 }, { number: 2, episodes: 8, available: 3 }, { number: 0, episodes: 2, available: 0 }] })];
  const { root, posts, gets } = await mountQuickAdd({ item: show, action: "download", direct: true }, [], { extra: withDownloads([sonarr()], status), itemActions: shared });
  assert.doesNotMatch(root.innerHTML, /data-dl-mode/);
  assert.match(root.innerHTML, /data-dl-season="1" aria-pressed="false" disabled/);
  assert.match(root.innerHTML, /data-role="send" disabled/);
  tap(root, "data-dl-seasons", "all");
  assert.match(root.innerHTML, /data-dl-season="0" aria-pressed="false"/);
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(added(posts)[0].servers, [{ server: "SONARR:default", op: "search", seasons: [2] }]);
  assert.equal(gets.some((url) => url.includes("/api/requests/seasons")), false);
});

test("a new show uses the server choice unless seasons are picked, with one-time options", async () => {
  const { root, posts, gets } = await mountQuickAdd({ item: show, action: "download", direct: true }, [], { extra: withDownloads([sonarr()], [sonarr({ state: "not_requested" })]), itemActions: shared });
  assert.equal(gets.some((url) => url.includes("/api/requests/seasons")), false);
  tap(root, "data-dl-mode", "pick");
  await settle();
  tap(root, "data-dl-season", "2");
  tap(root, "data-dl-options");
  await settle();
  root.change({ target: { value: "/b", matches: (selector) => selector === "[data-dl-field]", getAttribute: () => "root_folder" } });
  tap(root, "data-dl-tag", "2");
  tap(root, "data-dl-search");
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(added(posts)[0].servers, [{ server: "SONARR:default", op: "add", seasons: [2], options: { root_folder: "/b", quality_profile_id: 4, tags: [2], search: false } }]);
});

test("try again sends only the server that failed and never the watch again", async () => {
  let failing = true;
  const results = (body) => ({ ok: !failing, results: body.servers.map((row) => { const bad = failing && row.server === "RADARR:P01"; return { provider: "RADARR", instance: row.server.split(":")[1], ok: !bad, outcome: bad ? "failed" : "added", reason: bad ? "timeout" : "" }; }) });
  const servers = [radarr(), radarr({ instance: "P01", label: "Radarr 4K", uses: ["4k"], preselected: false })];
  const { root, posts } = await mountQuickAdd({ item: movie, action: "history" }, [], { extra: withDownloads(servers, servers.map((row) => ({ ...row, state: "not_requested" })), { results }), itemActions: shared, remembered: ["TRAKT:default"] });
  tap(root, "data-dl-toggle");
  await settle();
  next(root); next(root); next(root);
  assert.match(root.innerHTML, /data-dl-server="RADARR:P01" role="switch" aria-checked="false"/);
  tap(root, "data-dl-server", "RADARR:P01");
  next(root);
  tap(root, "data-role", "send");
  await settle();
  assert.match(root.innerHTML, /Radarr 4K could not be reached/);
  assert.match(root.innerHTML, /Try again/);
  failing = false;
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(added(posts).map((body) => body.servers.map((row) => row.server)), [["RADARR:default", "RADARR:P01"], ["RADARR:P01"]]);
  assert.equal(posts.filter((row) => row.url === "/api/manual/watched").length, 1);
  assert.match(root.innerHTML, /data-role="close">Done/);
});

test("a failed watch does not send the download twice", async () => {
  let watched = { ok: false, error: "broken" };
  const { root, posts } = await mountQuickAdd({ item: movie, action: "history" }, [], { extra: withDownloads([radarr()], [radarr({ state: "not_requested" })], { watched: () => watched }), itemActions: shared, remembered: ["TRAKT:default"] });
  tap(root, "data-dl-toggle");
  await settle();
  next(root); next(root); next(root); next(root);
  tap(root, "data-role", "send");
  await settle();
  watched = null;
  tap(root, "data-role", "send");
  await settle();
  assert.equal(added(posts).length, 1);
  assert.equal(posts.filter((row) => row.url === "/api/manual/watched").length, 2);
});

test("a download state is told in plain words", () => {
  const say = (row, isMovie = true) => shared.downloadState(row, isMovie).text;
  assert.equal(say({ state: "downloading", downloads: [{ percent: 42, time_left: "00:09:30" }] }), "42%, 10m left");
  assert.equal(say({ state: "downloading", downloads: [{ percent: 42, stuck: true }] }), "Download needs attention");
  assert.equal(say({ state: "requested", released: false }), "Waiting for release");
  assert.equal(say({ state: "partly_available", seasons: [{ number: 1, episodes: 8, available: 8 }, { number: 2, episodes: 8, available: 1 }] }, false), "1 of 2 seasons");
  assert.equal(say({ state: "partly_available", seasons: [{ number: 1, episodes: 8, available: 3 }] }, false), "3 of 8 episodes");
});

const evHeld = () => ({
  ok: true,
  synced: {
    present: [ref2("CROSSWATCH"), ref2("TRAKT"), ref2("SIMKL")],
    whole: { ids: { imdb: "tt1" }, present: [ref2("SIMKL")] },
    seasons: [{ season: 2, ids: {}, present: [ref2("TRAKT")] }],
    episodes: [[1, 1], [1, 2], [2, 1]].map(([season, episode]) => ({ season, episode, present: [ref2("CROSSWATCH"), ref2("TRAKT"), ref2("SIMKL")] })),
  },
  ratings: { rating: 8, present: [ref2("TRAKT")], seasons: [], episodes: [{ season: 1, episode: 1, rating: 9, present: [ref2("TRAKT")] }] },
  watchlist: { present: [ref2("TRAKT")] },
  collection: { present: [ref2("TRAKT")] },
});
const evTracker = (extra = {}) => ({ instance: "default", label: "Default", counts: { history: 4, ratings: 1, watchlist: 0, progress: 1, collection: 0 }, total: 6, titles: [{ title: "Star Trek", year: 1966, type: "show", total: 6, counts: { history: 4, ratings: 1, progress: 1 } }], unmatched: 0, returns_from: [ref2("TRAKT")], ...extra });
const evOpen = async ({ props = {}, trackers = [evTracker()], held = evHeld(), reply = null, targets = null } = {}) => {
  const jobs = [];
  const everyone = [account("CROSSWATCH"), account("TRAKT"), account("SIMKL")];
  const itemActions = { ...removeActions, targets: targets || (async () => ({ rows: everyone, others: [] })), removeItems: async () => {}, removeEverything: async (job) => { jobs.push(JSON.parse(JSON.stringify(job))); } };
  const extra = (url) => url.includes("/api/tracker/titles/preview") ? (reply || { ok: true, titles: 1, trackers }) : null;
  const mounted = await mountQuickAdd({ action: "history", mode: "remove", removeKind: "everything", item: show, ...props }, everyone, { held, itemActions, extra });
  await settle();
  return { ...mounted, jobs, r: mounted.root, previews: () => mounted.posts.filter((row) => row.url.includes("/api/tracker/titles/preview")) };
};

test("Everything says so when the accounts cannot be checked", async () => {
  const { r } = await evOpen({ trackers: [], targets: async () => { throw new Error("offline"); } });
  assert.doesNotMatch(r.innerHTML, /data-ev-row/);
  assert.match(r.innerHTML, /cw-mw-eps-state">Could not check your accounts/);
  next(r);
  assert.equal(step(r), "details");
});

test("Everything is not offered when only a library holds the title", async () => {
  const library = (...refs) => ({ ok: true, collection: { present: refs } });
  const plex = await evOpen({ trackers: [], held: library(ref2("TRAKT")) });
  assert.doesNotMatch(plex.r.innerHTML, /data-remove-kind="everything"/);
  const own = await evOpen({ held: library(ref2("TRAKT"), ref2("CROSSWATCH")) });
  assert.match(own.r.innerHTML, /data-remove-kind="everything"/);
});

test("Everything says so when no account can remove the title", async () => {
  const held = { ok: true, watchlist: { present: [ref2("TRAKT")] } };
  const { r } = await evOpen({ trackers: [], held, targets: async (feature) => ({ rows: feature === "ratings" ? [account("SIMKL")] : [], others: [] }) });
  assert.match(r.innerHTML, /cw-mw-eps-state">None of your accounts can remove this/);
});

test("Everything waits for the accounts before it lists anything", async () => {
  const { r } = await evOpen({ targets: () => new Promise(() => {}) });
  assert.doesNotMatch(r.innerHTML, /data-ev-row/);
  assert.match(r.innerHTML, /cw-mw-eps-state">Checking/);
});

test("Everything starts with only CW Tracker on and names every type", async () => {
  const { r, jobs, posts, previews } = await evOpen();
  assert.equal(step(r), "details");
  assert.match(r.innerHTML, /data-remove-kind="everything" role="radio" aria-checked="true"/);
  for (const feature of ["history", "ratings", "watchlist", "progress"]) assert.match(r.innerHTML, new RegExp(`data-ev-row="${feature}"`));
  assert.doesNotMatch(r.innerHTML, /data-ev-row="collection"/);
  assert.deepEqual(JSON.parse(JSON.stringify(previews()[0].body.items)), [{ type: "show", title: "Star Trek", year: 1966, ids: { tmdb: "655" } }]);
  next(r);
  assert.equal(step(r), "where");
  assert.match(r.innerHTML, /data-rm-ref="CROSSWATCH:default" role="switch" aria-checked="true"/);
  assert.match(r.innerHTML, /data-rm-ref="TRAKT:default" role="switch" aria-checked="false"/);
  assert.match(r.innerHTML, /4 watches, 1 rating, 1 resume point/);
  next(r);
  assert.equal(step(r), "check");
  assert.match(r.innerHTML, /The next sync can add this again from Trakt/);
  assert.doesNotMatch(r.innerHTML, /undo this for/);
  assert.equal(posts.length, 1);
  tap(r, "data-role", "send");
  await settle();
  assert.deepEqual(jobs[0].trackers.map((row) => [row.instance, row.total]), [["default", 6]]);
  assert.deepEqual(jobs[0].groups.map((group) => group.entries.length), [0, 0, 0]);
});

test("Everything on other accounts takes history, ratings and watchlist without doubling episodes", async () => {
  const { r, jobs } = await evOpen();
  next(r);
  tap(r, "data-rm-ref", "TRAKT:default");
  tap(r, "data-rm-ref", "SIMKL:default");
  next(r);
  assert.match(r.innerHTML, /You can&#39;t undo this for Trakt, Simkl|You can't undo this for Trakt, Simkl|You can&#39;t undo this for Simkl, Trakt/);
  assert.doesNotMatch(r.innerHTML, /The next sync can add this again/);
  tap(r, "data-role", "send");
  await settle();
  const sent = Object.fromEntries(jobs[0].groups.map((group) => [group.feature, group.entries.map((entry) => [entry.ref.provider, entry.item.type, entry.item.season ?? null, entry.item.episode ?? null])]));
  assert.deepEqual(jobs[0].groups.map((group) => group.feature), ["ratings", "history", "watchlist"]);
  assert.deepEqual(sent.history.sort(), [["SIMKL", "show", null, null], ["TRAKT", "episode", 1, 1], ["TRAKT", "episode", 1, 2], ["TRAKT", "season", 2, null]].sort());
  assert.deepEqual(sent.ratings, [["TRAKT", "show", null, null], ["TRAKT", "episode", 1, 1]]);
  assert.deepEqual(sent.watchlist, [["TRAKT", "show", null, null]]);
});

test("Everything never switches on a tracker that is not in this Hub", async () => {
  const other = evTracker({ instance: "CW-P02", label: "Bob" });
  const { r } = await evOpen({ trackers: [evTracker(), other] });
  next(r);
  assert.doesNotMatch(r.innerHTML, /data-rm-ref="CROSSWATCH:CW-P02"[^>]*aria-checked="true"/);
  assert.match(r.innerHTML, /data-rm-ref="CROSSWATCH:default" role="switch" aria-checked="true"/);
});

test("Everything is not offered for one season or episode", async () => {
  const { r, previews } = await evOpen({ props: { season: 1, episode: 1 } });
  assert.doesNotMatch(r.innerHTML, /data-remove-kind="everything"/);
  assert.equal(previews().length, 0);
});

test("Everything stays blocked while CW Tracker cannot be checked", async () => {
  const { r, jobs } = await evOpen({ reply: { ok: false, error: "tracker_unreadable" } });
  assert.match(r.innerHTML, /Could not check your accounts/);
  next(r);
  assert.equal(step(r), "details");
  assert.equal(jobs.length, 0);
});

const evRows = async ({ providers = [{ ...account("TRAKT"), matched: 2, count: 2 }], trackers = [evTracker({ unmatched: 1 })], reply = null, ctx = {} } = {}) => {
  const jobs = [];
  const calls = [];
  const rows = [1, 2].map((episode) => ({ type: "episode", title: "Star Trek", season: 1, episode, show_ids: { tmdb: "655" }, present: [ref2("CROSSWATCH"), ref2("TRAKT")] }));
  const extra = (url, opts) => {
    if (opts.method === "POST") calls.push([url, JSON.parse(opts.body)]);
    if (url.includes("/api/editor/send/preview")) return { ok: true, preview_id: "pv", providers };
    if (url.includes("/api/tracker/titles/preview")) return reply || { ok: true, titles: 1, trackers };
    return null;
  };
  let pageRef = null;
  const cleared = [];
  const rowCtx = rowsCtx({ state: { kind: "history" }, operation: "remove", wholeTitles: true, clearSelection: () => cleared.push("cleared"), loadState: async () => cleared.push("loaded"),
    fetchJSON: async (url, opts) => { while (!pageRef) await new Promise((resolve) => setTimeout(resolve, 0)); return (await pageRef.fetch(url, opts)).json(); },
    rowToSendItem: ({ present, ...row }) => row, selectedRowsForSend: (op) => (op === "remove" ? rows : []), ...ctx });
  const mounted = await mountQuickAdd({ mode: "rows", rowsCtx: rowCtx }, [], { extra, itemActions: { removeEverything: async (job) => { jobs.push(job); await job.onChanged(); } } });
  pageRef = mounted.page;
  await settle();
  return { r: mounted.root, jobs, calls, cleared };
};

test("selected rows can become whole titles in CW Tracker, with the full count before the last button", async () => {
  const { r, jobs, calls, cleared } = await evRows();
  assert.equal(step(r), "check");
  assert.match(r.innerHTML, /data-rx-all="false" role="radio" aria-checked="true"/);
  tap(r, "data-rx-all", "true");
  await settle();
  assert.equal(step(r), "where");
  assert.match(r.innerHTML, /data-rx-ref="CROSSWATCH:default" role="switch" aria-checked="true"/);
  assert.doesNotMatch(r.innerHTML, /data-rx-ref="TRAKT:default"/);
  next(r);
  assert.match(r.innerHTML, /Star Trek \(1966\) · 4 watches, 1 rating, 1 resume point/);
  assert.match(r.innerHTML, /1 title isn(&#39;|')t in this tracker/);
  tap(r, "data-role", "send");
  await settle();
  assert.equal(jobs.length, 1);
  assert.equal(jobs[0].items.length, 2);
  assert.equal(jobs[0].trackers[0].total, 6);
  assert.deepEqual(cleared, ["cleared", "loaded"]);
  assert.deepEqual(calls.filter(([url]) => url.endsWith("/api/editor/send")), []);
});

test("going back from Everything restores the normal removal of the selected rows", async () => {
  const { r, calls } = await evRows();
  tap(r, "data-rx-all", "true");
  await settle();
  tap(r, "data-rx-all", "false");
  await settle();
  assert.equal(step(r), "check");
  tap(r, "data-role", "send");
  await settle();
  const sent = calls.find(([url]) => url.endsWith("/api/editor/send"))[1];
  assert.deepEqual([sent.operation, sent.kind, sent.items.length], ["remove", "history", 2]);
});

test("too many titles are refused and the Editor does not offer Everything", async () => {
  const many = await evRows({ reply: { ok: false, error: "too_many_titles", limit: 500 } });
  tap(many.r, "data-rx-all", "true");
  await settle();
  assert.match(many.r.innerHTML, /up to 500 titles/);
  next(many.r);
  assert.equal(step(many.r), "where");
  const editor = await evRows({ ctx: { wholeTitles: undefined } });
  assert.doesNotMatch(editor.r.innerHTML, /data-rx-all/);
});
