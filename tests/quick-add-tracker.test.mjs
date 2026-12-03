/* tests/quick-add-tracker.test.mjs */
/* CrossWatch - Quick add opened from the Tracker writes only to that Tracker and keeps quick actions on one screen */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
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

const tracker = { instance: "default", watchlistKey: "" };
const cw = (instance = "default") => account("CROSSWATCH", { instance, rewatch_write: true, ratings_types: { show: true, season: true, episode: true }, rating_scale: half });
const accounts = () => [account("TRAKT"), cw(), cw("other")];
const body = (posts, url) => posts.find((post) => post.url.includes(url))?.body;

test("from the Tracker only this Tracker is offered and the where and check steps are skipped", async () => {
  const { root } = await mountQuickAdd({ tracker, action: "history", item: movie }, accounts());
  assert.equal(step(root), "what");
  next(root);
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /data-role="send"/);
  assert.doesNotMatch(root.innerHTML, /data-role="next"/);
  assert.doesNotMatch(root.innerHTML, /TRAKT|CROSSWATCH:other/);
});

test("rating from the Tracker saves on one tap to this Tracker only", async () => {
  const { root, posts } = await mountQuickAdd({ tracker, item: movie, mode: "rate", action: "rating", direct: true, quick: "rate" }, accounts());
  assert.doesNotMatch(root.innerHTML, /data-role="next"|cw-mw-progress/);
  assert.match(root.innerHTML, /data-rating="8"/);
  tap(root, "data-rating", "8");
  await settle();
  const sent = body(posts, "/api/manual/watched");
  assert.deepEqual(sent.providers, [{ provider: "CROSSWATCH", instance: "default" }]);
  assert.equal(sent.rating, 8);
  assert.deepEqual(sent.actions, { history: false, watchlist: false, rating: true, collection: false });
});

test("an unrated title starts without a preselected score", async () => {
  const { root } = await mountQuickAdd({ tracker, item: movie, mode: "rate", action: "rating", direct: true, quick: "rate" }, accounts());
  assert.doesNotMatch(root.innerHTML, /cw-mw-star is-lit/);
});

test("logging an episode from the Tracker is one screen with season, episode and when", async () => {
  const { root, posts } = await mountQuickAdd({ tracker, item: show, action: "history", direct: true, quick: "watch", season: 1, episode: 2 }, accounts());
  assert.match(root.innerHTML, /data-quick-season/);
  assert.match(root.innerHTML, /data-quick-episode/);
  assert.match(root.innerHTML, /data-date-mode="release"/);
  assert.doesNotMatch(root.innerHTML, /data-date-mode="range"|data-role="next"/);
  tap(root, "data-role", "send");
  await settle();
  const sent = body(posts, "/api/manual/watched");
  assert.deepEqual(sent.providers, [{ provider: "CROSSWATCH", instance: "default" }]);
  assert.deepEqual(sent.episodes.map((row) => [row.season, row.episode]), [[1, 2]]);
});

test("watches on other accounts do not count as watched in this Tracker", async () => {
  const held = { ok: true, synced: { present: [{ provider: "TRAKT", instance: "default" }] } };
  const { root } = await mountQuickAdd({ tracker, item: movie, action: "history", direct: true, quick: "watch" }, accounts(), { held });
  assert.match(root.innerHTML, /Not watched yet/);
});

test("changing dates moves the picked watches in this Tracker with its revision", async () => {
  const held = { ok: true, synced: { present: [], episodes: [{ season: 1, episode: 2, present: [{ provider: "CROSSWATCH", instance: "default" }] }] } };
  const editor = { ok: true, revision: "r7", plays: [{ season: 1, episode: 2, date: "2026-01-02T20:00:00Z" }, { season: 1, episode: 2, date: "2026-02-02T20:00:00Z" }] };
  const { root, posts } = await mountQuickAdd({ tracker, item: show, mode: "manage" }, accounts(), {
    held,
    extra: (url) => url.includes("/api/tracker/watch-editor") ? editor : url.includes("/api/tracker/history/bulk") ? { ok: true, batch: "b9", count: 1 } : null,
  });
  assert.match(root.innerHTML, /data-redate-mode/);
  tap(root, "data-redate-mode");
  await settle();
  next(root);
  assert.equal(step(root), "details");
  assert.match(root.innerHTML, /data-redate-ep="1:2"/);
  tap(root, "data-redate-ep", "1:2");
  next(root);
  assert.equal(step(root), "when");
  assert.match(root.innerHTML, /data-redate-scope="all"/);
  next(root);
  assert.equal(step(root), "check");
  tap(root, "data-role", "send");
  await settle();
  const sent = body(posts, "/api/tracker/history/bulk");
  assert.equal(sent.action, "dates");
  assert.equal(sent.revision, "r7");
  assert.equal(sent.scope, "latest");
  assert.equal(sent.provider_instance, "default");
  assert.deepEqual(sent.episodes.map((row) => [row.season, row.episode]), [[1, 2]]);
  assert.match(sent.episodes[0].watched_at, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/);
});

test("Change dates is only offered from the Tracker", async () => {
  const held = { ok: true, synced: { present: [], episodes: [{ season: 1, episode: 2, present: [{ provider: "CROSSWATCH", instance: "default" }] }] } };
  const { root } = await mountQuickAdd({ item: show, mode: "manage" }, accounts(), { held, remembered: ["CROSSWATCH:default"] });
  assert.doesNotMatch(root.innerHTML, /data-redate-mode/);
});
