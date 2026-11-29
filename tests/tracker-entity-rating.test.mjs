/* tests/tracker-entity-rating.test.mjs */
/* CrossWatch - Tracker ratings for the exact title, season or episode and card actions from media details */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import vm from "node:vm";
import { readFileSync } from "node:fs";

const source = readFileSync(new URL("../assets/js/tracker.js", import.meta.url), "utf8");
const part = (from, to) => source.slice(source.indexOf(from), source.indexOf(to));
const ratingCode = part("  function rateTarget(", "  function wireRatingPreview(") + part("  function rateItem(", "  async function toggleWatchlist(");
const cardCode = part("  function cardView(", "  function previewCard(");
const deleteCode = part("  async function deleteKeys(", "  async function undo(");
const plain = (value) => JSON.parse(JSON.stringify(value ?? null));

function ratings(target, { fail = null } = {}) {
  const calls = [], written = [];
  const state = {
    instance: "default",
    title: {
      show: true,
      title: { title: "Severance", year: 2022 },
      ratings: [
        { key: "tmdb:95396#s01e02", type: "episode", season: 1, episode: 2, rating: 6 },
        { key: "tmdb:95396#season:2", type: "season", season: 2, rating: 5 },
        { key: "tmdb:95396#show", type: "show", rating: 8 },
      ],
    },
  };
  const sheet = { rateTarget: target, busy: false, error: "" };
  const context = vm.createContext({
    state, sheet, calls, written,
    T: (key, vars) => (vars ? `${key}:${JSON.stringify(vars)}` : key),
    headItem: () => ({ type: "show", title: "Severance", year: 2022, ids: { tmdb: "95396" } }),
    getJSON: async (url, body) => { calls.push([url, body]); if (fail) throw fail; return { ok: true, batch: "b1" }; },
    afterWrite: async (data, text) => { written.push(text); },
    renderSheet: () => {},
    writeError: (err) => `error:${err.code}`,
  });
  vm.runInContext(ratingCode, context);
  return { context, state, sheet, calls, written };
}

test("an episode rating edits only that episode's record", async () => {
  const f = ratings({ type: "episode", season: 1, episode: 2 });
  await vm.runInContext("rate(7)", f.context);

  assert.deepEqual(plain(f.calls), [["/api/tracker/edit", { feature: "ratings", provider_instance: "default", key: "tmdb:95396#s01e02", changes: { rating: 7 } }]]);
  assert.equal(f.calls.some(([url]) => url.includes("history")), false);
  assert.match(f.written[0], /Severance · S01E02/);
});

test("a new season rating is added for that season without an episode or show rating", async () => {
  const f = ratings({ type: "season", season: 1 });
  await vm.runInContext("rate(7.5)", f.context);

  assert.deepEqual(plain(f.calls), [["/api/tracker/add", { feature: "ratings", provider_instance: "default", item: { type: "season", series_title: "Severance", series_year: 2022, show_ids: { tmdb: "95396" }, season: 1, rating: 7.5 } }]]);
});

test("the title rating ignores episode and season ratings listed before it", async () => {
  const f = ratings(null);
  await vm.runInContext("rate(9)", f.context);
  assert.equal(f.calls[0][1].key, "tmdb:95396#show");

  await vm.runInContext("unrate()", f.context);
  assert.deepEqual(plain(f.calls[1]), ["/api/tracker/delete", { feature: "ratings", provider_instance: "default", keys: ["tmdb:95396#show"] }]);
});

test("removing a season rating that does not exist sends nothing", async () => {
  const f = ratings({ type: "season", season: 1 });
  await vm.runInContext("unrate()", f.context);
  assert.equal(f.calls.length, 0);
});

test("a refused rating keeps the sheet open with the reason", async () => {
  const f = ratings({ type: "episode", season: 1, episode: 2 }, { fail: { code: "sync_running" } });
  await vm.runInContext("rate(7)", f.context);

  assert.equal(f.written.length, 0);
  assert.equal(f.sheet.busy, false);
  assert.equal(f.sheet.error, "error:sync_running");
});

test("episode and season ratings are never written for a movie", async () => {
  const f = ratings({ type: "episode", season: 1, episode: 2 });
  f.state.title.show = false;
  await vm.runInContext("rate(7)", f.context);
  assert.equal(f.calls.length, 0);
});

function cards() {
  const sheets = [], logs = [], opened = [], actions = [];
  const state = {
    ref: { feature: "history", key: "tmdb:95396#s01e02" },
    title: { show: true, title: { title: "Severance", year: 2022, art: { tmdb: "95396" } }, plays: [{ key: "tmdb:95396#s01e02", type: "episode", season: 1, episode: 2 }], ratings: [], watchlist: [{ key: "tmdb:95396#show" }] },
  };
  const context = vm.createContext({
    state, sheets, logs, opened, actions,
    sheet: { mode: "" },
    findRecord: (key, feature) => (state.title[feature === "history" ? "plays" : feature] || []).find((row) => row.key === key) || null,
    cardItem: () => ({ type: "show", ids: { tmdb: "95396" } }),
    canCard: () => true,
    closeSheet: () => {},
    instanceLabel: () => "Default",
    cardModal: () => ({ open: (item, options) => opened.push(options), close() {} }),
    headItem: () => ({ type: "show", title: "Severance", year: 2022, ids: { tmdb: "95396" } }),
    openSheet: (mode, extra) => sheets.push([mode, extra]),
    openLog: (prefill) => logs.push(prefill),
    logFromTitle: (item) => logs.push({ quick: item }),
    quickStatus: () => {},
    openTitleRemoval: () => {},
    detailAction: (action) => actions.push(action),
  });
  vm.runInContext(cardCode, context);
  return { context, sheets, logs, opened, actions };
}

test("opening details from an episode watch opens that episode", () => {
  const f = cards();
  vm.runInContext("openCard()", f.context);
  assert.deepEqual(plain(f.opened[0].view), { season: 1, episode: 2 });
});

test("media detail actions reach the exact tracker sheets", () => {
  const f = cards();
  vm.runInContext('cardAction("rate", { type: "season", season: 2 })', f.context);
  vm.runInContext('cardAction("rate", "")', f.context);
  vm.runInContext('cardAction("watch", { season: 1, episode: 3 })', f.context);
  vm.runInContext('cardAction("watches", { season: 2 })', f.context);
  vm.runInContext('cardAction("delete", "tmdb:95396#s01e02")', f.context);

  assert.deepEqual(plain(f.sheets[0]), ["rate", { rateTarget: { type: "season", season: 2 } }]);
  assert.deepEqual(plain(f.actions), ["rate"]);
  assert.deepEqual(plain(f.logs[0]), { quick: { season: 1, episode: 3 } });
  const guided = f.logs[1];
  assert.equal(guided.advanced, true);
  assert.equal(guided.action, null);
  assert.equal(guided.focusSeason, 2);
  assert.deepEqual([...guided.expanded], [2]);
  assert.deepEqual(plain(f.sheets[1]), ["delete", { keys: ["tmdb:95396#s01e02"], feature: "history" }]);
});

function deletes({ open, show = false }) {
  const refs = [];
  const state = { instance: "default", picked: new Set(), ref: { feature: "history", key: "tmdb:949" }, title: { show, show_key: show ? "tmdb:95396" : null, note_key: "tmdb:949" } };
  const context = vm.createContext({
    state, refs,
    sheet: { busy: false, error: "" },
    T: (key) => key,
    plural: (count, one) => `${count} ${one}`,
    renderSheet: () => {},
    closeSheet: () => {},
    writeError: (err) => err.code,
    undo: () => {},
    toast: { show: () => {} },
    cardModal: () => ({ isOpen: () => open }),
    getJSON: async () => ({ ok: true, count: 1, batch: "b1" }),
    refresh: async () => { refs.push(state.ref); },
  });
  vm.runInContext(deleteCode, context);
  return { context, refs };
}

test("deleting the watch the open details came from keeps the details on that title", async () => {
  const movie = deletes({ open: true });
  await vm.runInContext('deleteKeys(["tmdb:949"], "history")', movie.context);
  assert.deepEqual(plain(movie.refs[0]), { note: "tmdb:949", fromCard: true });

  const show = deletes({ open: true, show: true });
  await vm.runInContext('deleteKeys(["tmdb:949"], "history")', show.context);
  assert.deepEqual(plain(show.refs[0]), { show: "tmdb:95396", fromCard: true });

  const closed = deletes({ open: false });
  await vm.runInContext('deleteKeys(["tmdb:949"], "history")', closed.context);
  assert.equal(closed.refs[0], null);
});
