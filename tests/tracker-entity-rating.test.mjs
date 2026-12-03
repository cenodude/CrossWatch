/* tests/tracker-entity-rating.test.mjs */
/* CrossWatch - Tracker card actions from media details */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import vm from "node:vm";
import { readFileSync } from "node:fs";

const source = readFileSync(new URL("../assets/js/tracker.js", import.meta.url), "utf8");
const part = (from, to) => source.slice(source.indexOf(from), source.indexOf(to));
const cardCode = part("  function cardView(", "  function previewCard(");
const deleteCode = part("  async function deleteKeys(", "  async function undo(");
const plain = (value) => JSON.parse(JSON.stringify(value ?? null));

function cards() {
  const sheets = [], logs = [], opened = [], actions = [], rates = [], quick = [];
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
    openRate: (target) => rates.push(target),
    titleItem: () => ({ type: "show", tmdb: "95396", title: "Severance", year: 2022 }),
    trackerQuickAdd: (props) => quick.push(props),
    logFromTitle: (item) => logs.push({ quick: item }),
    quickStatus: () => {},
    openTitleRemoval: () => {},
    detailAction: (action) => actions.push(action),
  });
  vm.runInContext(cardCode, context);
  return { context, sheets, logs, opened, actions, rates, quick };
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

  assert.deepEqual(plain(f.rates), [{ type: "season", season: 2 }]);
  assert.deepEqual(plain(f.actions), ["rate"]);
  assert.deepEqual(plain(f.logs[0]), { quick: { season: 1, episode: 3 } });
  assert.deepEqual(plain(f.quick), [{ item: { type: "show", tmdb: "95396", title: "Severance", year: 2022 }, mode: "manage", action: "history", direct: true, start: "details", season: 2 }]);
  assert.deepEqual(plain(f.sheets[0]), ["delete", { keys: ["tmdb:95396#s01e02"], feature: "history" }]);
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
