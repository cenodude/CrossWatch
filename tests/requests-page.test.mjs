/* tests/requests-page.test.mjs */
/* CrossWatch - My requests page grouping, order and lead title */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import { arrange, hero, keepSeen, notAsked, partOf, progressOf } from "../assets/js/requests/model.js";

const FILMS = "RADARR:default";
const SHOWS = "SONARR:default";
const NOW = Date.parse("2026-12-26T12:00:00Z");
const row = (id, tmdb, extra = {}) => ({ id, server: FILMS, owner: "admin", mine: true, media: { type: "movie", tmdb, tvdb: 0, title: `Title ${tmdb}`, year: 2000 }, seasons: [], episodes: [], via: "", asked_at: id, state: "requested", have: 0, total: 0, more: false, date: "", done_at: 0, ...extra });
const show = (id, tmdb, extra = {}) => ({ ...row(id, tmdb, extra), server: SHOWS, media: { type: "show", tmdb, tvdb: 5, title: `Show ${tmdb}`, year: 2000 } });
const live = (id, state, extra = {}) => ({ id, state, size: 100, left: 50, speed: 0, seconds: 60, episodes: [], ...extra });
const where = (rows, now = [], seen = []) => Object.fromEntries(Object.entries(arrange(rows, new Map(now.map((entry) => [entry.id, entry])), new Map(seen.map((entry) => [entry.id, entry])))).map(([name, groups]) => [name, groups.map((group) => group.row.id)]).filter(([, ids]) => ids.length));

test("each request lands in the section that says how far it is", () => {
  const ready = { state: "available", have: 1, total: 1 };
  assert.deepEqual(where([row(1, 1), row(2, 2, { state: "waiting", date: "2027-01-02" }), row(3, 3, ready), row(4, 4, { state: "not_monitored" }), row(5, 5, { state: "not_requested" }), row(6, 6), row(7, 7), row(8, 8, ready)],
    [live(6, "downloading"), live(7, "problem")], [{ id: 8, left: 0 }]),
  { coming: [6], wrong: [7, 5, 4], ready: [3], soon: [2], looking: [1], done: [8] });
});

test("a show stays in view while episodes are still to come", () => {
  const partly = { state: "partly_available", have: 3, total: 8 };
  const running = { state: "available", have: 8, total: 8, more: true, date: "2027-01-02" };
  assert.deepEqual(where([show(1, 1, partly), show(2, 2, partly), show(3, 3, running), show(4, 4, running)], [], [{ id: 2, left: 0 }, { id: 4, left: 0 }]), { ready: [3, 1], looking: [2], soon: [4] });
});

test("one title asked by two people is one group, the furthest one leads", () => {
  const found = arrange([row(1, 9, { owner: "p:a" }), row(2, 9)], new Map([[1, live(1, "queued")]]), new Map());
  assert.equal(found.coming.length, 1);
  assert.deepEqual([found.coming[0].owners, found.coming[0].ids, found.coming[0].asked], [["p:a", "admin"], [1, 2], 2]);
  assert.equal(found.looking.length, 0);
});

test("the large card shows what comes first, then what is ready, then what is next", () => {
  const pick = (rows, now = [], lead = "") => { const top = hero(arrange(rows, new Map(now.map((entry) => [entry.id, entry])), new Map()), lead, "2026-12-26"); return top && [top.kind, top.group.row.id]; };
  const ready = row(3, 3, { state: "available", have: 1, total: 1, done_at: 5 });
  assert.deepEqual(pick([row(1, 1), row(2, 2), ready], [live(1, "queued"), live(2, "downloading")]), ["coming", 2]);
  assert.deepEqual(pick([row(1, 1), row(2, 2)], [live(1, "queued"), live(2, "downloading")], `${FILMS}|movie:1`), ["coming", 1]);
  assert.deepEqual(pick([row(1, 1), ready]), ["ready", 3]);
  assert.deepEqual(pick([row(1, 1, { state: "waiting", date: "2026-12-01" }), row(2, 2, { state: "waiting", date: "2027-01-01T00:00:00Z" })]), ["soon", 2]);
  assert.deepEqual(pick([row(1, 1)]), ["looking", 1]);
  assert.equal(pick([]), null);
});

test("progress keeps moving between two answers, but never runs past them", () => {
  const entry = { ...live(1, "downloading", { size: 1000, left: 500, speed: 10, seconds: 50 }), seenAt: NOW };
  assert.deepEqual(progressOf(entry, NOW + 20000), { percent: 70, seconds: 30 });
  assert.equal(Math.round(progressOf(entry, NOW + 900000).percent), 99);
  assert.equal(progressOf({ ...entry, state: "paused" }, NOW + 20000).percent, 50);
  assert.equal(keepSeen([entry], [{ ...entry, seenAt: undefined }], NOW + 5000)[0].seenAt, NOW);
  assert.equal(keepSeen([entry], [{ ...entry, left: 400 }], NOW + 5000)[0].seenAt, NOW + 5000);
});

test("a title opens at the episode that matters", () => {
  assert.deepEqual(partOf({ row: show(1, 1), seen: { left: 2, season: 1, episode: 4 } }), { season: 1, episode: 4 });
  assert.deepEqual(partOf({ row: show(1, 1, { episodes: [[2, 3]] }) }), { season: 2, episode: 3 });
  assert.deepEqual(partOf({ row: show(1, 1, { seasons: [2] }) }), { season: 2 });
  assert.equal(partOf({ row: row(1, 1) }), null);
});

test("ideas leave out what was asked for already and what no server takes", () => {
  const items = [{ type: "movie", tmdb: "1" }, { type: "movie", tmdb: "2" }, { type: "show", tmdb: "3" }];
  assert.deepEqual(notAsked(items, [row(1, 1), row(2, 2, { mine: false })], new Set(["movie"])).map((item) => item.tmdb), ["2"]);
});
