/* tests/downloads-page.test.mjs */
/* CrossWatch - Downloads page grouping, progress and calendar rules */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import { arrivals, comingItems, dayAfter, disks, groupActivity, groupLog, groupMissing, groupProgress, groupTransfers, keepSamples, leftNow, newArrivals, nextUp, problems, upcomingDays } from "../assets/js/downloads/model.js";

const GB = 1024 ** 3;
const NOW = Date.parse("2026-12-26T12:00:00Z");
const films = { id: "RADARR:default", media_type: "movie" };
const shows = { id: "SONARR:default", media_type: "show" };
const movie = (tmdb, title = "Heat") => ({ type: "movie", tmdb, title, year: 1995 });
const episode = (tmdb, season, number, title = "Silo") => ({ type: "show", tmdb, title, season, episode: number, episode_title: `Part ${number}` });
const transfer = (id, media, extra = {}) => ({ key: `k${id}`, id, media, name: `release ${id}`, episodes: media.type === "show" ? [media] : [], items: [id * 10], state: "downloading", size: 10 * GB, left: 5 * GB, seconds: 100, speed: 0, problem: null, ...extra });

test("downloads of one show are one group with its own progress", () => {
  const queues = new Map([[shows.id, { transfers: [transfer(1, episode(7, 1, 2)), transfer(2, episode(7, 1, 1), { left: 0, seconds: 0 })] }], [films.id, { transfers: [transfer(3, movie(9), { state: "queued" })] }]]);
  const groups = groupTransfers([films, shows], queues);
  assert.deepEqual(groups.map((group) => [group.media.tmdb, group.transfers.length, group.state]), [[7, 2, "downloading"], [9, 1, "queued"]]);
  assert.deepEqual(groups[0].episodes.map((part) => part.episode), [1, 2]);
  assert.equal(groupProgress(groups[0], 0).percent, 75);
});

test("progress moves on between two reads and never passes the end", () => {
  const row = transfer(1, movie(9), { left: 4 * GB, speed: GB / 100 });
  const [first] = keepSamples([], [row], NOW);
  const [again] = keepSamples([first], [{ ...row }], NOW + 10000);
  assert.equal(again.seenAt, NOW);
  assert.equal(leftNow(again, NOW + 100000).left, 3 * GB);
  assert.ok(leftNow(again, NOW + 9e6).left > 0);
  assert.equal(leftNow({ ...again, state: "paused" }, NOW + 100000).left, 4 * GB);
});

test("problems with a one-click fix come first", () => {
  const queues = new Map([[films.id, { transfers: [transfer(1, movie(1), { problem: { code: "unknown", fix: "" } }), transfer(2, movie(2), { problem: { code: "worse", fix: "remove" } }), transfer(3, movie(3), { problem: { code: "dead", fix: "retry" } }), transfer(4, movie(4))] }]]);
  assert.deepEqual(problems([films], queues).map((row) => row.transfer.id), [3, 2, 1]);
});

test("new arrivals are grouped per show and watched ones are counted, not shown", () => {
  const row = (id, media, hours, watched = false) => ({ id, media, at: new Date(NOW - hours * 3600000).toISOString(), quality: "WEBDL-1080p", watched });
  const found = new Map([[shows.id, { arrivals: [row(1, episode(7, 1, 2), 1), row(2, episode(7, 1, 1), 2), row(3, episode(7, 1, 1), 5), row(4, episode(8, 1, 1), 3, true), row(5, episode(9, 1, 1), 24 * 60)] }]]);
  const { groups, hidden } = arrivals([shows], found, { now: NOW });
  assert.deepEqual(groups.map((group) => [group.media.tmdb, group.episodes.map((part) => part.episode)]), [[7, [1, 2]]]);
  assert.equal(hidden, 1);
  assert.equal(arrivals([shows], found, { now: NOW, watched: true }).groups.length, 2);
});

test("only servers that were read before can have something new", () => {
  const found = new Map([[films.id, { arrivals: [{ id: 5 }, { id: 6 }] }], [shows.id, { arrivals: [{ id: 5 }, { id: 9 }] }]]);
  const ids = (before) => [...newArrivals(before, found)].map(([id, data]) => [id, data.arrivals.map((row) => row.id)]);
  assert.deepEqual(ids(new Map([[films.id, new Set([6])], [shows.id, new Set([5])]])), [[films.id, [5]], [shows.id, [9]]]);
  assert.deepEqual(ids(new Map([[shows.id, new Set([5])]])), [[shows.id, [9]]]);
  assert.deepEqual(ids(new Map()), []);
});

test("the calendar shows a title once per day and counts its episodes", () => {
  const row = (media, at, step = "episode") => ({ media, at, step, have: false });
  const found = new Map([[shows.id, { upcoming: [row(episode(7, 1, 1), "2026-12-31T20:00:00Z"), row(episode(7, 1, 2), "2026-12-31T21:00:00Z"), row(episode(7, 1, 2), "2026-12-31T21:00:00Z")] }], [films.id, { upcoming: [row(movie(9), "2027-01-01", "digital"), row(movie(9), "2027-03-01", "physical")] }]]);
  const days = upcomingDays([films, shows], found, "2026-12-26");
  assert.equal(dayAfter("2026-12-31", 1), "2027-01-01");
  assert.deepEqual(days.filter((entry) => entry.rows.length).map((entry) => [entry.day, entry.rows.map((one) => one.count)]), [["2026-12-31", [2]], ["2027-01-01", [1]]]);
});

test("one disk behind two servers is shown once and warns only when it matters", () => {
  const storage = (free, total) => ({ storage: [{ path: "/media", total, free, folders: ["/media"], reachable: true }] });
  const read = (free, total, left = 5 * GB) => disks([films, shows], new Map([[films.id, storage(free, total)], [shows.id, storage(free, total)]]), new Map([[films.id, { transfers: [transfer(1, movie(9), { left })] }]]));
  const [disk, ...rest] = read(310 * GB, 8000 * GB);
  assert.equal(rest.length, 0);
  assert.deepEqual([disk.servers.length, disk.low, disk.coming], [2, false, 5 * GB]);
  assert.equal(read(10 * GB, 8000 * GB)[0].low, true);
  assert.equal(read(300 * GB, 8000 * GB, 400 * GB)[0].full, true);
});

test("titles that are already downloading are not offered again", () => {
  const queues = new Map([[shows.id, { transfers: [transfer(1, episode(7, 1, 1), { items: [11, 12] })] }]]);
  const coming = comingItems([shows], queues);
  const rows = [11, 12, 13].map((id) => ({ server: shows, item: { id, media: episode(7, 1, id - 10), why: "" } }));
  const [group] = groupMissing([...rows, rows[0]], coming);
  assert.deepEqual([group.items.length, group.coming, group.items.filter((item) => !item.busy).map((item) => item.id)], [3, 2, [13]]);
  const ready = nextUp([{ server: shows.id, media: episode(7, 1, 0), episodes: [{ id: 12 }, { id: 13 }] }, { server: shows.id, media: episode(8, 1, 0), episodes: [{ id: 11 }] }], [shows], queues);
  assert.deepEqual(ready.map((show) => show.episodes.map((part) => part.id)), [[13]]);
});

test("titles you follow come before the rest, titles on their way come last", () => {
  const row = (id, why = "") => ({ server: films, item: { id, media: movie(id), why } });
  assert.deepEqual(groupMissing([row(1), row(2, "watchlist"), row(3, "watchlist")], new Set([`${films.id}|3`])).map((group) => group.items[0].id), [2, 1, 3]);
});

test("activity and the autopilot journal join episodes that belong together", () => {
  const event = (number, minutes, kind = "imported") => ({ server: shows, event: kind, media: episode(7, 1, number), at: new Date(NOW - minutes * 60000).toISOString() });
  assert.deepEqual(groupActivity([event(1, 3), event(2, 2), event(3, 1), event(3, 200)]).map((row) => row.episodes.length), [3, 1]);
  const line = (id, number, outcome = "updated", media = episode(7, 1, number)) => ({ id, at: NOW / 1000, rule: "missing", kind: "sonarr", instance: "default", outcome, media });
  assert.deepEqual(groupLog([line(5, 3), line(4, 2), line(3, 1, "failed"), line(2, 0, "updated", movie(9)), line(1, 0, "updated", movie(9))]).map((row) => row.episodes.length), [2, 1, 0, 0]);
});
