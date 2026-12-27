/* tests/downloads-panel.test.mjs */
/* CrossWatch - Downloads tab content, actions and rights */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

const source = (name) => readFileSync(new URL(`../assets/js/${name}`, import.meta.url), "utf8");
const tick = async () => { for (let i = 0; i < 4; i += 1) await new Promise((resolve) => setImmediate(resolve)); };
const plain = (value) => JSON.parse(JSON.stringify(value ?? null));
const SHOW = {
  kind: "sonarr", instance: "default", label: "Sonarr", state: "downloading", item_id: 1, monitored: true, profile_id: 4, size: 2 * 1024 ** 3, added: "2026-12-01",
  seasons: [{ number: 1, monitored: true, episodes: 2, available: 2, wanted: 2, size: 1024 ** 3 }, { number: 2, monitored: true, episodes: 3, available: 1, wanted: 3, size: 1024 ** 3 }, { number: 3, monitored: true, episodes: 5, available: 0, wanted: 0, size: 0 }],
  downloads: [{ id: 9, name: "Show.S02E02", percent: 40, time_left: "00:10:00", episodes: [22], seasons: [2], episode: { season: 2, number: 2, title: "Two", date: "2020-01-08" }, stuck: true, problem: "No seeds <left>", fix: "retry" }],
};
const EPISODES = [
  { id: 21, number: 1, title: "One", date: "2020-01-01", monitored: true, state: "available", quality: "Bluray-1080p", size: 1024 ** 3 },
  { id: 22, number: 2, title: "Two", date: "2020-01-08", monitored: true, state: "missing", quality: "", size: 0 },
  { id: 23, number: 3, title: "Three <b>", date: "2020-01-15", monitored: true, state: "missing", quality: "", size: 0 },
];

function setup({ type = "show", rows = [SHOW], admin = true, canRequest = true, focus = null, replies = {}, confirm = true, refresh = () => {} } = {}) {
  const calls = [], toasts = [], events = [], dialogs = [], menus = [];
  const context = {
    URLSearchParams, Intl, CustomEvent: class { constructor(name, init) { Object.assign(this, { name, detail: init.detail }); } },
    setTimeout: (run, wait) => { if (wait === 0) run(); return 0; },
    document: { querySelector: () => null, querySelectorAll: () => [], documentElement: { dataset: {} }, addEventListener() {} },
    window: { CW: {}, addEventListener() {}, dispatchEvent: (event) => events.push(plain(event.detail)), cxToast: (text, ok) => toasts.push([text, ok]), confirm: () => confirm },
    fetch: async (url, options = {}) => {
      const path = url.split("?")[0].replace("/api/requests/", "");
      const body = options.body ? JSON.parse(options.body) : null;
      calls.push([path, body || Object.fromEntries(new URL(url, "http://x").searchParams)]);
      const reply = replies[path] ?? { episodes: { ok: true, episodes: EPISODES }, options: { ok: true, options: { quality_profiles: [{ id: 4, name: "HD" }, { id: 5, name: "UHD" }] } }, manage: { ok: true } }[path];
      return { ok: true, json: async () => plain(typeof reply === "function" ? reply(body) : reply) };
    },
  };
  vm.runInNewContext(source("item-actions.js"), context);
  vm.runInNewContext(source("downloads-panel.js"), context);
  context.window.CW.CardActions = { open: (node, entries) => menus.push(entries) };
  const art = { cover: (season) => `/cover/${season}`, still: (season, entry) => `/still/${season}/${entry.number}`, backdrop: () => "/backdrop" };
  const panel = context.window.CW.DownloadsPanel.create({ type, tmdb: "77", item: () => ({ title: "Title", year: "2020" }), date: (value) => value, render() {}, refresh, admin, canRequest, art, openDialog: (ref) => dialogs.push(ref), focus });
  panel.confirmWith = (confirm) => { context.window.CW.MobileUI = { confirm: async (options) => confirm(options) }; };
  panel.update(rows);
  const click = async (act, data = {}) => {
    panel.click({ dataset: { dlAct: act, dlRef: "SONARR:default", ...data }, isConnected: true, getAttribute: () => "Title: More options" });
    await tick();
  };
  const pick = async (what, label, data = {}) => {
    await click("more", { dlWhat: what, ...data });
    menus.at(-1).find((entry) => entry.label.startsWith(label)).run();
    await tick();
  };
  return { panel, calls, toasts, events, dialogs, menus, click, pick };
}

test("a show lists its seasons and reads episodes only when a season is opened", async () => {
  const f = setup();
  await tick();
  assert.equal(f.calls.filter(([path]) => path === "episodes").length, 0);
  let html = f.panel.html();
  assert.match(html, /Download needs attention/);
  assert.match(html, /src="\/still\/2\/2"[\s\S]*S2\.E2 – Two/);
  const cover = (season) => html.match(new RegExp(`<button[^>]*data-dl-season="${season}"[\\s\\S]*?</button>`))[0];
  assert.match(cover(1), /is-full[\s\S]*inset\(0% 0 0\)/);
  assert.match(cover(2), /inset\(67% 0 0\)[\s\S]*1 of 3 episodes/);
  assert.match(cover(3), /is-none[\s\S]*inset\(100% 0 0\)/);
  assert.match(html, /3 of 10 episodes/);
  assert.match(html, /No seeds &lt;left&gt;/);
  assert.doesNotMatch(html, /data-dl-act="season-get"[^>]*data-dl-season="[13]"/);
  await f.click("season", { dlSeason: "2" });
  assert.deepEqual(f.calls.filter(([path]) => path === "episodes"), [["episodes", { tmdb: "77", server: "SONARR:default", season: "2" }]]);
  html = f.panel.html();
  assert.match(html, /is-have[\s\S]*\/still\/2\/1[\s\S]*Bluray-1080p<\/span>[\s\S]*1 GB/);
  assert.match(html, /Three &lt;b&gt;/);
  assert.doesNotMatch(html, /data-dl-act="episode"[^>]*data-dl-id="22"/);
  await f.click("episode", { dlSeason: "2", dlId: "23" });
  assert.deepEqual(f.calls.at(-1), ["episodes", { episodes: [{ server: "SONARR:default", id: 23 }] }]);
});

test("an opened season is read again when its downloads change, and only then", async () => {
  const f = setup({ focus: { season: 2, episode: 3 } });
  await tick();
  const reads = () => f.calls.filter(([path]) => path === "episodes").length;
  assert.equal(reads(), 1);
  assert.match(f.panel.html(), /is-focus" data-mm-key="SONARR:default\|2\|23"/);
  f.panel.update([{ ...SHOW, size: 5 }]);
  await tick();
  assert.equal(reads(), 1);
  f.panel.update([{ ...SHOW, downloads: [] }]);
  await tick();
  assert.equal(reads(), 2);
});

test("only administrators get the extra tools and people who can only look get none", async () => {
  const member = setup({ admin: false });
  await member.click("season", { dlSeason: "2" });
  assert.match(member.panel.html(), /data-dl-act="season-get"/);
  assert.doesNotMatch(member.panel.html(), /data-dl-act="(more|retry)"/);
  assert.equal(member.calls.some(([path]) => path === "options"), false);
  const reader = setup({ admin: false, canRequest: false });
  await reader.click("season", { dlSeason: "2" });
  assert.match(reader.panel.html(), /3 of 10 episodes/);
  assert.doesNotMatch(reader.panel.html(), /data-dl-act="(?!season")/);
});

test("monitoring, quality and stuck downloads are sent for the right title", async () => {
  const f = setup();
  await tick();
  const base = { server: "SONARR:default", media_type: "show", tmdb: "77" };
  const sent = () => f.calls.findLast(([path]) => path === "manage");
  await f.pick("season", "Stop", { dlSeason: "2" });
  assert.deepEqual(sent(), ["manage", { ...base, op: "monitor", monitored: false, seasons: [2] }]);
  await f.click("season", { dlSeason: "2" });
  await f.pick("episode", "Stop", { dlSeason: "2", dlId: "23" });
  assert.deepEqual(sent(), ["manage", { ...base, op: "monitor", monitored: false, episodes: [23] }]);
  await f.pick("title", "Quality");
  assert.deepEqual(f.menus.at(-1).map((entry) => [entry.label, entry.icon]), [["HD", "check"], ["UHD", "high_quality"]]);
  f.menus.at(-1)[1].run();
  await tick();
  assert.deepEqual(sent(), ["manage", { ...base, op: "quality", id: 5 }]);
  await f.click("retry", { dlId: "9" });
  assert.deepEqual(sent(), ["manage", { ...base, op: "retry", id: 9 }]);
  assert.deepEqual(f.events.at(-1), { type: "show", tmdb: "77", read: true });
  assert.ok(f.toasts.every(([, ok]) => ok));

  const kept = setup({ confirm: false });
  await kept.pick("transfer", "Cancel", { dlId: "9" });
  assert.equal(kept.calls.some(([path]) => path === "manage"), false);
});

test("files are deleted for exactly what was chosen", async () => {
  const f = setup({ replies: { episodes: { ok: true, episodes: [{ ...EPISODES[0], state: "available", size: 1024 ** 3, file: 7 }, { ...EPISODES[1], state: "available", size: 1024 ** 3, file: 7 }, EPISODES[2]] } } });
  let answer = null, asked = null;
  f.panel.confirmWith((options) => { asked = options; return answer; });
  await tick();
  const base = { server: "SONARR:default", media_type: "show", tmdb: "77" };
  const sent = () => f.calls.filter(([path]) => path === "manage").map(([, body]) => body);
  await f.click("season", { dlSeason: "2" });
  await f.pick("episode", "Delete file", { dlSeason: "2", dlId: "21" });
  assert.match(asked.message, /Title, S2\.E1 on .* is deleted \(1 GB\)[\s\S]*also has episode 2[\s\S]*cannot undo/);
  assert.deepEqual(sent(), []);
  answer = true;
  await f.pick("episode", "Delete file", { dlSeason: "2", dlId: "21" });
  assert.deepEqual(sent().at(-1), { ...base, op: "delete_files", episodes: [21] });
  await f.click("more", { dlWhat: "episode", dlSeason: "2", dlId: "23" });
  assert.equal(f.menus.at(-1).some((entry) => entry.label.startsWith("Delete")), false);
  await f.pick("title", "Delete files");
  assert.deepEqual(sent().at(-1), { ...base, op: "delete_files", whole: true });
  answer = { files: true, block: false };
  await f.pick("title", "Remove from");
  assert.deepEqual(sent().at(-1), { ...base, op: "remove", files: true, block: false });
  assert.ok(f.toasts.every(([, ok]) => ok));
});

test("another release is the main button only when it helps", async () => {
  const labels = (f) => plain(f.menus.at(-1).map((entry) => entry.label));
  const helps = setup();
  assert.match(helps.panel.html(), /data-dl-act="retry"/);
  await helps.click("more", { dlWhat: "transfer", dlId: "9" });
  assert.deepEqual(labels(helps), ["Cancel download"]);
  const full = setup({ rows: [{ ...SHOW, downloads: [{ ...SHOW.downloads[0], problem: "No space", fix: "" }] }] });
  assert.match(full.panel.html(), /Download needs attention[\s\S]*No space/);
  assert.doesNotMatch(full.panel.html(), /data-dl-act="retry"/);
  await full.click("more", { dlWhat: "transfer", dlId: "9" });
  assert.deepEqual(labels(full), ["Cancel and try another", "Cancel download"]);
});

test("a movie shows its file, its release dates and lets an administrator pick a release", async () => {
  const movie = { kind: "radarr", instance: "default", label: "Radarr", state: "available", item_id: 3, monitored: true, quality: "Bluray-2160p", size: 40 * 1024 ** 3, downloaded: "2026-12-02", added: "2026-12-01", cinema: "2020-01-01", downloads: [] };
  const releases = Array.from({ length: 14 }, (_, index) => ({ guid: `g${index}`, indexer_id: 2, indexer: "Indexer", title: `Release ${index}`, quality: "WEBDL-1080p", size: 1024 ** 3, age_days: 1, seeders: 3, rejected: index === 1, reasons: ["Too big"] }));
  const f = setup({ type: "movie", rows: [movie], replies: { releases: { ok: true, releases }, manage: (body) => (body.guid === "g0" ? { ok: false, reason: "release_gone", message: "cache expired" } : { ok: true }) } });
  assert.match(f.panel.html(), /Bluray-2160p<\/span><span>40 GB<\/span>/);
  assert.match(f.panel.html(), /is-past"[\s\S]*In cinemas[\s\S]*2020-01-01[\s\S]*aria-current="step"[\s\S]*Downloaded[\s\S]*2026-12-02/);
  assert.doesNotMatch(f.panel.html(), /On disc|Digital/);
  await f.pick("title", "Choose", { dlRef: "RADARR:default" });
  assert.deepEqual(f.calls.at(-1), ["releases", { tmdb: "77", server: "RADARR:default", media_type: "movie" }]);
  assert.equal(f.panel.html().match(/data-dl-act="grab"/g).length, 12);
  assert.match(f.panel.html(), /Radarr would skip this one: Too big/);
  await f.click("grab", { dlIndex: "0" });
  assert.deepEqual(f.toasts.at(-1), ["That is no longer there. Refresh and try again.", false]);
  await f.click("grab", { dlIndex: "2" });
  assert.deepEqual(f.calls.at(-1), ["manage", { server: "RADARR:default", media_type: "movie", tmdb: "77", op: "grab", id: 2, guid: "g2" }]);
  assert.doesNotMatch(f.panel.html(), /cw-dlp-picker/);

  const absent = setup({ type: "movie", rows: [{ ...movie, state: "not_requested", item_id: undefined }] });
  await absent.click("dialog", { dlRef: "RADARR:default" });
  assert.deepEqual(absent.dialogs, ["RADARR:default"]);
  assert.doesNotMatch(absent.panel.html(), /data-dl-act="more"/);
  const down = setup({ type: "movie", rows: [{ kind: "radarr", instance: "default", label: "Radarr", state: "unavailable", error: "timeout" }] });
  assert.match(down.panel.html(), /Radarr could not be reached/);
});

test("the movie timeline keeps every step at its own date", () => {
  const steps = (values) => {
    const f = setup({ type: "movie", rows: [{ kind: "radarr", instance: "default", label: "Radarr", item_id: 3, monitored: true, downloads: [], ...values }] });
    return [...f.panel.html().matchAll(/<li class="([^"]*)"( aria-current="step")?><span class="cw-dlp-dot">.*?<strong>([^<]*)</g)].map(([, look, here, name]) => [name, look.trim(), !!here]);
  };
  const dates = { cinema: "2020-01-01", digital: "2020-03-01", physical: "2999-06-01" };
  assert.deepEqual(steps({ ...dates, state: "available", downloaded: "2020-04-01" }), [["In cinemas", "is-done is-past", false], ["Digital", "is-done is-past", false], ["Downloaded", "is-done", true], ["On disc", "", false]]);
  assert.deepEqual(steps({ ...dates, state: "available", downloaded: "2020-02-01" }), [["In cinemas", "is-done is-past", false], ["Downloaded", "is-done is-past", true], ["Digital", "is-done", false], ["On disc", "", false]]);
  assert.deepEqual(steps({ ...dates, state: "requested" }), [["In cinemas", "is-done is-past", false], ["Digital", "is-done", true], ["On disc", "", false], ["Downloaded", "", false]]);
  assert.deepEqual(steps({ cinema: "2999-01-01", state: "requested" }), [["In cinemas", "", false], ["Downloaded", "", false]]);
});

test("other lists are told about a change only after the new status was read", async () => {
  let finish;
  const f = setup({ refresh: () => new Promise((resolve) => { finish = resolve; }) });
  await f.pick("title", "Stop");
  assert.equal(f.calls.at(-1)[0], "manage");
  assert.equal(f.events.length, 0);
  finish();
  await tick();
  assert.deepEqual(f.events, [{ type: "show", tmdb: "77", read: true }]);

  const gone = setup({ refresh: () => assert.fail("the window is closed") });
  const stopping = gone.pick("title", "Stop");
  gone.panel.close();
  await stopping;
  await tick();
  assert.deepEqual(gone.calls.slice(-2).map(([path]) => path), ["manage", "title"]);
  assert.deepEqual(gone.events, [{ type: "show", tmdb: "77", read: false }]);
});
