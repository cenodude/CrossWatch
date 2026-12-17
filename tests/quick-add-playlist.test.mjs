/* tests/quick-add-playlist.test.mjs */
/* CrossWatch - Quick add opened from a list page adds to or removes from that one list */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

const source = readFileSync(new URL("../assets/js/modals/manual-watched/index.js", import.meta.url), "utf8");
const settle = async (times = 6) => { for (let i = 0; i < times; i += 1) await new Promise((resolve) => setTimeout(resolve, 0)); };
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const heat = { tmdb: 949, type: "movie", title: "Heat", year: 1995, overview: "" };
const wire = { tmdb: 1438, type: "show", title: "The Wire", year: 2002, overview: "" };

const info = (extra = {}) => ({
  ok: true,
  endpoint: { id: "EP-01", name: "Watch soon", provider: "TMDB", instance: "default", item_count: 1 },
  kinds: null,
  blocked: "",
  mirrored_by: [],
  can_add: true,
  can_remove: true,
  notes: { add: [], remove: [] },
  remove_warning: "",
  library_only: false,
  present: ["tmdb:949#movie"],
  cached: true,
  excluded: [],
  ...extra,
});

async function mountList(props, { writeInfo = info(), change = { ok: true, outcome: "added", endpoint: { id: "EP-01" } }, results = [heat, { ...heat, tmdb: 500, title: "Heat 2" }] } = {}) {
  const posts = [];
  const gets = [];
  const events = [];
  const root = { innerHTML: "", isConnected: true, style: { setProperty() {}, removeProperty() {} }, closest: () => null, addEventListener(name, handler) { this[name] = handler; }, querySelector: () => null, querySelectorAll: () => [] };
  const page = {
    window: { CW: {}, matchMedia: () => ({ matches: false }), addEventListener() {}, removeEventListener() {}, dispatchEvent: (event) => events.push(event), setTimeout, clearTimeout, cxCloseModal: () => { page.closed = true; } },
    document: { getElementById: () => ({}), documentElement: { dataset: {}, clientHeight: 800 }, addEventListener() {}, removeEventListener() {} },
    localStorage: { getItem: () => null, setItem() {} },
    CustomEvent: class { constructor(name, init) { this.type = name; this.detail = init?.detail; } },
    URLSearchParams,
    AbortSignal,
    fetch: async (url, opts = {}) => {
      if (opts.method === "POST") posts.push({ url, body: JSON.parse(opts.body) });
      else gets.push(url);
      const data = url.includes("/write-info") ? writeInfo
        : url.includes("/items/") ? change
        : url.includes("/api/metadata/search") ? { ok: true, results }
        : { ok: true, items: [], results: [] };
      return { ok: data.ok !== false, status: data.ok === false ? 400 : 200, json: async () => data };
    },
  };
  vm.runInNewContext(source.replace("export default {", "globalThis.quickAdd = {"), page);
  await page.quickAdd.mount(root, props);
  await settle();
  return { root, posts, gets, page, events };
}

const tap = (root, attr, value = "") => {
  const target = { getAttribute: () => value, checked: false, closest: (selector) => (selector.includes(`[${attr}]`) || selector.includes(`[${attr}=${value}]`) || selector.includes(`[${attr}="${value}"]`) ? target : null) };
  root.click({ target, preventDefault() {}, stopPropagation() {} });
};
const type = async (root, text) => {
  root.input({ target: { matches: (selector) => selector === "[data-role=query]", value: text } });
  await wait(300);
  await settle();
};
const step = (root) => /data-step="([a-z]+)"/.exec(root.innerHTML)?.[1];
const list = { endpoint: "EP-01", op: "add" };

test("adding from a list page goes from search straight to one check screen for that list", async () => {
  const { root, gets } = await mountList({ playlist: list });
  assert.ok(gets.some((url) => url.includes("/api/playlists/endpoints/EP-01/write-info")));
  assert.equal(step(root), "search");
  assert.match(root.innerHTML, /playlist_add/);
  assert.match(root.innerHTML, /Add to list/);
  assert.match(root.innerHTML, /Watch soon/);
  assert.doesNotMatch(root.innerHTML, /\/api\/manual\/providers/);
  await type(root, "Heat");
  assert.match(root.innerHTML, /data-result-tmdb="949"[\s\S]*In list/);
  tap(root, "data-result-tmdb", "500");
  assert.equal(step(root), "check");
  assert.doesNotMatch(root.innerHTML, /cw-mw-progress|data-role="next"/);
  assert.match(root.innerHTML, /Add to this list/);
  assert.match(root.innerHTML, /data-role="prev"/);
  assert.match(root.innerHTML, /data-role="send"(?![^>]*disabled)/);
});

test("confirm posts the title to that list, tells the list page and closes", async () => {
  const { root, posts, events, page } = await mountList({ playlist: list });
  await type(root, "Heat");
  tap(root, "data-result-tmdb", "500");
  tap(root, "data-role", "send");
  await settle();
  assert.deepEqual(posts.map((post) => post.url), ["/api/playlists/endpoints/EP-01/items/add"]);
  assert.deepEqual(posts[0].body.item, { tmdb: "500", imdb: "", type: "movie", title: "Heat 2", year: 1995 });
  assert.equal(events.find((event) => event.type === "cw:playlist-items-changed")?.detail.endpoint, "EP-01");
  assert.match(root.innerHTML, /Added to Watch soon\./);
  await wait(600);
  assert.equal(page.closed, true);
});

test("a title the saved list already has is marked but still checked against the live list", async () => {
  const { root, posts } = await mountList({ playlist: list }, { change: { ok: true, outcome: "present", endpoint: { id: "EP-01" } } });
  await type(root, "Heat");
  assert.match(root.innerHTML, /data-result-tmdb="949"[\s\S]*?In list/);
  tap(root, "data-result-tmdb", "949");
  assert.match(root.innerHTML, /data-role="send"(?![^>]*disabled)/);
  tap(root, "data-role", "send");
  await settle();
  assert.equal(posts.length, 1);
  assert.match(root.innerHTML, /Already in this list/);
});

test("only the kinds of title the list takes can be searched", async () => {
  const { root } = await mountList({ playlist: list }, { writeInfo: info({ kinds: ["show"] }), results: [wire] });
  assert.doesNotMatch(root.innerHTML, /data-type="movie"/);
  assert.match(root.innerHTML, /data-type="show"/);
  assert.match(root.innerHTML, /cw-mw-chip active" data-type="show"/);
});

test("sync effects are explained before confirming", async () => {
  const notes = { add: [{ code: "also_added", lists: [{ id: "EP-02", name: "Trakt copy", provider: "TRAKT" }] }], remove: [] };
  const { root } = await mountList({ playlist: list }, { writeInfo: info({ notes, excluded: ["tmdb:500#movie"] }) });
  await type(root, "Heat");
  tap(root, "data-result-tmdb", "500");
  assert.match(root.innerHTML, /The next sync also adds it to Trakt copy\./);
  assert.match(root.innerHTML, /This title is on your excluded titles, so syncs skip it\./);
});

test("lists the user cannot open are named once without their name", async () => {
  const hidden = { id: "", name: "", provider: "", hidden: true };
  const notes = { add: [{ code: "also_added", lists: [{ id: "EP-02", name: "Trakt copy", provider: "TRAKT" }, hidden, hidden] }], remove: [] };
  const { root } = await mountList({ playlist: list }, { writeInfo: info({ notes }) });
  await type(root, "Heat");
  tap(root, "data-result-tmdb", "500");
  assert.match(root.innerHTML, /The next sync also adds it to Trakt copy, a list you can(&#39;|')t open\./);
});

test("a list that a mirror sync fills cannot be changed", async () => {
  const { root, posts } = await mountList({ playlist: list }, { writeInfo: info({ blocked: "mirror", can_add: false, can_remove: false, mirrored_by: [{ id: "EP-03", name: "Source", provider: "TRAKT" }] }) });
  await type(root, "Heat");
  tap(root, "data-result-tmdb", "500");
  assert.match(root.innerHTML, /This list is an exact copy of Source\. Change Source instead\./);
  assert.match(root.innerHTML, /data-role="send"[^>]*disabled/);
  tap(root, "data-role", "send");
  await settle();
  assert.equal(posts.length, 0);
});

test("removing from a list opens on the check screen with a remove button", async () => {
  const notes = { add: [], remove: [{ code: "comes_back", lists: [{ id: "EP-03", name: "Source", provider: "TRAKT" }] }] };
  const { root, posts, events } = await mountList({ playlist: { endpoint: "EP-01", op: "remove" }, item: { tmdb: "949", type: "movie", title: "Heat", year: 1995, imdb: "tt0113277" } }, { writeInfo: info({ notes }), change: { ok: true, outcome: "removed", endpoint: { id: "EP-01" } } });
  assert.equal(step(root), "check");
  assert.match(root.innerHTML, /playlist_remove/);
  assert.match(root.innerHTML, /Remove from this list/);
  assert.match(root.innerHTML, /The next sync adds it back while Source still has it\./);
  assert.match(root.innerHTML, /class="cw-btn primary danger" data-role="send"/);
  assert.doesNotMatch(root.innerHTML, /data-role="prev"|data-role="change"/);
  tap(root, "data-role", "send");
  await settle();
  const { background, ...body } = posts[0].body;
  assert.deepEqual({ url: posts[0].url, body }, { url: "/api/playlists/endpoints/EP-01/items/remove", body: { item: { tmdb: "949", imdb: "tt0113277", type: "movie", title: "Heat", year: 1995 } } });
  assert.deepEqual({ op: background.op, title: background.title }, { op: "list_remove", title: "Heat" });
  assert.equal(events.find((event) => event.type === "cw:playlist-items-changed")?.detail.outcome, "removed");
});

test("a title the service refuses is reported and can be retried", async () => {
  const { root } = await mountList({ playlist: list }, { change: { ok: false, code: "not_taken", library_only: true, endpoint: { id: "EP-01" } } });
  await type(root, "Heat");
  tap(root, "data-result-tmdb", "500");
  tap(root, "data-role", "send");
  await settle();
  assert.match(root.innerHTML, /Not changed\. TMDB only takes titles that are in your library\./);
  assert.match(root.innerHTML, /data-role="send"(?![^>]*disabled)/);
});

test("a list the service cannot open says why", async () => {
  const { root } = await mountList({ playlist: list }, { change: { ok: false, code: "unavailable", reason: "auth", error: "This list cannot be read until you reconnect this provider" } });
  await type(root, "Heat");
  tap(root, "data-result-tmdb", "500");
  tap(root, "data-role", "send");
  await settle();
  assert.match(root.innerHTML, /Not changed\. Reconnect TMDB and try again\./);
});
