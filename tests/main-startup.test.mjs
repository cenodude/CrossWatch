/* tests/main-startup.test.mjs */
/* CrossWatch - Main startup request ordering and refresh regression tests */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import test from "node:test";
import assert from "node:assert/strict";
import vm from "node:vm";
import { readFileSync } from "node:fs";
import './i18n-vm-setup.mjs';
import {englishFrontendSource} from './i18n-test-helper.mjs';

const sources = ["helpers/core.js", "js/insights.js"].map(path =>
  readFileSync(new URL(`../assets/${path}`, import.meta.url), "utf8"));

const shellSource = englishFrontendSource();
// Extract trusted repository fixtures only; this is not an HTML sanitizer.
function extractMainRevealScript(source) {
  const script = [...source.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script\b[^>]*>/gi)]
    .map(match => match[1]).find(body => body.includes('root.dataset.cwMainPending = "1"'));
  assert.ok(script, "Main reveal script must be present in the shell");
  return script;
}
const mainRevealScript = extractMainRevealScript(shellSource);

test("Main reveal extraction accepts tag casing and attributes", () => {
  for (const [open, close] of [
    ["<script>", "</script>"],
    ['<SCRIPT type="text/javascript">', "</SCRIPT>"],
    ["<ScRiPt >", "</sCrIpT >"],
    ["<script>", '</script ignored="value">'],
  ]) {
    assert.equal(extractMainRevealScript(`<script>unrelated()</script>${open}${mainRevealScript}${close}`), mainRevealScript);
  }
  assert.throws(() => extractMainRevealScript("<script>unrelated()</script>"), /Main reveal script must be present/);
});

function setupMainReveal(tab = "main") {
  const dataset = { tab }, listeners = new Map(), frames = [], timers = new Map();
  vm.runInNewContext(mainRevealScript, {
    document: { documentElement: { dataset }, addEventListener: (name, fn) => listeners.set(name, fn) },
    requestAnimationFrame: fn => frames.push(fn),
    setTimeout: (fn, delay) => { timers.set(1, { fn, delay }); return 1; },
    clearTimeout: id => timers.delete(id),
  });
  return { dataset, listeners, frames, timers };
}

test("Main waits for ready listeners before revealing, without waiting for API data", () => {
  const app = setupMainReveal();
  assert.equal(app.dataset.cwMainPending, "1");
  app.listeners.get("DOMContentLoaded")();
  assert.equal(app.dataset.cwMainPending, "1", "other ready listeners still need to run");
  app.frames.shift()();
  assert.equal(app.dataset.cwMainPending, undefined);
  assert.equal(app.timers.size, 0);
});

test("Main reveals even when a startup script stalls", () => {
  const app = setupMainReveal();
  const timer = [...app.timers.values()][0];
  assert.ok(timer.delay <= 5000);
  timer.fn();
  assert.equal(app.dataset.cwMainPending, undefined);
  app.listeners.get("DOMContentLoaded")();
  app.frames.shift()();
  assert.equal(app.dataset.cwMainPending, undefined);
});

test("direct links to other pages do not wait for Main", () => {
  const app = setupMainReveal("settings");
  assert.equal(app.dataset.cwMainPending, undefined);
  assert.equal(app.listeners.size, 0);
  assert.equal(app.timers.size, 0);
});

function setup({ authPending = false, readyState = "loading", hash = "#main" } = {}) {
  const requests = [], calls = [], timers = new Map(), storage = new Map();
  let timerId = 0;
  let resolveAuth;
  const eventTarget = () => {
    const listeners = new Map();
    return {
      addEventListener(name, fn) {
        if (!listeners.has(name)) listeners.set(name, []);
        listeners.get(name).push(fn);
      },
      dispatchEvent(event) { for (const fn of listeners.get(event.type) || []) fn(event); },
    };
  };
  const classList = { add() {}, remove() {}, toggle() {}, contains() { return false; } };
  const historyList = { innerHTML: "", children: [], dataset: {}, querySelector() { return this; } };
  const document = {
    ...eventTarget(), readyState, documentElement: { dataset: {}, classList },
    body: { dataset: {} },
    getElementById: id => id === "det-log" ? {} : null,
    querySelector: selector => selector === "#sync-history" ? historyList : null,
    querySelectorAll: () => [],
  };
  const pending = label => {
    requests.push(label);
    return new Promise(() => {});
  };
  const window = {
    ...eventTarget(), CW: { API: {
      Pairs: { list: () => pending("pairs") }, Status: { get: () => pending("status") },
    } },
    cwIsAuthSetupPending: () => authPending,
    __cwAuthBootstrapPromise: new Promise(resolve => { resolveAuth = resolve; }),
    updatePreviewVisibility: () => { calls.push("preview"); return Promise.resolve(true); },
    openSummaryStream() { calls.push("summary"); window.esSum = {}; },
    openLogStream() { calls.push("logs"); window.esLogs = {}; },
    openDetailsLog() { calls.push("details"); window.esDet = {}; },
    refreshSchedulingBanner: () => calls.push("schedule"),
  };
  const context = {
    window, document, console, URL, URLSearchParams, queueMicrotask, AbortController,
    location: { hash, search: "", pathname: "/", origin: "http://localhost", href: "http://localhost/#main" },
    history: { replaceState() {} },
    CustomEvent: class { constructor(type, options = {}) { this.type = type; this.detail = options.detail; } },
    localStorage: { getItem: key => storage.get(key) ?? null, setItem: (key, value) => storage.set(key, value) },
    setTimeout(fn, delay) { timers.set(++timerId, { fn, delay }); return timerId; },
    clearTimeout: id => timers.delete(id),
    setInterval() {},
    fetch: url => pending(url),
  };
  window.location = context.location;
  window.history = context.history;
  for (const source of sources) vm.runInNewContext(source, context);
  const flush = async () => { for (let i = 0; i < 8; i++) await Promise.resolve(); };
  const fire = (target, type, detail) => target.dispatchEvent({ type, detail });
  const advance = async delay => {
    for (const [id, timer] of [...timers]) {
      if (timer.delay <= delay) { timers.delete(id); timer.fn(); }
    }
    await flush();
  };
  return { window, document, requests, calls, timers, flush, fire, advance,
    enableAuth() { authPending = false; }, resolveAuth };
}

test("Settings opened by its address waits for the settings loader", async () => {
  const app = setup({ readyState: "interactive", hash: "#settings" });
  await app.flush();
  let loads = 0;
  app.window.loadConfig = async () => { loads += 1; };
  await app.flush();
  assert.equal(loads, 0);
  app.fire(app.document, "DOMContentLoaded");
  await app.flush();
  assert.equal(loads, 1);
});

test("overview profile changes reload status without forcing provider probes", async () => {
  const app = setup();
  const requests = [];
  app.window.CW.API.Status.get = (...args) => { requests.push(args); return new Promise(() => {}); };
  app.fire(app.window, "cw:overview-profile-changed");
  await app.advance(0);
  assert.deepEqual(requests, [[true, false]]);
  void app.window.refreshStatus(true);
  await app.flush();
  assert.deepEqual(requests, [[true, false], [true, true]]);
});

test("sync completion reloads the tooltip without requesting another provider check", async () => {
  const app = setup();
  const requests = [];
  app.window.CW.API.Status.get = (...args) => { requests.push(args); return new Promise(() => {}); };
  app.fire(app.window, "sync-complete");
  await app.advance(0);
  assert.deepEqual(requests, [[true, false]]);
});

test("status API can bypass the UI cache without requesting a provider check", async () => {
  const requests = [];
  const window = { CW: {OverviewProfile: {id: "profile-one"}}, addEventListener() {} };
  const context = {
    window, document: {addEventListener() {}}, AbortController, setTimeout, clearTimeout,
    fetch: async url => {
      requests.push(url);
      return {ok: true, headers: {get: () => "application/json"}, json: async () => ({})};
    },
  };
  vm.runInNewContext(readFileSync(new URL("../assets/helpers/api.js", import.meta.url), "utf8"), context);
  await window.CW.API.Status.get(true, false);
  await window.CW.API.Status.get(true, false);
  await window.CW.API.Status.get(true);
  assert.deepEqual(requests, [
    "/api/status?user_profile=profile-one", "/api/status?user_profile=profile-one",
    "/api/status?user_profile=profile-one&fresh=1",
  ]);
});

test("Main starts the preview and streams without waiting for pairs, status or insights", async () => {
  const app = setup();
  void app.window.showTab("main");
  await app.advance(0);
  assert.ok(app.requests.includes("pairs"));
  assert.ok(app.requests.includes("status"), "status starts while pairs are still pending");
  for (const call of ["preview", "summary", "logs", "details", "schedule"]) {
    assert.ok(app.calls.includes(call), `${call} starts while API requests are still pending`);
  }
});

test("DOMContentLoaded and load share one lightweight and one full insights request", async () => {
  const app = setup();
  app.fire(app.document, "DOMContentLoaded");
  await app.advance(180);
  const insights = () => app.requests.filter(url => url.startsWith("/api/insights?"));
  assert.equal(insights().length, 2);
  assert.equal(insights().filter(url => url.includes("history=0")).length, 1);
  assert.equal(insights().filter(url => url.includes("history=60")).length, 1);
  const before = [...app.requests];
  const previews = app.calls.filter(call => call === "preview").length;
  app.fire(app.window, "load");
  await app.advance(180);
  assert.deepEqual(app.requests, before);
  assert.equal(app.calls.filter(call => call === "preview").length, previews);
});

test("an explicit full refresh consumes the scheduled full refresh", async () => {
  const app = setup();
  app.window.Insights.refreshInsightsFastThenFull();
  void app.window.refreshInsights(true);
  await app.advance(180);
  assert.equal(app.requests.filter(url => url.includes("history=60")).length, 1);
});

test("startup resumes after auth setup and ignores the later load refresh", async () => {
  const app = setup({ authPending: true });
  app.fire(app.document, "DOMContentLoaded");
  await app.flush();
  assert.equal(app.requests.filter(url => url === "status" || url.startsWith("/api/insights?")).length, 0);
  app.enableAuth();
  app.fire(app.window, "cw-auth-setup-pending", { pending: false });
  app.resolveAuth();
  await app.flush();
  await app.advance(180);
  assert.ok(app.calls.includes("preview"));
  assert.equal(app.calls.filter(call => call === "preview").length, 1);
  const before = [...app.requests];
  app.fire(app.window, "load");
  await app.advance(180);
  assert.deepEqual(app.requests, before);
});

test("returning to Main shares pending status and insights requests", async () => {
  const app = setup();
  void app.window.showTab("main");
  await app.advance(180);
  await app.window.showTab("playlists");
  void app.window.showTab("main");
  await app.advance(180);
  assert.equal(app.calls.filter(call => call === "preview").length, 2);
  assert.equal(app.requests.filter(url => url.includes("history=60")).length, 1);
  assert.equal(app.requests.filter(url => url === "status").length, 1);
});
