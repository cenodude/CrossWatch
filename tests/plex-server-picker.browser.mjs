/* tests/plex-server-picker.browser.mjs */
/* CrossWatch - Plex server addresses stay text and Plex warnings stay in the Plex window. */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import test from "node:test";
import {chromium} from "playwright";

const script = new URL("../assets/auth/auth.plex.js", import.meta.url);
const attack = '"></option></datalist><img src=x onerror="window.injected=true">';

async function picker(t, connections) {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const tab = await browser.newPage();
  await tab.route("**/*", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path === "/assets/auth/auth.plex.js") return route.fulfill({body: await readFile(script), contentType: "text/javascript"});
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({body: await readFile(new URL(".." + path, import.meta.url)), contentType: "text/javascript"}); }
      catch { return route.fulfill({status: 404, body: ""}); }
    }
    if (path === "/api/config") return route.fulfill({json: {plex: {account_token: "token"}}});
    if (path === "/api/plex/pms") return route.fulfill({json: {servers: [{owned: false, connections}]}});
    if (path.startsWith("/api/")) return route.fulfill({json: {}});
    if (path !== "/") return route.fulfill({status: 404, body: ""});
    return route.fulfill({contentType: "text/html", body: `<!doctype html><html><head><meta charset="utf-8"></head><body><div id="plex_lib_matrix"></div>
      <input id="plex_server_url" list="plex_server_suggestions"><datalist id="plex_server_suggestions"></datalist>
      <script>window.CW={};window.registerSettingsCollector=()=>{};</script>
      <script src="/assets/auth/auth.shared.js"></script><script src="/assets/auth/auth.plex.js"></script></body></html>`});
  });
  await tab.goto("https://picker.test/");
  await tab.evaluate(() => window.plexAuto());
  await tab.waitForTimeout(300);
  return tab.evaluate(() => ({
    injected: window.injected === true,
    images: document.images.length,
    options: [...document.querySelectorAll("#plex_server_suggestions option")].map(option => ({value: option.value, label: option.label})),
  }));
}

test("a server address with HTML stays text", async t => {
  const result = await picker(t, [{address: attack, port: "32400", uri: `https://plex.test/${attack}`}]);
  assert.equal(result.injected, false);
  assert.equal(result.images, 0);
  assert.equal(result.options.length, 3);
  assert.ok(result.options.every(option => option.value.includes(attack) && option.label.includes(attack)));
});

test("normal servers keep their address, label and order", async t => {
  const result = await picker(t, [{address: "192.168.1.5", port: 32400, uri: "https://192-168-1-5.abc.plex.direct:32400", local: true}]);
  assert.deepEqual(result.options, [
    {value: "https://192-168-1-5.abc.plex.direct:32400", label: "https://192-168-1-5.abc.plex.direct:32400 \u2014 local, direct, https, domain"},
    {value: "https://192.168.1.5:32400", label: "https://192.168.1.5:32400 \u2014 local, direct, https, private"},
    {value: "http://192.168.1.5:32400", label: "http://192.168.1.5:32400 \u2014 local, direct, http, private"},
  ]);
});

test("a late Plex server check only changes the Plex window", async t => {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const tab = await browser.newPage();
  let reachable = false;
  await tab.route("**/*", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({body: await readFile(new URL(".." + path, import.meta.url)), contentType: "text/javascript"}); }
      catch { return route.fulfill({status: 404, body: ""}); }
    }
    if (path === "/api/config") return route.fulfill({json: {plex: {account_token: "token", server_url: "http://plex.test:32400"}}});
    if (path === "/api/plex/pms/probe") return route.fulfill({json: {reachable, server_url: "http://plex.test:32400"}});
    if (path.startsWith("/api/")) return route.fulfill({json: {}});
    return route.fulfill({contentType: "text/html", body: `<!doctype html><html><head><meta charset="utf-8"><style>.hidden{display:none}</style></head><body>
      <div hidden class="cw-connection-modal-panel" data-cw-connection-provider="plex"><span class="cw-connection-footer-warn hidden"></span></div>
      <div class="cw-connection-modal-panel" data-cw-connection-provider="simkl"><span>SIMKL</span><span class="cw-connection-footer-warn"></span></div>
      <script>window.CW={};window.registerSettingsCollector=()=>{};</script>
      <script src="/assets/auth/auth.shared.js"></script><script src="/assets/auth/auth.plex.js"></script></body></html>`});
  });
  await tab.goto("https://picker.test/");
  await tab.waitForTimeout(1200);
  const probe = () => tab.evaluate(async () => {
    await window.plexProbePmsReachability();
    return Object.fromEntries([...document.querySelectorAll(".cw-connection-modal-panel")].map(panel => [panel.dataset.cwConnectionProvider, panel.querySelector(".cw-connection-footer-warn").textContent]));
  });
  const failed = await probe();
  assert.equal(failed.simkl, "");
  assert.match(failed.plex, /PMS is not reachable/);
  await tab.evaluate(() => window.CW.AuthShared.showConnectionWarning("SIMKL problem", document.querySelector("[data-cw-connection-provider=simkl]")));
  reachable = true;
  const passed = await probe();
  assert.equal(passed.plex, "");
  assert.match(passed.simkl, /SIMKL problem/);
});
