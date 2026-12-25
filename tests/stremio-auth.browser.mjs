/* tests/stremio-auth.browser.mjs */
/* CrossWatch - Stremio login with a device code or with email and password. */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {readFile} from "node:fs/promises";
import test from "node:test";
import {chromium} from "playwright";

const form = execFileSync("python", ["-X", "utf8", "-c", "from providers.auth._auth_STREMIO import html; print(html())"], {encoding: "utf8"});

async function open(t, server) {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const tab = await browser.newPage();
  tab.setDefaultTimeout(10000);
  await tab.route("**/*", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({body: await readFile(new URL(".." + path, import.meta.url)), contentType: "text/javascript"}); }
      catch { return route.fulfill({status: 404, body: ""}); }
    }
    if (path.startsWith("/api/stremio/")) {
      const action = path.slice("/api/stremio/".length);
      server.calls.push(action);
      if (action === "status") return route.fulfill({json: server.status});
      if (action === "connect") server.sent = route.request().postDataJSON();
      return route.fulfill({json: server.replies[action] || {ok: true}});
    }
    if (path.startsWith("/api/")) return route.fulfill({json: {}});
    return route.fulfill({contentType: "text/html", body: `<!doctype html><html><body>${form}
      <script>window.CW={};window.open=()=>null;window.registerSettingsCollector=()=>{};</script>
      <script src="/assets/auth/auth.shared.js"></script><script src="/assets/auth/auth.stremio.js"></script></body></html>`});
  });
  await tab.goto("https://stremio.test/");
  await tab.evaluate(() => { document.querySelectorAll("#sec-stremio, #sec-stremio .body, #sec-stremio .cw-subpanel").forEach(node => { node.style.display = "block"; }); });
  await tab.waitForFunction(() => document.querySelector("#stremio_msg").textContent !== "");
  return tab;
}

const makeServer = (status = {connected: false, auth_method: "device_code"}, replies = {}) => ({calls: [], status, sent: null, replies});
const code = {user_code: "AB12", verification_uri: "https://link.stremio.com/AB12", interval: 5};
const visible = (tab, id) => tab.locator(id).isVisible();

test("a device code is shown and connects after approval", async t => {
  const server = makeServer(undefined, {"device/start": {ok: true, expires_in: 300, ...code}, "device/poll": {ok: true, status: "authorized"}});
  const tab = await open(t, server);
  assert.equal(await visible(tab, "#stremio_email"), false);
  await tab.click("#stremio_device_start");
  await tab.waitForSelector("#stremio_qc_state:visible");
  assert.equal(await tab.textContent("#stremio_qc_code"), "AB12");
  assert.equal(await visible(tab, "#stremio_device_start"), false);
  server.status = {connected: true, auth_method: "device_code"};
  await tab.waitForFunction(() => document.querySelector("#stremio_msg").textContent === "Connected with Device Code");
  assert.equal(await visible(tab, "#stremio_qc_state"), false);
  assert.equal(await tab.textContent("#stremio_device_start"), "Reconnect");
});

test("email and password still connect", async t => {
  const server = makeServer();
  const tab = await open(t, server);
  await tab.click('.str-method[data-method="credentials"]');
  assert.equal(await visible(tab, "#stremio_device_start"), false);
  await tab.fill("#stremio_email", "user@example.com");
  await tab.fill("#stremio_password", "secret");
  server.status = {connected: true, auth_method: "credentials"};
  await tab.click("#stremio_connect");
  await tab.waitForFunction(() => document.querySelector("#stremio_msg").textContent === "Connected with email and password");
  assert.deepEqual(server.sent, {email: "user@example.com", password: "secret"});
  assert.equal(await tab.inputValue("#stremio_password"), "");
});

test("a login in progress continues after a reload and can be cancelled", async t => {
  const pending = {...code, expires_at: Math.floor(Date.now() / 1000) + 120};
  const server = makeServer({connected: true, auth_method: "credentials", pending});
  const tab = await open(t, server);
  await tab.waitForSelector("#stremio_qc_state:visible");
  server.status = {connected: true, auth_method: "credentials"};
  await tab.click("#stremio_device_cancel");
  await tab.waitForFunction(() => document.querySelector("#stremio_msg").textContent === "Connected with email and password");
  assert.ok(server.calls.includes("device/cancel"));
  assert.equal(await visible(tab, "#stremio_qc_state"), false);
});
