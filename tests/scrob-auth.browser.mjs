/* tests/scrob-auth.browser.mjs */
/* CrossWatch - Scrob login with an API key or with the legacy username and password. */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {readFile} from "node:fs/promises";
import test from "node:test";
import {chromium} from "playwright";

const form = execFileSync("python", ["-X", "utf8", "-c", "from providers.auth._auth_SCROB import html; print(html())"], {encoding: "utf8"});
const legacy = {auth_method: "password", server_url: "http://scrob", api_key: "********", username: "cen", password: "********"};

async function open(t, {saved = {}, status = {connected: false}, reply = {ok: true}} = {}) {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const tab = await browser.newPage();
  tab.setDefaultTimeout(10000);
  const sent = [];
  await tab.route("**/*", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.startsWith("/assets/")) {
      try { return route.fulfill({body: await readFile(new URL(".." + path, import.meta.url)), contentType: "text/javascript"}); }
      catch { return route.fulfill({status: 404, body: ""}); }
    }
    if (path === "/api/scrob/status") return route.fulfill({json: status});
    if (path === "/api/scrob/save") { sent.push(route.request().postDataJSON()); return route.fulfill({json: reply}); }
    if (path.startsWith("/api/config")) return route.fulfill({json: {scrob: saved, app_auth: {enabled: true, username: "tester"}}});
    if (path === "/api/app-auth/status") return route.fulfill({json: {configured: true}});
    if (path.startsWith("/api/")) return route.fulfill({json: {}});
    return route.fulfill({contentType: "text/html", body: `<!doctype html><html><body>${form}<input id="app_auth_username" value="tester">
      <script>window.CW={};window._cfgCache=${JSON.stringify({scrob: saved})};</script>
      <script src="/assets/helpers/settings-save.js"></script><script src="/assets/auth/auth.shared.js"></script><script src="/assets/auth/auth.scrob.js"></script></body></html>`});
  });
  await tab.goto("https://scrob.test/");
  await tab.evaluate(() => { document.querySelectorAll("#sec-scrob, #sec-scrob .body, #sec-scrob .cw-subpanel").forEach(node => { node.style.display = "block"; }); });
  await tab.waitForFunction(() => document.querySelector("#scrob_msg").textContent !== "");
  const collect = () => tab.evaluate(() => {
    const cfg = {};
    document.dispatchEvent(new CustomEvent("settings-collect", {detail: {cfg}}));
    return cfg.scrob || null;
  });
  return {tab, sent, collect, visible: id => tab.locator(id).isVisible(), active: () => tab.textContent(".scrob-method.active")};
}

test("a new connection starts on the API key and sends no login", async t => {
  const reply = {ok: true, auth_method: "api_key", server_url: "http://scrob", api_key: "KEY", username: "", password: ""};
  const {tab, sent, collect, visible, active} = await open(t, {reply});
  assert.match(await active(), /API key\s+Recommended/);
  assert.equal(await tab.textContent("#scrob_version_key"), "Requires Scrob v2.45.0 or higher.");
  assert.equal(await visible("#scrob_version_login"), false);
  assert.equal(await visible("#scrob_username"), false);
  await tab.fill("#scrob_server", "http://scrob");
  await tab.fill("#scrob_key", "KEY");
  await tab.click("#scrob_connect");
  await tab.waitForFunction(() => /connected/i.test(document.querySelector("#scrob_msg").textContent) && !/not/i.test(document.querySelector("#scrob_msg").textContent));
  assert.deepEqual(sent, [{auth_method: "api_key", server_url: "http://scrob", api_key: "KEY", verify_ssl: false, validate_only: true}]);
  assert.equal((await collect()).auth_method, "api_key");
});

test("a Scrob version that is too low is explained", async t => {
  const {tab, collect} = await open(t, {reply: {ok: false, error: "scrob_version_required"}});
  await tab.fill("#scrob_server", "http://scrob");
  await tab.fill("#scrob_key", "KEY");
  await tab.click("#scrob_connect");
  await tab.waitForFunction(() => document.querySelector("#scrob_msg").textContent.includes("v2.45.0"));
  assert.equal(await tab.textContent("#scrob_msg"), "Update Scrob to v2.45.0 or higher, or use the legacy login");
  assert.equal(await collect(), null);
});

for (const [name, saved] of [["with a saved method", legacy], ["from before the API key login", {...legacy, auth_method: undefined}]]) {
  test(`an existing login ${name} opens on the legacy tab`, async t => {
    const {tab, sent, visible, active} = await open(t, {saved, status: {connected: true, auth_method: "password"}});
    assert.match(await active(), /Username and password\s+Legacy/);
    assert.equal(await tab.textContent("#scrob_version_login"), "For Scrob versions lower than v2.45.0.");
    assert.equal(await visible("#scrob_version_key"), false);
    assert.equal(await tab.inputValue("#scrob_username"), "cen");
    await tab.click("#scrob_connect");
    await tab.waitForFunction(() => true);
    await assert.doesNotReject(async () => { while (!sent.length) await tab.waitForTimeout(20); });
    assert.equal(sent[0].auth_method, "password");
    assert.equal(sent[0].username, "cen");
  });
}

test("the two factor code belongs to the legacy login only", async t => {
  const {tab, visible} = await open(t, {saved: {...legacy, totp_enabled: true, reauth_required: true}, status: {connected: true, reauth_required: true, totp_enabled: true}});
  assert.equal(await visible("#scrob_totp"), true);
  assert.equal(await visible("#scrob_reauth"), true);
  await tab.click(".scrob-method[data-method=api_key]");
  assert.equal(await visible("#scrob_totp"), false);
  assert.equal(await visible("#scrob_reauth"), false);
  assert.equal(await visible("#scrob_password"), false);
  await tab.click(".scrob-method[data-method=password]");
  assert.equal(await visible("#scrob_totp"), true);
  assert.equal(await visible("#scrob_reauth"), true);
});

test("switching an existing login to the API key is saved without pressing Connect", async t => {
  const reply = {ok: true, auth_method: "api_key", server_url: "http://scrob", api_key: "KEY", username: "", password: ""};
  const {tab, sent} = await open(t, {saved: legacy, status: {connected: true}, reply});
  const posted = [];
  tab.on("request", request => { if (request.method() === "POST" && new URL(request.url()).pathname === "/api/config") posted.push(request.postDataJSON()); });
  await tab.click(".scrob-method[data-method=api_key]");
  await tab.evaluate(() => window.saveSettings());
  assert.equal(sent.length, 1);
  assert.equal(sent[0].auth_method, "api_key");
  assert.equal("password" in sent[0], false);
  assert.equal(posted[0].scrob.auth_method, "api_key");
  assert.equal(posted[0].scrob.username, "");
});

test("looking at the other tab and closing leaves the login alone", async t => {
  const {tab, sent, active} = await open(t, {saved: legacy, status: {connected: true}});
  await tab.click(".scrob-method[data-method=api_key]");
  await tab.evaluate(() => document.dispatchEvent(new CustomEvent("cw-auth-modal-closed", {detail: {provider: "scrob"}})));
  assert.match(await active(), /Username and password/);
  await tab.evaluate(() => window.saveSettings());
  assert.deepEqual(sent, []);
});
