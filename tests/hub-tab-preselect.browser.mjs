/* tests/hub-tab-preselect.browser.mjs */
/* CrossWatch - Hub opens on the requested tab without showing Overview first */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import test from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {execFileSync} from "node:child_process";
import {chromium} from "playwright";

const template = execFileSync("python", ["-c", "import ui_frontend; print(ui_frontend.get_hub_html({'is_admin':True,'username':'preview'}))"], {encoding:"utf8", maxBuffer:1024*1024});

async function openHub(t, {hash = "", storage = {}} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width:1440, height:900}, reducedMotion:"reduce"});
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.addInitScript(values => {
    for (const [key, value] of Object.entries(values)) localStorage.setItem(key, value);
    window.__cwAuthBootstrapPromise = new Promise(resolve => { window.__releaseAuth = resolve; });
  }, storage);
  const html = await page.evaluate(source => {
    const doc = new DOMParser().parseFromString(source, "text/html");
    doc.querySelectorAll("script").forEach(node => node.remove());
    const boot = doc.createElement("script");
    boot.textContent = 'window.CW={AuthState:{read:()=>({isAdmin:true,permissions:{write:true}})},ProfileMediaModal:{canOpen:()=>true,open:()=>{}}};';
    doc.body.append(boot);
    for (const path of ["helpers/view-cache", "helpers/card-actions", "helpers/airing-card", "helpers/selection-bar", "helpers/profile-datetime", "helpers/month-bar", "helpers/icon-select", "js/profile-page"]) {
      const script = doc.createElement("script");
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return "<!doctype html>" + doc.documentElement.outerHTML;
  }, template);
  await page.route("https://hub-tabs.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      try { return route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/art/")) return route.fulfill({contentType:"image/svg+xml", body:'<svg xmlns="http://www.w3.org/2000/svg" width="10" height="10"/>'});
    if (url.pathname.startsWith("/api/")) {
      const json = url.pathname === "/api/profile" ? {ok:true, user:{is_admin:true, username:"preview", permissions:{write:true}, preferences:{}, sessions:[]}} : {ok:true};
      return route.fulfill({json});
    }
    return route.fulfill({contentType:"text/html", body:html});
  });
  await page.goto(`https://hub-tabs.test/hub${hash}`);
  await page.waitForFunction(() => document.readyState === "complete");
  const active = () => page.evaluate(() => ({
    panel: document.querySelector(".cw-profile-panel.active")?.id || "",
    tab: document.querySelector("[data-profile-tab].active")?.dataset.profileTab || "",
    view: document.body.dataset.profileView || "",
  }));
  return {page, errors, active};
}

test("Hub opens on the tab from the address before the login check finishes", async t => {
  const {page, errors, active} = await openHub(t, {hash:"#history"});
  assert.deepEqual(await active(), {panel:"profile-panel-history", tab:"history", view:"history"});
  await page.evaluate(() => window.__releaseAuth());
  await page.waitForFunction(() => localStorage.getItem("cw.hub.tab.preview") === "history");
  assert.deepEqual(await active(), {panel:"profile-panel-history", tab:"history", view:"history"});
  assert.deepEqual(errors, []);
});

test("Hub opens on the last used tab before the login check finishes", async t => {
  const {active, errors} = await openHub(t, {storage:{"cw.hub.tab.preview":"ratings"}});
  assert.deepEqual(await active(), {panel:"profile-panel-ratings", tab:"ratings", view:"ratings"});
  assert.deepEqual(errors, []);
});

test("Hub keeps Overview while a view as profile is stored", async t => {
  const {active, errors} = await openHub(t, {storage:{"cw.hub.tab.preview":"ratings", "cw.overview.profile":"kids"}});
  assert.equal((await active()).panel, "profile-panel-overview");
  assert.deepEqual(errors, []);
});

test("Hub ignores unknown tabs in the address", async t => {
  const {active, errors} = await openHub(t, {hash:"#nothing"});
  assert.equal((await active()).panel, "profile-panel-overview");
  assert.deepEqual(errors, []);
});
