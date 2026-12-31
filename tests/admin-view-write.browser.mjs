/* tests/admin-view-write.browser.mjs */
/* CrossWatch - Admin view keeps the Hub writable and Quick add in global search */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import test, {after, before} from "node:test";
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {readFile} from "node:fs/promises";
import {extname} from "node:path";
import {chromium} from "playwright";

const ADMIN = "__default__";
const TYPES = {".js":"text/javascript", ".mjs":"text/javascript", ".css":"text/css", ".json":"application/json", ".svg":"image/svg+xml"};
const ref = instance => ({provider:"TRAKT", instance});
const movie = {key:"movie:tmdb:1", type:"movie", title:"Arrival", year:2016, ids:{tmdb:"1"}, tmdb:"1", sort_epoch:1798000000, present:[ref("default")], missing:[{provider:"SIMKL", instance:"default"}]};
const targets = ["default", "TRAKT-P01"].map(instance => ({...ref(instance), label:"Trakt", instance_label:instance, display:`Trakt ${instance}`, history_enabled:true, matched:1, count:1}));
const user = {is_admin:true, username:"preview", display_name:"Preview", permissions:{write:true}};
const pages = JSON.parse(execFileSync("python", ["-c", `
import json, ui_frontend as ui
user = {"is_admin": True, "username": "preview", "display_name": "Preview"}
print(json.dumps({"/": ui.get_index_html(include_admin=True, user=user), "/hub": ui.get_hub_html(user), "/profile": ui.get_profile_html(user),
                  "/calendar": ui.get_calendar_html(user), "/history": ui.get_history_html(user), "/requests": ui.get_requests_html(user)}))
`], {encoding:"utf8", maxBuffer:16 * 1024 * 1024}));

let browser;
before(async () => { browser = await chromium.launch({headless:true}); });
after(() => browser?.close());

async function openPage(t, path, view = "", {hash = "", storage = {}} = {}) {
  const context = await browser.newContext({viewport:{width:1440, height:900}, reducedMotion:"reduce", serviceWorkers:"block"});
  t.after(() => context.close());
  await context.addInitScript(values => { for (const [key, value] of Object.entries(values)) localStorage.setItem(key, value); }, {...(view ? {"cw.overview.profile":view} : {}), ...storage});
  const page = await context.newPage();
  page.setDefaultTimeout(8000);
  const calls = [];
  await page.route("**/*", async route => {
    const request = route.request(), url = new URL(request.url());
    if (url.pathname.startsWith("/assets/")) {
      try { return await route.fulfill({contentType:TYPES[extname(url.pathname)] || "application/octet-stream", body:await readFile(new URL(`..${url.pathname}`, import.meta.url))}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (request.isNavigationRequest() && pages[url.pathname]) return route.fulfill({contentType:"text/html; charset=utf-8", body:pages[url.pathname]});
    calls.push({path:url.pathname, method:request.method(), scope:url.searchParams.get("user_profile"), body:request.postData() ? request.postDataJSON() : null});
    const json = {
      "/api/app-auth/status":{enabled:true, configured:true, authenticated:true, is_admin:true, user},
      "/api/profile":{ok:true, user:{...user, preferences:{}, sessions:[]}},
      "/api/user-profiles":{ok:true, items:[{id:"alice", label:"Alice", instances:{PLEX:["PLEX-P01"]}}]},
      "/api/profile/hub-accounts":{ok:true, can_edit:true, accounts:[{provider:"PLEX", instance:"default", label:"default", included:true}]},
      "/api/profile/history":{ok:true, items:[movie], selection:[movie], endpoints:[ref("default"), movie.missing[0]], counts:{all:1}, total:1, page:1, page_count:1},
      "/api/profile/history/acknowledge":{ok:true, count:1},
      "/api/editor/send/preview":{ok:true, preview_id:"preview", providers:targets},
      "/api/editor/send/providers":{ok:true, providers:targets},
    }[url.pathname] || {ok:true, items:[]};
    return route.fulfill({json});
  });
  await page.goto(`https://admin-view.test${path}${hash}`, {waitUntil:"load"});
  await page.evaluate(() => window.CW.OverviewProfile?.ready);
  await page.waitForFunction(() => typeof window.openManualWatchedModal === "function");
  if (path !== "/" && path !== "/profile") await page.waitForFunction(() => document.documentElement.dataset.profileViewAs);
  return {page, calls};
}

async function search(page) {
  await page.evaluate(async () => (await import(`/assets/js/global-search.js?v=${encodeURIComponent(window.APP_VERSION || "")}`)).open());
  await page.locator("#cw-search input").fill("meet");
  await page.waitForFunction(() => {
    const text = document.querySelector("#cw-search-list")?.textContent || "";
    return /TMDB|No results/.test(text);
  });
  return page.locator("#cw-search-list").innerText();
}

for (const path of Object.keys(pages)) {
  for (const view of ["", ADMIN]) {
    test(`search offers TMDB on ${path} with ${view ? "the Admin view" : "all profiles"}`, async t => {
      const {page} = await openPage(t, path, view);
      assert.match(await search(page), /Search TMDB for meet/);
    });
  }
}

test("viewing a profile keeps the Hub read-only", async t => {
  const {page} = await openPage(t, "/hub", "alice");
  assert.equal(await page.locator("#profile-view-as-banner").isVisible(), true);
  assert.equal(await page.evaluate(() => window.CW.ItemActions.canWrite()), false);
  assert.match(await search(page), /No results for meet/);
});

test("the Admin view shows no read-only banner and still reads only its own accounts", async t => {
  const {page, calls} = await openPage(t, "/hub", ADMIN, {hash:"#history"});
  assert.equal(await page.locator("#profile-view-as-banner").isVisible(), false);
  assert.equal(await page.evaluate(() => window.CW.ItemActions.canWrite()), true);
  await page.waitForFunction(() => document.querySelector("#profile-panel-history.active"));
  for (let i = 0; i < 50 && !calls.some(call => call.path === "/api/profile/history"); i += 1) await page.waitForTimeout(100);
  const reads = calls.filter(call => call.path === "/api/profile/history");
  assert.ok(reads.length);
  assert.ok(reads.every(call => call.scope === ADMIN));
});

test("the Hub account picker lists and saves only the Admin accounts", async t => {
  const {page, calls} = await openPage(t, "/hub", ADMIN, {hash:"#history"});
  await page.locator('[data-hub-accounts="history"]:visible').first().click();
  await page.locator("#profile-accounts-dialog input[data-account]").waitFor();
  await page.locator('#profile-accounts-dialog [type="submit"]').click();
  await page.locator("#profile-accounts-dialog").waitFor({state:"hidden"});
  assert.deepEqual(calls.filter(call => call.path === "/api/profile/hub-accounts").map(call => [call.method, call.scope]), [["GET", ADMIN], ["POST", ADMIN]]);
});

async function selectMovie(t, view) {
  const opened = await openPage(t, "/hub", view, {hash:"#history"});
  await opened.page.locator("#profile-panel-history [data-timeline-select-item]").first().dispatchEvent("click");
  return opened;
}

for (const [view, expected] of [[ADMIN, ["TRAKT:default"]], ["", ["TRAKT:TRAKT-P01", "TRAKT:default"]]]) {
  for (const action of ["remove", "copy"]) {
    test(`Hub ${action} with ${view ? "the Admin view" : "all profiles"} offers ${expected.join(" and ")}`, async t => {
      const {page} = await selectMovie(t, view);
      await page.evaluate(() => {
        const open = window.openManualWatchedModal;
        window.openManualWatchedModal = props => { window.__scope = props.rowsCtx.sendScope; return open(props); };
      });
      await page.locator(`#profile-panel-history [data-timeline-${action}]`).first().dispatchEvent("click");
      await page.waitForFunction(() => window.__scope !== undefined);
      const offered = await page.evaluate(accounts => accounts.filter(account => !window.__scope || window.__scope.has(account)).sort(), ["TRAKT:default", "TRAKT:TRAKT-P01"]);
      assert.deepEqual(offered, expected);
    });
  }
}

test("the Admin removal sends nothing to other users' accounts", async t => {
  const {page, calls} = await selectMovie(t, ADMIN);
  await page.locator("#profile-panel-history [data-timeline-remove]").first().dispatchEvent("click");
  await page.locator(".cx-modal-shell").getByRole("button", {name:/^Remove/}).last().click();
  for (let i = 0; i < 50 && !calls.some(call => call.path === "/api/editor/send"); i += 1) await page.waitForTimeout(100);
  const sent = calls.find(call => call.path === "/api/editor/send")?.body;
  assert.deepEqual(sent?.providers?.map(row => `${row.provider}:${row.instance}`), ["TRAKT:default"]);
});

test("marking a gap reviewed in the Admin view stays within its accounts", async t => {
  const {page, calls} = await openPage(t, "/hub", ADMIN, {hash:"#history"});
  await page.locator("#profile-panel-history .cw-hist-card [data-hub-details]").first().click();
  await page.getByRole("menuitem", {name:"Mark missing on SIMKL as reviewed", exact:true}).click();
  for (let i = 0; i < 50 && !calls.some(call => call.path === "/api/profile/history/acknowledge"); i += 1) await page.waitForTimeout(100);
  assert.equal(calls.find(call => call.path === "/api/profile/history/acknowledge")?.scope, ADMIN);
});

test("the Admin view opens the Hub on the last used tab", async t => {
  const {page} = await openPage(t, "/hub", ADMIN, {storage:{"cw.hub.tab.preview":"ratings"}});
  await page.waitForFunction(() => document.querySelector("#profile-panel-ratings.active"));
});

test("Quick add opens from search on My profile", async t => {
  const {page} = await openPage(t, "/profile");
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await search(page);
  await page.locator("#cw-search-list .cw-search-item", {hasText:"Search TMDB for meet"}).click();
  await page.waitForFunction(() => [...document.querySelectorAll(".cx-modal-shell input")].some(input => input.value === "meet"));
  assert.deepEqual(errors, []);
});
