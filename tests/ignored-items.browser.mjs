/* tests/ignored-items.browser.mjs */
/* CrossWatch - Ignoring items and undoing it in Interactive sync, the Editor, Title mappings and the Analyzer */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import assert from "node:assert/strict";
import test from "node:test";
import {readFile, readdir, mkdir} from "node:fs/promises";
import {chromium} from "playwright";

const STYLES = ["themes/tokens","css/base","crosswatch","css/layout","css/components","css/pages","css/page-theme",
  "fonts/material-symbols-rounded","ui-shell","themes/flat","themes/original-coverage"];
const EPISODE = {type:"episode", title:"Mr. Monk", series_title:"Monk", season:1, episode:2, ids:{tvdb:"9"}, show_ids:{tmdb:"1695"}, watched_at:"2026-02-01T10:00:00Z"};
const PAIR = {id:"p1", source:"TRAKT", target:"SIMKL", mode:"one-way", enabled:true, features:{history:true}};

async function mount(t, theme, {body, scripts, answer, width = 1360, hash = ""}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:900}, reducedMotion:"reduce"});
  page.setDefaultTimeout(7000);
  const errors = [], posts = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  await page.route("https://ignored.test/**", async route => {
    const request = route.request(), url = new URL(request.url());
    if (url.pathname.startsWith("/assets/")) {
      try {
        return await route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)),
          contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : "text/javascript"});
      } catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/api/")) {
      const sent = request.method() === "POST" ? request.postDataJSON() : null;
      if (sent) posts.push([url.pathname, sent]);
      return route.fulfill({json:answer(url, sent) || {ok:true}});
    }
    return route.fulfill({contentType:"text/html", body:`<!doctype html><html data-cw-theme="${theme}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">${STYLES.map(name => `<link rel="stylesheet" href="/assets/${name}.css">`).join("")}</head><body>${body}${["helpers/dom", "helpers/mobile-experience", "js/item-actions", ...scripts].map(name => `<script src="/assets/${name}.js"></script>`).join("")}</body></html>`});
  });
  await page.goto(`https://ignored.test/${hash}`);
  await mkdir(".tmp/ignored-items", {recursive:true});
  return {page, posts, shot:name => page.screenshot({path:`.tmp/ignored-items/${name}-${theme}-${width}.png`})};
}

const dialog = page => page.locator("dialog[open]").last();
const choose = async (page, name, value) => dialog(page).locator(`select[name="${name}"]`).evaluate((node, wanted) => {
  node.value = wanted;
  node.dispatchEvent(new Event("change", {bubbles:true}));
}, value);
const options = async (page, name) => {
  await page.locator(`dialog[open] select[name="${name}"]`).waitFor({state:"attached"});
  return dialog(page).locator(`select[name="${name}"] option`).allTextContents();
};
const accept = page => dialog(page).getByRole("button", {name:/^Ignore$/}).click();

for (const [theme, width] of [["original", 1360], ["flat-dark", 390], ["flat-light", 1360]]) {
  test(`${theme} ${width}: Interactive sync ignores one row, shows it and undoes it`, async t => {
    const row = {id:"a", key:"tmdb:1695#s01e02", feature:"history", result:"add", operation:"add", provider:"SIMKL", instance:"default",
      selectable:true, selected:true, can_ignore:true, item:EPISODE, before:{}};
    const other = {...row, id:"b", key:"tmdb:1", item:{type:"movie", title:"Heat", year:1995, ids:{tmdb:"1"}, watched_at:"2026-02-01T10:00:00Z"}};
    let ignored = false;
    const state = () => ({id:"s", revision:1, selection_version:ignored ? 1 : 0, status:"review", pair:PAIR, features:["history"], notices:[],
      counts:{changes:ignored ? 1 : 2, selected:ignored ? 1 : 2, attention:0, conflicts:0, ignored:ignored ? 1 : 0}});
    const {page, posts, shot} = await mount(t, theme, {width, hash:"#interactive_sync?session=s", body:'<main id="page-interactive_sync"></main>', scripts:["js/interactive-sync"],
      answer(url) {
        if (url.pathname.endsWith("/undo")) { ignored = false; return {...state(), undone:1}; }
        if (url.pathname.endsWith("/ignore")) { ignored = true; return {...state(), ignored:{batch:"b1", ignored:1, added:1, skipped:0}}; }
        if (url.pathname.endsWith("/rows")) {
          const hidden = url.searchParams.get("result") === "ignored";
          const items = hidden ? [{...row, result:"ignored", selectable:false, selected:false, can_ignore:false, ignored_id:7, ignored_by:{kind:"show", pair_id:"p1"}}] : ignored ? [other] : [row, other];
          return {items, total:items.length, selectable:items.length, selected:items.length, reasons:[], offset:0, limit:75, counts:state().counts, selection_version:state().selection_version};
        }
        if (url.pathname === "/api/interactive-sync/s") return state();
        return {};
      }});
    await page.locator('[data-ignore="a"]').click();
    assert.deepEqual(await options(page, "what"), ["Only this watch", "This episode", "Whole show"]);
    assert.deepEqual(await options(page, "where"), ["This pair", "All pairs with TRAKT", "All pairs with SIMKL"]);
    await shot("interactive-dialog");
    await choose(page, "what", "show");
    await accept(page);
    await page.locator('[data-action="toggle-ignored"]').waitFor();
    const [path, sent] = posts.find(([name]) => name.endsWith("/ignore"));
    assert.equal(path, "/api/interactive-sync/s/ignore");
    assert.deepEqual([sent.what, sent.where, sent.ids], ["show", "pair", ["a"]]);
    await page.getByText("1 item ignored").waitFor();
    await shot("interactive-toast");
    await page.locator('[data-action="toggle-ignored"]').click();
    await page.locator('[data-undo-ignore="a"]').waitFor();
    await shot("interactive-ignored");
    await page.locator('[data-undo-ignore="a"]').click();
    await page.getByText("1 item can sync again").waitFor();
    assert.deepEqual(posts.at(-1)[1].ids, [7]);
  });
}

const editorFiles = (await readdir(new URL("../assets/js/editor/", import.meta.url)))
  .filter(name => name.endsWith(".js") && !["episode-groups.js", "episode-alignment.js", "mapping.js", "origin.js", "saved-mappings.js"].includes(name));

for (const theme of ["original", "flat-dark", "flat-light"]) {
  test(`${theme}: the Editor shows ignored rows, undoes them and ignores a whole show`, async t => {
    let rules = {"movie:1":{id:4, kind:"item", feature:"", pair_id:"", provider:"SIMKL", instance:"default"}};
    const items = {"movie:1":{type:"movie", title:"Heat", year:1995, ids:{tmdb:"949"}}, "episode:2":EPISODE};
    const {page, posts, shot} = await mount(t, theme, {body:'<div id="layout"><section id="page-editor" class="cw-themed-page"></section></div>',
      scripts:["helpers/selection-bar", ...editorFiles.map(name => `js/editor/${name.slice(0, -3)}`), "js/editor"],
      answer(url) {
        if (url.pathname === "/api/editor/state/providers") return {providers:["SIMKL"]};
        if (url.pathname === "/api/editor") return {source:"state", provider:"SIMKL", provider_instance:"default", items, manual_adds:{}, manual_blocks:[], ignored:rules, mapping_scopes:[{id:"p1", label:"Main"}]};
        if (url.pathname === "/api/editor/ignored/undo") { rules = {}; return {ok:true, undone:1}; }
        if (url.pathname === "/api/editor/ignored" && url.searchParams.has("provider")) return {ok:true, ignored:rules};
        if (url.pathname === "/api/editor/ignored") { rules = {"episode:2":{id:5, kind:"show", feature:"", pair_id:"p1", provider:"SIMKL", instance:"default"}}; return {ok:true, batch:"b2", ignored:1}; }
        if (url.pathname.includes("provider-instances")) return {instances:[{id:"default", label:"Default"}]};
        if (url.pathname === "/api/editor/send/options") return {providers:[]};
        return {ok:true};
      }});
    await page.evaluate(() => { localStorage.setItem("cw-editor-ui", JSON.stringify({source:"state", kind:"history", snapshot:"SIMKL", instance:"default"})); });
    await page.reload();
    const held = page.locator("#cw-tbody tr.cw-row-deleted");
    await held.waitFor();
    assert.equal(await held.count(), 1);
    await shot("editor");
    await page.waitForFunction(() => /All pairs with/.test(document.querySelector("#cw-tbody tr.cw-row-deleted .cw-btn-del")?.title || ""));
    await held.locator(".cw-btn-del").first().click();
    await page.getByText("1 item can sync again").waitFor();
    assert.deepEqual(posts.at(-1), ["/api/editor/ignored/undo", {ids:[4]}]);
    assert.equal(await held.count(), 0);
    await page.locator(".cw-btn-ignore-show").click();
    assert.deepEqual(await options(page, "what"), ["Only this watch", "This episode", "Whole show"]);
    await choose(page, "what", "show");
    await choose(page, "where", "p1");
    await shot("editor-dialog");
    await accept(page);
    await held.waitFor();
    const sent = posts.at(-1)[1];
    assert.deepEqual([sent.what, sent.items[0].pair_id, sent.items[0].item.show_ids], ["show", "p1", {tmdb:"1695"}]);
  });
}

test("Title mappings lists every ignored item and undoes a mixed selection", async t => {
  const rows = [
    {ignored_id:3, entry_type:"block", provider:"*", instance:"default", feature:"playlists", kind:"item", key:"tmdb:603", corrected:{title:"The Matrix", type:"movie", ids:{tmdb:"603"}}},
    {ignored_id:2, entry_type:"block", provider:"SIMKL", instance:"default", pair_id:"p1", scope_label:"Main", feature:"", kind:"show", key:"tmdb:1695#show", corrected:{title:"Monk", type:"show", ids:{tmdb:"1695"}}},
    {entry_type:"block", provider:"SIMKL", instance:"default", pair_id:"", scope_label:"All pairs", feature:"ratings", key:"tmdb:9", corrected:null}];
  const {page, posts, shot} = await mount(t, "flat-dark", {body:"", scripts:[],
    answer(url) {
      if (url.pathname === "/api/editor/mappings") return url.searchParams.get("entry_type") === "block" ? {items:rows, total:3, sources:[{provider:"SIMKL", instance:"default"}], block_scopes:[]} : {items:[], total:0, sources:[]};
      if (url.pathname.endsWith("/undo")) return {ok:true, undone:2};
      if (url.pathname.endsWith("/delete-many")) return {ok:true, deleted:1, skipped:0};
      return {ok:true};
    }});
  await page.evaluate(async () => (await import("/assets/js/editor/saved-mappings.js")).open(null, null));
  const root = page.locator(".sm-dialog");
  await root.locator('[data-view="block"]').click();
  await root.locator("[data-unblock]").first().waitFor();
  assert.deepEqual(await root.locator(".sm-scope strong").allTextContents(), ["Everywhere", "Whole show · Main", "All pairs"]);
  assert.match(await root.locator(".sm-scope-meta").nth(1).textContent(), /All features/);
  await shot("mappings");
  await page.evaluate(() => { window.confirm = () => true; });
  await root.locator("[data-pick-page]").check();
  await root.locator("[data-bulk]").click();
  if (await page.locator("dialog[open]").count() > 1) await dialog(page).getByRole("button").last().click();
  await root.getByText("3 items can sync again").waitFor();
  assert.deepEqual(posts.map(([path, body]) => [path.split("/").slice(-2).join("/"), body.ids || body.rules.map(rule => rule.key)]), [["ignored/undo", [3, 2]], ["mappings/delete-many", ["tmdb:9"]]]);
});

for (const [theme, width] of [["original", 1360], ["flat-dark", 390], ["flat-light", 1360]]) {
  test(`${theme} ${width}: the Analyzer ignores a missing item and undoes it from its list`, async t => {
    let ignored = false;
    const base = {provider:"TRAKT", feature:"history", key:"tmdb:1695#s01e02", title:"Mr. Monk", series_title:"Monk", season:1, episode:2, item_type:"episode", ids:{}, targets:["SIMKL"], pair_id:"p1"};
    const {page, posts, shot} = await mount(t, theme, {width, body:'<section id="page-analyzer"></section>', scripts:[],
      answer(url) {
        if (url.pathname === "/api/pairs") return [PAIR];
        if (url.pathname === "/api/analyzer/problems") return {problems:[ignored ? {...base, type:"blocked_manual", severity:"info", ignored:{id:8, kind:"watch"}} : {...base, type:"missing_peer", severity:"warn"}], attention:{rows:[], counts:{}},
          pair_exclusions:ignored ? [{source:"TRAKT", target:"SIMKL", feature:"history", excluded_total:1, excluded_ignored:1}] : [], snapshot_gaps:[]};
        if (url.pathname === "/api/analyzer/state") return {items:[], total:1};
        if (url.pathname === "/api/editor/ignored") { ignored = true; return {ok:true, batch:"b3", ignored:1}; }
        if (url.pathname.endsWith("/undo")) { ignored = false; return {ok:true, undone:1}; }
        return {};
      }});
    await page.evaluate(async () => { const module = await import("/assets/js/analyzer/index.js"); await module.default.mount(document.getElementById("page-analyzer")); });
    await page.locator("[data-ignore]").click();
    assert.deepEqual(await options(page, "what"), ["Only this watch", "This episode", "Whole show"]);
    await shot("analyzer-dialog");
    await accept(page);
    await page.getByText("1 item ignored").waitFor();
    const sent = posts.at(-1)[1];
    assert.deepEqual([sent.origin, sent.items[0].pair_id, sent.items[0].key, sent.items[0].key_provider], ["analyzer", "p1", base.key, "TRAKT"]);
    if (width > 760) await page.locator('.an-tab[data-view="blocked"]').click();
    else await page.locator("#an-mobile-view").evaluate(node => { node.value = "blocked"; node.dispatchEvent(new Event("change", {bubbles:true})); });
    await page.locator("[data-release]").waitFor();
    await shot("analyzer-ignored");
    await page.locator("[data-release]").click();
    await page.getByText("1 item can sync again").waitFor();
    assert.deepEqual(posts.at(-1), ["/api/editor/ignored/undo", {ids:[8]}]);
  });
}
