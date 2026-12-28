/* tests/playlist-labels.browser.mjs */
/* CrossWatch - Labels and tags in the playlist pickers */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import {describe, test} from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {chromium} from "playwright";

const styles = ["themes/tokens", "css/base", "crosswatch", "css/layout", "css/components", "css/pages", "css/page-theme", "fonts/material-symbols-rounded", "ui-shell", "themes/flat", "themes/original-coverage"];
const list = (id, name, type, writable = true) => ({provider:"PLEX", instance:"default", id, name, kind:"regular", endpoint_type:type, media_types:["movie", "show"], writable, can_add:writable, can_remove:writable, extra:{endpoint_type:type}});
const siloTag = {...list("tag:gore", "gore", "tag"), provider:"SILO", can_read:false};
const siloLists = [{...list("collection:c1", "Family", "collection"), provider:"SILO"}, siloTag];
const resources = [list("__watchlist__", "Watchlist", "watchlist"), list("50", "Weekend", "playlist"), list("collection:1:9", "Marvel", "collection"), list("label:Kids", "Kids", "label"), list("label:Kids watchlist", "Kids watchlist", "label", false)];

async function open(t, width) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:900}, reducedMotion:"reduce"});
  page.setDefaultTimeout(8000);
  const errors = [], created = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.route("https://playlists.test/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      try { return await route.fulfill({body:await readFile(new URL(".." + url.pathname, import.meta.url)), contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : url.pathname.endsWith(".svg") ? "image/svg+xml" : "text/javascript"}); }
      catch { return route.fulfill({status:404, body:""}); }
    }
    if (url.pathname.startsWith("/api/")) {
      const json = {ok:true};
      if (url.pathname.endsWith("/providers")) json.providers = [{provider:"PLEX", label:"Plex", create_endpoint_types:["playlist", "tag"], instance:"default", configured:true}, {provider:"SILO", label:"Silo", create_endpoint_types:["collection", "tag"], capabilities:{write_only_endpoint_types:["tag"]}, instance:"default", configured:true}];
      if (url.pathname.endsWith("/endpoints")) json.endpoints = [{id:"EP-01", name:"Kids label", provider:"PLEX", instance:"default", playlist_id:"label:Kids watchlist", playlist_name:"Kids watchlist", playlist_type:"label", item_count:2}, {id:"EP-02", name:"Silo tag", provider:"SILO", instance:"default", playlist_id:"tag:gore", playlist_name:"gore", playlist_type:"tag", can_read:false, can_add:true, can_remove:true, item_count:1}, {id:"EP-03", name:"Family", provider:"SILO", instance:"default", playlist_id:"collection:c1", playlist_name:"Family", playlist_type:"collection", can_add:true, can_remove:true, item_count:1}];
      if (url.pathname.endsWith("/mappings")) json.mappings = [{id:"MAP-01", name:"MAP-01", source_endpoint:"EP-01", target_endpoints:["EP-02"], membership:"managed_only", order:"ignore", enabled:true}];
      if (url.pathname.endsWith("/resources")) json.resources = url.searchParams.get("provider") === "SILO" || url.pathname.includes("SILO") ? siloLists : resources;
      if (route.request().method() === "POST" && url.pathname.endsWith("/resources")) { json.resource = list("tag:New", route.request().postDataJSON().name, "tag"); created.push(route.request().postDataJSON()); }
      return route.fulfill({json});
    }
    return route.fulfill({contentType:"text/html", body:`<!doctype html><html data-cw-theme="flat-dark" class="cw-theme-dark" data-tab="playlists" data-cw-role="admin" data-cw-perm-write="on"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">${styles.map(file => `<link rel="stylesheet" href="/assets/${file}.css">`).join("")}</head><body><div id="layout"><section id="page-playlists" class="card tab-page cw-themed-page"></section></div><script src="/assets/js/playlists.js"></script></body></html>`});
  });
  await page.goto("https://playlists.test/#playlists");
  await page.getByText("Label (Beta)").first().waitFor();
  const act = action => page.locator(`[data-action="${action}"]`).first().evaluate(node => node.click());
  return {page, errors, created, act};
}

describe("Labels and tags in the playlist pickers", {concurrency:2}, () => {
  for (const width of [390, 1440]) test(`${width}: labels come last, are marked Beta and can be a destination`, async t => {
    const {page, errors, created, act} = await open(t, width);
    await act("sync-wizard");
    for (const id of ["#pl-wz-src-account", "#pl-wz-dst-account"]) await page.locator(id).evaluate(node => {
      node.value = [...node.options].find(option => option.value).value;
      node.dispatchEvent(new Event("change", {bubbles:true}));
    });
    const options = id => page.locator(`${id} option`).allTextContents();
    await page.waitForFunction(() => document.querySelectorAll("#pl-wz-src-list option").length === 5);
    assert.deepEqual(await options("#pl-wz-src-list"), ["Marvel (Collection)", "Watchlist", "Weekend (Playlist)", "Kids (Label, Beta)", "Kids watchlist (Label, Beta)"]);
    await page.waitForFunction(() => document.querySelectorAll("#pl-wz-dst-list option").length > 1);
    assert.deepEqual((await options("#pl-wz-dst-list")).filter(text => text.includes("Label")), ["Kids (Label, Beta)"]);
    const pick = (id, value) => page.locator(id).evaluate((node, value) => { node.value = value; node.dispatchEvent(new Event("change", {bubbles:true})); }, value);
    await pick("#pl-wz-dst-list", "__new__");
    await pick("#pl-wz-src-list", "50");
    assert.equal(await page.locator("#pl-wz-new-type").inputValue(), "playlist");
    await pick("#pl-wz-src-list", "label:Kids");
    assert.equal(await page.locator("#pl-wz-new-type").inputValue(), "tag");
    assert.deepEqual(await options("#pl-wz-new-type"), ["Playlist", "Tag (Beta)"]);
    const long = "Kids: age 6+ approved by both parents", save = page.locator("[data-modal-primary]");
    await page.locator("#pl-wz-new-name").fill(long);
    assert.equal(await save.isEnabled(), true);
    await page.locator("#pl-wz-new-name").fill("a|b");
    assert.equal(await save.isDisabled(), true);
    await page.locator("#pl-wz-new-name").fill(long);
    await pick("#pl-wz-new-type", "playlist");
    assert.equal(await save.isDisabled(), true);
    await pick("#pl-wz-new-type", "tag");
    assert.equal(await save.isEnabled(), true);
    if (process.env.CW_SHOTS) await page.screenshot({path:`${process.env.CW_SHOTS}/wizard-${width}.png`});
    await page.reload();
    await page.getByText("Label (Beta)").first().waitFor();
    await act("endpoint-new");
    await page.locator(".pl-resource-row").nth(4).waitFor();
    const rows = await page.locator(".pl-resource-row").evaluateAll(nodes => nodes.map(node => [node.dataset.playlistId, !!node.querySelector(".cw-beta-badge")]));
    assert.deepEqual(rows, resources.map(row => [row.id, row.endpoint_type === "label"]));
    await page.locator("#pl-ep-playlist-search").fill("label");
    assert.equal(await page.locator(".pl-resource-row").count(), 2);
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    assert.ok(await page.locator(".pl-resource-row .cw-beta-badge").evaluateAll(nodes => nodes.every(node => {
      const box = node.getBoundingClientRect(), top = document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2);
      return node === top;
    })));
    if (process.env.CW_SHOTS) await page.screenshot({path:`${process.env.CW_SHOTS}/endpoint-${width}.png`});
    await page.locator("#pl-ep-playlist-search").fill("");
    await page.locator("#pl-ep-list-create").click();
    await page.locator("#pl-ep-create-name").fill(long);
    assert.equal(await page.locator("#pl-ep-create-submit").isDisabled(), true);
    await page.locator("#pl-ep-create-type").evaluate(node => { node.value = "tag"; node.dispatchEvent(new Event("change", {bubbles:true})); });
    assert.equal(await page.locator("#pl-ep-create-submit").isEnabled(), true);
    await page.locator("#pl-ep-create-submit").click();
    const made = page.locator('.pl-resource-row.selected[data-playlist-id="tag:New"]');
    await made.waitFor();
    assert.equal(await made.locator(".cw-beta-badge").count(), 1);
    assert.deepEqual([created[0].media_type, created[0].name], ["tag", long]);
    if (process.env.CW_SHOTS) await page.screenshot({path:`${process.env.CW_SHOTS}/created-${width}.png`});
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    assert.deepEqual(errors, []);
  });

  for (const width of [390, 1440]) test(`${width}: a list that cannot be read is only a destination, without exact copy`, async t => {
    const {page, errors, act} = await open(t, width);
    await act("sync-wizard");
    const pick = (id, value) => page.locator(id).evaluate((node, value) => { node.value = value; node.dispatchEvent(new Event("change", {bubbles:true})); }, value);
    const values = id => page.locator(`${id} option`).evaluateAll(nodes => nodes.map(node => node.value));
    const mirror = page.locator('input[name="pl-wz-mode"][value="mirror"]');
    await pick("#pl-wz-src-account", "SILO|default");
    await page.waitForFunction(() => document.querySelector('#pl-wz-src-list option[value="collection:c1"]'));
    assert.deepEqual(await values("#pl-wz-src-list"), ["collection:c1"]);
    await pick("#pl-wz-src-account", "PLEX|default");
    await page.waitForFunction(() => document.querySelector('#pl-wz-src-list option[value="label:Kids"]'));
    await pick("#pl-wz-dst-account", "SILO|default");
    await page.waitForFunction(() => document.querySelector('#pl-wz-dst-list option[value="tag:gore"]'));
    assert.deepEqual(await values("#pl-wz-dst-list"), ["__new__", "collection:c1", "tag:gore"]);
    await pick("#pl-wz-dst-list", "collection:c1");
    await mirror.evaluate(node => node.click());
    assert.equal(await mirror.isChecked(), true);
    await pick("#pl-wz-dst-list", "tag:gore");
    assert.deepEqual([await mirror.isDisabled(), await mirror.isChecked(), await page.locator('input[name="pl-wz-mode"][value="managed_only"]').isChecked()], [true, false, true]);
    assert.match(await page.locator("#pl-wz-note").textContent(), /Exact copy is not available/);
    if (process.env.CW_SHOTS) await page.screenshot({path:`${process.env.CW_SHOTS}/silo-tag-${width}.png`});
    await pick("#pl-wz-dst-list", "__new__");
    await pick("#pl-wz-src-list", "label:Kids");
    assert.equal(await page.locator("#pl-wz-new-type").inputValue(), "tag");
    assert.equal(await mirror.isDisabled(), true);
    await pick("#pl-wz-new-type", "collection");
    assert.equal(await mirror.isDisabled(), false);
    assert.equal(await page.locator("#pl-wz-note").textContent(), "");
    await page.reload();
    await page.getByText("Label (Beta)").first().waitFor();
    await page.locator(`[data-action="mapping-edit"]`).first().waitFor({state:"attached"});
    await act("mapping-edit");
    assert.equal(await page.locator("#pl-se-mode-mirror").isDisabled(), true);
    await page.locator("[data-sync-advanced]").click();
    await page.locator("#pl-map-source").waitFor({state:"attached"});
    const off = id => page.locator(`${id} option`).evaluateAll(nodes => nodes.filter(node => node.disabled).map(node => node.value));
    assert.deepEqual(await off("#pl-map-source"), ["EP-02"]);
    assert.deepEqual(await off("#pl-map-membership"), ["mirror"]);
    assert.equal(await page.locator("#pl-map-ruleset").isDisabled(), true);
    await pick("#pl-map-targets", "EP-03");
    assert.deepEqual(await off("#pl-map-membership"), []);
    assert.equal(await page.locator("#pl-map-ruleset").isDisabled(), false);
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    assert.deepEqual(errors, []);
  });
});
