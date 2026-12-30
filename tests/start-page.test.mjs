/* tests/start-page.test.mjs */
/* CrossWatch - Start page redirect and address handling */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import vm from "node:vm";

const read = path => readFileSync(new URL(`../${path}`, import.meta.url), "utf8").replaceAll("\r\n", "\n");
const shell = read("ui_frontend.py");
const at = shell.indexOf("const segment = (value) =>");
const boot = shell.slice(shell.lastIndexOf("<script>", at) + 8, shell.indexOf("</script>", at));
const core = read("assets/helpers/core.js");
const routeHash = core.slice(core.indexOf("  function routeHash("), core.indexOf("  function writeRouteHash("));

function open(address, startPage) {
  const url = new URL(address, "http://localhost");
  const replaced = [];
  const dataset = startPage ? {cwStartPage: startPage} : {};
  const window = {location: {hash: url.hash, search: url.search, replace: to => replaced.push(to)}};
  vm.runInNewContext(boot, {window, document: {documentElement: {dataset}}, URLSearchParams, decodeURIComponent});
  return {to: replaced[0] ?? null, tab: dataset.cwInitialTab};
}

test("Hub as start page opens the Hub only when no page was asked for", () => {
  for (const address of ["/", "/#", "/?ui=compact"]) assert.equal(open(address, "hub").to, "/hub", address);
  for (const [address, tab] of [["/#main", "main"], ["/?main=1", "main"], ["/?main=1#main", "main"], ["/#settings/providers", "settings"], ["/#snapshots", "snapshots"], ["/#playlists?list=1", "playlists"]]) {
    assert.deepEqual(open(address, "hub"), {to: null, tab}, address);
  }
});

test("without the setting the root address opens Sync", () => {
  for (const address of ["/", "/#main", "/?ui=compact"]) assert.deepEqual(open(address), {to: null, tab: "main"}, address);
});

test("Sync keeps its own address when the Hub is the start page", () => {
  for (const [startPage, expected] of [["hub", "#main"], [undefined, ""]]) {
    const context = {window: {location: {hash: ""}}, document: {documentElement: {dataset: {cwStartPage: startPage}}}, normalizeSettingsPane: value => value};
    assert.equal(vm.runInNewContext(`${routeHash}; routeHash("main")`, context), expected);
  }
});
