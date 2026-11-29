/* tests/movieparadise-quota.test.mjs */
/* CrossWatch - Movie Paradise quota lines in the connection status tooltip */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import vm from "node:vm";
import { readFileSync } from "node:fs";

const source = readFileSync(new URL("../assets/helpers/provider-meta.js", import.meta.url), "utf8");

function load() {
  const window = { CW: { I18n: { t: (key, vars) => `${key}${vars ? " " + JSON.stringify(vars) : ""}` } } };
  vm.runInContext(source, vm.createContext({ window, console }));
  return (data) => [...window.CW.ProviderMeta.movieParadiseQuotaDetails(data)];
}

test("shows changes left today with the limit and the reset", () => {
  const lines = load()({ mp_items_remaining: 9962, mp_items_limit: 10000, mp_resets_at: 1800057600, mp_pool_remaining: 100000 });
  assert.match(lines[0], /dashboard\.status\.changesLeftOf .*"left":9962.*"limit":10000/);
  assert.match(lines[1], /^dashboard\.status\.resets/);
  assert.match(lines[2], /dashboard\.status\.firstSyncLeft .*"left":100000/);
});

test("names the integration that holds the first-sync allowance", () => {
  const lines = load()({ mp_pool_remaining: 100000, mp_pool_hold: "trakt_sync" });
  assert.deepEqual(lines, ['dashboard.status.firstSyncHeld {"name":"Trakt sync"}']);
});

test("shows awaiting quota after the daily reset and nothing without data", () => {
  const detail = load();
  assert.deepEqual(detail({ mp_quota_expired: true }), ["dashboard.status.awaitingQuota"]);
  assert.deepEqual(detail({}), []);
});
