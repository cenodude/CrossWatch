/* tests/fetch-repeat.test.mjs */
/* CrossWatch - Saves are never repeated after a lost connection */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const page = readFileSync(new URL("../ui_frontend.py", import.meta.url), "utf8");
const script = page.split("<script>").map((part) => part.split("</script>")[0]).find((part) => part.includes("__cwAuthPendingWrapped"));

function load({ pending = false, failures = 1 } = {}) {
  const calls = [];
  const window = {
    cwIsAuthSetupPending: () => pending,
    fetch: async (url, init) => {
      calls.push({ url, method: init?.method || "GET" });
      if (calls.length <= failures) throw new TypeError("Failed to fetch");
      return { ok: true };
    },
  };
  vm.runInNewContext(script, { window, URL, Response, location: { origin: "http://cw.test" } });
  return { fetch: window.fetch, calls };
}

for (const method of ["POST", "PUT", "PATCH", "DELETE"]) {
  test(`a ${method} is sent once when the connection is lost`, async () => {
    const { fetch, calls } = load();
    await assert.rejects(fetch("/api/manual/watched", { method }), /Failed to fetch/);
    assert.equal(calls.length, 1);
  });
}

test("a Request object with a save is sent once too", async () => {
  const { fetch, calls } = load();
  await assert.rejects(fetch({ url: "http://cw.test/api/editor/send", method: "POST" }), /Failed to fetch/);
  assert.equal(calls.length, 1);
});

test("reads are still tried again", async () => {
  const { fetch, calls } = load();
  assert.equal((await fetch("/api/status")).ok, true);
  assert.equal(calls.length, 2);
});

test("a save during setup is sent once", async () => {
  const { fetch, calls } = load({ pending: true });
  await assert.rejects(fetch("/api/app-auth/credentials", { method: "POST" }), /Failed to fetch/);
  assert.equal(calls.length, 1);
});
