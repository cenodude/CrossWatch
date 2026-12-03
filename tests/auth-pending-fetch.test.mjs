/* tests/auth-pending-fetch.test.mjs */
/* CrossWatch - Reads made while the sign-in check runs wait for it instead of getting empty answers */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

const source = readFileSync(new URL('../ui_frontend.py', import.meta.url), 'utf8');
const wrapper = source.match(/<script>(\(\(\)=>\{const origFetch=window\.fetch;.*?__cwAuthPendingWrapped:true\}\)\}\)\(\);)<\/script>/)[1];

function page() {
  const calls = [];
  const window = {__cwAuthSetupPending: true};
  window.cwIsAuthSetupPending = () => window.__cwAuthSetupPending === true;
  window.fetch = async (resource) => {
    calls.push(String(resource));
    return new Response('{"real":true}', {status: 200, headers: {'Content-Type': 'application/json'}});
  };
  let finish;
  window.__cwAuthBootstrapPromise = new Promise(resolve => { finish = resolve; });
  const done = blocked => {
    window.__cwAuthSetupPending = blocked;
    window.__cwAuthBootstrapState = {blocked};
    finish(window.__cwAuthBootstrapState);
  };
  vm.runInNewContext(wrapper, {window, location: {origin: 'https://cw.test'}, URL, Response, String});
  return {window, calls, done};
}

test('a config read during the sign-in check waits and gets the real config', async () => {
  const {window, calls, done} = page();
  const read = window.fetch('/api/config');
  await new Promise(resolve => setTimeout(resolve, 10));
  assert.deepEqual(calls, []);
  done(false);
  assert.deepEqual(await (await read).json(), {real: true});
  assert.deepEqual(calls, ['/api/config']);
});

test('while sign-in still has to be set up, reads get the empty placeholder', async () => {
  const {window, calls, done} = page();
  done(true);
  assert.deepEqual(await (await window.fetch('/api/config')).json(), {});
  assert.deepEqual(await (await window.fetch('/api/pairs')).json(), []);
  assert.deepEqual(calls, []);
});

test('the sign-in check itself is never held back', async () => {
  const {window, calls} = page();
  await window.fetch('/api/config/meta');
  await window.fetch('/api/app-auth/status');
  assert.deepEqual(calls, ['/api/config/meta', '/api/app-auth/status']);
});
