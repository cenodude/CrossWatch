/* tests/stats-late-login.browser.mjs */
/* CrossWatch - Statistics startup when the login check answers late */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */

import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {chromium} from 'playwright';

const pageHtml = `<!doctype html><html><body>
<div id="conn-badges"></div>
<section id="stats-card"><span id="stat-feature-label">Now</span><span id="stat-now" data-v="0">0</span><div id="stat-providers"></div></section>
<script>
localStorage.setItem('insights.feature', 'collection');
window.__cwAuthSetupPending = true;
window.cwIsAuthSetupPending = () => window.__cwAuthSetupPending === true;
window.__cwAuthBootstrapPromise = new Promise((resolve, reject) => {
  window.answerLogin = (blocked, fail) => { window.__cwAuthSetupPending = blocked; if (fail) reject(new Error('offline')); else resolve({blocked}); };
});
window.CW = {AuthState: {read: () => ({isAdmin: true})}};
window.getConfiguredProviders = () => ['PLEX'];
if (new URLSearchParams(location.search).has('early')) answerLogin(false);
</script>
<script src="/assets/helpers/provider-meta.js"></script>
<script src="/assets/js/insights.js"></script>
</body></html>`;

async function open(t, query = '') {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage();
  page.setDefaultTimeout(6000);
  const requests = [];
  await page.route('http://stats-login.test/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      try { return await route.fulfill({contentType: 'text/javascript', body: await readFile(new URL('..' + url.pathname, import.meta.url))}); }
      catch { return route.fulfill({status: 404, body: ''}); }
    }
    if (url.pathname === '/api/insights') {
      requests.push(url.searchParams.get('history'));
      return route.fulfill({json: {features: {collection: {now: 84, providers: {PLEX: 84}, providers_active: {PLEX: true}}}, history: []}});
    }
    if (url.pathname.startsWith('/api/')) return route.fulfill({json: {ok: true}});
    return route.fulfill({contentType: 'text/html', body: pageHtml});
  });
  await page.goto('http://stats-login.test/' + query);
  return {page, requests};
}

const loaded = page => page.waitForFunction(() => document.querySelector('#stat-now').textContent === '84');

test('Statistics load when the login check answers after the page', async t => {
  const {page, requests} = await open(t);
  await page.waitForTimeout(400);
  assert.deepEqual(requests, []);
  assert.equal(await page.locator('#stat-feature-label').textContent(), 'Now');
  await page.evaluate(() => answerLogin(false));
  await loaded(page);
  assert.notEqual(await page.locator('#stat-feature-label').textContent(), 'Now');
  assert.deepEqual([...requests].sort(), ['0', '60']);
});

test('Statistics load when the login check fails after the page', async t => {
  const {page, requests} = await open(t);
  await page.evaluate(() => answerLogin(false, true));
  await loaded(page);
  assert.deepEqual([...requests].sort(), ['0', '60']);
});

test('Statistics load once when the login check answers first', async t => {
  const {page, requests} = await open(t, '?early');
  await loaded(page);
  await page.waitForTimeout(400);
  assert.deepEqual([...requests].sort(), ['0', '60']);
});

test('Statistics stay idle while the first setup is still open', async t => {
  const {page, requests} = await open(t);
  await page.evaluate(() => answerLogin(true));
  await page.waitForTimeout(500);
  assert.deepEqual(requests, []);
});
