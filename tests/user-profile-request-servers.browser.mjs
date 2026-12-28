/* tests/user-profile-request-servers.browser.mjs */
/* CrossWatch - Radarr and Sonarr servers shared by several user profiles */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {chromium} from 'playwright';

test('request servers can be shared, other accounts keep one owner', async t => {
  const browser = await chromium.launch();
  t.after(() => browser.close());
  const page = await browser.newPage();
  page.setDefaultTimeout(8000);
  const errors = [], saved = [];
  page.on('pageerror', error => errors.push(error.message));
  const row = (id, label = '') => ({id, label: label || 'Default', friendly_label: label, display_label: label || 'Default', configured: true});
  const kids = {id: 'kids', label: 'Kids', instances: {RADARR: ['default'], TRAKT: ['TRAKT-P01']}, manual_instances: {RADARR: ['default'], TRAKT: ['TRAKT-P01']}, resources: {}};
  await page.route('http://profiles.test/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      try { return await route.fulfill({body: await readFile(new URL('..' + url.pathname, import.meta.url)), contentType: url.pathname.endsWith('.css') ? 'text/css' : 'text/javascript'}); }
      catch { return route.fulfill({status: 404, body: ''}); }
    }
    if (url.pathname === '/api/provider-instances') return route.fulfill({json: {RADARR: [row('default'), row('RADARR-P01', 'Radarr 4K')], SONARR: [row('default')], TRAKT: [row('default'), row('TRAKT-P01', 'Kids Trakt'), row('TRAKT-P02', 'Alice Trakt')]}});
    if (url.pathname.startsWith('/api/user-profiles')) {
      if (route.request().method() === 'GET') return route.fulfill({json: {ok: true, items: [kids], resources: {}}});
      saved.push(route.request().postDataJSON());
      return route.fulfill({json: {ok: true, profile: {id: 'alice', label: 'Alice'}}});
    }
    if (url.pathname.startsWith('/api/')) return route.fulfill({json: {ok: true, items: [], users: []}});
    return route.fulfill({contentType: 'text/html', body: '<!doctype html><html><head><meta charset="utf-8"><link rel="stylesheet" href="/assets/css/user-profile-wizard.css"></head><body><div id="cw-user-profile-manager"></div><script src="/assets/helpers/provider-meta.js"></script><script src="/assets/js/user-profiles.js"></script></body></html>'});
  });
  await page.goto('http://profiles.test/');
  await page.evaluate(() => window.cwUserProfilesManager.init(true));
  await page.evaluate(() => window.cwUserProfilesNew());
  const root = page.locator('[data-upw-root]');
  const next = () => root.locator('button', {hasText: /Continue|Create profile/}).last().click();
  await root.locator('#cw-upm-modal-label').fill('Alice');
  await next();
  const tiles = provider => root.locator(`.cw-upw-provider[data-provider="${provider}"] input`).evaluateAll(inputs => inputs.map(input => [input.value, input.disabled]));
  await root.locator('.cw-upw-provider').first().waitFor();
  assert.deepEqual(await tiles('RADARR'), [['default', false], ['RADARR-P01', false]]);
  assert.deepEqual(await tiles('SONARR'), [['default', false]]);
  assert.deepEqual(await tiles('TRAKT'), [['TRAKT-P02', false], ['TRAKT-P01', true]]);
  for (const provider of ['RADARR', 'SONARR']) await root.locator(`.cw-upw-provider[data-provider="${provider}"] .cw-upw-tile`).filter({has: page.locator('input[value="default"]')}).click();
  assert.match(await root.locator('.cw-upw-count').innerText(), /^2 /);
  for (let step = 0; step < 4; step++) await next();
  await page.waitForFunction(() => !document.querySelector('[data-upw-root] .cw-upw-provider'));
  await t.waitFor(() => assert.equal(saved.length, 1));
  assert.deepEqual(saved[0].instances, {RADARR: ['default'], SONARR: ['default']});
  assert.deepEqual(errors, []);
});
