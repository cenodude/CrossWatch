/* tests/fix-match-accounts.browser.mjs */
/* CrossWatch - Fix a wrong match picks the account inside the fix screen */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import vm from 'node:vm';
import {chromium} from 'playwright';

const ROW = {id: 'r1', provider: 'SIMKL', instance: 'default', feature: 'history', item: {type: 'episode', title: 'Monster', season: 3, episode: 3, show_ids: {tmdb: '113988'}}};
const ACCOUNTS = [{id: 'SIMKL:default', label: 'SIMKL', logo: '/assets/img/SIMKL.svg'}, {id: 'TRAKT:default', label: 'Trakt', logo: ''}, {id: 'CROSSWATCH:default', label: 'CrossWatch', logo: ''}];

async function fixture(t, theme = '', width = 1100) {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport: {width, height: 900}});
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on('pageerror', (e) => errors.push(e.message));
  t.after(() => assert.deepEqual(errors, []));
  await page.route('**/*', async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      try { return route.fulfill({contentType: url.pathname.endsWith('.css') ? 'text/css' : url.pathname.endsWith('.svg') ? 'image/svg+xml' : 'text/javascript', body: await readFile(new URL('..' + url.pathname, import.meta.url))}); }
      catch { return route.fulfill({status: 404, body: ''}); }
    }
    const css = ['themes/tokens', 'css/base', 'crosswatch', 'css/components', 'css/page-theme', 'css/interactive-sync', 'themes/flat', 'fonts/material-symbols-rounded'];
    return route.fulfill({contentType: 'text/html', body: `<!doctype html><html${theme ? ` data-cw-theme="${theme}"` : ''}><head>${css.map((f) => `<link rel="stylesheet" href="/assets/${f}.css">`).join('')}</head><body><script type="module">
      import {openMappingWorkspace} from '/assets/js/interactive-sync-mapping.js';
      window.picked = [];
      window.closes = 0;
      window.opened = '';
      window.hold = null;
      window.asked = 0;
      window.confirm = () => { window.asked += 1; return false; };
      const api = {catalogs: async () => ({row: ${JSON.stringify(ROW)}, catalogs: []}), search: async () => ({results: []}), episodes: async () => ({}), save: async () => ({})};
      window.openFix = (accounts) => openMappingWorkspace({rows: [${JSON.stringify(ROW)}], total: 1, standalone: true, staged: true, direct: true,
        scope: 'shared', scopes: [{id: 'shared', label: 'Every sync'}], mappingApi: api, onSaved() {}, onClose() { window.closes += 1; },
        accounts: accounts ? {active: 'SIMKL:default', items: accounts, pick: async (id) => { window.picked.push(id); await window.hold; return id === 'CROSSWATCH:default' ? null : () => { window.opened = id; }; }} : null});
    </script></body></html>`});
  });
  await page.goto('http://cw.test/');
  await page.waitForFunction(() => !!window.openFix);
  return page;
}

test('the fix screen lists the accounts as chips and switches account in place', async (t) => {
  const page = await fixture(t);
  await page.evaluate((accounts) => window.openFix(accounts), ACCOUNTS);
  const chips = page.locator('dialog .is-map-account');
  assert.deepEqual(await chips.allTextContents(), ['SIMKL', 'Trakt', 'CrossWatch']);
  assert.equal(await page.locator('dialog .is-map-account.on').textContent(), 'SIMKL');
  assert.equal(await page.locator('dialog .is-map-account[aria-checked="true"] img').count(), 1);
  await page.locator('dialog .is-map-account', {hasText: 'SIMKL'}).click();
  assert.deepEqual(await page.evaluate(() => window.picked), []);
  await page.locator('dialog .is-map-account', {hasText: 'Trakt'}).click();
  await page.waitForFunction(() => window.picked.length === 1);
  assert.deepEqual(await page.evaluate(() => [window.picked, window.closes, window.opened, !!document.querySelector('dialog')]), [['TRAKT:default'], 1, 'TRAKT:default', false]);
});

test('an account that cannot open keeps the fix screen open', async (t) => {
  const page = await fixture(t);
  await page.evaluate((accounts) => window.openFix(accounts), ACCOUNTS);
  await page.locator('dialog .is-map-account', {hasText: 'CrossWatch'}).click();
  await page.waitForFunction(() => window.picked.length === 1);
  await page.waitForFunction(() => !document.querySelector('dialog .is-map-account[disabled]'));
  assert.deepEqual(await page.evaluate(() => [window.closes, window.opened, !!document.querySelector('dialog[open]')]), [0, '', true]);
  assert.equal(await page.locator('dialog .is-map-account.on').textContent(), 'SIMKL');
});

test('an edit made while the next account loads is not thrown away without asking', async (t) => {
  const page = await fixture(t);
  await page.evaluate((accounts) => { window.hold = new Promise((resolve) => { window.release = resolve; }); window.openFix(accounts); }, ACCOUNTS);
  await page.locator('dialog .is-map-account', {hasText: 'Trakt'}).click();
  await page.waitForFunction(() => window.picked.length === 1);
  await page.locator('dialog .is-map-numbering').evaluate((el) => { el.open = true; });
  await page.locator('dialog [data-season]').fill('2');
  await page.locator('dialog [data-bulk]').click();
  await page.evaluate(() => window.release());
  await page.waitForFunction(() => !document.querySelector('dialog .is-map-account[disabled]'));
  assert.deepEqual(await page.evaluate(() => [window.asked, window.opened, !!document.querySelector('dialog[open]')]), [1, '', true]);
});

test('one account shows no account row', async (t) => {
  const page = await fixture(t);
  await page.evaluate((accounts) => window.openFix(accounts), ACCOUNTS.slice(0, 1));
  await page.locator('dialog .is-mapping-body').waitFor();
  assert.equal(await page.locator('dialog .is-map-accounts').count(), 0);
});

for (const [theme, width] of [['', 1100], ['flat-dark', 1100], ['flat-light', 390]]) {
  test(`the account chips fit and stay readable in ${theme || 'original'} at ${width}px`, async (t) => {
    const page = await fixture(t, theme, width);
    await page.evaluate((accounts) => window.openFix(accounts), ACCOUNTS);
    const box = await page.locator('dialog .is-map-accounts').boundingBox();
    const dialog = await page.locator('dialog').boundingBox();
    assert.ok(box.x >= dialog.x && box.x + box.width <= dialog.x + dialog.width + 1);
    const colors = await page.locator('dialog .is-map-account.on').evaluate((el) => [getComputedStyle(el).color, getComputedStyle(el).backgroundColor]);
    assert.notEqual(colors[0], colors[1]);
    if (process.env.CW_SHOTS) await page.screenshot({path: `${process.env.CW_SHOTS}/fix-match-${theme || 'original'}-${width}.png`});
  });
}

test('the Hub opens the fix screen on the next account when one cannot find the title', async () => {
  const source = await readFile(new URL('../assets/js/profile-page.js', import.meta.url), 'utf8');
  const code = source.slice(source.indexOf('  const fixMatchError ='), source.indexOf('  async function prepareFixMatch('));
  const run = async (providers) => {
    const tried = [];
    const toasts = [];
    const context = {T: (key) => key, toast: (text, bad) => toasts.push(`${text}:${bad}`), prepareFixMatch: async (_kind, _item, _refs, _reload, ref) => {
      tried.push(ref.provider);
      if (ref.provider === 'TRAKT') return () => tried.push('opened');
      throw new Error(ref.provider === 'SIMKL' ? 'not_found' : 'boom');
    }};
    await vm.runInNewContext(`${code}openFixMatch`, context)('history', {}, providers.map((provider) => ({provider})), null);
    return [tried.join(','), toasts.join(',')];
  };
  assert.deepEqual(await run(['SIMKL', 'TRAKT', 'PLEX']), ['SIMKL,TRAKT,opened', '']);
  assert.deepEqual(await run(['SIMKL', 'PLEX']), ['SIMKL,PLEX', 'boom:true']);
  assert.deepEqual(await run(['SIMKL']), ['SIMKL', 'profile.fixMatch.notFound:true']);
});

test('the Hub keeps a fixed title in the copy under its new key', async () => {
  const source = await readFile(new URL('../assets/js/profile-page.js', import.meta.url), 'utf8');
  const code = source.slice(source.indexOf('  function refreshPicked('), source.indexOf('  function copyInQuickAdd('));
  const refreshPicked = vm.runInNewContext(`${code}refreshPicked`, {Map, Set});
  const entry = (key, title = key, season, episode) => ({key, title, season, episode});
  const selected = new Map([['a', entry('a')], ['old', entry('old')], ['other', entry('other')]]);
  const fresh = [entry('a', 'a fresh'), entry('new'), entry('b')];
  const titles = (result) => JSON.stringify([result.entries.map((row) => row.title), result.lost]);
  assert.equal(titles(refreshPicked(selected, fresh, [entry('old')], new Set(['a', 'old', 'b']))), JSON.stringify([['a fresh', 'other', 'new'], false]));
  assert.equal(titles(refreshPicked(new Map([['a', entry('a')]]), fresh, [entry('a')], new Set(['a', 'b']))), JSON.stringify([['a fresh'], false]));
  assert.equal(titles(refreshPicked(new Map([['old', entry('old')]]), fresh, [entry('old')], null)), JSON.stringify([[], true]));
  const show = new Map([['e1', entry('e1', 'e1', 1, 1)], ['e3', entry('e3', 'e3', 1, 3)], ['x', entry('x')]]);
  const all = [1, 2, 3].map((n) => entry(`n${n}`, `n${n}`, 1, n));
  assert.equal(titles(refreshPicked(show, all, [entry('e1')], new Set(['e1', 'e2', 'e3']))), JSON.stringify([['x', 'n1', 'n3'], false]));
  assert.equal(titles(refreshPicked(new Map([['e1', entry('e1', 'e1', 1, 1)]]), [], [entry('e1')], new Set(['e1']))), JSON.stringify([[], true]));
});

async function pickerPage(t, theme = '', width = 1100) {
  const source = await readFile(new URL('../assets/js/profile-page.js', import.meta.url), 'utf8');
  const code = source.slice(source.indexOf('  const FIX_PICK_KINDS ='), source.indexOf('  if (!accountPage) {\n    window.cwOpenFixMatchPicker'));
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport: {width, height: 900}});
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on('pageerror', (e) => errors.push(e.message));
  t.after(() => assert.deepEqual(errors, []));
  await page.route('**/*', async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      try { return route.fulfill({contentType: url.pathname.endsWith('.css') ? 'text/css' : 'text/javascript', body: await readFile(new URL('..' + url.pathname, import.meta.url))}); }
      catch { return route.fulfill({status: 404, body: ''}); }
    }
    const css = ['themes/tokens', 'css/base', 'crosswatch', 'css/components', 'css/pages', 'css/page-theme', 'themes/flat', 'fonts/material-symbols-rounded'];
    return route.fulfill({contentType: 'text/html', body: `<!doctype html><html${theme ? ` data-cw-theme="${theme}"` : ''}><head>${css.map((f) => `<link rel="stylesheet" href="/assets/${f}.css">`).join('')}</head><body></body></html>`});
  });
  await page.goto('http://cw.test/');
  await page.evaluate((body) => {
    window.calls = [];
    window.opened = [];
    const rows = [
      {type: 'episode', title: 'Monster', season: 1, episode: 2, accounts: ['TRAKT']},
      {type: 'movie', title: 'Monsters, Inc.', year: 2001, accounts: ['SIMKL', 'TRAKT']},
      {type: 'movie', title: 'Monster Island', year: 2004, accounts: []},
    ];
    const stubs = {
      accountPage: false, canWriteRecords: () => true, TH: (key) => key, esc: (v) => String(v),
      titleOf: (row) => row.title, episodeOf: (row) => `S${row.season}E${row.episode}`, yearOf: (row) => String(row.year || ''),
      itemAccounts: (_kind, row) => row.accounts, accountName: (key) => key, fixableEntry: () => true,
      api: async (url) => { window.calls.push(url); return {items: rows}; },
      openFixMatch: async (kind, row, refs) => { window.opened.push([kind, row.title, refs.join(',')]); },
      refreshActiveHub: () => {},
    };
    window.openPicker = new Function(...Object.keys(stubs), `${body}return openFixMatchPicker;`)(...Object.values(stubs));
  }, code);
  return page;
}

test('the Hub picker finds a title and opens the fix screen for it', async (t) => {
  const page = await pickerPage(t);
  await page.evaluate(() => window.openPicker());
  assert.equal(await page.locator('#profile-fix-pick .cw-tool-meta').textContent(), 'profile.fixMatch.typeToSearch');
  await page.locator('[data-fix-query]').fill('mon');
  await page.locator('[data-fix-pick]').first().waitFor();
  assert.deepEqual(await page.locator('[data-fix-pick] .cw-tool-row-title').allTextContents(), ['Monster', 'Monsters, Inc.']);
  assert.deepEqual(await page.evaluate(() => window.calls), ['/api/profile/history?search=mon&page=1&page_size=30']);
  await page.locator('[data-fix-kind="ratings"]').click();
  await page.waitForFunction(() => window.calls.length === 2);
  assert.match(await page.evaluate(() => window.calls[1]), /^\/api\/profile\/ratings\?search=mon/);
  await page.locator('[data-fix-pick]', {hasText: 'Monsters, Inc.'}).click();
  assert.deepEqual(await page.evaluate(() => [window.opened, document.getElementById('profile-fix-pick').open]), [[['ratings', 'Monsters, Inc.', 'SIMKL,TRAKT']], false]);
});

for (const [theme, width] of [['', 1100], ['flat-dark', 1100], ['flat-light', 390]]) {
  test(`the Hub picker fits and stays readable in ${theme || 'original'} at ${width}px`, async (t) => {
    const page = await pickerPage(t, theme, width);
    await page.evaluate(() => window.openPicker());
    await page.locator('[data-fix-query]').fill('mon');
    await page.locator('[data-fix-pick]').first().waitFor();
    const dialog = await page.locator('#profile-fix-pick').boundingBox();
    assert.ok(dialog.x >= 0 && dialog.x + dialog.width <= width);
    const row = page.locator('[data-fix-pick]').first();
    const box = await row.boundingBox();
    assert.ok(box.x >= dialog.x && box.x + box.width <= dialog.x + dialog.width + 1);
    const colors = await row.evaluate((el) => [getComputedStyle(el).color, getComputedStyle(el.closest('dialog')).backgroundColor]);
    assert.notEqual(colors[0], colors[1]);
    if (process.env.CW_SHOTS) await page.screenshot({path: `${process.env.CW_SHOTS}/fix-pick-${theme || 'original'}-${width}.png`});
  });
}
