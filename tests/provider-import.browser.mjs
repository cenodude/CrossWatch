/* tests/provider-import.browser.mjs */
/* CrossWatch - Import from provider tab on the Import and Export page */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdir, readFile} from 'node:fs/promises';
import {chromium} from 'playwright';

const css = ['fonts/material-symbols-rounded','themes/tokens','css/base','crosswatch','css/layout','css/components','css/pages','css/page-theme','themes/flat'];
const listed = {ok:true, can_create:true, busy:false,
  instances:[{id:'default',label:'Default'},{id:'CW-P01',label:'Living room'}],
  sources:[{id:'CROSSWATCH',label:'CrossWatch',instances:[{id:'default',label:'Default'}],features:['history'],dropped:false},
    {id:'FETCHER',label:'Fetcher',instances:[{id:'default',label:'Default'}],features:['history'],dropped:false},
    {id:'TRAKT',label:'Trakt',instances:[{id:'default',label:'Default'},{id:'TRAKT-P01',label:'Ann'}],features:['history','ratings','watchlist'],dropped:true}]};

async function open(t, {width = 1200, hash = '#import_export?provider=1&target=CW-P01&returnTo=%2Fhub%23history', running = null, theme = 'flat-dark'} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width,height:900}});
  page.setDefaultTimeout(6000);
  const errors = [], posts = [], state = {job:running};
  page.on('pageerror', error => errors.push(error.message));
  await page.route('http://import.test/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      try { return route.fulfill({body:await readFile(new URL('..' + url.pathname, import.meta.url)), contentType:url.pathname.endsWith('.css') ? 'text/css' : url.pathname.endsWith('.woff2') ? 'font/woff2' : 'text/javascript'}); }
      catch { return route.fulfill({status:404, body:''}); }
    }
    if (url.pathname.startsWith('/api/')) {
      if (route.request().method() === 'POST') posts.push([url.pathname, route.request().postDataJSON()]);
      if (url.pathname === '/api/import/options') return route.fulfill({json:{sources:[{id:'auto',label:'Auto'}],targets:[{id:'default',label:'Default',connected:true}],limits:{upload_bytes:26214400}}});
      if (url.pathname === '/api/export/options') return route.fulfill({json:{providers:[],instances:{},formats:{watchlist:['csv']},labels:{},capabilities:{},rewatches:{}}});
      if (url.pathname === '/api/tracker/import/sources') return route.fulfill({json:{...listed, busy:!!state.busy}});
      if (url.pathname === '/api/tracker/check/current') return route.fulfill({json:{ok:true,import:state.job}});
      if (url.pathname === '/api/tracker/import/preview') return state.refuse ? route.fulfill({status:400, json:{ok:false,error:state.refuse}}) : route.fulfill({json:{ok:true,session:{id:'s1'}}});
      if (url.pathname === '/api/provider-instances/CROSSWATCH/next') return route.fulfill({json:{ok:true,id:'CW-P04'}});
      if (url.pathname === '/api/tracker/import/cancel') { state.job = {...state.job, state:'cancelled', added:3}; return route.fulfill({json:{ok:true,cancelled:true}}); }
      if (url.pathname === '/api/tracker/import' && route.request().method() === 'POST') { state.job = {id:'j1',state:'running',phase:'writing',done:5,total:10,progress:.5,source_label:'Trakt'}; return route.fulfill({json:{ok:true,job:state.job}}); }
      if (url.pathname === '/api/tracker/import') return route.fulfill({json:{ok:true,job:state.job}});
      return route.fulfill({json:{}});
    }
    return route.fulfill({contentType:'text/html', body:`<!doctype html><html data-cw-theme="${theme}" data-tab="import_export"><head><meta name="viewport" content="width=device-width,initial-scale=1">${css.map(file => `<link rel="stylesheet" href="/assets/${file}.css">`).join('')}<style>body{padding:12px}#layout{display:block;padding:0}</style></head><body><main id="layout"><section id="page-import_export"></section></main></body></html>`});
  });
  await page.goto('http://import.test/' + hash);
  await page.addScriptTag({url:'/assets/helpers/icon-select.js'});
  await page.evaluate(async () => { const {default:view} = await import('/assets/js/import-export/index.js'); await view.mount(document.querySelector('#page-import_export')); });
  await mkdir('.tmp/provider-import', {recursive:true});
  return {page, errors, posts, state};
}

for (const [width, theme] of [[1200,'flat-dark'],[1200,'flat-light'],[360,'flat-dark']]) test(`a Hub link opens the tab with its tracker and starts a review at ${width}px ${theme}`, async t => {
  const {page, errors, posts} = await open(t, {width, theme});
  await page.locator('#pi-form').waitFor();
  assert.equal(await page.locator('#ie-controls').isVisible(), false);
  assert.equal(await page.locator('[data-mode="provider"]').getAttribute('aria-pressed'), 'true');
  assert.equal(await page.locator('.ie-back').getAttribute('href'), '/hub#history');
  assert.equal(await page.locator('#pi-source').inputValue(), 'FETCHER');
  assert.equal(await page.locator('#pi-account').locator('..').isVisible(), false);
  assert.equal(await page.locator('#pi-target').inputValue(), 'CW-P01');
  await page.locator('#pi-source').selectOption('TRAKT', {force:true});
  assert.equal(await page.locator('#pi-account').locator('..').isVisible(), true);
  await page.locator('#pi-account').selectOption('TRAKT-P01', {force:true});
  assert.equal(await page.locator('[data-pi-feature]').count(), 3);
  assert.equal(await page.locator('#pi-dropped-wrap').isVisible(), true);
  await page.locator('[data-pi-feature="ratings"]').uncheck();
  await page.locator('#pi-target').selectOption('new', {force:true});
  assert.equal(await page.locator('#pi-new-name').isVisible(), true);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  await page.screenshot({path:`.tmp/provider-import/${width}-${theme}.png`, fullPage:true});
  await page.locator('#pi-start').click();
  await page.waitForFunction(() => location.hash === '#interactive_sync?session=s1');
  assert.deepEqual(posts, [['/api/tracker/import/preview', {source:'TRAKT',source_instance:'TRAKT-P01',features:['history','watchlist'],dropped:false,provider_instance:'new',name:'Trakt import'}]]);
  assert.match(await page.evaluate(() => sessionStorage.getItem('cw.tracker_import.return')), /^import_export\?provider=1/);
  assert.deepEqual(errors, []);
});

test('a running import is shown when the tab opens, can be stopped, and reports what it added', async t => {
  const {page, errors, posts} = await open(t, {running:{id:'j1',state:'running',phase:'writing',done:5,total:10,progress:.5,source_label:'Trakt',instance:'CW-P01'}});
  await page.locator('#pi-progress').waitFor();
  assert.equal(await page.locator('#pi-form').isVisible(), false);
  assert.equal(await page.locator('#pi-bar').getAttribute('aria-valuenow'), '50');
  await page.screenshot({path:'.tmp/provider-import/running.png', fullPage:true});
  await page.locator('#pi-stop').click();
  await page.locator('#pi-form').waitFor();
  assert.deepEqual(posts, [['/api/tracker/import/cancel', {provider_instance:'CW-P01'}]]);
  assert.match(await page.locator('#pi-message').textContent(), /3 records added before it stopped/);
  assert.deepEqual(errors, []);
});

test('the other tabs still work after an import without review', async t => {
  const {page, errors, posts} = await open(t, {hash:'#import_export'});
  assert.equal(await page.locator('#ie-import-setup').isVisible(), true);
  await page.locator('[data-mode="provider"]').click();
  await page.locator('#pi-form').waitFor();
  await page.locator('#pi-review').uncheck();
  await page.locator('#pi-start').click();
  await page.locator('#pi-progress').waitFor();
  assert.deepEqual(posts[0], ['/api/tracker/import', {source:'FETCHER',source_instance:'default',features:['history'],dropped:false,provider_instance:'default'}]);
  await page.locator('[data-mode="import"]').click();
  assert.equal(await page.locator('#ie-import-setup').isVisible(), true);
  assert.equal(await page.locator('#ie-provider-import').isVisible(), false);
  assert.deepEqual(errors, []);
});

test('a tracker created by a direct import refreshes the settings that hold its name', async t => {
  const {page, errors, posts} = await open(t);
  await page.locator('#pi-form').waitFor();
  await page.evaluate(() => { window.loads = []; ((window.CW ||= {}).API ||= {}).Config = {load:force => { window.loads.push(force); return new Promise(() => {}); }}; });
  await page.locator('#pi-target').selectOption('new', {force:true});
  await page.locator('#pi-new-name').fill('Fetcher import');
  await page.locator('#pi-review').uncheck();
  await page.locator('#pi-start').click();
  await page.locator('#pi-progress').waitFor();
  assert.deepEqual(posts.map(([path]) => path), ['/api/provider-instances/CROSSWATCH/next','/api/tracker/import']);
  assert.equal(posts[1][1].provider_instance, 'CW-P04');
  assert.deepEqual(await page.evaluate(() => window.loads), [true]);
  assert.deepEqual(errors, []);
});

test('a running sync or a full tracker list is explained and creates no tracker', async t => {
  const {page, errors, posts, state} = await open(t);
  await page.locator('#pi-form').waitFor();
  await page.locator('#pi-target').selectOption('new', {force:true});
  state.refuse = 'profile_limit_reached';
  await page.locator('#pi-start').click();
  await page.locator('#pi-message', {hasText:'No more instances can be created'}).waitFor();
  posts.length = 0;
  state.busy = true;
  await page.locator('#pi-review').uncheck();
  await page.locator('#pi-start').click();
  await page.locator('#pi-message', {hasText:'A sync is running'}).waitFor();
  assert.deepEqual(posts, []);
  assert.equal(await page.locator('#pi-start').isEnabled(), true);
  assert.deepEqual(errors, []);
});
