/* tests/customize.browser.mjs */
/* CrossWatch - Customize page, Hub and Sync layout and phone navigation workflows */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import test, {before, after} from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {mkdir, readFile} from 'node:fs/promises';
import {createInterface} from 'node:readline';
import {chromium} from 'playwright';
import {localeRoute} from './i18n-test-helper.mjs';

const SERVER = `
import json, sys
import ui_frontend as ui
from cw_platform.ui_layout import merge_layout, resolved_layout
from cw_platform.profile_preferences import clean_user_preferences
for line in sys.stdin:
    ask = json.loads(line)
    prefs = clean_user_preferences(ask['preferences'])
    if ask['op'] == 'save':
        prefs = clean_user_preferences({**prefs, 'layout': merge_layout(prefs.get('layout'), ask['layout'])})
        out = {'preferences': prefs, 'layout': resolved_layout(prefs.get('layout'))}
    elif ask['op'] == 'read':
        out = {'preferences': prefs, 'layout': resolved_layout(prefs.get('layout'))}
    else:
        user = {**ask['user'], 'preferences': prefs}
        out = {'html': {'/profile': ui.get_profile_html, '/hub': ui.get_hub_html, '/': ui.get_index_html}[ask['page']](user=user, language=ask['lang'])}
    print(json.dumps(out), flush=True)
`;

let browser, server, lines;
const waiting = [];
const ask = question => new Promise(resolve => {
  waiting.push(resolve);
  server.stdin.write(`${JSON.stringify(question)}\n`);
});

before(async () => {
  server = spawn('python', ['-c', SERVER], {stdio:['pipe', 'pipe', 'inherit'], env:{...process.env, PYTHONIOENCODING:'utf-8'}});
  lines = createInterface({input:server.stdout});
  lines.on('line', line => { if (line.startsWith('{')) waiting.shift()?.(JSON.parse(line)); });
  browser = await chromium.launch();
  await ask({op:'read', preferences:{}});
});
after(async () => {
  await browser?.close();
  lines?.close();
  server?.stdin.end();
});

const titles = ['Arrival', 'Dune', 'Severance', 'The Bear', 'Andor', 'Shogun'];
const items = titles.map((title, index) => ({key:`movie:tmdb:${index + 1}`, type:'movie', title, year:2020 + index, tmdb:String(index + 1), ids:{tmdb:String(index + 1)}, sort_epoch:1793989800 - index * 1000, watched_at:'2026-11-06T12:00:00Z', rating:8, progress_percent:40 + index}));
const next = titles.map((title, index) => ({title:`${title} show`, season:1, episode:index + 2, date:'2026-12-20', air_date:'2026-12-01', show_ids:{tmdb:String(100 + index)}, episode_title:'Next one'}));
const assets = new Map();
const LANES = ['watchlist', 'ratings', 'history', 'progress', 'playlists', 'collection'];

async function fixture(t, {width = 1440, theme = 'flat-dark', preferences = {}, user = {}, lang = 'en', shortcuts = null, stored = {}, empty = [], fail = false, premieres = [], shows = null, returning = [], resumes = null, html:adjust = value => value, motion = false} = {}) {
  const context = await browser.newContext({viewport:{width, height:900}, hasTouch:width <= 760, isMobile:width <= 760, reducedMotion:motion ? 'no-preference' : 'reduce'});
  t.after(() => context.close());
  const page = await context.newPage();
  page.setDefaultTimeout(8000);
  await page.addInitScript(({theme, shortcuts, stored}) => {
    localStorage.setItem('cw.ui.theme', theme);
    for (const [key, value] of Object.entries(stored)) localStorage.setItem(key, value);
    if (shortcuts && !localStorage.getItem('cw.mobile.shortcuts.v1')) localStorage.setItem('cw.mobile.shortcuts.v1', JSON.stringify(shortcuts));
  }, {theme, shortcuts, stored});
  await page.addInitScript(() => {
    const animate = Element.prototype.animate;
    window.__motions = [];
    Element.prototype.animate = function (...args) {
      if (this.dataset.pv) window.__motions.push(this.classList.contains('is-leaving') ? `-${this.dataset.pv}` : this.dataset.pv);
      return animate.apply(this, args);
    };
  });
  const state = {preferences, saves:[], requests:[], fail, gate:null, empty, listsFail:false};
  const account = {is_admin:true, username:'admin', display_name:'Admin', permissions:{write:true}, other_sessions:[], ...user};
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const list = kind => state.empty.includes(kind) ? [] : items;
  await context.route('https://customize.test/**', async route => {
    const request = route.request(), url = new URL(request.url()), path = url.pathname;
    const locale = localeRoute(path);
    if (locale) return route.fulfill(locale);
    if (path.startsWith('/assets/')) {
      try {
        if (!assets.has(path)) assets.set(path, await readFile(new URL(`..${path}`, import.meta.url)));
        const type = {css:'text/css', woff2:'font/woff2', svg:'image/svg+xml', png:'image/png'}[path.split('.').pop()] || 'text/javascript';
        return route.fulfill({body:assets.get(path), contentType:type});
      } catch { return route.fulfill({status:404, body:''}); }
    }
    if (path.startsWith('/art/')) {
      const hue = (Number(path.split('/').pop()) || 1) * 47 % 360;
      return route.fulfill({contentType:'image/svg+xml', body:`<svg xmlns="http://www.w3.org/2000/svg" width="342" height="513"><rect width="342" height="513" fill="hsl(${hue} 45% 38%)"/><circle cx="171" cy="200" r="90" fill="hsl(${hue} 55% 58%)"/></svg>`});
    }
    if (path === '/api/profile') {
      if (request.method() === 'POST') {
        const change = request.postDataJSON().preferences?.layout;
        state.saves.push(change);
        if (state.gate) await state.gate;
        if (state.fail) return route.fulfill({status:500, json:{ok:false, error:'broken'}});
        const saved = await ask({op:'save', preferences:state.preferences, layout:change || {}});
        state.preferences = saved.preferences;
        return route.fulfill({json:{ok:true, user:{...account, preferences:saved.preferences}, layout:saved.layout}});
      }
      const read = await ask({op:'read', preferences:state.preferences});
      return route.fulfill({json:{ok:true, user:{...account, preferences:read.preferences}, layout:read.layout}});
    }
    if (path.startsWith('/api/')) {
      state.requests.push(`${path}${url.search}`);
      if (state.listsFail && path === '/api/dashboard/widgets') return route.fulfill({status:500, json:{ok:false, error:'broken'}});
      let json = {ok:true, items:[], notifications:[]};
      if (path === '/api/app-auth/status') {
        if (state.authDelay) await new Promise(resolve => setTimeout(resolve, state.authDelay));
        json = {authenticated:true, configured:true, user:account};
      }
      if (path === '/api/config/meta' || path === '/api/config') json = {exists:true, auth_configured:true, tmdb_configured:true, ui:{}, pairs:[]};
      if (path === '/api/pairs') json = [{id:'p', source:'PLEX', target:'TRAKT', enabled:true, features:Object.fromEntries(LANES.map(key => [key, {enable:true}]))}];
      if (path === '/api/insights') json = {features:Object.fromEntries(LANES.map(key => [key, {now:6, week:2, month:5, added:0, removed:0, providers:{PLEX:6, TRAKT:5, SIMKL:4}, providers_active:{PLEX:true, TRAKT:true, SIMKL:true}}])), history:[], activity:[]};
      if (path === '/api/dashboard/widgets') json = {ok:true, recent_history:{items:list('history'), total:list('history').length}, latest_ratings:{items:list('ratings'), total:list('ratings').length}, recent_scrobble:{items:list('scrobble'), total:list('scrobble').length}};
      if (path === '/api/playback_progress/items') {
        const hide = (url.searchParams.get('hide') || '').split(',');
        const found = resumes ? resumes.filter(item => !hide.includes(item.shelf)) : items.slice(0, 3);
        const hidden = (resumes || []).filter(item => hide.includes(item.shelf)).map(item => `${item.provider}:${item.instance_id}:${item.remote_id}`);
        json = {ok:true, items:found, total:found.length, providers:[], errors:[], summary:{total:found.length, movies:found.length, almost_done:found.filter(item => item.shelf === 'almost').length, stale:found.filter(item => item.shelf === 'forgotten').length}, ...(url.searchParams.get('hidden_records') ? {hidden_records:hidden} : {})};
      }
      if (path === '/api/state/wall') json = {ok:true, items, total:items.length};
      if (path === '/api/profile/airing') json = {ok:true, airing:[{...next[0], air_date:url.searchParams.get('day')}], next:shows || next, returning, seasons:{}, premieres, metadata_available:true};
      if (path.startsWith('/api/profile/') && ['history', 'ratings', 'watchlist', 'collection'].includes(path.split('/').pop())) json = {ok:true, items, total:items.length, page:1, page_size:24, pages:1, counts:{all:items.length, movie:items.length}, stats:{}, providers:[], months:[]};
      if (path === '/api/metadata/trending') json = {ok:true, results:[]};
      return route.fulfill({json});
    }
    if (!['/', '/hub', '/profile'].includes(path)) return route.fulfill({status:404, body:''});
    const {html} = await ask({op:'page', page:path, user:account, preferences:state.preferences, lang});
    return route.fulfill({contentType:'text/html', body:adjust(html)});
  });
  const open = async path => {
    await page.goto(`https://customize.test${path}`);
    await page.evaluate(() => document.fonts.ready);
    if (path.startsWith('/hub')) await page.waitForFunction(() => window.CW?.UILayout && document.querySelector('.cw-hub-blocks'));
    if (path.startsWith('/profile')) await page.locator('[data-cust-for]:not([hidden]) [data-cust-list] > [data-key]').first().waitFor();
    if (path === '/') await page.waitForFunction(() => window.CW?.UILayout && document.querySelector('#ux-lanes'));
  };
  const blocks = () => page.locator('.cw-hub-blocks > [data-lay]').evaluateAll(nodes => nodes.filter(node => node.getClientRects().length).map(node => node.dataset.lay));
  const rows = surface => page.locator(`[data-cust-list="${surface}"] > [data-key]`).evaluateAll(nodes => nodes.map(node => `${node.dataset.key}${node.querySelector('input').checked ? '' : '-'}`));
  const saved = async count => { await assert.doesNotReject(page.waitForFunction(() => true)); for (let tries = 0; state.saves.length < count && tries < 100; tries += 1) await page.waitForTimeout(20); assert.equal(state.saves.length, count); };
  return {page, context, state, open, blocks, rows, saved};
}

const shot = async (page, name, options = {}) => {
  if (!process.env.CW_CUSTOMIZE_SCREENSHOTS) return;
  await mkdir(process.env.CW_CUSTOMIZE_SCREENSHOTS, {recursive:true});
  await page.screenshot({path:`${process.env.CW_CUSTOMIZE_SCREENSHOTS}/${name}.png`, fullPage:true, ...options});
};
for (const theme of ['original', 'flat-dark', 'flat-light']) for (const width of [390, 900, 1440]) {
  test(`${theme} ${width}: Sync page and Customize for Sync fit the screen`, async t => {
    const {page, open} = await fixture(t, {theme, width});
    await open('/');
    await page.waitForTimeout(600);
    assert.equal(await overflow(page), false);
    await shot(page, `${theme}-${width}-sync`);
    await page.locator('#sync-customize').click();
    await page.waitForURL('**/profile?returnTo=%2F%3Fmain%3D1#customize-sync');
    await page.locator('.cw-cust-pv-lanes').waitFor({state:'attached'});
    await reached(page, width > 760 ? '#settings-customize' : '#customize-sync');
    if (width > 760) assert.equal(await page.locator('.cw-cust-pv-widgets [data-pv="watchlist"] img').first().isVisible(), true);
    assert.equal(await overflow(page), false);
    await shot(page, `${theme}-${width}-customize-sync`);
  });
}
const reached = (page, selector) => page.waitForFunction(name => { const top = document.querySelector(name)?.getBoundingClientRect().top; return top >= 0 && (top < 260 || (top < innerHeight - 150 && scrollY + innerHeight > document.documentElement.scrollHeight - 2)); }, selector);
const overflow = page => page.evaluate(width => document.documentElement.scrollWidth > width + 1, page.viewportSize().width);

for (const theme of ['original', 'flat-dark', 'flat-light']) for (const width of [390, 900, 1440]) {
  test(`${theme} ${width}: Hub and Customize fit the screen`, async t => {
    const {page, open, blocks} = await fixture(t, {theme, width});
    await open('/hub');
    await page.locator('#recent-scrobble-list .cw-history-widget-item').first().waitFor();
    assert.deepEqual(await blocks(), ['continue', 'upnext', 'airing', 'watchlist', 'activity', 'history', 'ratings', 'scrobble']);
    assert.equal(await overflow(page), false);
    await shot(page, `${theme}-${width}-hub`);
    await open('/profile#customize');
    assert.equal(await page.locator('.cw-cust-pv-blocks img').first().isVisible(), true);
    assert.equal(await overflow(page), false);
    await shot(page, `${theme}-${width}-customize`);
    if (width === 390) {
      await page.locator('[data-cust-labels="both"]').click();
      await open('/hub#history');
      await page.locator('#profile-history-list .cw-hist-card').first().waitFor();
      assert.equal(await overflow(page), false);
      await shot(page, `${theme}-${width}-labels`, {fullPage:false});
      await page.locator('#profile-panel-history .cw-hub-mobile-filter').click();
      await shot(page, `${theme}-${width}-labels-sheet`, {fullPage:false});
    }
  });
}

const ALL = ['continue', 'upnext', 'airing', 'watchlist', 'activity', 'history', 'ratings', 'scrobble'];
const without = (...keys) => ALL.filter(key => !keys.includes(key));
const menu = async (page, key, label) => {
  await page.locator(`.cw-hub-blocks > [data-lay="${key}"] [data-hub-block-menu]`).locator('visible=true').first().click();
  await page.getByRole('menuitem', {name:label, exact:true}).click();
};
const openTab = (page, key) => page.locator(`[data-cust-open="${key}"]`).click();
const preview = page => page.locator('.cw-cust-pv-blocks > :not(.is-leaving)').evaluateAll(nodes => nodes.map(node => node.dataset.pv));
const settled = page => page.locator('#recent-scrobble-list .cw-history-widget-item').first().waitFor();

test('Hub: hide a block, undo it, move it and find it again after a reload', async t => {
  const {page, open, blocks, saved, state} = await fixture(t);
  await open('/hub');
  await settled(page);
  await menu(page, 'ratings', 'Hide');
  assert.deepEqual(await blocks(), without('ratings'));
  await page.locator('#profile-toast [data-toast-action]').click();
  assert.deepEqual(await blocks(), ALL);
  await menu(page, 'ratings', 'Hide');
  await menu(page, 'scrobble', 'Move up');
  const expected = ['continue', 'upnext', 'airing', 'watchlist', 'activity', 'scrobble', 'history'];
  assert.deepEqual(await blocks(), expected);
  await saved(4);
  await open('/hub');
  assert.deepEqual(await blocks(), expected);
  assert.deepEqual(state.preferences.layout.desktop.hub_overview.hidden, ['ratings']);
  assert.equal(state.preferences.layout.phone, undefined);
});

test('Hub: a hidden block is never shown while the page loads and asks for nothing', async t => {
  const {page, open, blocks, state} = await fixture(t, {preferences:{layout:{desktop:{hub_overview:{hidden:['continue', 'upnext', 'airing', 'watchlist', 'activity']}}}}});
  await page.addInitScript(() => {
    window.__seen = new Set();
    const look = () => {
      document.querySelectorAll('.cw-hub-blocks > [data-lay]').forEach(node => { if (node.getClientRects().length) window.__seen.add(node.dataset.lay); });
      requestAnimationFrame(look);
    };
    requestAnimationFrame(look);
  });
  await open('/hub');
  await settled(page);
  assert.deepEqual(await blocks(), ['history', 'ratings', 'scrobble']);
  assert.deepEqual(await page.evaluate(() => [...window.__seen].sort()), ['history', 'ratings', 'scrobble']);
  for (const path of ['/api/playback_progress/items', '/api/state/wall', '/api/profile/airing']) assert.equal(state.requests.some(item => item.startsWith(path)), false, path);
});

test('Hub: Up next stays filled when Continue watching and Airing soon are hidden', async t => {
  const {page, open, blocks} = await fixture(t, {preferences:{layout:{desktop:{hub_overview:{hidden:['continue', 'airing']}}}}});
  await open('/hub');
  await settled(page);
  await page.locator('[data-lay="upnext"] img').first().waitFor();
  assert.deepEqual(await blocks(), without('continue', 'airing'));
});

test('Hub: with every block hidden the page offers Customize', async t => {
  const {page, open, blocks} = await fixture(t, {preferences:{layout:{desktop:{hub_overview:{hidden:ALL}}}}});
  await open('/hub');
  await page.locator('#profile-blocks-none').waitFor();
  assert.deepEqual(await blocks(), []);
  await page.locator('#profile-blocks-none').click();
  await page.waitForURL('**/profile?returnTo=%2Fhub#customize-overview');
  await page.locator('[data-cust-list="hub_overview"] > [data-key]').first().waitFor();
});

test('Hub: blocks without titles disappear and come back when there is something to show', async t => {
  const {page, open, blocks, state} = await fixture(t, {empty:['ratings']});
  await open('/hub');
  await settled(page);
  await page.waitForFunction(() => document.querySelector('.cw-hub-blocks > [data-lay="ratings"]').hasAttribute('data-empty'));
  assert.deepEqual(await blocks(), without('ratings'));
  await open('/profile#customize');
  assert.equal(await page.locator('[data-cust-list="hub_overview"] > [data-key="ratings"] small').isVisible(), true);
  state.empty = [];
  await open('/hub');
  await page.waitForFunction(() => !document.querySelector('.cw-hub-blocks > [data-lay="ratings"]').hasAttribute('data-empty'));
  assert.deepEqual(await blocks(), ALL);
});

test('Hub: hidden tabs are gone, other tabs follow the saved order', async t => {
  const {page, open} = await fixture(t, {preferences:{layout:{desktop:{hub_tabs:{order:['ratings', 'history', 'upnext', 'playback', 'watchlist', 'collection', 'compare'], hidden:['compare', 'upnext']}}}}});
  await open('/hub');
  const tabs = await page.locator('.cw-profile-tabs [data-profile-tab]').evaluateAll(nodes => nodes.filter(node => node.getClientRects().length).map(node => node.dataset.profileTab));
  assert.deepEqual(tabs, ['overview', 'ratings', 'history', 'playback', 'watchlist', 'collection']);
});

test('Hub: a failed save puts the block back and says so', async t => {
  const {page, open, blocks} = await fixture(t, {fail:true});
  await open('/hub');
  await settled(page);
  await menu(page, 'ratings', 'Hide');
  await page.locator('#profile-toast.error').waitFor();
  assert.deepEqual(await blocks(), ALL);
});

test('Hub: two quick changes are both kept', async t => {
  const {page, open, blocks, state, saved} = await fixture(t);
  let release;
  state.gate = new Promise(resolve => { release = resolve; });
  await open('/hub');
  await settled(page);
  await menu(page, 'ratings', 'Hide');
  await menu(page, 'history', 'Hide');
  state.gate = null;
  release();
  await saved(2);
  await page.waitForTimeout(200);
  assert.deepEqual(await blocks(), without('ratings', 'history'));
  assert.deepEqual(state.preferences.layout.desktop.hub_overview.hidden, ['history', 'ratings']);
});

test('Hub: a page restored with Back picks up the new layout', async t => {
  const {page, open, blocks, state} = await fixture(t);
  await open('/hub');
  await settled(page);
  state.preferences = {layout:{desktop:{hub_overview:{hidden:['airing']}}}};
  await page.evaluate(() => window.dispatchEvent(new PageTransitionEvent('pageshow', {persisted:true})));
  await page.waitForFunction(() => document.querySelector('[data-lay="airing"]').dataset.off === 'desktop');
  assert.deepEqual(await blocks(), without('airing'));
});

test('Customize: layouts, order, Copy, Reset and Undo', async t => {
  const {page, open, rows, saved, state} = await fixture(t);
  await open('/profile#customize');
  await page.locator('[data-cust-preset="minimal"]').click();
  assert.deepEqual(await rows('hub_overview'), ['continue', 'upnext', 'airing-', 'watchlist-', 'activity-', 'history-', 'ratings-', 'scrobble-']);
  assert.equal(await page.locator('[data-cust-preset="minimal"]').getAttribute('aria-pressed'), 'true');
  assert.deepEqual(await preview(page), ['continue', 'upnext']);
  await page.locator('#profile-toast [data-toast-action]').click();
  assert.deepEqual(await rows('hub_overview'), ALL);
  await page.locator('[data-cust-preset="tracking"]').click();
  assert.deepEqual((await rows('hub_overview')).slice(0, 5), ['activity', 'history', 'ratings', 'scrobble', 'continue']);
  const desktop = await rows('hub_overview');
  await page.locator('[data-cust-copy]').click();
  await page.locator('[data-cust-device="phone"]').click();
  assert.deepEqual(await rows('hub_overview'), desktop);
  await page.locator('[data-cust-reset]').click();
  assert.deepEqual(await rows('hub_overview'), ALL);
  await page.locator('#profile-toast [data-toast-action]').click();
  assert.deepEqual(await rows('hub_overview'), desktop);
  await saved(6);
  await open('/profile#customize');
  assert.deepEqual(await rows('hub_overview'), desktop);
  assert.deepEqual(state.preferences.layout.phone.hub_overview, state.preferences.layout.desktop.hub_overview);
});

test('Customize: keyboard order keeps the focus on the moved row', async t => {
  const {page, open, rows} = await fixture(t);
  await open('/profile#customize');
  await page.locator('[data-cust-list="hub_overview"] > [data-key="ratings"] [data-cust-move="-1"]').focus();
  for (let press = 0; press < 6; press += 1) await page.keyboard.press('Enter');
  assert.equal((await rows('hub_overview'))[0], 'ratings');
  assert.equal(await page.evaluate(() => document.activeElement.closest('[data-key]')?.dataset.key), 'ratings');
});

test('Customize: dragging a row with the mouse', async t => {
  const {page, open, rows, saved} = await fixture(t);
  await open('/profile#customize');
  const row = key => page.locator(`[data-cust-list="hub_overview"] > [data-key="${key}"]`);
  await row('ratings').locator('[data-cust-grip]').dragTo(row('continue'), {targetPosition:{x:120, y:4}});
  await saved(1);
  assert.deepEqual(await rows('hub_overview'), ['ratings', ...without('ratings')]);
});

test('Customize: a failed save restores the switch', async t => {
  const {page, open, rows} = await fixture(t, {fail:true});
  await open('/profile#customize');
  await page.locator('[data-cust-list="hub_overview"] > [data-key="airing"] .cw-set-switch').click();
  await page.locator('#profile-toast.error').waitFor();
  assert.deepEqual(await rows('hub_overview'), ALL);
});

test('Customize: the preview only uses the posters of this account', async t => {
  const {page, open} = await fixture(t);
  await open('/hub');
  await settled(page);
  await page.waitForTimeout(500);
  await open('/profile#customize');
  assert.equal(await page.locator('.cw-cust-pv-art img').count() > 12, true);
  await page.evaluate(() => {
    for (const key of Object.keys(localStorage).filter(name => name.includes('"admin"'))) localStorage.removeItem(key);
    const stored = JSON.parse(localStorage.getItem('cw.profileWidgets.data.v1'));
    localStorage.setItem('cw.profileWidgets.data.v1', JSON.stringify({...stored, scope:'profile:all:someone'}));
  });
  await open('/profile?again=1#customize');
  assert.equal(await page.locator('.cw-cust-pv-art img').count(), 0);
});

test('Customize: the preview shows covers when the account loads later than the page', async t => {
  const {page, open, state} = await fixture(t, {user:{id:'u1', role:'admin'}});
  await open('/hub');
  await settled(page);
  await page.waitForTimeout(500);
  state.authDelay = 700;
  await open('/profile#customize');
  for (const key of ['continue', 'upnext', 'airing', 'watchlist']) await page.locator(`.cw-cust-pv-art[data-art="${key}"] img`).first().waitFor();
});

test('Phone: the layout is separate from desktop', async t => {
  const {page, open, blocks, state, saved} = await fixture(t, {width:390, preferences:{layout:{desktop:{hub_overview:{hidden:['airing']}}}}});
  await open('/hub');
  await settled(page);
  assert.deepEqual(await blocks(), ALL);
  await menu(page, 'history', 'Hide');
  await saved(1);
  assert.deepEqual(state.preferences.layout.phone.hub_overview.hidden, ['history']);
  assert.deepEqual(state.preferences.layout.desktop.hub_overview.hidden, ['airing']);
});

test('Phone: shortcuts move to the account once and change the bar straight away', async t => {
  const {page, open, state, saved} = await fixture(t, {width:390, shortcuts:['history', 'calendar', '']});
  const bar = () => page.locator('#cw-mobile-bottom-nav [data-mobile-route]').evaluateAll(nodes => nodes.map(node => node.dataset.mobileRoute));
  await open('/profile#customize-nav');
  await saved(1);
  assert.deepEqual(state.preferences.layout.phone.phone_nav.shortcuts, ['history', 'calendar', '']);
  assert.deepEqual((await bar()).slice(-2), ['history', 'calendar']);
  await page.locator('[data-cust-labels="icons"]').click();
  await saved(2);
  assert.deepEqual(state.preferences.layout.phone.phone_nav, {shortcuts:['history', 'calendar', ''], labels:'icons'});
  assert.equal(await page.locator('#cw-mobile-bottom-nav .cw-mobile-nav-label').first().isVisible(), false);
  await page.locator('[data-cust-reset]').click();
  await saved(3);
  assert.equal(await page.locator('#cw-mobile-bottom-nav .cw-mobile-nav-label').first().isVisible(), true);
  await open('/profile#customize-nav');
  assert.equal(state.saves.length, 3);
});

for (const lang of ['de', 'nl', 'vi']) test(`Phone 320 ${lang}: icons with text fit the screen`, async t => {
  const {page, open} = await fixture(t, {width:320, lang, preferences:{layout:{phone:{phone_nav:{shortcuts:['profile/overview', 'calendar', 'history'], labels:'both'}}}}});
  for (const path of ['/hub', '/hub#history', '/profile#customize-nav']) {
    await open(path);
    await page.waitForTimeout(300);
    assert.equal(await overflow(page), false, path);
    await shot(page, `labels-320-${lang}-${path.replace(/\W+/g, '_')}`, {fullPage:false});
  }
});

const hide = (...keys) => ({layout:{desktop:{hub_overview:{hidden:keys}}, phone:{hub_overview:{hidden:keys}}}});

test('Hub: the header keeps Last watched when Recent activity is hidden, without loading Trending', async t => {
  const {page, open, state} = await fixture(t, {preferences:hide('activity')});
  await open('/hub');
  await settled(page);
  await page.waitForFunction(() => /Last watched.*Arrival/s.test(document.querySelector('#profile-hero').textContent));
  await page.waitForTimeout(400);
  assert.equal(state.requests.filter(item => item.includes('view=hero')).length, 1);
  assert.equal(state.requests.some(item => item.startsWith('/api/metadata/trending')), false);
});

test('Hub: Trending is still offered when Recent activity is shown', async t => {
  const {page, open, state} = await fixture(t);
  await open('/hub');
  await settled(page);
  await page.waitForTimeout(400);
  assert.equal(state.requests.some(item => item.startsWith('/api/metadata/trending')), true);
});

test('Hub: with only the three lists the header shows when they were checked and Refresh reloads them', async t => {
  const {page, open, state} = await fixture(t, {preferences:hide('continue', 'upnext', 'airing', 'watchlist', 'activity')});
  const lists = () => state.requests.filter(item => item.startsWith('/api/dashboard/widgets') && !item.includes('view=hero') && item.includes('ratings')).length;
  await open('/hub');
  await settled(page);
  await page.waitForFunction(() => /Last checked/.test(document.querySelector('#profile-hub-freshness').textContent));
  await page.waitForTimeout(2300);
  const before = lists();
  await page.locator('#profile-hub-refresh').click();
  for (let tries = 0; lists() === before && tries < 200; tries += 1) await page.waitForTimeout(25);
  await page.waitForTimeout(300);
  assert.equal(lists(), before + 1);
});

test('Hub: a list that was empty last time still shows its error', async t => {
  const {page, open, blocks, state} = await fixture(t, {empty:['ratings']});
  await open('/hub');
  await page.waitForFunction(() => document.querySelector('.cw-hub-blocks > [data-lay="ratings"]').hasAttribute('data-empty'));
  await page.evaluate(() => localStorage.removeItem('cw.profileWidgets.data.v1'));
  state.listsFail = true;
  await open('/hub');
  await page.locator('#latest-ratings-widget .cw-dash-empty--error').waitFor({timeout:20000});
  assert.deepEqual(await blocks(), ALL);
});

for (const width of [390, 1440]) test(`Customize ${width}: Back returns to the Hub`, async t => {
  const {page, open} = await fixture(t, {width});
  await open('/profile?returnTo=%2Fhub#customize');
  const back = page.locator('.cw-profile-back');
  await back.waitFor();
  assert.equal(await back.count(), 1);
  await back.scrollIntoViewIfNeeded();
  await shot(page, `back-${width}`, {fullPage:false});
  await back.click();
  await page.waitForURL('https://customize.test/hub');
});

test('Customize: a ready-made layout does not hide its own block while the app has it turned off', async t => {
  const html = value => value.replace(/data-blocks="([^"]*)"/, (_, blocks) => {
    const all = JSON.parse(blocks.replaceAll('&quot;', '"'));
    all.hub_overview = all.hub_overview.filter(block => block.key !== 'ratings');
    return `data-blocks="${JSON.stringify(all).replaceAll('"', '&quot;')}"`;
  });
  const {page, open, rows, saved, state} = await fixture(t, {html});
  await open('/profile#customize');
  assert.equal((await rows('hub_overview')).includes('ratings'), false);
  await page.locator('[data-cust-preset="tracking"]').click();
  await saved(1);
  assert.deepEqual(state.saves[0].desktop.hub_overview.hidden, ['upnext', 'airing', 'watchlist']);
  assert.equal(await page.locator('[data-cust-preset="tracking"]').getAttribute('aria-pressed'), 'true');
});

const premiere = {title:'Severance', season:3, episode:1, date:'2027-01-08', air_date:'2027-01-08', show_ids:{tmdb:'95396'}, episode_title:'Hello'};
for (const [width, lang] of [[320, 'en'], [320, 'vi'], [320, 'de'], [360, 'de'], [390, 'en']]) test(`Phone ${width} ${lang}: Airing soon with premieres fits the screen`, async t => {
  const {page, open} = await fixture(t, {width, lang, premieres:[premiere, {...premiere, title:'Andor', show_ids:{tmdb:'83867'}}]});
  await open('/hub');
  await page.locator('#profile-airing-premieres').waitFor();
  assert.equal(await overflow(page), false);
  assert.equal(await page.locator('#profile-airing [data-hub-block-menu]').isVisible(), true);
  await page.locator('#profile-airing').scrollIntoViewIfNeeded();
  await shot(page, `premieres-${width}-${lang}`, {fullPage:false});
});

for (const tab of ['history', 'ratings', 'collection']) test(`Phone: icons with text shows the same ${tab} buttons as before, each with its name`, async t => {
  const visible = page => page.evaluate(() => [...document.querySelectorAll('button,a')].filter(node => node.checkVisibility() && !node.closest('#cw-mobile-bottom-nav,.cw-hub-tabbar,.cw-hub-list,ol,ul')).map(node => node.getAttribute('aria-label') || node.textContent.trim()));
  const seen = {};
  for (const labels of ['default', 'both']) {
    const {page, open} = await fixture(t, {width:390, preferences:{layout:{phone:{phone_nav:{labels}}}}});
    await open(`/hub#${tab}`);
    await page.locator(`#profile-panel-${tab}.active .cw-hub-mobile-filter`).click();
    await page.locator('.cw-hub-mobile-sheet .cw-hub-records-views').locator('visible=true').first().waitFor();
    await page.waitForTimeout(300);
    seen[labels] = await visible(page);
    if (labels === 'both') {
      const unnamed = await page.locator('.cw-hub-mobile-sheet .cw-hub-records-views button').evaluateAll(nodes => nodes.filter(node => node.checkVisibility() && !node.dataset.label).map(node => node.title));
      assert.deepEqual(unnamed, []);
      assert.equal(await overflow(page), false);
      await shot(page, `sheet-${tab}`, {fullPage:false});
    }
  }
  assert.deepEqual(seen.both, seen.default);
  assert.equal(seen.default.includes('Show scores'), false);
});

const motions = page => page.evaluate(() => window.__motions.splice(0));
const still = page => page.waitForFunction(() => !document.querySelector('.cw-cust-preview').getAnimations({subtree:true}).length && !document.querySelector('.cw-cust-preview .is-leaving'));
const switchOf = (page, key) => page.locator(`[data-cust-list="hub_overview"] > [data-key="${key}"] .cw-set-switch`);

test('Customize preview: hovering a ready-made layout plays it without saving', async t => {
  const {page, open, rows, state} = await fixture(t, {motion:true});
  await open('/profile#customize');
  const height = () => page.locator('.cw-cust-frame').evaluate(node => node.offsetHeight);
  const full = await height();
  await page.locator('[data-cust-preset="minimal"]').hover();
  assert.equal(await height(), full);
  assert.deepEqual(await preview(page), ['continue', 'upnext']);
  assert.deepEqual((await motions(page)).sort(), ['-activity', '-airing', '-history', '-ratings', '-scrobble', '-watchlist']);
  await page.locator('[data-cust-preset="tracking"]').hover();
  assert.deepEqual(await preview(page), ['activity', 'history', 'ratings', 'scrobble', 'continue']);
  assert.deepEqual(await rows('hub_overview'), ALL);
  await page.mouse.move(5, 5);
  await page.waitForTimeout(250);
  assert.deepEqual(await preview(page), ALL);
  await still(page);
  assert.equal(state.saves.length, 0);
});

test('Customize preview: the keyboard can try a layout too', async t => {
  const {page, open, state} = await fixture(t, {motion:true});
  await open('/profile#customize');
  await page.locator('[data-cust-device="phone"]').focus();
  for (let press = 0; press < 3; press += 1) await page.keyboard.press('Tab');
  assert.deepEqual(await preview(page), ['activity', 'history', 'ratings', 'scrobble', 'continue']);
  await page.keyboard.press('Tab');
  await page.keyboard.press('Tab');
  await page.waitForTimeout(250);
  assert.deepEqual(await preview(page), ALL);
  assert.equal(state.saves.length, 0);
});

test('Customize preview: blocks glide to their place, also when changes follow each other quickly', async t => {
  const {page, open} = await fixture(t, {motion:true});
  await open('/profile#customize');
  await page.locator('[data-cust-list="hub_overview"] > [data-key="ratings"] [data-cust-move="-1"]').click();
  assert.deepEqual((await motions(page)).sort(), ['history', 'ratings']);
  await still(page);
  await switchOf(page, 'airing').click();
  assert.equal((await motions(page)).includes('-airing'), true);
  await switchOf(page, 'airing').click();
  await switchOf(page, 'upnext').click();
  await switchOf(page, 'airing').click();
  await still(page);
  assert.deepEqual(await preview(page), ['continue', 'watchlist', 'activity', 'ratings', 'history', 'scrobble']);
  assert.equal(await page.locator('.cw-cust-pv-blocks > div').count(), 6);
});

test('Customize preview: nothing moves when animations are turned off', async t => {
  const {page, open} = await fixture(t);
  await open('/profile#customize');
  await page.locator('[data-cust-preset="minimal"]').click();
  assert.deepEqual(await motions(page), []);
  assert.equal(await page.locator('.cw-cust-pv-blocks > div').count(), 2);
});

test('Customize preview: the preview follows a row while it is dragged', async t => {
  const {page, open, state} = await fixture(t, {motion:true});
  await open('/profile#customize');
  const row = key => page.locator(`[data-cust-list="hub_overview"] > [data-key="${key}"]`);
  await row('ratings').scrollIntoViewIfNeeded();
  await row('ratings').locator('[data-cust-grip]').hover();
  await page.mouse.down();
  const box = await row('watchlist').boundingBox();
  await page.mouse.move(box.x + 100, box.y + box.height - 6, {steps:4});
  await page.mouse.move(box.x + 100, box.y + 5, {steps:4});
  assert.deepEqual((await preview(page)).slice(0, 5), ['continue', 'upnext', 'airing', 'ratings', 'watchlist']);
  assert.equal(state.saves.length, 0);
  await page.mouse.up();
  await still(page);
  assert.deepEqual((await preview(page)).slice(0, 5), ['continue', 'upnext', 'airing', 'ratings', 'watchlist']);
});

test('Customize preview: the phone preview scrolls to the changed block', async t => {
  const {page, open} = await fixture(t, {motion:true});
  await open('/profile#customize');
  await page.locator('[data-cust-device="phone"]').click();
  await switchOf(page, 'scrobble').click();
  await still(page);
  await switchOf(page, 'scrobble').click();
  await still(page);
  assert.equal(await page.evaluate(() => {
    const host = document.querySelector('.cw-cust-pv-blocks').getBoundingClientRect();
    const node = document.querySelector('.cw-cust-pv-blocks > [data-pv="scrobble"]').getBoundingClientRect();
    return node.top >= host.top - 1 && node.bottom <= host.bottom + 1;
  }), true);
});

const lanes = async page => (await page.locator('#ux-lanes').waitFor({state:'attached'}), page.locator('#ux-lanes .lane').evaluateAll(nodes => nodes.filter(node => node.getClientRects().length).map(node => `${node.querySelector('.lane-title')?.textContent.trim() || node.textContent.trim()}${node.classList.contains('lane-size-large') ? '+' : ''}`)));
const widgets = page => page.locator('.cw-dashboard-widgets > [data-lay]').evaluateAll(nodes => nodes.filter(node => node.getClientRects().length).map(node => `${node.dataset.lay}:${node.dataset.widgetSize}`));
const choose = async (page, surface, key, field, value) => {
  await page.locator(`[data-cust-list="${surface}"] > [data-key="${key}"] .cw-icon-select:has([data-cust-pick="${field}"]) .cw-icon-select-btn, [data-cust-list="${surface}"] > [data-key="${key}"] [data-cust-pick="${field}"] + .cw-icon-select .cw-icon-select-btn`).first().click();
  await page.locator(`.cw-icon-select-menu:not(.hidden) [data-value="${value}"]`).click();
};
const laneStore = changes => JSON.stringify(Object.fromEntries(LANES.map((key, index) => [key, {order:index, size:index < 2 ? 'large' : 'small', hidden:false, ...changes[key]}])));

test('Sync: what the browser remembered before is taken over once and follows the account', async t => {
  const stored = {
    'cw.syncHub.layout.v1':laneStore({history:{order:0}, watchlist:{order:2, size:'small'}, playlists:{hidden:true}}),
    'cw.dashboardWidgets.layout.v3':JSON.stringify({history:{order:0, span:2, view:'grid'}, ratings:{order:1, view:'icon'}, scrobble:{order:2, hidden:true}, watchlist:{order:3, size:'large', horizontalView:'poster'}}),
    'cw.mobile.syncResults':'1',
    'cw.mobile.providerStats':'0',
  };
  const first = await fixture(t, {stored});
  await first.open('/');
  await first.saved(1);
  const expected = [['History', 'Ratings+', 'Watchlist', 'Progress', 'Collections'], ['history:small', 'ratings:small', 'watchlist:large']];
  assert.deepEqual([await lanes(first.page), await widgets(first.page)], expected);
  const {desktop, phone} = first.state.preferences.layout;
  assert.equal(desktop.sync_widgets.size.history, 'wide');
  assert.deepEqual([desktop.sync_widgets.view.ratings, desktop.sync_widgets.view.watchlist], ['posters', 'posters']);
  assert.deepEqual(desktop.sync_widgets.hidden, ['scrobble']);
  assert.deepEqual(phone.sync_lanes.hidden, ['playlists']);
  assert.deepEqual(phone.sync_phone.hidden, ['statistics']);
  await first.open('/');
  await first.page.waitForTimeout(300);
  assert.equal(first.state.saves.length, 1);
  const second = await fixture(t, {preferences:first.state.preferences});
  await second.open('/');
  assert.deepEqual([await lanes(second.page), await widgets(second.page)], expected);
  assert.equal(second.state.saves.length, 0);
});

test('Sync: a browser with the old standard layout or broken data saves nothing', async t => {
  for (const stored of [{'cw.syncHub.layout.v1':laneStore({})}, {'cw.syncHub.layout.v1':'[]', 'cw.dashboardWidgets.layout.v3':'{broken'}]) {
    const {page, open, state} = await fixture(t, {stored});
    await open('/');
    await page.waitForTimeout(300);
    assert.deepEqual(await lanes(page), ['Watchlist', 'Ratings', 'History', 'Progress', 'Playlists', 'Collections']);
    assert.equal(state.saves.length, 0);
  }
});

test('Customize for Sync: order, size and view show on the Sync page, with Undo, Reset and Copy', async t => {
  const {page, open, state, saved, rows} = await fixture(t);
  await open('/profile#customize-sync');
  assert.equal(await page.locator('#customize-tabs').isVisible(), false);
  await choose(page, 'sync_lanes', 'watchlist', 'size', 'large');
  await page.locator('[data-cust-list="sync_lanes"] > [data-key="collection"] .cw-set-toggle').click();
  await choose(page, 'sync_widgets', 'history', 'size', 'wide');
  await choose(page, 'sync_widgets', 'history', 'view', 'posters');
  await page.locator('[data-cust-list="sync_widgets"] > [data-key="history"] [data-cust-move="-1"]').click();
  await saved(5);
  assert.equal(await page.locator('.cw-cust-pv-lanes > [data-pv="watchlist"]').getAttribute('data-w'), 'large');
  assert.equal(await page.locator('.cw-cust-pv-widgets > [data-pv="history"] .cw-cust-pv-posters').count(), 1);
  assert.deepEqual(state.preferences.layout.desktop.sync_widgets.size.history, 'wide');
  await open('/');
  assert.deepEqual(await lanes(page), ['Watchlist+', 'Ratings', 'History', 'Progress', 'Playlists']);
  assert.deepEqual((await widgets(page)).slice(0, 2), ['history:small', 'watchlist:large']);
  await open('/profile#customize-sync');
  await page.locator('[data-cust-copy]').click();
  await saved(6);
  assert.deepEqual(state.preferences.layout.phone, {sync_lanes:{hidden:['collection']}});
  const before = structuredClone(state.preferences.layout.desktop);
  await page.locator('[data-cust-reset]').click();
  assert.match(await page.locator('#profile-toast').innerText(), /Sync \(Desktop\)/);
  assert.deepEqual(await rows('sync_lanes'), LANES);
  await saved(7);
  assert.deepEqual(state.preferences.layout.desktop, {sync_lanes:{}, sync_widgets:{}});
  await page.locator('#profile-toast [data-toast-action]').click();
  await saved(8);
  assert.deepEqual(state.preferences.layout.desktop, before);
});

test('Customize for Sync: changing a size plays in the preview', async t => {
  const {page, open} = await fixture(t, {motion:true});
  await open('/profile#customize-sync');
  await page.waitForTimeout(200);
  await motions(page);
  await choose(page, 'sync_lanes', 'watchlist', 'size', 'large');
  assert.equal((await motions(page)).includes('history'), true);
  await page.locator('[data-cust-list="sync_widgets"] > [data-key="watchlist"] .cw-set-toggle').click();
  const moved = await motions(page);
  assert.deepEqual(['-watchlist', 'history', 'ratings', 'scrobble'].every(key => moved.includes(key)), true);
  await page.locator('[data-cust-page="hub"]').click();
  assert.equal(await page.locator('.cw-cust-pv-tabs').isVisible(), true);
  assert.deepEqual(await motions(page), []);
});

test('Sync: hidden widgets ask for nothing and come back from Customize', async t => {
  const {page, open, state} = await fixture(t, {preferences:{layout:{desktop:{sync_widgets:{hidden:['watchlist', 'history', 'ratings', 'scrobble']}}}}});
  await open('/');
  await page.waitForTimeout(500);
  assert.deepEqual(await widgets(page), []);
  assert.equal(await page.locator('#dashboard-widgets-card').isVisible(), false);
  for (const path of ['/api/dashboard/widgets', '/api/state/wall']) assert.equal(state.requests.some(item => item.startsWith(path)), false, path);
  await page.evaluate(() => window.CW.UILayout.save({desktop:{sync_widgets:{hidden:['watchlist']}}}));
  await page.locator('#recent-history-list .cw-history-widget-item').first().waitFor();
  assert.deepEqual(await widgets(page), ['history:small', 'ratings:small', 'scrobble:small']);
});

test('Phone: Sync results and Provider statistics follow Customize', async t => {
  const {page, open, saved} = await fixture(t, {width:390});
  await open('/');
  assert.deepEqual([await lanes(page), await page.locator('#insights-footer').isVisible()], [[], true]);
  await open('/profile#customize-sync');
  assert.equal(await page.locator('#customize-lanes').isVisible(), false);
  assert.equal(await page.locator('#customize-widgets').isVisible(), false);
  await page.locator('[data-cust-list="sync_phone"] > [data-key="results"] .cw-set-toggle').click();
  await page.locator('#customize-lanes').waitFor();
  assert.equal(await page.locator('#customize-lanes [data-cust-pick]').count(), 0);
  await page.locator('[data-cust-list="sync_phone"] > [data-key="statistics"] .cw-set-toggle').click();
  await page.locator('[data-cust-list="sync_lanes"] > [data-key="ratings"] .cw-set-toggle').click();
  await saved(3);
  await open('/');
  await page.locator('#ux-lanes .lane').first().waitFor();
  assert.deepEqual((await lanes(page)).map(name => name.replace('+', '')), ['Watchlist', 'History', 'Progress', 'Playlists', 'Collections']);
  assert.equal(await page.locator('#insights-footer').isVisible(), false);
});

test('Accounts without the Sync page only get the Hub layout', async t => {
  const {page, open} = await fixture(t, {user:{is_admin:false, username:'sam', profile_id:'sam', permissions:{dashboard:false, write:false, watchlist:true, playback:true}}});
  await open('/profile#customize-sync');
  assert.equal(await page.locator('[data-cust-page]').count(), 0);
  assert.equal(await page.locator('#customize-sync, #customize-lanes, #customize-widgets').count(), 0);
  assert.equal(await page.locator('#customize-overview').isVisible(), true);
});

for (const lang of ['de', 'vi']) test(`${lang}: Customize for Sync fits a small screen`, async t => {
  const {page, open} = await fixture(t, {width:800, lang});
  await open('/profile#customize-sync');
  await page.setViewportSize({width:390, height:844});
  await page.locator('[data-cust-device="desktop"]').click();
  assert.equal(await page.locator('#customize-widgets [data-cust-pick]').count() > 0, true);
  assert.equal(await overflow(page), false);
  await shot(page, `${lang}-390-customize-sync-desktop`);
});

const daysAgo = days => new Date(Date.now() - days * 86400000).toISOString();
const show = (id, title, date, air_date, status = '') => ({title, season:1, episode:2, date, air_date, show_ids:{tmdb:String(id)}, episode_title:'Next one', series:{runtime:30, left:3, minutes_left:90, watched:1, aired:4, seasons:[]}, accounts:[], ...(status ? {cw_note:{status}} : {})});
const SHOWS = [show(201, 'Fresh show', daysAgo(20), daysAgo(3).slice(0, 10)), show(202, 'Busy show', daysAgo(5), '2024-01-01'), show(203, 'Old show', daysAgo(300), '2024-01-01'), show(204, 'Parked show', daysAgo(9), '2024-01-01', 'on_hold')];
const RETURNING = [{title:'Later show', season:2, episode:1, air_date:new Date(Date.now() + 9 * 86400000).toISOString().slice(0, 10), show_ids:{tmdb:'205'}, accounts:[]}];
const resume = (id, title, shelf, more) => ({title, shelf, media_type:'movie', type:'movie', year:2020, ids:{tmdb:String(id)}, provider:'plex', instance_id:'default', remote_id:String(id), can_remove_progress:true, canonical_key:`movie:tmdb:${id}`, progress_percent:40, remaining_seconds:3000, updated_at:daysAgo(2), ...more});
const RESUMES = [resume(301, 'Live film', 'live', {live_state:'playing'}), resume(302, 'Ending film', 'almost', {progress_percent:95}), resume(303, 'Half film', 'progress', {}), resume(304, 'Lost film', 'forgotten', {updated_at:daysAgo(60)})];
const upNext = page => page.locator('#profile-upnext-planner:visible, #profile-upnext-list [data-upnext-section]').evaluateAll(nodes => nodes.map(node => node.dataset.upnextSection || 'planner'));
const shelf = page => page.locator('#profile-playback-list [data-shelf-group]').evaluateAll(nodes => nodes.map(node => node.dataset.shelfGroup));
const hideOff = (page, surface, key) => page.locator(`[data-cust-list="${surface}"] > [data-key="${key}"] .cw-set-toggle`).click();

for (const [theme, width] of [['flat-dark', 1440], ['flat-light', 900], ['original', 390]]) test(`${theme} ${width}: Up Next and Continue watching follow their own sections`, async t => {
  const {page, open, state, saved, rows} = await fixture(t, {theme, width, shows:SHOWS, returning:RETURNING, resumes:RESUMES});
  await open('/hub#upnext');
  await page.locator('[data-upnext-section="stalled"]').waitFor();
  assert.deepEqual(await upNext(page), ['planner', 'new', 'going', 'returning', 'hold', 'stalled']);
  await open('/hub#playback');
  await page.locator('[data-shelf-group="forgotten"]').waitFor();
  assert.deepEqual(await shelf(page), ['live', 'almost', 'progress', 'forgotten']);
  assert.equal(state.requests.some(item => item.includes('hide=')), false);

  await open('/profile#customize-upnext');
  await hideOff(page, 'hub_upnext', 'hold');
  await page.locator('[data-cust-list="hub_upnext"] > [data-key="planner"] [data-cust-move="1"]').click();
  await page.locator('[data-cust-list="hub_upnext"] > [data-key="planner"] [data-cust-move="1"]').click();
  assert.deepEqual(await rows('hub_upnext'), ['new', 'going', 'planner', 'returning', 'hold-', 'stalled']);
  assert.deepEqual(await preview(page), ['new', 'going', 'planner', 'returning', 'stalled']);
  assert.equal(await page.locator('.cw-cust-pv-tabs > .is-on').getAttribute('data-pv'), 'upnext');
  await shot(page, `${theme}-${width}-customize-upnext`);
  await openTab(page, 'playback');
  assert.equal(await page.locator('[data-cust-list="hub_upnext"]').count(), 0);
  await hideOff(page, 'hub_playback', 'forgotten');
  await page.locator('[data-cust-list="hub_playback"] > [data-key="progress"] [data-cust-move="-1"]').click();
  assert.deepEqual(await preview(page), ['live', 'progress', 'almost']);
  await shot(page, `${theme}-${width}-customize-playback`);
  await saved(5);

  await open('/hub#upnext');
  await page.locator('[data-upnext-section="stalled"]').waitFor();
  assert.deepEqual(await upNext(page), ['new', 'going', 'planner', 'returning', 'stalled']);
  const budget = page.locator('[data-upnext-budget="60"]');
  await budget.focus();
  await page.keyboard.press('Enter');
  assert.equal(await page.locator('[data-upnext-budget="60"]').getAttribute('aria-pressed'), 'true');
  assert.deepEqual(await upNext(page), ['new', 'going', 'planner', 'returning', 'stalled']);
  assert.equal(await overflow(page), false);
  await shot(page, `${theme}-${width}-upnext`);
  await page.evaluate(() => document.querySelector('[data-upnext-view="runway"]').click());
  assert.deepEqual(await upNext(page), ['all', 'returning']);
  assert.equal(await page.locator('#profile-upnext-list [data-upnext-key="204"]').count(), 0);
  await open('/hub#playback');
  await page.locator('[data-shelf-group="progress"]').waitFor();
  assert.deepEqual(await shelf(page), ['live', 'progress', 'almost']);
  assert.equal(state.requests.some(item => item.startsWith('/api/playback_progress/items') && item.includes('hide=forgotten')), true);
});

test('Up Next: only the lineup, nothing at all and the way back to Customize', async t => {
  const ALL_SECTIONS = ['planner', 'new', 'going', 'returning', 'hold', 'stalled'];
  const {page, open} = await fixture(t, {shows:SHOWS, returning:RETURNING, resumes:RESUMES, preferences:{layout:{desktop:{hub_upnext:{hidden:ALL_SECTIONS.slice(1)}, hub_playback:{hidden:['live', 'almost', 'progress', 'forgotten']}}}}});
  await open('/hub#upnext');
  await page.locator('#profile-upnext-lineup li').first().waitFor();
  assert.deepEqual(await upNext(page), ['planner']);
  assert.equal(await page.locator('#profile-upnext-list .cw-page-empty').count(), 0);
  await page.evaluate(hidden => window.CW.UILayout.save({desktop:{hub_upnext:{hidden}}}), ALL_SECTIONS);
  assert.deepEqual(await upNext(page), []);
  await page.locator('#profile-upnext-list [data-hub-customize]').click();
  await page.waitForURL('**/profile?returnTo=%2Fhub%23upnext#customize-upnext');
  await reached(page, '#customize-upnext');
  await open('/hub#playback');
  await page.locator('#profile-playback-list [data-hub-customize]').waitFor();
  await page.evaluate(() => window.CW.UILayout.save({desktop:{hub_playback:{hidden:['live']}}}));
  await page.locator('[data-shelf-group="forgotten"]').waitFor();
  assert.deepEqual(await shelf(page), ['almost', 'progress', 'forgotten']);
});

test('Customize: one tab is open at a time and only tabs that are on can open', async t => {
  const {page, open, rows, saved} = await fixture(t);
  const opened = () => page.locator('[data-cust-open][aria-expanded="true"]').evaluateAll(nodes => nodes.map(node => node.dataset.custOpen));
  const count = key => page.locator(`[data-cust-open="${key}"] small`).innerText();
  await open('/profile#customize');
  assert.deepEqual(await opened(), ['overview']);
  assert.equal(await count('upnext'), '6 of 6');
  const button = page.locator('[data-cust-open="playback"]');
  await button.scrollIntoViewIfNeeded();
  const top = (await button.boundingBox()).y;
  await button.focus();
  await page.keyboard.press('Enter');
  assert.deepEqual(await opened(), ['playback']);
  assert.equal(await page.evaluate(() => document.activeElement.dataset.custOpen), 'playback');
  assert.equal(Math.abs((await button.boundingBox()).y - top) < 2, true);
  assert.equal(await page.locator('#customize-overview').count(), 0);
  assert.deepEqual(await preview(page), ['live', 'almost', 'progress', 'forgotten']);
  await hideOff(page, 'hub_playback', 'live');
  assert.equal(await count('playback'), '3 of 4');
  await hideOff(page, 'hub_tabs', 'playback');
  assert.deepEqual(await opened(), []);
  assert.equal(await page.locator('[data-cust-open="playback"]').count(), 0);
  assert.equal((await preview(page))[0], 'continue');
  await hideOff(page, 'hub_tabs', 'playback');
  assert.deepEqual(await opened(), ['playback']);
  await saved(3);
  await openTab(page, 'playback');
  assert.deepEqual(await opened(), []);
  await page.locator('[data-cust-reset]').click();
  await saved(4);
  assert.equal(await count('playback'), '4 of 4');
  await page.evaluate(() => { location.hash = 'customize-upnext'; });
  await page.locator('#customize-upnext').waitFor();
  assert.deepEqual(await rows('hub_upnext'), ['planner', 'new', 'going', 'returning', 'hold', 'stalled']);
});

test('Customize: dragging a tab past the open one', async t => {
  const {page, open, rows, saved} = await fixture(t);
  await open('/profile#customize-upnext');
  const row = key => page.locator(`[data-cust-list="hub_tabs"] > [data-key="${key}"]`);
  await row('history').scrollIntoViewIfNeeded();
  await row('history').locator('[data-cust-grip]').hover();
  await page.mouse.down();
  const start = (await row('history').boundingBox()).y;
  await page.mouse.move(700, start + 20, {steps:2});
  await page.locator('#customize-upnext').waitFor({state:'hidden'});
  assert.equal(Math.abs((await row('history').boundingBox()).y - start) < 2, true);
  const box = await row('upnext').boundingBox();
  await page.mouse.move(box.x + 100, box.y + box.height - 6, {steps:3});
  await page.mouse.move(box.x + 100, box.y + 4, {steps:3});
  await page.mouse.move(box.x + 102, box.y + 6);
  await page.mouse.up();
  await saved(1);
  assert.deepEqual(await rows('hub_tabs'), ['history', 'upnext', 'playback', 'watchlist', 'ratings', 'collection', 'compare']);
  assert.equal(await page.locator('#customize-upnext').isVisible(), true);
});

for (const [width, lang] of [[320, 'de'], [320, 'vi'], [390, 'de'], [390, 'en'], [1024, 'de']]) test(`${width} ${lang}: the Customize page stays short and fits the screen`, async t => {
  const {page, open} = await fixture(t, {width, lang});
  await open('/profile#customize');
  const phone = width <= 760;
  assert.equal(await page.locator('#customize-overview').count(), phone ? 0 : 1);
  await shot(page, `short-${width}-${lang}`);
  for (const key of ['overview', 'upnext', 'playback']) {
    if (await page.locator(`[data-cust-open="${key}"]`).getAttribute('aria-expanded') !== 'true') await openTab(page, key);
    assert.equal(await overflow(page), false, key);
    const small = await page.locator('#settings-customize button:not(.cw-icon-select-btn):visible').evaluateAll((nodes, least) => nodes.filter(node => node.getBoundingClientRect().height < least).map(node => node.outerHTML), phone ? 43.5 : 30);
    assert.deepEqual(small, []);
    await shot(page, `short-${width}-${lang}-${key}`);
  }
});

test('Continue watching: tiles and selection leave out hidden sections', async t => {
  const resumes = RESUMES.map(item => ({...item}));
  const {page, open, state} = await fixture(t, {resumes, preferences:{layout:{desktop:{hub_playback:{hidden:['live', 'almost', 'forgotten']}}}}});
  await open('/hub#playback');
  await page.locator('[data-shelf-group="progress"]').waitFor();
  assert.equal(await page.locator('#profile-playback-metrics .cw-hub-records-stat').first().innerText(), '1Unfinished');
  assert.equal(await page.locator('[data-playback-filter="progress"], [data-playback-filter="age"]').count(), 0);
  assert.equal(await page.locator('.cw-hub-side').getByText('Almost done').count(), 0);
  resumes.push(resume(305, 'Second film', 'progress', {}));
  await page.locator('#profile-playback-refresh').evaluate(button => button.click());
  await page.locator('[data-playback-key="plex:default:305"]').waitFor();
  for (const id of [303, 305]) await page.locator(`[data-playback-key="plex:default:${id}"] [data-playback-select]`).evaluate(box => box.click());
  assert.equal(await page.locator('#profile-playback-bulk [data-playback-count]').innerText(), '2');
  Object.assign(resumes.find(item => item.remote_id === '303'), {shelf:'live', live_state:'playing'});
  await page.locator('#profile-playback-refresh').evaluate(button => button.click());
  await page.waitForFunction(() => document.querySelector('#profile-playback-bulk [data-playback-count]').textContent === '1');
  assert.equal(await page.locator('[data-playback-key="plex:default:303"]').count(), 0);
  assert.equal(state.requests.filter(item => item.includes('hidden_records=true')).length, 1);
});

test('Up Next: the tiles count nothing when every section is hidden', async t => {
  const {page, open} = await fixture(t, {shows:SHOWS, preferences:{layout:{desktop:{hub_upnext:{hidden:['planner', 'new', 'going', 'returning', 'hold', 'stalled']}}}}});
  await open('/hub#upnext');
  await page.locator('#profile-upnext-list [data-hub-customize]').waitFor();
  assert.match(await page.locator('#profile-upnext-metrics .cw-hub-records-stat').first().innerText(), /^0/);
  await page.evaluate(() => window.CW.UILayout.save({desktop:{hub_upnext:{hidden:['new', 'going', 'returning', 'hold', 'stalled']}}}));
  assert.match(await page.locator('#profile-upnext-metrics .cw-hub-records-stat').first().innerText(), /^4/);
});

test('Sync: a hidden Watchlist widget stays away after a sync or a scrobble', async t => {
  const {page, open, state} = await fixture(t, {preferences:{layout:{desktop:{sync_widgets:{hidden:['watchlist']}}}}});
  await open('/');
  await page.locator('#recent-history-list .cw-history-widget-item').first().waitFor();
  await page.waitForTimeout(400);
  await page.evaluate(() => {
    window.__shown = 0;
    const look = () => { if (document.querySelector('#placeholder-card').getClientRects().length) window.__shown += 1; requestAnimationFrame(look); };
    look();
    window.dispatchEvent(new CustomEvent('sync-complete', {detail:{}}));
    window.dispatchEvent(new CustomEvent('watchlist:refresh', {detail:{source:'scrobble-stop'}}));
    void window.updatePreviewVisibility?.();
    void window.updateWatchlistPreview?.();
  });
  await page.waitForTimeout(1500);
  assert.equal(await page.evaluate(() => window.__shown), 0);
  assert.equal(state.requests.some(item => item.startsWith('/api/state/wall')), false);
  await page.evaluate(() => window.CW.UILayout.save({desktop:{sync_widgets:{hidden:[]}}}));
  await page.locator('#poster-row img').first().waitFor();
});

test('Customize: an account without admin rights sees its own posters', async t => {
  const user = {is_admin:false, username:'sam', profile_id:'kid', permissions:{dashboard:true, write:true, watchlist:true, playback:true}};
  const {page, open} = await fixture(t, {user});
  await open('/hub');
  await settled(page);
  await page.waitForTimeout(500);
  await page.evaluate(() => {
    for (const key of Object.keys(localStorage)) {
      if (!key.startsWith('cw.profile.[')) continue;
      const end = key.lastIndexOf('].') + 1;
      const scope = JSON.parse(key.slice('cw.profile.'.length, end));
      const filtered = `cw.profile.${JSON.stringify([...scope.slice(0, -1), {PLEX:['kid']}])}${key.slice(end)}`;
      if (filtered === key) continue;
      localStorage.setItem(filtered, localStorage.getItem(key));
      localStorage.removeItem(key);
    }
  });
  await open('/profile#customize');
  assert.equal(await page.locator('.cw-cust-pv-art[data-art="continue"] img').count() > 0, true);
  assert.equal(await page.locator('.cw-cust-pv-art[data-art="history"] img').count() > 0, true);
  await page.evaluate(() => {
    for (const key of Object.keys(localStorage)) if (key.startsWith('cw.profile.[')) { localStorage.setItem(key.replaceAll('sam', 'else'), localStorage.getItem(key)); localStorage.removeItem(key); }
    const stored = JSON.parse(localStorage.getItem('cw.profileWidgets.data.v1'));
    localStorage.setItem('cw.profileWidgets.data.v1', JSON.stringify({...stored, scope:stored.scope.replace('sam', 'else')}));
  });
  await open('/profile?again=1#customize');
  assert.equal(await page.locator('.cw-cust-pv-art img').count(), 0);
});

test('Customize for Sync: Copy is only offered while the phone list is shown', async t => {
  const {page, open, state, saved} = await fixture(t, {preferences:{layout:{desktop:{sync_lanes:{hidden:['playlists']}}}}});
  await open('/profile#customize-sync');
  const copy = page.locator('[data-cust-copy]');
  assert.equal(await copy.isVisible(), true);
  await page.locator('[data-cust-device="phone"]').click();
  assert.equal(await copy.isVisible(), false);
  await page.locator('[data-cust-list="sync_phone"] > [data-key="results"] .cw-set-toggle').click();
  await copy.click();
  await saved(2);
  assert.deepEqual(state.preferences.layout.desktop.sync_lanes, {});
  await page.locator('[data-cust-page="hub"]').click();
  assert.equal(await copy.isVisible(), true);
});

test('Customize for Sync: the keyboard stays on the row and on the chosen list', async t => {
  const {page, open, saved} = await fixture(t);
  await open('/profile#customize-sync');
  const row = '[data-cust-list="sync_lanes"] > [data-key="ratings"]';
  await page.locator(`${row} [data-cust-move="-1"]`).focus();
  await page.keyboard.press('Enter');
  await saved(1);
  assert.equal(await page.evaluate(() => document.activeElement.dataset.custMove), '1');
  const size = page.locator(`${row} .cw-icon-select-btn`);
  await size.focus();
  await page.keyboard.press('Enter');
  await page.locator('.cw-icon-select-menu:not(.hidden) [data-value="large"]').focus();
  await page.keyboard.press('Enter');
  await saved(2);
  assert.equal(await size.evaluate(node => node === document.activeElement), true);
});

for (const lang of ['en', 'de']) test(`${lang}: widget names on Customize for Sync are readable on a tablet`, async t => {
  const {page, open} = await fixture(t, {width:1024, lang});
  await open('/profile#customize-sync');
  for (const width of [985, 1024, 1100, 1161]) {
    await page.setViewportSize({width, height:800});
    const cut = await page.locator('[data-cust-list="sync_widgets"] .cw-cust-name strong').evaluateAll(nodes => nodes.filter(node => node.scrollWidth > node.clientWidth).map(node => node.textContent));
    assert.deepEqual(cut, [], String(width));
    assert.equal(await overflow(page), false);
  }
  await page.setViewportSize({width:1024, height:800});
  await shot(page, `${lang}-1024-customize-sync`);
});

const STYLED = ['continue', 'upnext', 'airing', 'watchlist'];
const HOSTS = {continue:'#profile-progress', upnext:'#profile-upnext-row', watchlist:'#profile-watchlist'};
const everyStyle = style => ({layout:{desktop:{hub_overview:{style:Object.fromEntries(STYLED.map(key => [key, style]))}}}});
const columns = (page, selector) => page.locator(selector).evaluateAll(nodes => { const shown = nodes.filter(node => node.getClientRects().length); const top = shown[0].getBoundingClientRect().top; return shown.filter(node => Math.abs(node.getBoundingClientRect().top - top) < 2).length; });

test('Hub: a style from the block menu shows straight away and Default brings the old cards back', async t => {
  const {page, open, state, saved} = await fixture(t);
  await open('/hub');
  await settled(page);
  const host = page.locator(HOSTS.continue);
  await host.locator('.cw-cw-card').first().waitFor();
  const before = await host.evaluate(node => [node.outerHTML.replace(/<img[^>]*>|data-profile-poster-key="[^"]*"/g, ''), node.getBoundingClientRect().height]);
  await menu(page, 'continue', 'Artwork');
  await host.locator('.cw-ov-card').first().waitFor();
  assert.equal(await host.getAttribute('data-cards'), 'artwork');
  assert.equal(await page.locator(HOSTS.upnext).getAttribute('data-cards'), null);
  await menu(page, 'continue', 'Compact');
  await page.locator(`${HOSTS.continue}[data-cards="compact"] .cw-ov-card`).first().waitFor();
  assert.equal(await columns(page, `${HOSTS.continue} .cw-ov-card`), 2);
  await menu(page, 'continue', 'Default');
  await host.locator('.cw-cw-card').first().waitFor();
  assert.deepEqual(await host.evaluate(node => [node.outerHTML.replace(/<img[^>]*>|data-profile-poster-key="[^"]*"/g, ''), node.getBoundingClientRect().height]), before);
  await saved(3);
  assert.equal(state.preferences.layout.desktop.hub_overview.style, undefined);
});

for (const style of ['compact', 'artwork']) for (const width of [900, 1000, 1440]) test(`Hub ${width}: every block as ${style} fits the screen`, async t => {
  const {page, open} = await fixture(t, {width, preferences:everyStyle(style)});
  await open('/hub');
  await settled(page);
  for (const host of Object.values(HOSTS)) await page.locator(`${host}[data-cards="${style}"] .cw-ov-card`).first().waitFor();
  assert.equal(await overflow(page), false);
  const wide = await page.locator('.cw-ov-card').evaluateAll(nodes => nodes.filter(node => node.getClientRects().length).map(node => node.getBoundingClientRect()).filter(box => box.right > innerWidth + 1 || box.width < 40).map(box => box.toJSON()));
  assert.deepEqual(wide, []);
});

test('Hub: cards in every style open their title and keep their menu', async t => {
  const {page, open} = await fixture(t, {preferences:everyStyle('artwork')});
  await open('/hub');
  await settled(page);
  const card = page.locator(`${HOSTS.continue} .cw-ov-card`).first();
  await card.hover();
  await card.locator('[data-overview-progress-menu]').click();
  await page.getByRole('menuitem').first().waitFor();
  await page.keyboard.press('Escape');
  await card.locator('.cw-ov-open').click();
  await page.locator('[role="dialog"]').locator('visible=true').first().waitFor();
});

test('Customize: styles per block, for all blocks at once, Reset and Undo', async t => {
  const {page, open, state, saved} = await fixture(t);
  await open('/profile#customize');
  const pick = key => page.locator(`[data-cust-list="hub_overview"] > [data-key="${key}"] [data-cust-pick="style"]`);
  const picks = async () => Object.fromEntries(await Promise.all(STYLED.map(async key => [key, await pick(key).inputValue()])));
  const shown = () => page.locator('.cw-cust-pv-blocks > :not(.is-leaving) .cw-cust-pv-art').evaluateAll(nodes => nodes.slice(0, 4).map(node => node.dataset.style));
  assert.equal(await page.locator('[data-cust-list="hub_overview"] [data-cust-pick="style"]').count(), 4);
  assert.deepEqual(await shown(), ['default', 'default', 'default', 'default']);
  await page.locator('[data-cust-style="artwork"]').click();
  assert.deepEqual(await shown(), ['artwork', 'artwork', 'artwork', 'artwork']);
  await pick('upnext').selectOption('compact', {force:true});
  await saved(2);
  const chosen = {continue:'artwork', upnext:'compact', airing:'artwork', watchlist:'artwork'};
  assert.deepEqual(await picks(), chosen);
  assert.equal(await page.locator('[data-cust-style][aria-pressed="true"]').count(), 0);
  await open('/profile#customize');
  assert.deepEqual(await picks(), chosen);
  assert.deepEqual(await shown(), Object.values(chosen));
  await page.locator('[data-cust-reset]').click();
  await saved(3);
  assert.deepEqual(await shown(), ['default', 'default', 'default', 'default']);
  assert.equal(state.preferences.layout.desktop.hub_overview.style, undefined);
  await page.locator('#profile-toast [data-toast-action]').click();
  await saved(4);
  assert.deepEqual(await picks(), chosen);
});

test('Phone: covers per row, compact Continue watching and poster rows, and back to the default', async t => {
  const {page, open, state, saved} = await fixture(t, {width:390});
  await open('/hub#history');
  await page.locator('#profile-history-list .cw-hist-card').first().waitFor();
  assert.equal(await page.evaluate(() => document.documentElement.getAttribute('data-cw-look')), '');
  await open('/profile#customize');
  await page.locator('[data-cust-look-covers="3"]').click();
  assert.equal(await page.locator('.cw-cust-pv-covers').count(), 1);
  await page.locator('[data-cust-look-playback="compact"]').click();
  await page.locator('[data-cust-look-overview="posters"]').click();
  await saved(3);
  assert.deepEqual(state.preferences.layout.phone.phone_look, {covers:'3', playback:'compact', overview:'posters'});
  assert.equal(state.preferences.layout.desktop, undefined);
  for (const tab of ['ratings', 'watchlist', 'collection']) {
    await open(`/hub#${tab}`);
    await page.waitForTimeout(500);
    assert.equal(await overflow(page), false, tab);
  }
  await open('/hub#overview');
  await settled(page);
  for (const host of Object.values(HOSTS)) await page.locator(`${host}[data-cards="posters"] .cw-ov-card`).first().waitFor();
  assert.equal(await overflow(page), false);
  await open('/profile#customize');
  await page.locator('[data-cust-reset]').click();
  await saved(4);
  assert.deepEqual(state.preferences.layout.phone.phone_look, {});
  await open('/hub#overview');
  await settled(page);
  assert.equal(await page.locator('.cw-ov-card').count(), 0);
  assert.equal(await page.evaluate(() => document.documentElement.getAttribute('data-cw-look')), '');
});

for (const count of ['2', '3', '4']) test(`Phone: ${count} covers next to each other`, async t => {
  const {page, open} = await fixture(t, {width:390, preferences:{layout:{phone:{phone_look:{covers:count}}}}});
  await open('/hub#ratings');
  await page.waitForTimeout(700);
  const grid = await page.locator('#profile-panel-ratings').evaluate(node => [...node.querySelectorAll('*')].filter(item => getComputedStyle(item).display === 'grid' && item.children.length > 3 && item.querySelector('img')).map(item => getComputedStyle(item).gridTemplateColumns.split(' ').length));
  assert.equal(grid.includes(Number(count)), true, String(grid));
  assert.equal(await overflow(page), false);
});

test('Styles for desktop do nothing on a phone and the other way round', async t => {
  const preferences = {layout:{...everyStyle('artwork').layout, phone:{phone_look:{overview:'posters'}}}};
  const phone = await fixture(t, {width:390, preferences});
  await phone.open('/hub');
  await settled(phone.page);
  assert.equal(await phone.page.locator(HOSTS.continue).getAttribute('data-cards'), 'posters');
  const desktop = await fixture(t, {preferences});
  await desktop.open('/hub');
  await settled(desktop.page);
  assert.equal(await desktop.page.locator(HOSTS.continue).getAttribute('data-cards'), 'artwork');
});

for (const playback of ['compact', 'default']) test(`Phone: different resume points can be aligned with ${playback} Continue watching`, async t => {
  const record = (provider, progress_percent, days) => ({provider, instance_id:'default', remote_id:`${provider}-1`, progress_percent, can_update_progress:true, updated_at:daysAgo(days)});
  const {page, open} = await fixture(t, {width:390, preferences:{layout:{phone:{phone_look:{playback}}}}, resumes:[resume(303, 'Half film', 'progress', {can_update_progress:true, records:[record('plex', 40, 1), record('trakt', 70, 3)]}), resume(305, 'Same film', 'progress', {can_update_progress:true})]});
  await open('/hub#playback');
  const cards = page.locator('#profile-playback-list .cw-tape');
  await cards.first().waitFor();
  const button = cards.first().locator('[data-playback-align]');
  assert.equal(await button.evaluate(node => { const box = node.closest('.cw-tape-foot').getBoundingClientRect(); return box.height > 20; }), playback === 'default');
  const hold = async index => {
    const cover = cards.nth(index).locator('.cw-tape-art');
    await cover.scrollIntoViewIfNeeded();
    const box = await cover.boundingBox();
    const touch = await page.context().newCDPSession(page);
    await touch.send('Input.dispatchTouchEvent', {type:'touchStart', touchPoints:[{x:box.x + box.width / 2, y:box.y + box.height / 2}]});
    await page.getByRole('menuitem', {name:'View media details', exact:true}).waitFor();
    await touch.send('Input.dispatchTouchEvent', {type:'touchEnd', touchPoints:[]});
  };
  const close = async () => {
    await page.touchscreen.tap(195, 40);
    await page.locator('.cw-card-action-menu:popover-open').waitFor({state:'hidden'});
    await page.waitForFunction(() => !history.state?.cwCardActions);
  };
  const align = page.getByRole('menuitem', {name:'Use latest everywhere', exact:true});
  await hold(0);
  assert.equal(await align.count(), playback === 'compact' ? 1 : 0);
  if (playback === 'default') return;
  await close();
  await hold(1);
  assert.equal(await align.count(), 0);
  await close();
  await hold(0);
  await align.click();
  const sent = page.waitForRequest(request => request.method() === 'POST' && request.url().includes('/api/playback_progress/'));
  await page.getByRole('button', {name:'Use latest everywhere', exact:true}).locator('visible=true').last().click();
  const body = (await sent).postData();
  assert.equal(body.includes('trakt-1') && !body.includes('plex-1'), true, body);
});

for (const width of [761, 820, 900]) test(`Hub ${width}: the buttons in the block headers stay on one row`, async t => {
  const {page, open} = await fixture(t, {width});
  await open('/hub');
  await settled(page);
  const heights = await page.locator('.cw-hub-blocks .cw-dash-head-actions').evaluateAll(nodes => nodes.filter(node => node.getClientRects().length).map(node => node.offsetHeight));
  assert.equal(heights.length, 3);
  assert.equal(heights.every(height => height < 50), true, String(heights));
  assert.equal(await overflow(page), false);
});

test('Hub: a premiere in compact Airing soon opens its title and the rows say their day', async t => {
  const now = new Date();
  const today = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-${String(now.getDate()).padStart(2, '0')}`;
  const {page, open} = await fixture(t, {preferences:everyStyle('compact'), premieres:[{...premiere, title:'Arrival show', show_ids:{tmdb:'100'}, air_date:today}]});
  await open('/hub');
  await settled(page);
  assert.match(await page.locator('#profile-airing-days .cw-ov-open').first().getAttribute('aria-label'), /^Arrival show, S01E02 · Next one, Today/);
  await page.locator('#profile-airing-premieres').click();
  await page.getByRole('menuitem').first().click();
  await page.locator('[role="dialog"]').locator('visible=true').first().waitFor();
});

for (const width of [320, 360, 390]) test(`Phone ${width}: the time card in Up Next fits the screen`, async t => {
  const {page, open} = await fixture(t, {width, shows:SHOWS, returning:RETURNING});
  await open('/hub#upnext');
  await page.locator('#profile-upnext-planner .cw-un-planner-actions .cw-btn').first().waitFor();
  assert.equal(await overflow(page), false);
  const outside = await page.locator('#profile-upnext-planner > *').evaluateAll(nodes => nodes.filter(node => node.getBoundingClientRect().right > node.parentElement.getBoundingClientRect().right).length);
  assert.equal(outside, 0);
});

test('Hub: wide Artwork pictures keep the top in view and Default stays centred', async t => {
  const {page, open} = await fixture(t, {preferences:{layout:{desktop:{hub_overview:{style:{watchlist:'artwork'}}}}}});
  await open('/hub');
  await settled(page);
  const place = selector => page.locator(selector).first().evaluate(node => getComputedStyle(node).objectPosition);
  assert.equal(await place(`${HOSTS.watchlist} .cw-ov-art img`), '50% 20%');
  assert.equal(await place(`${HOSTS.continue} .cw-cw-art img`), '50% 50%');
});
