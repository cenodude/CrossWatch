/* tests/hub-discover.browser.mjs */
/* CrossWatch - Hub Discover tab, its row on Overview and its Customize options */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import test, {before, after} from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {mkdir, mkdtemp, readFile, rm, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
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
    if ask['op'] == 'page':
        user = {**ask['user'], 'preferences': prefs}
        out = {'html': {'/profile': ui.get_profile_html, '/hub': ui.get_hub_html}[ask['page']](user=user, language=ask['lang'])}
    print(json.dumps(out), flush=True)
`;

let browser, server, lines, base;
const waiting = [];
const ask = question => new Promise(resolve => {
  waiting.push(resolve);
  server.stdin.write(`${JSON.stringify(question)}\n`);
});

before(async () => {
  base = await mkdtemp(join(tmpdir(), 'cw-discover-'));
  await writeFile(join(base, 'config.json'), JSON.stringify({tmdb:{api_key:'test'}}));
  server = spawn('python', ['-c', SERVER], {stdio:['pipe', 'pipe', 'inherit'], env:{...process.env, PYTHONIOENCODING:'utf-8', CONFIG_BASE:base}});
  lines = createInterface({input:server.stdout});
  lines.on('line', line => { if (line.startsWith('{')) waiting.shift()?.(JSON.parse(line)); });
  browser = await chromium.launch();
  await ask({op:'read', preferences:{}});
});
after(async () => {
  await browser?.close();
  lines?.close();
  const done = server && new Promise(resolve => server.once('exit', resolve));
  server?.stdin.end();
  await done;
  await rm(base, {recursive:true, force:true, maxRetries:5});
});

const soonDay = days => new Date(Date.now() + days * 86400000).toLocaleDateString('sv');
const card = (type, tmdb, more = {}) => ({type, tmdb:String(tmdb), title:`${type === 'movie' ? 'Movie' : 'Show'} ${tmdb}`, year:2026, date:'2026-12-01', overview:'A short story about this title.', score:7.4, votes:400, genres:['Drama', 'Comedy'], backdrop:true, ...more});
const range = (count, draw) => Array.from({length:count}, (_, index) => draw(index));
const PICKS = {
  personal:true, stale:false,
  new:range(20, index => card(index % 2 ? 'show' : 'movie', 100 + index, index === 1 ? {because:{type:'show', tmdb:'300', title:'Severance'}} : {})),
  linked:[{seed:{type:'show', tmdb:'300', title:'Severance'}, items:range(8, index => card('show', 310 + index))}, {seed:{type:'movie', tmdb:'400', title:'Arrival'}, items:range(8, index => card('movie', 410 + index))}],
};
const LISTS = {
  trending:range(24, index => card(index % 2 ? 'show' : 'movie', 500 + index, index === 2 ? {watched:true} : {})),
  popular:range(20, index => card(index % 2 ? 'show' : 'movie', 600 + index)),
  soon:range(16, index => card(index % 2 ? 'show' : 'movie', 700 + index, {date:soonDay(index + 1)})),
};
const assets = new Map();
const tokenOf = item => `${item.type}:${item.tmdb}`;

async function fixture(t, {width = 1440, theme = 'flat-dark', preferences = {}, picks = PICKS, lists = LISTS, user = {}, lang = 'en'} = {}) {
  const context = await browser.newContext({viewport:{width, height:900}, hasTouch:width <= 760, isMobile:width <= 760, reducedMotion:'reduce'});
  t.after(() => context.close());
  const page = await context.newPage();
  page.setDefaultTimeout(8000);
  await page.addInitScript(({theme}) => {
    localStorage.setItem('cw.ui.theme', theme);
    localStorage.setItem('cw.gestures.seen.v1', '1');
  }, {theme});
  const state = {preferences, requests:[], posts:[], hidden:[], failHide:false, failLists:false, failPicks:false, picks, lists};
  const account = {is_admin:true, username:'admin', display_name:'Admin', permissions:{write:true}, other_sessions:[], ...user};
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const left = items => items.filter(item => !state.hidden.some(one => tokenOf(one) === tokenOf(item)));
  await context.route('https://discover.test/**', async route => {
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
      if (url.searchParams.get('kind') === 'logo') return route.fulfill({status:404, body:''});
      const hue = (Number(path.split('/').pop()) || 1) * 47 % 360;
      return route.fulfill({contentType:'image/svg+xml', body:`<svg xmlns="http://www.w3.org/2000/svg" width="342" height="513"><rect width="342" height="513" fill="hsl(${hue} 45% 38%)"/></svg>`});
    }
    if (path === '/api/profile') {
      const change = request.method() === 'POST' ? request.postDataJSON().preferences?.layout : null;
      const saved = await ask(change ? {op:'save', preferences:state.preferences, layout:change} : {op:'read', preferences:state.preferences});
      state.preferences = saved.preferences;
      return route.fulfill({json:{ok:true, user:{...account, preferences:saved.preferences}, layout:saved.layout}});
    }
    if (path.startsWith('/api/')) {
      state.requests.push(`${path}${url.search}`);
      let json = {ok:true, items:[], notifications:[], airing:[], next:[], results:[], seasons:{}, metadata_available:true};
      if (path === '/api/app-auth/status') json = {authenticated:true, configured:true, user:account};
      if (path === '/api/config/meta' || path === '/api/config') json = {exists:true, auth_configured:true, tmdb_configured:true, ui:{}, pairs:[]};
      if (path === '/api/state/wall') json = {ok:true, items:range(3, index => ({...card('movie', 800 + index), key:`movie:${index}`, ids:{tmdb:String(800 + index)}})), total:3};
      if (path === '/api/profile/discover') {
        if (state.failLists) return route.fulfill({status:500, json:{ok:false, error:'broken'}});
        json = {ok:true, available:true, ...Object.fromEntries(Object.entries(state.lists).map(([key, items]) => [key, left(items)])), hidden:state.hidden.length};
      }
      if (path === '/api/profile/discover/picks') {
        if (state.failPicks) return route.fulfill({status:500, json:{ok:false, error:'broken'}});
        json = {ok:true, available:true, ...state.picks, new:left(state.picks.new), linked:state.picks.linked.map(group => ({...group, items:left(group.items)}))};
      }
      if (path === '/api/profile/discover/hidden') {
        if (request.method() === 'POST') {
          const body = request.postDataJSON();
          state.posts.push(body);
          if (state.failHide) return route.fulfill({status:500, json:{ok:false, error:'broken'}});
          state.hidden = state.hidden.filter(one => tokenOf(one) !== tokenOf(body));
          if (body.hidden) state.hidden.unshift(body);
        } else json = {ok:true, items:state.hidden};
      }
      return route.fulfill({json});
    }
    if (!['/hub', '/profile'].includes(path)) return route.fulfill({status:404, body:''});
    const {html} = await ask({op:'page', page:path, user:account, preferences:state.preferences, lang});
    return route.fulfill({contentType:'text/html', body:html});
  });
  const open = async path => {
    await page.goto(`https://discover.test${path}`);
    await page.evaluate(() => document.fonts.ready);
  };
  const asked = path => state.requests.filter(item => item.split('?')[0] === path).length;
  const rows = () => page.locator('[data-disc-row]').evaluateAll(nodes => nodes.map(node => `${node.dataset.discRow}:${node.dataset.style}`));
  const settle = async (read, count) => { for (let tries = 0; read() !== count && tries < 200; tries += 1) await page.waitForTimeout(20); assert.equal(read(), count); };
  return {page, state, open, asked, rows, settle};
}

const shot = async (page, name) => {
  if (!process.env.CW_DISCOVER_SCREENSHOTS) return;
  await mkdir(process.env.CW_DISCOVER_SCREENSHOTS, {recursive:true});
  await page.screenshot({path:`${process.env.CW_DISCOVER_SCREENSHOTS}/${name}.png`, fullPage:true});
};
const overflow = page => page.evaluate(width => document.documentElement.scrollWidth > width + 1, page.viewportSize().width);
const row = (page, key) => page.locator(`[data-disc-row="${key}"]`);
const show = async (page, key) => { await row(page, key).scrollIntoViewIfNeeded(); await row(page, key).locator('article, .cw-disc-scene').first().waitFor(); };
const stageTitle = page => page.locator('.cw-disc-stage-copy h2 strong').textContent();
const ART = ['spotlight:artwork', 'new:artwork', 'linked:artwork', 'trending:artwork', 'popular:artwork', 'soon:artwork'];

for (const theme of ['original', 'flat-dark', 'flat-light']) for (const width of [320, 390, 900, 1440]) {
  test(`${theme} ${width}: Discover fits the screen with every row`, async t => {
    const {page, open, rows, asked} = await fixture(t, {theme, width});
    await open('/hub#discover');
    await page.locator('[data-disc-stage]').waitFor();
    assert.deepEqual(await rows(), ART);
    for (const key of ['new', 'linked', 'trending', 'popular', 'soon']) await show(page, key);
    assert.equal(await overflow(page), false);
    assert.equal(asked('/api/profile/discover'), 1);
    assert.equal(asked('/api/profile/discover/picks'), 1);
    assert.equal(await page.locator('.cw-disc-panel.is-on').count(), width <= 760 ? 0 : 1);
    await shot(page, `${theme}-${width}`);
  });
}

test('The Overview row only asks for the suggestions and opens the tab', async t => {
  const {page, open, asked} = await fixture(t);
  await open('/hub');
  await page.locator('#profile-discover-row article').first().waitFor();
  assert.equal(await page.locator('#profile-discover-row article').count(), 5);
  assert.equal(await page.locator('[data-disc-heading]').textContent(), 'New for you');
  assert.equal(asked('/api/profile/discover'), 0);
  assert.equal(asked('/api/metadata/trending'), 0);
  await page.locator('.cw-hub-discover').getByRole('link', {name:'Discover'}).click();
  await page.locator('[data-disc-stage]').waitFor();
  assert.equal(asked('/api/profile/discover'), 1);
});

test('A layout someone made before gets no new row and asks for nothing until it is turned on', async t => {
  const {page, open, asked} = await fixture(t, {preferences:{layout:{desktop:{hub_overview:{hidden:['ratings']}}}}});
  await open('/hub');
  await page.waitForTimeout(700);
  assert.equal(await page.locator('.cw-hub-discover').isVisible(), false);
  assert.equal(asked('/api/profile/discover/picks'), 0);
  await page.evaluate(() => CW.UILayout.save({desktop:{hub_overview:{hidden:['ratings']}}}));
  await page.locator('#profile-discover-row article').first().waitFor();
});

test('Without a history the same rows show new releases', async t => {
  const {page, open, rows} = await fixture(t, {picks:{...PICKS, personal:false, linked:[]}});
  await open('/hub#discover');
  await page.locator('[data-disc-stage]').waitFor();
  assert.deepEqual(await rows(), ART.filter(item => !item.startsWith('linked')));
  assert.equal(await row(page, 'new').locator('h2').textContent(), 'New releases');
  await page.evaluate(() => { location.hash = 'overview'; });
  await page.waitForFunction(() => document.querySelector('[data-disc-heading]').textContent === 'New releases');
});

test('Not interested removes a title everywhere, Undo brings it back', async t => {
  const {page, open, state, settle} = await fixture(t);
  await open('/hub#discover');
  await page.locator('[data-disc-hide]').click();
  await page.waitForFunction(() => document.querySelector('.cw-disc-stage-copy h2 strong').textContent === 'Show 101');
  assert.equal(await page.locator('[data-disc="movie:100"]').count(), 0);
  assert.match(await page.locator('[data-disc-hidden]').textContent(), /Not interested · 1/);
  await page.locator('#profile-toast [data-toast-action]').click();
  await page.waitForFunction(() => document.querySelector('.cw-disc-stage-copy h2 strong').textContent === 'Movie 100');
  await settle(() => state.posts.length, 2);
  assert.deepEqual(state.posts.map(post => [post.type, post.tmdb, post.hidden]), [['movie', '100', true], ['movie', '100', false]]);
  assert.equal(await page.locator('[data-disc-hidden]').isVisible(), false);
});

test('A hidden title can be put back later', async t => {
  const {page, open, state, settle} = await fixture(t);
  await open('/hub#discover');
  await show(page, 'popular');
  const target = row(page, 'popular').locator('article').first();
  await target.hover();
  await target.locator('[data-disc-menu]').click();
  await page.getByRole('menuitem', {name:'Not interested'}).click();
  await page.waitForFunction(() => !document.querySelector('[data-disc="movie:600"]'));
  await settle(() => state.posts.length, 1);
  await page.reload();
  await show(page, 'popular');
  assert.equal(await page.locator('[data-disc="movie:600"]').count(), 0);
  await page.locator('[data-disc-hidden]').click();
  await page.locator('[data-disc-back="movie:600"]').click();
  await page.locator('.cw-disc-dialog .cw-page-empty').waitFor();
  await page.locator('.cw-disc-dialog .cw-tool-close').click();
  await page.locator('[data-disc="movie:600"]').first().waitFor({state:'attached'});
  assert.deepEqual(state.hidden, []);
});

test('A failed save brings the title back and says so', async t => {
  const {page, open, state} = await fixture(t);
  state.failHide = true;
  await open('/hub#discover');
  await page.locator('[data-disc-hide]').click();
  await page.waitForFunction(() => document.querySelector('#profile-toast')?.textContent.includes('broken'));
  assert.equal(await stageTitle(page), 'Movie 100');
});

test('Filter, highlights, favorites and arrows change what is shown', async t => {
  const {page, open} = await fixture(t);
  await open('/hub#discover');
  await page.locator('[data-disc-pick="2"]').click();
  await page.waitForFunction(() => document.querySelector('.cw-disc-stage-copy h2 strong').textContent === 'Movie 102');
  await page.locator('[data-disc-type="show"]').click();
  assert.equal(await stageTitle(page), 'Show 101');
  assert.match(await page.locator('.cw-disc-stage-why').textContent(), /Because you watched Severance/);
  await show(page, 'popular');
  assert.equal(await page.locator('#profile-discover-rows [data-disc^="movie:"]').count(), 0);
  await page.locator('[data-disc-type="all"]').click();
  await show(page, 'linked');
  await page.locator('[data-disc-seed="1"]').click();
  assert.equal(await row(page, 'linked').locator('article').first().getAttribute('data-disc'), 'movie:410');
  assert.equal(await page.evaluate(() => document.activeElement.dataset.discSeed), '1');
  await show(page, 'soon');
  const first = () => row(page, 'soon').locator('article').first().getAttribute('data-disc');
  assert.equal(await first(), 'movie:700');
  await row(page, 'soon').locator('[data-disc-step="1"]').click();
  assert.notEqual(await first(), 'movie:700');
  await row(page, 'soon').locator('article').nth(2).hover();
  await page.waitForFunction(() => document.querySelectorAll('.cw-disc-panel')[2].classList.contains('is-on'));
  await show(page, 'trending');
  assert.match(await row(page, 'trending').locator('article').nth(2).getByRole('button').first().getAttribute('aria-label'), /Movie 502.*3.*Watched/);
  const lane = row(page, 'trending').locator('[data-disc-lane]');
  await row(page, 'trending').locator('[data-disc-step="1"]').click();
  await page.waitForFunction(node => node.scrollLeft > 100, await lane.elementHandle());
});

test('The other rows stay when one source does not answer, and an empty tab says so', async t => {
  const {page, open, state, rows} = await fixture(t);
  state.failPicks = true;
  await open('/hub#discover');
  await page.locator('[data-disc-stage]').waitFor();
  assert.deepEqual(await rows(), ['spotlight:artwork', 'trending:artwork', 'popular:artwork', 'soon:artwork']);
  state.failLists = true;
  await page.reload();
  await page.locator('[data-disc-none]:not([hidden])').waitFor();
  assert.deepEqual(await rows(), []);
  Object.assign(state, {failPicks:false, failLists:false, picks:{personal:false, new:[], linked:[]}, lists:{trending:[], popular:[], soon:[]}});
  await page.reload();
  await page.locator('[data-disc-none]:not([hidden])').waitFor();
  assert.match(await page.locator('[data-disc-none]').textContent(), /TMDB is not answering right now/);
});

test('A favorite that is also trending keeps its own details in the menu', async t => {
  const {page, open, state, settle} = await fixture(t, {lists:{...LISTS, trending:[card('show', 300, {title:'Severance'}), ...LISTS.trending]}});
  await open('/hub#discover');
  await show(page, 'trending');
  await row(page, 'trending').locator('article').first().hover();
  await row(page, 'trending').locator('[data-disc-menu]').first().click();
  await page.getByRole('menuitem', {name:/Not interested/}).click();
  await settle(() => state.posts.length, 1);
  assert.deepEqual(state.posts[0], {type:'show', tmdb:'300', title:'Severance', year:2026, hidden:true});
});

test('Saved order, hidden rows and styles are followed on desktop and phone', async t => {
  const preferences = {layout:{desktop:{hub_discover:{order:['trending', 'spotlight'], hidden:['popular', 'linked'], style:{trending:'compact', new:'default'}}}, phone:{phone_look:{discover:'compact'}}}};
  const {page, open, rows} = await fixture(t, {preferences});
  await open('/hub#discover');
  await page.locator('.cw-disc-list article').first().waitFor();
  assert.deepEqual((await rows()).slice().sort(), ['new:default', 'soon:artwork', 'spotlight:artwork', 'trending:compact']);
  assert.equal((await rows())[0], 'trending:compact');
  const phone = await fixture(t, {preferences, width:390});
  await phone.open('/hub#discover');
  await phone.page.locator('[data-disc-stage]').waitFor();
  assert.deepEqual(await phone.rows(), ART.map((item, index) => index ? item.replace('artwork', 'compact') : item));
  await show(phone.page, 'new');
  assert.equal(await overflow(phone.page), false);
});

test('Phone: swiping the large picture shows the next title and stays on the page', async t => {
  const {page, open} = await fixture(t, {width:390});
  await open('/hub#discover');
  const box = await page.locator('[data-disc-stage]').boundingBox();
  const cdp = await page.context().newCDPSession(page);
  const touch = (type, x) => cdp.send('Input.dispatchTouchEvent', {type, touchPoints:x ? [{x, y:box.y + 120}] : []});
  await touch('touchStart', 320);
  for (let x = 290; x >= 80; x -= 30) await touch('touchMove', x);
  await touch('touchEnd');
  await page.waitForFunction(() => document.querySelector('.cw-disc-stage-copy h2 strong').textContent === 'Show 101');
  assert.equal(new URL(page.url()).pathname, '/hub');
});

async function finger(page) {
  const cdp = await page.context().newCDPSession(page);
  const touch = (type, x, y) => cdp.send('Input.dispatchTouchEvent', {type, touchPoints:type === 'touchEnd' ? [] : [{x, y}]});
  const drag = async (from, to) => {
    await touch('touchStart', ...from);
    for (let step = 1; step <= 8; step += 1) await touch('touchMove', from[0] + (to[0] - from[0]) * step / 8, from[1] + (to[1] - from[1]) * step / 8);
    await touch('touchEnd');
  };
  return {touch, drag};
}

test('Phone: pulling down on the large picture reads Discover again', async t => {
  const {page, open, asked, settle} = await fixture(t, {width:390});
  await open('/hub#discover');
  const box = await page.locator('[data-disc-stage]').boundingBox();
  await page.waitForLoadState('networkidle');
  const before = asked('/api/profile/discover');
  const {drag} = await finger(page);
  await drag([180, box.y + 70], [184, box.y + 190]);
  await settle(() => asked('/api/profile/discover'), before + 1);
  assert.equal(await stageTitle(page), 'Movie 100');
});

test('Phone: press and hold opens the menu of a title in every style', async t => {
  for (const discover of ['artwork', 'default', 'compact']) {
    const {page, open} = await fixture(t, {width:390, preferences:{layout:{phone:{phone_look:{discover}}}}});
    await open('/hub#discover');
    const {touch} = await finger(page);
    for (const key of ['new', 'linked', 'trending', 'popular', 'soon']) {
      await show(page, key);
      const card = row(page, key).locator('article').first();
      const art = card.locator('.cw-ov-art,.cw-cw-art').first();
      let box = await art.boundingBox();
      for (let tries = 0, calm = 0; calm < 2 && tries < 30; tries += 1) {
        await card.evaluate(node => node.scrollIntoView({block:'center', behavior:'instant'}));
        await page.waitForTimeout(100);
        const next = await art.boundingBox();
        calm = next.y === box.y && next.y > 60 && next.y < 700 ? calm + 1 : 0;
        box = next;
      }
      await touch('touchStart', box.x + box.width / 2, box.y + box.height / 2);
      const menu = page.locator('.cw-card-action-menu.is-sheet');
      await menu.waitFor();
      await touch('touchEnd');
      assert.match(await menu.textContent(), /Not interested/, `${discover} ${key}`);
      await page.touchscreen.tap(195, 90);
      await menu.waitFor({state:'detached'});
    }
  }
});

test('Phone: a swipe beside the picture and the rows goes to the next page, a swipe on a row does not', async t => {
  const {page, open} = await fixture(t, {width:390});
  await open('/hub#discover');
  await show(page, 'popular');
  await row(page, 'popular').evaluate(node => node.scrollIntoView({block:'center', behavior:'instant'}));
  await page.waitForTimeout(150);
  const {drag} = await finger(page);
  const lane = await row(page, 'popular').locator('[data-disc-lane]').boundingBox();
  await drag([320, lane.y + 80], [80, lane.y + 80]);
  await page.waitForTimeout(400);
  assert.equal(new URL(page.url()).pathname, '/hub');
  assert.ok(await row(page, 'popular').locator('[data-disc-lane]').evaluate(node => node.scrollLeft) > 50);
  const head = await row(page, 'popular').locator('h2').boundingBox();
  await drag([320, head.y + 8], [80, head.y + 8]);
  await page.waitForURL(url => url.pathname !== '/hub');
});

test('Customize: rows, styles and the preview of the Discover tab', async t => {
  const {page, open, state, settle} = await fixture(t);
  await open('/profile#customize-discover');
  const rowsOf = surface => page.locator(`[data-cust-list="${surface}"] > [data-key]`).evaluateAll(nodes => nodes.map(node => node.dataset.key));
  await page.locator('[data-cust-list="hub_discover"] > [data-key]').first().waitFor();
  assert.deepEqual(await rowsOf('hub_discover'), ['spotlight', 'new', 'linked', 'trending', 'popular', 'soon']);
  assert.equal(await page.locator('[data-cust-style="artwork"]').getAttribute('aria-pressed'), 'true');
  const looks = () => page.locator('.cw-cust-pv-art').evaluateAll(nodes => nodes.map(node => node.dataset.style));
  assert.deepEqual(await looks(), Array(6).fill('artwork'));
  await page.locator('[data-cust-style="compact"]').click();
  assert.deepEqual(await looks(), ['artwork', ...Array(5).fill('compact')]);
  const saved = () => state.preferences.layout?.desktop || {};
  await settle(() => Object.keys(saved().hub_discover?.style || {}).length, 5);
  await page.locator('[data-cust-list="hub_discover"] > [data-key="popular"] .cw-set-toggle').click();
  await settle(() => saved().hub_discover.hidden?.length, 1);
  await page.locator('[data-cust-open="overview"]').click();
  assert.equal(await page.locator('[data-cust-style="default"]').getAttribute('aria-pressed'), 'true');
  await page.locator('[data-cust-style="compact"]').click();
  await settle(() => saved().hub_overview?.style?.discover, 'compact');
  await page.locator('[data-cust-style="default"]').click();
  await settle(() => Object.keys(saved().hub_overview?.style || {}).length, 0);
  assert.equal(await page.locator('.cw-cust-pv-art[data-art="discover"]').getAttribute('data-style'), 'artwork');
  await page.locator('[data-cust-reset]').click();
  await settle(() => Object.keys(saved().hub_discover || {}).length, 0);
});

test('Customize: the phone has its own look for Discover', async t => {
  const {page, open, state, settle} = await fixture(t);
  await open('/profile#customize');
  await page.locator('[data-cust-device="phone"]').click();
  await page.locator('[data-cust-look-discover="compact"]').click();
  await settle(() => state.preferences.layout?.phone?.phone_look?.discover, 'compact');
  assert.equal(await page.locator('.cw-cust-pv-tabs .is-on').getAttribute('data-pv'), 'discover');
  assert.equal(await page.locator('.cw-cust-pv-art').nth(1).getAttribute('data-style'), 'compact');
  await page.locator('[data-cust-reset]').click();
  await page.waitForFunction(() => document.querySelector('[data-cust-look-discover="artwork"]').getAttribute('aria-pressed') === 'true');
});
