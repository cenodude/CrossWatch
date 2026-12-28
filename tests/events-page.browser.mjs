/* tests/events-page.browser.mjs */
/* CrossWatch - Events deep links and filter reset browser tests */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile, mkdir} from 'node:fs/promises';
import {chromium} from 'playwright';

for (const theme of ['original', 'flat-dark', 'flat-light']) test(`earlier activity badges stay below the summary: ${theme}`, async t => {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport: {width: 1200, height: 900}});
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  await page.route('http://earlier.test/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      const ext = url.pathname.split('.').at(-1);
      return route.fulfill({body: await readFile(new URL('..' + url.pathname, import.meta.url)), contentType: {css: 'text/css', svg: 'image/svg+xml', woff2: 'font/woff2'}[ext] || 'text/javascript'});
    }
    return route.fulfill({contentType: 'text/html', body: `<!doctype html><html${theme === 'original' ? '' : ` data-cw-theme="${theme}"`}><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><link rel="stylesheet" href="/assets/themes/tokens.css"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>@font-face{font-family:Material Symbols Rounded;src:url('/assets/fonts/material-symbols-rounded-full-v355.woff2')}body{margin:16px;background:var(--cw-theme-bg,#080a0d);font-family:Arial,sans-serif}*{box-sizing:border-box}.material-symbols-rounded{font-family:Material Symbols Rounded;font-weight:normal;font-style:normal;font-size:20px;line-height:1;display:inline-block;white-space:nowrap;font-feature-settings:'liga'}</style></head><body><main id="page-events" class="ev-app cw-page-events"><div id="ev-detail" style="width:720px;max-width:100%"></div></main></body></html>`});
  });
  await page.goto('http://earlier.test');
  await page.evaluate(async () => {
    window.CW = {};
    await import('/assets/helpers/provider-meta.js');
    window.openedTitles = [];
    const {renderTitleDetail} = await import('/assets/js/events/titles.js');
    const destinations = ['CROSSWATCH', 'MDBLIST', 'SIMKL', 'TRAKT'].map(provider => ({provider, instance: 'default', feature: 'ratings', state: ['SIMKL', 'MDBLIST'].includes(provider) ? 'skip' : 'ok', reason: ['SIMKL', 'MDBLIST'].includes(provider) ? 'episode ratings unsupported' : ''}));
    renderTitleDetail(document.querySelector('#ev-detail'), {id: 1, title: 'The Institute', media_type: 'episode', season: 2, episode: 2, domain: 'sync', kinds: ['ratings:add'], rating: 6, last_event_at: 1795388400,
      session_list: [{started_at: 1795130000, last_at: 1795130300, progress: 1}],
      related: [{id: 2, domain: 'scrobble', kinds: ['scrobble:rating'], rating: 6, last_event_at: 1795130000, destinations}, {id: 3, domain: 'scrobble', kinds: ['scrobble:watch'], progress: 1, last_event_at: 1795130000, destinations: destinations.filter(d => d.state === 'ok')}]},
      {tab: 'earlier', tmdbOn: false, openTitle: id => window.openedTitles.push(id)});
  });
  await page.evaluate(() => document.fonts.ready);
  for (const [viewport, width] of [[1200, 720], [1200, 420], [390, 358], [320, 288]]) {
    await page.setViewportSize({width: viewport, height: 900});
    await page.locator('#ev-detail').evaluate((el, width) => { el.style.width = `${width}px`; }, width);
    const measurements = await page.locator('[data-pane="earlier"] .ev-erow').evaluateAll(rows => rows.map(row => {
      const main = row.querySelector('.ev-erow-main').getBoundingClientRect(), time = row.querySelector('time').getBoundingClientRect(), dests = row.querySelector('.ev-tdests').getBoundingClientRect(), bounds = row.getBoundingClientRect();
      return {separate: dests.top >= Math.max(main.bottom, time.bottom), textFits: main.right <= time.left, contained: [...row.querySelectorAll('.ev-tdests > *')].every(chip => { const box = chip.getBoundingClientRect(); return box.left >= bounds.left && box.right <= bounds.right; })};
    }));
    assert.ok(measurements.every(row => row.separate && row.textFits && row.contained), JSON.stringify({viewport, width, measurements}));
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    if (process.env.CW_EVENTS_SCREENSHOTS && [720, 288].includes(width)) {
      await mkdir(process.env.CW_EVENTS_SCREENSHOTS, {recursive: true});
      await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/earlier-${theme}-${width}.png`, fullPage: true});
    }
  }
  await page.locator('[data-pane="earlier"] [data-tid="2"]').click();
  assert.deepEqual(await page.evaluate(() => window.openedTitles), ['2']);
  await page.locator('[data-tab="sessions"]').click();
  assert.match(await page.locator('[data-pane="sessions"]').innerText(), /Stopped at 1%/);
  assert.deepEqual(errors, []);
});

for (const theme of ['original', 'flat-dark', 'flat-light']) test(`run pair selection follows headings and detail controls: ${theme}`, async t => {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport: {width: 1440, height: 960}});
  page.setDefaultTimeout(10000);
  const errors = [], queries = [];
  page.on('pageerror', error => errors.push(error.message));
  const now = Math.floor(Date.now() / 1000), day = Math.floor(now / 86400);
  const pair = (dst, added = 0) => ({src_provider: 'PLEX', src_instance: 'default', dst_provider: dst, dst_instance: 'default', feature: 'watchlist', added});
  const run = {run_id: 'shared-run', started_at: now - 30, duration: 4, status: 'ok', changes: 6, errors: 0,
    pair_rows: [pair('CROSSWATCH', 4), pair('TRAKT', 2)], plans: [pair('CROSSWATCH'), pair('TRAKT'), pair('SIMKL')]};
  await page.route('http://pairs.test/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) return route.fulfill({body: await readFile(new URL('..' + url.pathname, import.meta.url)), contentType: url.pathname.endsWith('.css') ? 'text/css' : 'text/javascript'});
    let json = {ok: true, items: [], pairs: []};
    if (url.pathname === '/api/events/calendar') json = {days: [{d: day, runs: 1, changes: 6}], totals: {runs: 1, changes: 6}};
    if (url.pathname === '/api/events/calendar/day') json = {runs: [run]};
    if (url.pathname === '/api/events/titles') {
      const params = Object.fromEntries(url.searchParams);
      queries.push(params);
      const dest = params.pair?.includes('TRAKT') ? 'TRAKT' : 'CROSSWATCH';
      json = {ok: true, total: 1, items: [{id: dest, title: `${dest} title`, domain: 'sync', run_id: run.run_id, source_provider: 'PLEX', source_instance: 'default', kinds: ['watchlist:add'], destinations: [{provider: dest, instance: 'default', state: 'ok'}]}]};
    }
    if (url.pathname.startsWith('/api/')) return route.fulfill({json});
    return route.fulfill({contentType: 'text/html', body: `<!doctype html><html data-tab="events"${theme === 'original' ? '' : ` data-cw-theme="${theme}"`}><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><link rel="stylesheet" href="/assets/themes/tokens.css"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>body{margin:16px;background:var(--cw-theme-bg,#080a0d);font-family:Arial,sans-serif}*{box-sizing:border-box}.material-symbols-rounded{font-size:0!important}</style></head><body><main id="page-events"></main></body></html>`});
  });
  await page.goto('http://pairs.test');
  await page.evaluate(async () => {
    window.CW = {AuthState: {read: () => ({isAdmin: true})}};
    const view = (await import('/assets/js/events/index.js')).default;
    await view.mount(document.querySelector('#page-events'), {domain: 'sync', mode: 'runs'});
  });
  const trakt = 'PLEX|default>TRAKT|default', simkl = 'PLEX|default>SIMKL|default', crosswatch = 'CROSSWATCH|default>PLEX|default';
  await page.locator(`.ev-rghead[data-pair="${trakt}"]`).click();
  await page.waitForFunction(() => document.querySelector('#ev-run-list').textContent.includes('TRAKT title'));
  assert.match(await page.locator('#ev-detail .ev-outcome').innerText(), /2 added to watchlist/);
  assert.equal(await page.locator('.ev-rchild.sel').count(), 1);
  assert.equal(await page.locator('.ev-rchild.sel').getAttribute('data-pair'), trakt);
  assert.equal(queries.at(-1).pair, trakt);
  await page.locator(`[data-run-pair="${simkl}"]`).click();
  assert.match(await page.locator('#ev-detail .ev-dtitle').innerText(), /SIMKL/);
  assert.match(await page.locator('#ev-detail .ev-outcome').innerText(), /No changes/);
  assert.equal(await page.locator('#ev-run-list .ev-rtitle').count(), 0);
  assert.equal(await page.locator('.ev-rchild.sel').getAttribute('data-pair'), simkl);
  await page.locator(`.ev-rquiet[data-group="${simkl}"]`).click();
  assert.equal(await page.locator(`.ev-rquiet[data-group="${simkl}"]`).getAttribute('aria-expanded'), 'false');
  await page.locator(`.ev-rghead[data-pair="${crosswatch}"]`).focus();
  await page.keyboard.press('Enter');
  await page.waitForFunction(() => document.querySelector('#ev-run-list').textContent.includes('CROSSWATCH title'));
  await page.locator('[data-run-pair=""]').click();
  assert.match(await page.locator('#ev-detail .ev-outcome').innerText(), /6 changes/);
  await page.locator(`[data-run-pair="${trakt}"]`).click();
  for (const width of [1440, 390, 320]) {
    await page.setViewportSize({width, height: 960});
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), `${theme} ${width}px`);
    if (process.env.CW_EVENTS_SCREENSHOTS && width !== 320) {
      await mkdir(process.env.CW_EVENTS_SCREENSHOTS, {recursive: true});
      await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/pairs-${theme}-${width}.png`, fullPage: true});
    }
  }
  assert.deepEqual(errors, []);
});

for (const scenario of ['clear_review_filter', 'clear_profile_filter', 'stale_overview', 'merged_playback']) {
  test(`activity regression: ${scenario}`, async t => {
    const browser = await chromium.launch({headless: true});
    t.after(() => browser.close());
    const page = await browser.newPage();
    page.setDefaultTimeout(10000);
    const queries = [], errors = [];
    page.on('pageerror', error => errors.push(error.message));
    const base = {id: 100, domain: 'scrobble', feature: 'scrobble', status: 'running', severity: 'info', title: 'Example', event_count: 1, first_event_at: 100, last_event_at: 100, source_provider: 'PLEX', source_instance: 'default', destination_provider: 'TRAKT', destination_instance: 'default'};
    const second = {...base, id: 101, destination_provider: 'CROSSWATCH', last_event_at: 200, status: 'completed', severity: 'success'};
    await page.route('http://regression.test/**', async route => {
      const url = new URL(route.request().url());
      if (url.pathname.startsWith('/assets/')) return route.fulfill({body: await readFile(new URL('..' + url.pathname, import.meta.url)), contentType: url.pathname.endsWith('.css') ? 'text/css' : 'text/javascript'});
      let json = {ok: true, items: [], pairs: []};
      if (url.pathname === '/api/user-profiles') json = {items: [{id: 'P01', label: 'Family'}]};
      if (url.pathname === '/api/events/groups') {
        queries.push(Object.fromEntries(url.searchParams));
        const empty = scenario === 'clear_review_filter' && url.searchParams.get('visibility') === 'acknowledged' || scenario === 'clear_profile_filter' && url.searchParams.get('user_profile') === 'P01';
        const items = empty ? [] : [scenario === 'merged_playback' ? {...second, id: 100, destinations: [base, second]} : base];
        json = {items, total: items.length};
      }
      if (/\/api\/events\/groups\/10[01]$/.test(url.pathname)) {
        const isSecond = url.pathname.endsWith('/101');
        const group = {...(isSecond ? second : base), status: 'completed', severity: 'success', last_event_at: 200};
        const detail = scenario === 'merged_playback' ? {progress: isSecond ? 100 : 30, playback: [[isSecond ? 110 : 100, 'start', 0], [isSecond ? 200 : 150, 'stop', isSecond ? 100 : 30]]} : {progress: 100};
        json = {ok: true, group, events: [{...group, id: isSecond ? 2 : 1, group_id: group.id, event_type: 'scrobble_playback', created_at: isSecond ? 110 : 100, detail}]};
      }
      if (url.pathname.startsWith('/api/')) return route.fulfill({json});
      return route.fulfill({contentType: 'text/html', body: '<!doctype html><html data-tab="events"><head><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"></head><body><main id="page-events"></main></body></html>'});
    });
    await page.goto('http://regression.test');
    await page.evaluate(async scenario => {
      window.CW = {AuthState: {read: () => ({isAdmin: true})}, OverviewProfile: scenario === 'clear_profile_filter' ? {id: 'P01', label: 'Family'} : null};
      const view = (await import('/assets/js/events/index.js')).default;
      await view.mount(document.querySelector('#page-events'), {domain: 'scrobble', mode: 'grouped', visibility: scenario === 'clear_review_filter' ? 'acknowledged' : 'all'});
    }, scenario);
    if (scenario.startsWith('clear_')) {
      await page.locator('#ev-empty-reset').click();
      await page.waitForFunction(() => document.querySelector('#ev-count').textContent === '1 activity');
      assert.equal(queries.at(-1).visibility, 'all');
      assert.equal(queries.at(-1).user_profile, 'all');
    } else {
      await page.locator('#ev-detail .ev-kv').first().waitFor();
      assert.match(await page.locator('[data-pane="details"]').innerText(), /Status\s*Watched/);
      assert.match(await page.locator('[data-pane="details"]').innerText(), /Progress\s*100%/);
      const raw = JSON.parse(await page.locator('[data-pane="raw"] pre').textContent());
      assert.equal(raw.group.last_event_at, 200);
      if (scenario === 'merged_playback') {
        await page.locator('#ev-detail .ev-tab[data-tab="timeline"]').click();
        assert.equal(await page.locator('[data-pane="timeline"] .ev-tl').count(), 4);
        assert.match(await page.locator('[data-pane="timeline"] .ev-tl').first().innerText(), /100%.*CROSSWATCH/s);
        assert.match(await page.locator('[data-pane="timeline"]').innerText(), /TRAKT/);
      }
    }
    assert.deepEqual(errors, []);
  });
}

test('activity links show their sync thread and cloud filters reset to all types',async t=>{
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width:1440,height:960}});
  const queries=[],errors=[];
  page.on('pageerror',error=>errors.push(error.message));
  const group={id:42,domain:'sync',operation:'run',status:'completed',summary:'Sync run completed successfully, PLEX → TRAKT (Watchlist)',event_count:15,first_event_at:1794568000,last_event_at:1794568010};
  const cloud={id:43,domain:'sync',operation:'read',status:'completed',summary:'Plex cloud history read',event_count:1,first_event_at:1794568000,last_event_at:1794568010};
  await page.route('http://events.test/**',async route=>{
    const url=new URL(route.request().url());
    if(url.pathname.startsWith('/assets/')) return route.fulfill({body:await readFile(new URL('..'+url.pathname,import.meta.url)),contentType:url.pathname.endsWith('.css')?'text/css':'text/javascript'});
    if(url.pathname.startsWith('/api/')) {
      queries.push(Object.fromEntries(url.searchParams));
      let json={ok:true,items:[],pairs:[]};
      if(url.pathname==='/api/events/tree') {
        const rows=url.searchParams.has('since')||url.searchParams.get('q')?[]:url.searchParams.get('event_type')==='cloud_history_read'?[cloud]:[group,cloud];
        json={items:rows,total:rows.length};
      }
      if(url.pathname==='/api/events/groups/42') json={group,context:{},events:[{id:1,event_type:'sync_run_finished',created_at:1794568010,run_id:'run-one'}]};
      return route.fulfill({json});
    }
    return route.fulfill({contentType:'text/html',body:'<!doctype html><html data-tab="events"><head><meta charset="utf-8"><link rel="stylesheet" href="/assets/themes/tokens.css"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>body{margin:20px;background:#080a0d;font-family:Arial,sans-serif}*{box-sizing:border-box}.material-symbols-rounded{font-size:0!important}</style></head><body><main id="page-events"></main></body></html>'});
  });
  await page.goto('http://events.test/#events?groupId=42');
  await page.evaluate(async()=>{
    localStorage.setItem('cw.events.range','24h');
    localStorage.setItem('cw.events.visibility','open');
    window.CW={AuthState:{read:()=>({isAdmin:true})}};
    window.eventsView=(await import('/assets/js/events/index.js')).default;
    await window.eventsView.mount(document.querySelector('#page-events'),{groupId:'42',domain:'sync',returnTo:'/profile'});
  });
  assert.ok(queries.some(q=>q.domain==='sync'&&q.visibility==='all'&&!q.since&&!q.event_type));
  assert.equal(await page.locator('#ev-list .ev-row[data-id="42"].sel').count(),1);
  assert.match(await page.locator('#ev-detail .ev-dtitle').innerText(),/Sync run completed successfully/);
  assert.doesNotMatch(await page.locator('#ev-detail .ev-dtitle').innerText(), /PLEX/);
  assert.match(await page.locator('#ev-detail .ev-outcome').innerText(), /PLEX.*TRAKT/);
  assert.doesNotMatch(await page.locator('[data-pane="details"]').innerText(), /Current context|Unknown|Item\s*–/);
  assert.match(await page.locator('[data-pane="raw"]').textContent(), /Sync run completed successfully, PLEX/);
  assert.equal(await page.locator('#ev-detail .ev-scards').count(),0);
  assert.equal(await page.locator('#ev-mf-summary').isVisible(),false);
  await page.locator('#ev-more').click();
  await page.locator('#ev-f-type .ev-dd-btn').filter({hasText:'All types'}).click();
  await page.locator('.ev-dd-item[data-v="cloud_history_read"]').click();
  await page.waitForFunction(()=>document.querySelector('#ev-count').textContent==='1 activity');
  assert.equal(await page.locator('#ev-morefilters').isVisible(),true);
  assert.equal(await page.locator('#ev-list .ev-row[data-id="42"]').count(),0);
  assert.equal(await page.locator('#ev-detail .ev-dtitle').count(),0);
  await page.locator('#ev-more').click();
  assert.equal(await page.locator('#ev-mf-summary').isVisible(),true);
  assert.equal(await page.locator('#ev-clear-hidden').count(),0);
  assert.equal(await page.locator('#ev-more-dot').textContent(),'1');
  await page.locator('#ev-mf-summary [data-k="type"]').click();
  await page.waitForFunction(()=>document.querySelector('#ev-count').textContent==='2 activities');
  assert.equal(queries.at(-1).event_type,undefined);
  await page.locator('#ev-list .ev-row[data-id="42"]').click();
  await page.locator('#ev-detail .ev-dtitle').waitFor();
  if(process.env.CW_EVENTS_SCREENSHOTS) {
    await mkdir(process.env.CW_EVENTS_SCREENSHOTS,{recursive:true});
    await page.screenshot({path:`${process.env.CW_EVENTS_SCREENSHOTS}/sync-activity.png`,fullPage:true});
  }
  await page.evaluate(async()=>{
    await window.eventsView.mount(document.querySelector('#page-events'),{runId:'run-one',domain:'sync',mode:'grouped'});
  });
  await page.locator('#ev-more').click();
  await page.locator('#ev-f-type .ev-dd-btn').filter({hasText:'All types'}).click();
  await page.locator('.ev-dd-item[data-v="cloud_history_read"]').click();
  await page.keyboard.press('Escape');
  assert.equal(await page.locator('#ev-morefilters').isVisible(),false);
  await page.locator('#ev-q').fill('missing item');
  await page.locator('#ev-empty-reset').click();
  await page.waitForFunction(()=>document.querySelector('#ev-count').textContent==='2 activities');
  assert.equal(queries.at(-1).run_id,undefined);
  assert.equal(queries.at(-1).event_type,undefined);
  assert.equal(queries.at(-1).q,undefined);
  assert.deepEqual(errors,[]);
});

test('captures, backups and downloads have their own tabs and detail',async t=>{
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width:1440,height:960}});
  const queries=[],errors=[];
  page.on('pageerror',error=>errors.push(error.message));
  const capture={id:51,domain:'capture',feature:'capture',status:'failed',severity:'error',summary:'Watchlist capture, Plex failed',event_count:1,first_event_at:1794568000,last_event_at:1794568000,source_provider:'PLEX',source_instance:'default'};
  const backup={id:52,domain:'backup',feature:'backup',status:'completed',summary:'Full backup',event_count:1,first_event_at:1794567000,last_event_at:1794567000};
  const captureEvent={id:7,domain:'capture',feature:'capture',event_type:'capture_failed',severity:'error',created_at:1794568000,source_provider:'PLEX',source_instance:'default',source_kind:'scheduler',title:'Watchlist capture, Plex failed',reason:'Provider not configured',detail:JSON.stringify({capture_feature:'watchlist',items:0})};
  const download={id:53,domain:'download',feature:'downloads',operation:'request',status:'completed',title:'The Matrix',year:1999,summary:'The Matrix',event_count:1,first_event_at:1794567000,last_event_at:1794567000,source_provider:'TRAKT',source_instance:'default',destination_provider:'RADARR',destination_instance:'default'};
  const downloadEvent={id:8,domain:'download',feature:'downloads',event_type:'download_request',operation:'request',created_at:1794567000,source_kind:'watchlist',title:'The Matrix',year:1999,media_type:'movie',destination_provider:'RADARR',destination_instance:'default',detail:JSON.stringify({people:['Alice'],accounts:['Trakt list','<b>Plex</b>'],server:'Radarr 4K',found_at:1794566000})};
  await page.route('http://events.test/**',async route=>{
    const url=new URL(route.request().url());
    if(url.pathname.startsWith('/assets/')) return route.fulfill({body:await readFile(new URL('..'+url.pathname,import.meta.url)),contentType:url.pathname.endsWith('.css')?'text/css':'text/javascript'});
    if(url.pathname.startsWith('/api/')) {
      queries.push({path:url.pathname,...Object.fromEntries(url.searchParams)});
      let json={ok:true,items:[],pairs:[]};
      if(url.pathname==='/api/events/groups') json=url.searchParams.get('domain')==='download'?{items:[download],total:1}:url.searchParams.get('domain')==='backup'?{items:[backup],total:1}:{items:[capture],total:1};
      if(url.pathname==='/api/events/groups/51') json={group:capture,events:[captureEvent]};
      if(url.pathname==='/api/events/groups/53') json={group:download,events:[downloadEvent]};
      return route.fulfill({json});
    }
    return route.fulfill({contentType:'text/html',body:'<!doctype html><html data-tab="events"><head><meta charset="utf-8"><link rel="stylesheet" href="/assets/themes/tokens.css"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>body{margin:20px;background:#080a0d;font-family:Arial,sans-serif}*{box-sizing:border-box}.material-symbols-rounded{font-size:0!important}</style></head><body><main id="page-events"></main></body></html>'});
  });
  await page.goto('http://events.test/#events');
  await page.evaluate(async()=>{
    window.CW={AuthState:{read:()=>({isAdmin:true})}};
    window.eventsView=(await import('/assets/js/events/index.js')).default;
    await window.eventsView.mount(document.querySelector('#page-events'),{domain:'capture'});
  });
  await page.locator('#ev-list .ev-row[data-id="51"]').waitFor();
  assert.ok(queries.some(q=>q.path==='/api/events/groups'&&q.domain==='capture'));
  assert.equal(queries.some(q=>q.path==='/api/events/tree'),false);
  assert.match(await page.locator('.ev-vtab.on').innerText(),/Captures/);
  assert.equal(await page.locator('#ev-list .ev-row[data-id="52"]').count(),0);
  await page.locator('#ev-list .ev-row[data-id="51"]').click();
  await page.locator('#ev-detail .ev-kv').waitFor();
  const detail=await page.locator('#ev-detail').innerText();
  assert.match(detail,/Watchlist capture, Plex failed/);
  assert.match(detail,/Triggered by\s*Schedule/);
  assert.match(detail,/Provider not configured/);
  await page.locator('.ev-vtab[data-v="backup"]').click();
  await page.locator('#ev-list .ev-row[data-id="52"]').waitFor();
  assert.ok(queries.some(q=>q.path==='/api/events/groups'&&q.domain==='backup'));
  assert.equal(await page.locator('#ev-list .ev-row[data-id="51"]').count(),0);
  await page.locator('.ev-vtab[data-v="download"]').click();
  await page.locator('#ev-list .ev-row[data-id="53"]').click();
  await page.locator('#ev-detail .ev-path').waitFor();
  assert.deepEqual(await page.locator('#ev-detail .ev-pstep .ev-pchip').allTextContents(),['Added to Trakt list, <b>Plex</b>','Sent to Radarr 4K']);
  assert.match(await page.locator('#ev-detail').innerText(),/For Alice/);
  assert.equal(await page.locator('#ev-detail .ev-thead .ev-tcover').count(),1);
  assert.deepEqual(await page.locator('#ev-detail .ev-pstep').evaluateAll(steps=>steps.map(step=>{
    const [name,time]=[step.querySelector('.ev-pchip'),step.querySelector('time')].map(node=>node.getBoundingClientRect());
    return time.left>=name.right&&Math.abs(time.right-step.getBoundingClientRect().right)<2;
  })),[true,true]);
  assert.deepEqual(errors,[]);
});


test('activity workspace keeps destination results, bulk review and large histories usable', async t => {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport: {width: 1600, height: 1100}});
  page.setDefaultTimeout(10000);
  const errors = [], requests = [], reviewed = new Set();
  page.on('pageerror', error => errors.push(error.message));
  const routes = ['CROSSWATCH', 'TRAKT', 'SIMKL'].map((provider, index) => ({
    id: 100 + index, domain: 'scrobble', feature: 'ratings', operation: 'update', status: index === 2 ? 'skipped' : 'rated',
    severity: index === 2 ? 'info' : 'success', title: "Marvel's VisionQuest", media_type: 'episode', season: 1, episode: 2,
    source_provider: 'PLEX', source_instance: 'default', destination_provider: provider, destination_instance: 'default',
    summary: index === 2 ? 'Rating skipped on SIMKL' : `Rated 6/10 on ${provider}`, rating: 6, event_count: 1,
    reason_label: index === 2 ? 'Episode ratings are not supported by this provider' : '',
    first_event_at: 1795131670, last_event_at: 1795131670,
  }));
  const titleRow = {id: 900, domain: 'scrobble', title: "Marvel's VisionQuest", media_type: 'episode', season: 1, episode: 2, status: 'completed', attention: 0,
    kinds: ['scrobble:rating'], rating: '6', source_provider: 'PLEX', source_instance: 'default', first_event_at: 1795131670, last_event_at: 1795131670, ids: {},
    destinations: [{provider: 'TRAKT', instance: 'default', feature: 'scrobble', state: 'ok', at: 1795131670}, {provider: 'SIMKL', instance: 'default', feature: 'scrobble', state: 'skip', reason: 'Episode ratings are not supported', at: 1795131670}]};
  await page.route('http://events.test/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      const ext = url.pathname.split('.').at(-1);
      return route.fulfill({body: await readFile(new URL('..' + url.pathname, import.meta.url)), contentType: {css: 'text/css', svg: 'image/svg+xml', woff2: 'font/woff2'}[ext] || 'text/javascript'});
    }
    if (url.pathname.startsWith('/api/')) {
      requests.push({path: url.pathname, ...Object.fromEntries(url.searchParams), method: route.request().method()});
      let json = {ok: true, items: [], pairs: []};
      const match = url.pathname.match(/^\/api\/events\/groups\/(\d+)(?:\/(acknowledge|unacknowledge))?$/);
      if (match) {
        const id = Number(match[1]);
        if (match[2]) {
          if (match[2] === 'acknowledge') reviewed.add(id); else reviewed.delete(id);
          json = {ok: true, acknowledged_at: match[2] === 'acknowledge' ? 1795131800 : null};
        } else {
          const group = {...routes.find(row => row.id === id), acknowledged_at: reviewed.has(id) ? 1795131800 : null};
          json = {ok: true, group, events: [{...group, event_type: id === 102 ? 'rating_skipped' : 'rating_applied', created_at: group.last_event_at, detail: {account: 'PascalvandenBerg', rating: 6}}]};
          if (id >= 1000) {
            const audit = {id, domain: 'audit', status: 'completed', severity: 'success', summary: 'admin used settings', last_event_at: 1795131670};
            json = {ok: true, group: audit, events: [{...audit, event_type: 'audit_api_action', created_at: 1795131670, detail: {actor: {username: 'admin', role: 'admin'}, request: {method: 'POST', path: '/api/config', ip: '192.168.2.254'}, status: 'success'}}]};
          }

        }
      }
      if (url.pathname === '/api/events/groups') {
        const audit = url.searchParams.get('domain') === 'audit';
        const offset = Number(url.searchParams.get('offset') || 0);
        const total = audit ? 1184 : 132;
        const items = Array.from({length: Math.min(10, total - offset)}, (_, index) => audit ? {
          id: 1000 + offset + index, domain: 'audit', status: 'completed', severity: 'success', event_count: 1,
          summary: 'admin used settings', first_event_at: 1795131670, last_event_at: 1795131670,
        } : {
          ...routes[0], id: index ? 200 + offset + index : 100, title: index ? `Example activity ${offset + index}` : routes[0].title,
          event_count: 3, destinations: routes.map(row => ({...row, acknowledged_at: reviewed.has(row.id) ? 1795131800 : null})),
        });
        json = url.searchParams.get('q') || url.searchParams.get('category') === 'problems' ? {items: [], total: 0} : {items, total};
      }
      if (url.pathname === '/api/events/search') json = {items: [{...routes[0], event_type: 'rating_applied', created_at: 1795131670}], total: 396};
      if (url.pathname === '/api/events/titles') json = {ok: true, items: [titleRow], total: 1, preparing: false};
      if (url.pathname === '/api/events/titles/900') json = {ok: true, item: {...titleRow, related: []}};
      return route.fulfill({json});
    }
    return route.fulfill({contentType: 'text/html', body: `<!doctype html><html data-tab="events"><head><meta charset="utf-8"><link rel="stylesheet" href="/assets/themes/tokens.css"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>@font-face{font-family:Material Symbols Rounded;src:url('/assets/fonts/material-symbols-rounded-full-v355.woff2')}body{margin:20px;background:var(--cw-theme-bg,#080a0d);font-family:Arial,sans-serif}.material-symbols-rounded{font-family:Material Symbols Rounded;font-weight:normal;font-style:normal;font-size:20px;line-height:1;display:inline-block;white-space:nowrap;font-feature-settings:'liga'}</style></head><body><main id="page-events"></main></body></html>`});
  });
  await page.goto('http://events.test/');
  await page.evaluate(async () => {
    window.CW = {AuthState: {read: () => ({isAdmin: true})}};
    await import('/assets/helpers/provider-meta.js');
    window.eventsView = (await import('/assets/js/events/index.js')).default;
    await window.eventsView.mount(document.querySelector('#page-events'), {domain: 'scrobble', mode: 'grouped'});
  });
  assert.equal(await page.locator('#ev-count').textContent(), '132 activities');
  await page.locator('#ev-more').click();
  await page.locator('#ev-review button[data-v="acknowledged"]').click();
  await page.locator('#ev-mf-summary [data-k="review"]').waitFor();
  await page.locator('#ev-more').click();
  assert.equal(await page.locator('#ev-mf-summary').isVisible(), true);
  await page.locator('#ev-mf-summary [data-k="review"]').click();
  await page.waitForFunction(() => !document.querySelector('#ev-mf-summary [data-k="review"]'));

  assert.ok(requests.some(row => row.activities === 'true'));
  assert.equal(await page.locator('.ev-delivery').count(), 3, await page.locator('#ev-detail').innerText());
  assert.equal(await page.locator('#ev-list .ev-row').count(), 10);
  const routeTiles = page.locator('#ev-list .ev-row').first().locator('.ev-troute .ev-tlogo');
  assert.match((await routeTiles.evaluateAll(nodes => nodes.map(node => node.getAttribute('aria-label')))).join(' | '), /CROSSWATCH.*TRAKT.*SIMKL/s);
  assert.equal(await page.locator('#ev-list .ev-row').first().locator('.ev-troute [data-role="source"]').count(), 1);
  await page.locator('.ev-delivery summary').filter({hasText: 'SIMKL'}).click();
  assert.match(await page.locator('.ev-delivery[open]').innerText(), /Episode ratings are not supported/);
  await page.locator('#ev-detail .ev-tab[data-tab="raw"]').click();
  assert.match(await page.locator('[data-pane="raw"] pre').textContent(), /rating_skipped/);
  await page.locator('#ev-detail .ev-tab[data-tab="timeline"]').click();
  assert.equal(await page.locator('[data-pane="timeline"] .ev-tl').count(), 3);
  await page.locator('#ev-detail .ev-tab[data-tab="details"]').click();
  for (const theme of ['original', 'flat-dark', 'flat-light']) {
    await page.evaluate(theme => document.documentElement.dataset.cwTheme = theme, theme);
    await page.locator('#ev-list .ev-row').first().click();
    await page.locator('.ev-delivery').first().waitFor();
    if (process.env.CW_EVENTS_SCREENSHOTS) {
      await mkdir(process.env.CW_EVENTS_SCREENSHOTS, {recursive: true});
      await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/activity-${theme}.png`, fullPage: true});
    }
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    await page.locator('#ev-sort .ev-dd-btn').click();
    assert.equal(await page.locator('.ev-dd-menu').isVisible(), true);
    if (process.env.CW_EVENTS_SCREENSHOTS) await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/menu-${theme}.png`});
    await page.keyboard.press('Escape');
    await page.locator('#ev-q').fill('missing');
    await page.locator('#ev-empty-reset').waitFor();
    if (process.env.CW_EVENTS_SCREENSHOTS) await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/empty-${theme}.png`});
    await page.locator('#ev-empty-reset').click();
    await page.locator('#ev-list .ev-row').first().waitFor();
  }
  await page.locator('#ev-list .ev-check').first().check();
  await page.locator('#ev-review-selected').click();
  await page.waitForFunction(() => document.querySelector('#ev-toast').textContent.includes('Selected activities marked reviewed'));
  assert.deepEqual([...reviewed].sort(), [100, 101, 102]);
  await page.locator('#ev-select-page').check();
  assert.equal(await page.locator('#ev-selection-count').textContent(), '10 selected');
  await page.locator('#ev-next').click();
  assert.equal(await page.locator('#ev-review-selected').isDisabled(), true);
  await page.locator('.ev-vtab[data-v="audit"]').click();
  await page.waitForFunction(() => document.querySelector('#ev-count').textContent.replace(/[^0-9]/g, '') === '1184');
  await page.locator('#ev-last').click();
  await page.waitForFunction(() => document.querySelector('#ev-page-number').value === '119');
  assert.equal(await page.locator('#ev-list .ev-row').count(), 4);
  await page.locator('#ev-list .ev-row').first().click();
  await page.locator('#ev-detail .ev-kv').first().waitFor();
  assert.match(await page.locator('[data-pane="details"]').innerText(), /admin/);
  assert.doesNotMatch(await page.locator('[data-pane="details"]').innerText(), /192\.168/);
  await page.locator('#ev-detail .ev-tab[data-tab="raw"]').click();
  assert.match(await page.locator('[data-pane="raw"]').innerText(), /192\.168\.2\.254/);
  await page.locator('#ev-detail .ev-tab[data-tab="details"]').click();
  if (process.env.CW_EVENTS_SCREENSHOTS) await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/activity-audit.png`, fullPage: true});

  assert.equal(await page.locator('#ev-next').isDisabled(), true);
  await page.locator('#ev-page-number').fill('2');
  await page.locator('#ev-page-number').press('Tab');
  await page.waitForFunction(() => document.querySelector('#ev-list .ev-row').dataset.id === '1010');
  await page.locator('.ev-vtab[data-v="scrobble"]').click();
  await page.waitForFunction(() => document.querySelector('#ev-count').textContent === '1 title');
  assert.equal(await page.locator('#ev-mode button[data-v="grouped"]').count(), 0);
  await page.locator('#ev-mode button[data-v="raw"]').click();
  await page.waitForFunction(() => document.querySelector('#ev-count').textContent === '396 events');
  assert.equal(await page.locator('#ev-quick').isVisible(), false);
  await page.locator('#ev-mode button[data-v="titles"]').click();
  await page.locator('#ev-list .ev-trow[data-tid="900"]').waitFor();
  assert.equal(await page.locator('#ev-quick').isVisible(), true);
  assert.match(await page.locator('#ev-list .ev-trow').first().innerText(), /Rated 6/);
  await page.setViewportSize({width: 390, height: 844});
  await page.locator('#ev-list .ev-trow').first().click();
  await page.locator('#ev-detail .ev-path').first().waitFor();
  assert.match(await page.locator('#ev-detail .ev-path').innerText(), /Skipped.*Episode ratings are not supported/s);
  assert.equal(await page.locator('#ev-detail-back').isVisible(), true);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
  if (process.env.CW_EVENTS_SCREENSHOTS) await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/activity-mobile-detail.png`, fullPage: true});
  await page.locator('#ev-detail-back').click();
  assert.equal(await page.locator('#ev-list').isVisible(), true);
  assert.ok((await page.locator('#ev-list .ev-trow').first().boundingBox()).height < 180);
  await page.setViewportSize({width: 320, height: 800});
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
  await page.setViewportSize({width: 390, height: 844});
  if (process.env.CW_EVENTS_SCREENSHOTS) await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/activity-mobile-list.png`, fullPage: true});
  assert.deepEqual(errors, []);
});


test('sync titles, activity days, runs and filters in the search bar', async t => {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
  page.setDefaultTimeout(10000);
  const errors = [], titleQueries = [], origins = [], reviews = [];
  page.on('pageerror', error => errors.push(error.message));
  const now = Math.floor(Date.now() / 1000);
  const tz = -new Date().getTimezoneOffset() * 60;
  const today = Math.floor((now + tz) / 86400);
  const rows = [
    {id: 1, domain: 'sync', run_id: 'run-a', title: 'Dune', year: 2021, media_type: 'movie', status: 'failed', attention: 1, kinds: ['history:add'], source_provider: 'PLEX', source_instance: 'default',
      item_key: 'tmdb:438631', first_event_at: now - 60, last_event_at: now - 60, ids: {tmdb: '438631'},
      destinations: [{provider: 'MDBLIST', instance: 'default', feature: 'history', state: 'fail', reason: 'HTTP 429', group_id: 5, at: now - 60}, {provider: 'TRAKT', instance: 'default', feature: 'history', state: 'ok', at: now - 60}]},
    {id: 2, domain: 'sync', run_id: 'run-a', title: 'The Bear', media_type: 'episode', season: 3, episode: 4, status: 'completed', attention: 0, kinds: ['history:add'], source_provider: 'PLEX', source_instance: 'default',
      first_event_at: now - 120, last_event_at: now - 120, ids: {show_tmdb: '136315'}, destinations: [{provider: 'TRAKT', instance: 'default', feature: 'history', state: 'ok', at: now - 120}]},
  ];
  const run = {run_id: 'run-a', started_at: now - 70, duration: 14, status: 'ok', changes: 2, added: 2, errors: 0,
    pair_rows: [{src_provider: 'PLEX', src_instance: 'default', dst_provider: 'TRAKT', dst_instance: 'default', feature: 'history', added: 2}]};
  await page.route('http://events.test/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      const ext = url.pathname.split('.').at(-1);
      return route.fulfill({body: await readFile(new URL('..' + url.pathname, import.meta.url)), contentType: {css: 'text/css', svg: 'image/svg+xml', woff2: 'font/woff2'}[ext] || 'text/javascript'});
    }
    if (url.pathname.startsWith('/api/')) {
      let json = {ok: true, items: [], pairs: []};
      if (url.pathname === '/api/config') json = {pairs: [{source: 'PLEX', target: 'TRAKT', mode: 'one-way'}, {source: 'PLEX', target: 'MDBLIST', mode: 'one-way'}]};
      if (url.pathname === '/api/events/titles') {
        const q = Object.fromEntries(url.searchParams);
        titleQueries.push(q);
        const items = rows.filter(r => (!q.attention || r.attention) && (!q.destination || r.destinations.some(d => d.provider === q.destination)) && (!q.run_id || r.run_id === q.run_id));
        json = {ok: true, items, total: items.length, preparing: false};
      }
      if (url.pathname === '/api/events/titles/acknowledge') { reviews.push(route.request().postDataJSON()); json = {ok: true, titles: 1, groups: 1}; }
      const detail = url.pathname.match(/^\/api\/events\/titles\/(\d+)$/);
      if (detail) json = {ok: true, item: {...rows.find(r => String(r.id) === detail[1]), related: []}};
      if (url.pathname === '/api/events/calendar') json = {ok: true, days: [{d: today, runs: 1, changes: 2, failed: 0}, {d: today - 1, runs: 2, changes: 0, failed: 1}], totals: {runs: 3, changes: 2, failed: 1}};
      if (url.pathname === '/api/events/calendar/day') json = {ok: true, runs: [run, {...run, run_id: 'quiet', started_at: now - 3600, changes: 0, added: 0, pair_rows: [], plans: [{src_provider: 'PLEX', src_instance: 'default', dst_provider: 'TRAKT', dst_instance: 'default', feature: 'history'}]}]};
      if (url.pathname === '/api/editor/origin') {
        origins.push(route.request().postDataJSON());
        json = {mode: 'ids', title: 'Dune', sources: [{provider: 'PLEX', instance: 'default', title: 'Dune', year: 2021, via: 'ids', count: 1}], sources_total: 1, pairs: [{pair_id: 'p1'}]};
      }
      return route.fulfill({json});
    }
    return route.fulfill({contentType: 'text/html', body: `<!doctype html><html data-tab="events"><head><meta charset="utf-8"><link rel="stylesheet" href="/assets/themes/tokens.css"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>@font-face{font-family:Material Symbols Rounded;src:url('/assets/fonts/material-symbols-rounded-full-v355.woff2')}body{margin:20px;background:var(--cw-theme-bg,#080a0d);font-family:Arial,sans-serif}.material-symbols-rounded{font-family:Material Symbols Rounded;font-weight:normal;font-style:normal;font-size:20px;line-height:1;display:inline-block;white-space:nowrap;font-feature-settings:'liga'}</style></head><body><main id="page-events"></main></body></html>`});
  });
  await page.goto('http://events.test/');
  await page.evaluate(async () => {
    window.CW = {AuthState: {read: () => ({isAdmin: true})}};
    await import('/assets/helpers/provider-meta.js');
    window.eventsView = (await import('/assets/js/events/index.js')).default;
    await window.eventsView.mount(document.querySelector('#page-events'), {domain: 'sync'});
  });
  await page.waitForFunction(() => document.querySelector('#ev-count').textContent === '2 titles');
  assert.deepEqual(await page.locator('#ev-mode .ev-seg-btn').evaluateAll(n => n.map(b => b.dataset.v)), ['titles', 'runs', 'raw']);
  assert.equal(await page.locator('.ev-trow .ev-tlogo i.is-fail').count(), 1);
  assert.match(await page.locator('.ev-trow .ev-tlogo:has(i.is-fail)').getAttribute('title'), /MDBList.*Failed.*HTTP 429/i);
  assert.equal(await page.locator('.ev-trow .ev-tlogo[data-role="source"] i').count(), 0);
  await page.locator('#ev-detail .ev-path').waitFor();
  assert.match(await page.locator('#ev-detail .ev-path').innerText(), /Failed.*HTTP 429/s);

  await page.locator('.ev-qchip[data-q="attention"]').click();
  await page.waitForFunction(() => document.querySelector('#ev-count').textContent === '1 title');
  assert.equal(titleQueries.at(-1).attention, 'true');
  page.once('dialog', dialog => dialog.accept());
  await page.locator('#ev-review-all').click();
  await page.waitForFunction(() => document.querySelector('#ev-toast')?.textContent.includes('marked reviewed'));
  assert.deepEqual(reviews, [{confirm: true, domain: 'sync'}]);
  await page.locator('.ev-qchip[data-q="all"]').click();
  assert.equal(await page.locator('#ev-review-all').count(), 0);

  await page.locator('#ev-q').fill('to:trakt');
  await page.locator('#ev-q').press('Enter');
  await page.locator('#ev-mf-summary [data-k="to"]').waitFor();
  assert.equal(await page.locator('#ev-q').inputValue(), '');
  assert.equal(titleQueries.at(-1).destination, 'TRAKT');
  await page.locator('#ev-q').press('Backspace');
  await page.waitForFunction(() => !document.querySelector('#ev-mf-summary [data-k="to"]'));

  await page.locator(`.ev-hm-cell[data-d="${today}"]`).click();
  await page.locator('#ev-mf-summary [data-k="day"]').waitFor();
  assert.ok(Number(titleQueries.at(-1).since) > 0 && Number(titleQueries.at(-1).until) > Number(titleQueries.at(-1).since));

  await page.locator('#ev-list .ev-trow[data-tid="1"]').click();
  await page.locator('#ev-detail .ev-tab[data-tab="origin"]').click();
  await page.locator('#ev-detail .cw-origin-card').first().waitFor();
  assert.equal(origins[0].provider, 'MDBLIST');
  assert.equal(origins[0].original.ids.tmdb, '438631');

  await page.locator('#ev-more').click();
  assert.equal(await page.locator('.ev-mf-field[data-f="to"]').isVisible(), true);
  assert.equal(await page.locator('.ev-mf-field[data-f="type"]').isVisible(), false);
  await page.keyboard.press('Escape');

  await page.locator('#ev-mode button[data-v="runs"]').click();
  await page.locator('#ev-list .ev-rrow[data-run="run-a"]').waitFor();
  assert.equal(await page.locator('#ev-list .ev-rgroup').count(), 1);
  assert.match(await page.locator('#ev-list .ev-rghead').textContent(), /History · 2 runs/);
  assert.equal(await page.locator('#ev-list .ev-rrow').count(), 1);
  await page.locator('#ev-list .ev-rquiet').click();
  assert.equal(await page.locator('#ev-list .ev-rrow').count(), 2);
  assert.equal(await page.locator('#ev-list .ev-rquiet').getAttribute('aria-expanded'), 'true');
  await page.locator('#ev-list .ev-rquiet').click();
  assert.equal(await page.locator('#ev-list .ev-rrow').count(), 1);
  await page.locator('#ev-list .ev-rrow[data-run="run-a"]').click();
  await page.waitForFunction(() => /plex/i.test(document.querySelector('#ev-detail .ev-rdtitle')?.textContent || ''));
  assert.match(await page.locator('#ev-detail .ev-outcome').textContent(), /2 marked watched · took 14s/);
  assert.equal(await page.locator('#ev-detail .ev-rsums').count(), 0);
  assert.match(await page.locator('#ev-list .ev-rrow[data-run="run-a"] .ev-rsum').textContent(), /2 marked watched/);
  await page.locator('#ev-detail .ev-rtitle[data-tid="2"]').waitFor();
  assert.equal(await page.locator('#ev-detail .ev-rtitle').count(), 2);
  assert.equal(await page.locator('#ev-run-titles').isVisible(), false);
  assert.equal(titleQueries.at(-1).run_id, 'run-a');
  if (process.env.CW_EVENTS_SCREENSHOTS) {
    await mkdir(process.env.CW_EVENTS_SCREENSHOTS, {recursive: true});
    await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/run-detail.png`});
  }
  await page.locator('#ev-detail .ev-rtitle[data-tid="2"]').click();
  await page.waitForFunction(() => document.querySelector('#ev-count').textContent === '2 titles');
  await page.waitForFunction(() => document.querySelector('#ev-detail .ev-dtitle')?.textContent === 'The Bear');
  assert.equal(await page.locator('#ev-mode button[data-v="titles"]').getAttribute('aria-selected'), 'true');

  await page.locator('#ev-refresh').click();
  await page.waitForFunction(() => document.querySelector('#ev-refresh').classList.contains('is-spinning'));
  await page.waitForFunction(() => !document.querySelector('#ev-refresh').classList.contains('is-spinning'));

  for (const theme of ['original', 'flat-dark', 'flat-light']) {
    await page.evaluate(theme => document.documentElement.dataset.cwTheme = theme, theme);
    for (const width of [1440, 390]) {
      await page.setViewportSize({width, height: 900});
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, `${theme} ${width}`);
      if (process.env.CW_EVENTS_SCREENSHOTS) {
        await mkdir(process.env.CW_EVENTS_SCREENSHOTS, {recursive: true});
        await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/titles-${theme}-${width}.png`, fullPage: true});
      }
    }
  }
  assert.deepEqual(errors, []);
});

test('sync titles work on a phone', async t => {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const context = await browser.newContext({viewport: {width: 390, height: 844}, hasTouch: true, isMobile: true});
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  const errors = [], titleQueries = [], origins = [], reviews = [];
  page.on('pageerror', error => errors.push(error.message));
  const now = Math.floor(Date.now() / 1000);
  const tz = -new Date().getTimezoneOffset() * 60;
  const today = Math.floor((now + tz) / 86400);
  const rows = [
    {id: 1, domain: 'sync', run_id: 'run-a', title: 'Dune', year: 2021, media_type: 'movie', status: 'failed', attention: 1, kinds: ['history:add'], source_provider: 'PLEX', source_instance: 'default',
      item_key: 'tmdb:438631', first_event_at: now - 60, last_event_at: now - 60, ids: {tmdb: '438631'},
      destinations: [{provider: 'MDBLIST', instance: 'default', feature: 'history', state: 'fail', reason: 'HTTP 429', group_id: 5, at: now - 60}, {provider: 'TRAKT', instance: 'default', feature: 'history', state: 'ok', at: now - 60}]},
    {id: 2, domain: 'sync', run_id: 'run-a', title: 'The Bear', media_type: 'episode', season: 3, episode: 4, status: 'completed', attention: 0, kinds: ['history:add'], source_provider: 'PLEX', source_instance: 'default',
      first_event_at: now - 120, last_event_at: now - 120, ids: {show_tmdb: '136315'}, destinations: [{provider: 'TRAKT', instance: 'default', feature: 'history', state: 'ok', at: now - 120}]},
  ];
  const run = {run_id: 'run-a', started_at: now - 70, duration: 14, status: 'ok', changes: 2, added: 2, errors: 0,
    pair_rows: [{src_provider: 'PLEX', src_instance: 'default', dst_provider: 'TRAKT', dst_instance: 'default', feature: 'history', added: 2}]};
  await page.route('http://events.test/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith('/assets/')) {
      const ext = url.pathname.split('.').at(-1);
      return route.fulfill({body: await readFile(new URL('..' + url.pathname, import.meta.url)), contentType: {css: 'text/css', svg: 'image/svg+xml', woff2: 'font/woff2'}[ext] || 'text/javascript'});
    }
    if (url.pathname.startsWith('/api/')) {
      let json = {ok: true, items: [], pairs: []};
      if (url.pathname === '/api/config') json = {pairs: [{source: 'PLEX', target: 'TRAKT', mode: 'one-way'}, {source: 'PLEX', target: 'MDBLIST', mode: 'one-way'}]};
      if (url.pathname === '/api/events/titles') {
        const q = Object.fromEntries(url.searchParams);
        titleQueries.push(q);
        const items = rows.filter(r => (!q.attention || r.attention) && (!q.destination || r.destinations.some(d => d.provider === q.destination)) && (!q.run_id || r.run_id === q.run_id));
        json = {ok: true, items, total: items.length, preparing: false};
      }
      if (url.pathname === '/api/events/titles/acknowledge') { reviews.push(route.request().postDataJSON()); json = {ok: true, titles: 1, groups: 1}; }
      const detail = url.pathname.match(/^\/api\/events\/titles\/(\d+)$/);
      if (detail) json = {ok: true, item: {...rows.find(r => String(r.id) === detail[1]), related: []}};
      if (url.pathname === '/api/events/calendar') json = {ok: true, days: [{d: today, runs: 1, changes: 2, failed: 0}, {d: today - 1, runs: 2, changes: 0, failed: 1}], totals: {runs: 3, changes: 2, failed: 1}};
      if (url.pathname === '/api/events/calendar/day') json = {ok: true, runs: [run, {...run, run_id: 'quiet', started_at: now - 3600, changes: 0, added: 0, pair_rows: [], plans: [{src_provider: 'PLEX', src_instance: 'default', dst_provider: 'TRAKT', dst_instance: 'default', feature: 'history'}]}]};
      if (url.pathname === '/api/editor/origin') {
        origins.push(route.request().postDataJSON());
        json = {mode: 'ids', title: 'Dune', sources: [{provider: 'PLEX', instance: 'default', title: 'Dune', year: 2021, via: 'ids', count: 1}], sources_total: 1, pairs: [{pair_id: 'p1'}]};
      }
      return route.fulfill({json});
    }
    return route.fulfill({contentType: 'text/html', body: `<!doctype html><html data-tab="events"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><link rel="stylesheet" href="/assets/themes/tokens.css"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"><style>@font-face{font-family:Material Symbols Rounded;src:url('/assets/fonts/material-symbols-rounded-full-v355.woff2')}body{margin:20px;background:var(--cw-theme-bg,#080a0d);font-family:Arial,sans-serif}.material-symbols-rounded{font-family:Material Symbols Rounded;font-weight:normal;font-style:normal;font-size:20px;line-height:1;display:inline-block;white-space:nowrap;font-feature-settings:'liga'}</style></head><body><main id="page-events"></main></body></html>`});
  });
  await page.goto('http://events.test/');
  await page.evaluate(async () => {
    window.CW = {AuthState: {read: () => ({isAdmin: true})}};
    await import('/assets/helpers/provider-meta.js');
    window.eventsView = (await import('/assets/js/events/index.js')).default;
    await window.eventsView.mount(document.querySelector('#page-events'), {domain: 'sync'});
  });
  await page.waitForFunction(() => document.querySelector('#ev-count').textContent === '2 titles');
  const tall = async (selector) => (await page.locator(selector).first().boundingBox()).height >= 43.5;
  for (const selector of ['#ev-refresh', '#ev-more', '.ev-qchip', '#ev-act-toggle', '#ev-mode .ev-seg-btn']) assert.ok(await tall(selector), selector);
  assert.equal(await page.locator('.ev-activity.collapsed').count(), 1);
  assert.equal(await page.locator('.ev-activity-body').isVisible(), false);
  assert.match(await page.locator('#ev-act-sum').textContent(), /3 runs/);
  assert.equal(await page.locator('#ev-detail').isVisible(), false);
  await page.locator('#ev-act-toggle').tap();
  assert.equal(await page.locator('.ev-activity-body').isVisible(), true);
  assert.equal(await page.locator('.ev-hm-cell').first().getAttribute('width'), '23');
  await page.locator(`.ev-hm-cell[data-d="${today}"]`).tap();
  await page.locator('#ev-mf-summary [data-k="day"]').waitFor();
  await page.locator('#ev-act-toggle').tap();
  await page.locator('#ev-more').tap();
  const sheet = await page.locator('#ev-morefilters').boundingBox();
  assert.ok(Math.abs(sheet.y + sheet.height - 844) <= 1);
  await page.locator('#ev-mf-done').tap();
  assert.equal(await page.locator('#ev-morefilters').isVisible(), false);
  await page.locator('#ev-list .ev-trow[data-tid="1"]').tap();
  await page.locator('#ev-detail .ev-path').waitFor();
  for (const selector of ['.ev-toolbar', '#ev-activity-host', '.ev-col-list']) assert.equal(await page.locator(selector).isVisible(), false, selector);
  await page.locator('#ev-detail .ev-tab[data-tab="origin"]').tap();
  await page.locator('#ev-detail .cw-origin-card').first().waitFor();
  for (const width of [390, 320]) {
    await page.setViewportSize({width, height: 844});
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, `detail ${width}`);
  }
  await page.locator('#ev-detail-back').tap();
  await page.locator('#ev-list .ev-trow').first().waitFor();
  assert.equal(await page.locator('.ev-toolbar').isVisible(), true);
  await page.locator('#ev-mode button[data-v="runs"]').tap();
  await page.locator('#ev-list .ev-rrow[data-run="run-a"]').tap();
  await page.locator('#ev-detail .ev-rtitle').first().waitFor();
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, 'run detail');
  await page.locator('#ev-detail-back').tap();
  for (const theme of ['original', 'flat-dark', 'flat-light']) {
    await page.evaluate(theme => document.documentElement.dataset.cwTheme = theme, theme);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, theme);
    if (process.env.CW_EVENTS_SCREENSHOTS) await page.screenshot({path: `${process.env.CW_EVENTS_SCREENSHOTS}/phone-${theme}.png`, fullPage: true});
  }
  assert.deepEqual(errors, []);
});
