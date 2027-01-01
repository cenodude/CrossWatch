/* tests/my-history.browser.mjs */
/* CrossWatch - My history page timeline, period card, binge rows and paging */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {readFile, mkdir} from 'node:fs/promises';
import {chromium, webkit} from 'playwright';
import {savedLayout} from './ui-layout-test-helper.mjs';

const template = execFileSync('python', ['-c', "import ui_frontend; print(ui_frontend.get_history_html({'is_admin':True,'username':'viewer','display_name':'Viewer'}))"], {encoding:'utf8', maxBuffer:1024*1024});
const now = Math.floor(Date.now() / 1000);
const titles = [['The Institute', 'episode', 2025], ['Arrival', 'movie', 2016], ['Severance', 'episode', 2022], ['Dune: Part Two', 'movie', 2024], ['Frieren', 'episode', 2023]];
const plays = Array.from({length:70}, (_, index) => {
  const [title, type, year] = titles[index % titles.length];
  const episode = type === 'episode';
  return {
    key:`${type}:tmdb:${index + 1}`, type, title:episode ? `Chapter ${index + 1}` : title, series_title:episode ? title : undefined, year,
    season:episode ? 2 : undefined, episode:episode ? (index % 9) + 1 : undefined, ids:{tmdb:String(100 + index), ...(title === 'Frieren' ? {show_ids:{mal:'52991'}} : {})}, tmdb:String(100 + index), show_ids:episode ? {tmdb:String(index % titles.length)} : undefined,
    sort_epoch:now - 4 * 3600 - index * 11 * 3600, watch_count:index === 0 ? 2 : 1, watch_epochs:index === 0 ? [now - 4 * 3600, now - 400 * 86400] : [now - 4 * 3600 - index * 11 * 3600],
    present:[{provider:'PLEX', instance:'default'}], missing:index % 3 ? [] : [{provider:'TRAKT', instance:'default'}],
  };
});
const dayOf = (epoch) => new Date(epoch * 1000).toISOString().slice(0, 10);
const shiftDay = (day, count) => new Date(Date.parse(`${day}T00:00:00Z`) + count * 86400000).toISOString().slice(0, 10);
const monthStart = (day, step = 0) => new Date(Date.UTC(Number(day.slice(0, 4)), Number(day.slice(5, 7)) - 1 + step, 1)).toISOString().slice(0, 10);

function period(params, list) {
  const today = dayOf(now), kind = params.get('period');
  let anchor = params.get('anchor') || today;
  if (anchor > today) anchor = today;
  let start = shiftDay(anchor, -6), end = anchor;
  if (kind === 'month') [anchor, start, end] = [monthStart(anchor), monthStart(anchor), shiftDay(monthStart(anchor, 1), -1)];
  if (kind === 'year') [anchor, start, end] = [`${anchor.slice(0, 4)}-01-01`, `${anchor.slice(0, 4)}-01-01`, `${anchor.slice(0, 4)}-12-31`];
  const keys = kind === 'year' ? Array.from({length:12}, (_, month) => `${start.slice(0, 4)}-${String(month + 1).padStart(2, '0')}`) : Array.from({length:(Date.parse(end) - Date.parse(start)) / 86400000 + 1}, (_, offset) => shiftDay(start, offset));
  const width = kind === 'year' ? 7 : 10;
  const buckets = keys.map((key) => {
    const rows = list.filter((item) => dayOf(item.sort_epoch).slice(0, width) === key);
    const picks = new Map();
    rows.forEach((item) => { const id = item.series_title || item.key; picks.set(id, picks.has(id) ? {...picks.get(id), plays:picks.get(id).plays + 1} : {...item, plays:1}); });
    const items = [...picks.values()];
    return {key, count:rows.length, titles:items.length, more:Math.max(0, items.length - 6), items:items.slice(0, 6)};
  });
  const shift = (step) => kind === 'year' ? `${Number(anchor.slice(0, 4)) + step}-01-01` : kind === 'month' ? monthStart(anchor, step) : shiftDay(anchor, 7 * step);
  const inside = list.filter((item) => dayOf(item.sort_epoch) >= start && dayOf(item.sort_epoch) <= end);
  const earliest = list.length ? dayOf(Math.min(...list.map((item) => item.sort_epoch))) : '';
  return {kind, anchor, start, end, today, previous:earliest && earliest < start ? shift(-1) : null, next:end < today ? [shift(1), today].sort()[0] : null,
    plays:inside.length, previous_plays:4, titles:new Set(inside.map((item) => item.series_title || item.key)).size, active_days:new Set(inside.map((item) => dayOf(item.sort_epoch))).size, buckets};
}

function journal(params, list) {
  const days = {}, months = {}, years = {};
  for (const item of list) {
    const day = dayOf(item.sort_epoch);
    years[day.slice(0, 4)] = (years[day.slice(0, 4)] || 0) + 1;
  }
  const year = params.get('year') || (params.get('anchor') || dayOf(now)).slice(0, 4);
  for (const item of list) {
    const day = dayOf(item.sort_epoch);
    if (!day.startsWith(year)) continue;
    days[day] = (days[day] || 0) + 1;
    months[day.slice(0, 7)] = (months[day.slice(0, 7)] || 0) + 1;
  }
  const milestones = list.length ? [{day:dayOf(list[0].sort_epoch), kind:'plays', count:100, key:list[0].key}, {day:dayOf(list.at(-1).sort_epoch), kind:'first', count:1, key:list.at(-1).key}] : [];
  const best = Object.entries(days).sort((a, b) => b[1] - a[1] || b[0].localeCompare(a[0]))[0];
  return {ok:true, source:'synced', year:Number(year), years:Object.keys(years).sort().reverse().map((key) => ({year:Number(key), count:years[key]})),
    plays:Object.values(days).reduce((a, b) => a + b, 0), titles:5, movies:list.filter((item) => item.type === 'movie').length, episodes:list.filter((item) => item.type === 'episode').length,
    active_days:Object.keys(days).length, best_day:best ? {day:best[0], count:best[1]} : null, longest_streak:6, current_streak:2, days, months, milestones,
    ...(params.get('period') ? {period:period(params, list)} : {})};
}

async function fixture(t, theme, width, data = plays) {
  const browser = await (process.env.CW_PROFILE_BROWSER === 'webkit' ? webkit : chromium).launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width, height:900}, hasTouch:width <= 760, isMobile:width <= 760, reducedMotion:'reduce', timezoneId:'UTC'});
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on('pageerror', (error) => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const state = {queries:[]};
  const html = await page.evaluate(({source, theme}) => {
    const doc = new DOMParser().parseFromString(source, 'text/html');
    doc.querySelectorAll('script').forEach((script) => script.remove());
    doc.documentElement.className = theme === 'original' ? 'cw-theme-original' : `cw-theme-${theme === 'flat-light' ? 'light' : 'dark'}`;
    if (theme !== 'original') doc.documentElement.dataset.cwTheme = theme;
    doc.getElementById(theme === 'original' ? 'cw-theme-flat-css' : 'cw-theme-original-css')?.remove();
    const bootstrap = doc.createElement('script');
    bootstrap.textContent = 'window.CW={AuthState:{read:()=>({isAdmin:true,permissions:{write:true}})},Meta:{peek:()=>null,batch:async()=>null}};';
    doc.body.append(bootstrap);
    for (const path of ['helpers/mobile-experience', 'helpers/card-actions', 'helpers/selection-bar', 'helpers/profile-datetime', 'helpers/month-bar', 'helpers/icon-select', 'helpers/ui-layout', 'helpers/account-menu', 'js/profile-page']) {
      const script = doc.createElement('script');
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return '<!doctype html>' + doc.documentElement.outerHTML;
  }, {source:template, theme});
  await page.route('https://history.test/**', async (route) => {
    const url = new URL(route.request().url()), path = url.pathname;
    if (path.startsWith('/assets/')) {
      try { return route.fulfill({body:await readFile(new URL('..' + path, import.meta.url)), contentType:path.endsWith('.css') ? 'text/css' : path.endsWith('.woff2') ? 'font/woff2' : path.endsWith('.svg') ? 'image/svg+xml' : 'text/javascript'}); }
      catch { return route.fulfill({status:404, body:''}); }
    }
    if (path.startsWith('/art/')) return route.fulfill({contentType:'image/svg+xml', body:'<svg xmlns="http://www.w3.org/2000/svg" width="400" height="600"><rect width="400" height="600" fill="#243c57"/><circle cx="200" cy="200" r="100" fill="#447a89"/><path d="M0 600L200 250L400 600" fill="#c89162"/></svg>'});
    if (path.startsWith('/api/')) {
      state.queries.push({path, params:Object.fromEntries(url.searchParams)});
      if (state.hold) await state.hold;
      const type = url.searchParams.get('type') || 'all', search = (url.searchParams.get('search') || '').toLowerCase();
      const gaps = url.searchParams.get('coverage') === 'partial';
      const matches = data.filter((item) => (!search || `${item.series_title || ''} ${item.title}`.toLowerCase().includes(search)) && (!gaps || item.missing.length));
      const shows = (rows) => Object.values(rows.filter((item) => item.series_title).reduce((groups, item) => {
        groups[item.series_title] ||= {...item, key:`show:${item.series_title}`, type:'show', title:item.series_title, series_title:undefined, season:undefined, episode:undefined, episodes_watched:0, last_season:item.season, last_episode:item.episode};
        groups[item.series_title].episodes_watched += 1;
        return groups;
      }, {}));
      const list = type === 'show' && path === '/api/profile/history' ? shows(matches) : matches.filter((item) => type === 'all' || (type === 'anime' ? !!item.ids.show_ids?.mal : type === 'show' ? !!item.series_title : item.type === type));
      const counts = {all:data.length, movie:data.filter((item) => item.type === 'movie').length, episode:data.filter((item) => item.type === 'episode').length, show:shows(data).length, anime:data.filter((item) => item.ids.show_ids?.mal).length};
      const endpoints = ['PLEX', 'TRAKT'].map((provider) => ({provider, instance:'default', count:data.filter((item) => item.present.some((ref) => ref.provider === provider)).length, missing:data.filter((item) => item.missing.some((ref) => ref.provider === provider)).length}));
      if (path === '/api/profile/history/journal') return route.fulfill({json:journal(url.searchParams, list)});
      if (path === '/api/profile/history') {
        const size = Number(url.searchParams.get('page_size') || 48), count = Math.max(1, Math.ceil(list.length / size));
        let current = Number(url.searchParams.get('page') || 1);
        const month = url.searchParams.get('month');
        if (month) {
          const at = list.findIndex((item) => dayOf(item.sort_epoch).slice(0, 7) <= month);
          if (at >= 0) current = Math.floor(at / size) + 1;
        }
        const months = {};
        list.forEach((item) => { const key = dayOf(item.sort_epoch).slice(0, 7); months[key] = (months[key] || 0) + 1; });
        return route.fulfill({json:{ok:true, source:'synced', items:list.slice((current - 1) * size, current * size), total:list.length, counts, endpoints, page:current, page_size:size, page_count:count, months:Object.keys(months).sort().reverse().map((key) => ({month:key, count:months[key]}))}});
      }
      return route.fulfill({json:{ok:true}});
    }
    return route.fulfill({contentType:'text/html', body:html});
  });
  await page.goto('https://history.test/history');
  await page.locator('#my-history-feed .cw-hist-row').first().waitFor();
  await page.locator('#my-history-rail .cw-journal-period').waitFor();
  await page.evaluate(() => document.fonts.ready);
  return {page, state};
}

const history = (state) => state.queries.filter((query) => query.path === '/api/profile/history');
const journals = (state) => state.queries.filter((query) => query.path === '/api/profile/history/journal');

test('My history is a separate page with Hub list rows grouped by month and day', async (t) => {
  const {page, state} = await fixture(t, 'flat-dark', 1440);
  assert.equal(await page.locator('html').getAttribute('data-cw-page'), 'history');
  assert.equal(await page.locator('#profile-hero, .cw-profile-tabs, #profile-panel-history').count(), 0);
  assert.equal(await page.locator('#my-history-title').textContent(), 'My history');
  const row = page.locator('#my-history-feed .cw-hist-row.cw-mrow').first();
  assert.match(await row.locator('.cw-tl-title-line').textContent(), /The Institute\s*S02E01/);
  assert.match(await row.locator('.cw-hist-cell--when').textContent(), /Watched.*\d.*ago/);
  assert.equal(await row.locator('.cw-hist-cell--where [data-hub-details]').count(), 1);
  assert.equal(await row.locator('.cw-hist-cell--when .cw-rewatch-stamp').count(), 1);
  assert.equal(await page.locator('#my-history-feed .cw-rewatch-stamp').count(), 1);
  const firstMonth = page.locator('.cw-journal-month').first();
  const monthTotal = plays.filter((item) => dayOf(item.sort_epoch).slice(0, 7) === dayOf(now).slice(0, 7)).length;
  assert.match(await firstMonth.locator('.cw-journal-month-head span').textContent(), new RegExp(`${monthTotal} play`));
  const firstDay = page.locator('.cw-journal-day').first();
  assert.equal(await firstDay.getAttribute('data-journal-day'), dayOf(plays[0].sort_epoch));
  assert.equal(await firstDay.locator('.cw-journal-date strong').textContent(), String(Number(dayOf(plays[0].sort_epoch).slice(8))));
  assert.equal(history(state)[0].params.source, 'synced');
  assert.equal(journals(state)[0].params.display_tz, 'UTC');
  assert.equal(journals(state)[0].params.period, 'week');
  assert.equal(await page.locator('.cw-journal-period-switch [aria-pressed="true"]').textContent(), 'Week');
  assert.equal(await page.locator('.cw-journal-period-title strong').textContent(), 'Last 7 days');
  const week = Array.from({length:7}, (_, offset) => shiftDay(dayOf(now), offset - 6));
  assert.equal(await page.locator('.cw-journal-chart--week .cw-journal-cell').count(), 7);
  assert.equal(await page.locator('.cw-journal-chart--week button.cw-journal-cell').count(), week.filter((day) => plays.some((item) => dayOf(item.sort_epoch) === day)).length);
  const newest = new Set(plays.filter((item) => dayOf(item.sort_epoch) === dayOf(plays[0].sort_epoch)).map((item) => item.series_title || item.key));
  assert.equal(await page.locator('.cw-journal-peek-cover').count(), Math.min(6, newest.size));
  assert.match(await page.locator('.cw-journal-change').textContent(), /\d+%/);
  assert.equal(await page.locator('.cw-journal-ribbon, .cw-journal-year-value, .cw-journal-clock').count(), 0);
  assert.equal(await row.locator('.cw-mrow-note, .cw-hist-rewatch').count(), 0);
  assert.equal(await firstDay.locator('.cw-journal-items > .cw-journal-milestone[data-kind="plays"] > span:last-child').textContent(), 'Play #100');
  assert.equal(await firstDay.locator('.cw-journal-date img, .cw-journal-date .cw-hist-provider').count(), 0);
});

test('My history loads more plays while scrolling and filters by type and search', async (t) => {
  const {page, state} = await fixture(t, 'flat-dark', 1440);
  assert.equal(await page.locator('#my-history-feed .cw-hist-row').count(), 48);
  await page.locator('#my-history-more').scrollIntoViewIfNeeded();
  await page.waitForFunction(() => document.querySelectorAll('#my-history-feed .cw-hist-row').length === 70);
  assert.equal(await page.locator('#my-history-more').isHidden(), true);
  assert.equal(await page.locator('#my-history-feed [data-timeline-key]').evaluateAll((nodes) => new Set(nodes.map((node) => node.dataset.timelineKey)).size), 70);
  await page.locator('[data-my-history-type="movie"]').click();
  await page.waitForFunction(() => { const rows = [...document.querySelectorAll('#my-history-feed .cw-hist-row')]; return rows.length === 28 && rows.every((node) => !node.querySelector('.cw-collection-pill')); });
  assert.equal(history(state).at(-1).params.type, 'movie');
  assert.equal(journals(state).at(-1).params.type, 'movie');
  assert.equal(await page.locator('[data-my-history-type="movie"]').getAttribute('aria-pressed'), 'true');
  await page.locator('#my-history-search').fill('arrival');
  await page.waitForFunction(() => { const names = [...document.querySelectorAll('#my-history-feed .cw-tl-title-line strong')].map((node) => node.textContent); return names.length === 14 && names.every((name) => name === 'Arrival'); });
  assert.equal(history(state).at(-1).params.search, 'arrival');
});

test('My history month calendar jumps to an older day and returns to the newest plays', async (t) => {
  const {page, state} = await fixture(t, 'flat-dark', 1440);
  const day = dayOf(plays.at(-1).sort_epoch);
  await page.locator('[data-period-kind="month"]').click();
  await page.locator('.cw-journal-calendar').waitFor();
  if (day.slice(0, 7) !== dayOf(now).slice(0, 7)) {
    await page.locator('[data-period-motion="back"]').click();
    await page.waitForFunction((value) => document.querySelector('[data-period-motion="forward"]:not([disabled])') && document.querySelector(`.cw-journal-calendar [data-journal-jump="${value}"]`), day);
  }
  assert.equal(journals(state).at(-1).params.period, 'month');
  await page.locator(`.cw-journal-calendar button[data-journal-jump="${day}"]`).click();
  await page.locator(`.cw-journal-day[data-journal-day="${day}"]`).waitFor();
  await page.waitForFunction((value) => document.querySelector(`.cw-journal-day[data-journal-day="${value}"] .cw-journal-milestone[data-kind="first"]`), day);
  assert.ok(history(state).some((query) => query.params.month === day.slice(0, 7)));
  await page.locator('#my-history-newest').waitFor({state:'visible'});
  await page.locator('#my-history-newest').click();
  await page.locator(`.cw-journal-day[data-journal-day="${dayOf(plays[0].sort_epoch)}"]`).waitFor();
  await page.locator('#my-history-newest').waitFor({state:'hidden'});
});

test('My history opens row actions from the coverage button', async (t) => {
  const {page} = await fixture(t, 'flat-dark', 1440);
  await page.locator('#my-history-feed .cw-hist-row').first().locator('[data-hub-details]').click();
  assert.ok(await page.locator('.cw-card-action-menu [role="menuitem"]').count() > 0);
});

for (const width of [1440, 390]) test(`Card menus separate the CW Tracker group and the delete action at ${width}px`, async (t) => {
  const {page} = await fixture(t, 'flat-dark', width);
  const anchor = page.locator('#my-history-feed .cw-hist-row').first().locator('[data-hub-details]');
  await anchor.evaluate((node) => {
    const ran = window.__menuRan = [];
    window.CW.CardActions.open(node, [
      {label:'Details', icon:'info', run:() => ran.push('details')},
      {label:'Where', icon:'call_split', run:() => ran.push('where')},
      {section:'CW Tracker', image:'/assets/img/CROSSWATCH.svg'},
      {label:'Set status', icon:'flag', run:() => ran.push('status')},
      {label:'My notes', icon:'sticky_note_2', run:() => ran.push('notes')},
      {label:'Remove watches', icon:'delete', danger:true, run:() => ran.push('remove')},
    ], {title:'Title'});
  });
  const menu = page.locator('.cw-card-action-menu:popover-open');
  await menu.waitFor();
  const shape = await menu.locator('.cw-card-action-items').evaluate((items) => [...items.children].map((node) => node.matches('.cw-card-action-sep') ? 'sep' : node.matches('.cw-card-action-group') ? `group:${node.getAttribute('aria-label')}:${node.querySelectorAll('[role="menuitem"]').length}` : node.lastElementChild.textContent));
  assert.deepEqual(shape, ['Details', 'Where', 'sep', 'group:CW Tracker:2', 'sep', 'Remove watches']);
  assert.equal(await menu.locator('.cw-card-action-sep').first().getAttribute('role'), 'separator');
  const look = await menu.locator('.cw-card-action-group').evaluate((node) => ({border:getComputedStyle(node).borderTopWidth, label:getComputedStyle(node.querySelector('.cw-card-action-section')).color, text:getComputedStyle(node.querySelector('button')).color}));
  assert.equal(look.border, '1px');
  assert.notEqual(look.label, look.text);
  await page.keyboard.press('End');
  assert.equal(await page.evaluate(() => document.activeElement?.textContent.trim().endsWith('Remove watches')), true);
  await page.keyboard.press('Enter');
  await page.waitForFunction(() => window.__menuRan.join() === 'remove');
});

for (const theme of ['flat-dark', 'flat-light', 'original']) test(`${theme}: My history fits at desktop, tablet and phone widths`, async (t) => {
  for (const width of [1440, 1000, 390]) {
    const {page} = await fixture(t, theme, width);
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
    assert.ok(overflow <= 1, `${theme} ${width} overflows by ${overflow}px`);
    const row = await page.locator('#my-history-feed .cw-hist-row').first().boundingBox();
    assert.ok(row.width > 280, `${theme} ${width} row is ${row.width}px`);
    if (process.env.CW_PROFILE_SCREENSHOTS) {
      await mkdir(process.env.CW_PROFILE_SCREENSHOTS, {recursive:true});
      await page.waitForTimeout(300);
      await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-${theme}-${width}.png`});
      await page.evaluate(() => window.scrollTo(0, document.querySelector('.cw-journal-day:nth-of-type(3)').getBoundingClientRect().top + scrollY - 40));
      await page.waitForTimeout(300);
      await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-${theme}-${width}-scrolled.png`});
    }
  }
});

test('Phones can pin My history as a shortcut while the More sheet keeps its fixed rows', async (t) => {
  const {page} = await fixture(t, 'flat-dark', 390);
  await page.locator('#cw-mobile-more').click();
  assert.equal(await page.locator('#cw-mobile-navigation a[data-mobile-route="history"]').count(), 0);
  assert.equal(await page.locator('#cw-mobile-navigation #tab-profile').isVisible(), true);
  if (process.env.CW_PROFILE_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-more-390.png`});
  await page.route('**/api/profile', (route) => route.fulfill({json:savedLayout(['history']).save()}));
  await page.evaluate(() => localStorage.setItem('cw.mobile.shortcuts.v1', JSON.stringify(['history'])));
  await page.reload();
  await page.locator('#my-history-feed .cw-hist-row').first().waitFor();
  const pinned = page.locator('#cw-mobile-bottom-nav a[data-mobile-route="history"]');
  assert.equal(await pinned.getAttribute('aria-current'), 'page');
  assert.equal(await page.locator('#cw-mobile-more').evaluate((node) => node.classList.contains('is-current')), false);
});

test('My history rail taller than the window scrolls until its last card is visible', async (t) => {
  const {page} = await fixture(t, 'flat-dark', 1440);
  await page.setViewportSize({width:1440, height:620});
  const rail = page.locator('#my-history-rail');
  await page.waitForFunction(() => document.querySelector('#my-history-rail').getBoundingClientRect().height > innerHeight);
  await page.evaluate(() => window.scrollTo(0, 2400));
  await page.waitForTimeout(100);
  const box = await page.locator('.cw-journal-facts').boundingBox();
  assert.ok(box.y + box.height <= 620, `facts end at ${box.y + box.height}px`);
  assert.ok(await rail.evaluate((node) => node.getBoundingClientRect().top < 0));
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.setViewportSize({width:1440, height:1400});
  await page.waitForTimeout(100);
  await page.evaluate(() => window.scrollTo(0, 1200));
  await page.waitForTimeout(100);
  assert.equal(Math.round(await rail.evaluate((node) => node.getBoundingClientRect().top)), 76);
});

test('My history filters Shows and Anime and shows type counts', async (t) => {
  const {page, state} = await fixture(t, 'flat-dark', 1440);
  const counts = await page.locator('[data-my-history-type]').evaluateAll((nodes) => Object.fromEntries(nodes.map((node) => [node.dataset.myHistoryType, node.querySelector('[data-my-history-count]').textContent])));
  assert.deepEqual(counts, {all:'70', movie:'28', show:'3', episode:'42', anime:'14'});
  await page.locator('[data-my-history-type="show"]').click();
  await page.waitForFunction(() => document.querySelectorAll('#my-history-feed .cw-hist-row').length === 3);
  assert.match(await page.locator('#my-history-feed .cw-hist-row').first().locator('.cw-mrow-note').textContent(), /episodes? watched/);
  await page.locator('[data-my-history-type="anime"]').click();
  await page.waitForFunction(() => { const names = [...document.querySelectorAll('#my-history-feed .cw-tl-title-line strong')].map((node) => node.textContent); return names.length === 14 && names.every((name) => name === 'Frieren'); });
  assert.equal(history(state).at(-1).params.type, 'anime');
  assert.equal(journals(state).at(-1).params.type, 'anime');
  const tabs = await page.locator('.cw-my-history-types').boundingBox();
  const active = await page.locator('[data-my-history-type="anime"]').boundingBox();
  assert.ok(active.y >= tabs.y && active.y + active.height <= tabs.y + tabs.height, 'active tab stays inside the group');
});

test('My history has no Gaps filter and never asks for partial coverage', async (t) => {
  const {page, state} = await fixture(t, 'flat-dark', 1440);
  assert.equal(await page.locator('#my-history-gaps, .cw-my-history-gaps').count(), 0);
  await page.locator('[data-my-history-type="movie"]').click();
  await page.waitForFunction(() => document.querySelectorAll('#my-history-feed .cw-hist-row').length === 28);
  assert.ok(state.queries.every((query) => query.params.coverage === undefined));
});

test('My history folds a binge of one show on one day into an expandable row', async (t) => {
  const evening = Math.floor(now / 86400) * 86400 - 3 * 86400 + 20 * 3600;
  const episode = (number, epoch) => ({key:`episode:tmdb:90${number}:${epoch}`, type:'episode', title:`Part ${number}`, series_title:'Andor', year:2022, season:1, episode:number, ids:{tmdb:`90${number}`}, tmdb:`90${number}`, show_ids:{tmdb:'83867'}, sort_epoch:epoch, watch_count:1, watch_epochs:[epoch], present:[{provider:'PLEX', instance:'default'}], missing:number === 2 ? [{provider:'TRAKT', instance:'default'}] : []});
  const movie = (title, epoch) => ({key:`movie:tmdb:${title}`, type:'movie', title, year:2020, ids:{tmdb:title}, tmdb:title, sort_epoch:epoch, watch_count:1, watch_epochs:[epoch], present:[{provider:'PLEX', instance:'default'}, {provider:'TRAKT', instance:'default'}], missing:[]});
  const data = [movie('Tenet', evening + 3600), episode(4, evening), episode(3, evening - 2700), episode(2, evening - 5400), episode(1, evening - 8100), movie('Heat', evening - 10800), episode(5, evening - 86400)];
  const {page} = await fixture(t, 'flat-dark', 1440, data);
  const binge = page.locator('#my-history-feed .cw-journal-binge');
  assert.equal(await binge.count(), 1);
  assert.equal(await binge.locator('.cw-tl-title-line strong').textContent(), 'Andor');
  assert.equal(await binge.locator('.cw-collection-pill').textContent(), 'S01E01–E04');
  assert.match(await binge.locator('.cw-mrow-meta').textContent(), /^4 episodes · .+–.+/);
  const nested = page.locator('#my-history-feed .cw-journal-binge-items');
  assert.equal(await nested.isHidden(), true);
  const toggle = binge.locator('[data-binge-toggle]');
  assert.equal(await toggle.getAttribute('aria-expanded'), 'false');
  await toggle.click();
  assert.equal(await nested.isVisible(), true);
  assert.equal(await page.locator('#my-history-feed .cw-journal-group.is-open').count(), 1);
  assert.equal(await nested.locator('.cw-hist-row').count(), 4);
  assert.equal(await page.locator('#my-history-feed [data-binge-toggle]').getAttribute('aria-expanded'), 'true');
  const day = page.locator(`.cw-journal-day[data-journal-day="${dayOf(evening)}"]`);
  assert.equal(await day.locator('.cw-journal-group').count(), 3);
  if (process.env.CW_PROFILE_SCREENSHOTS) {
    await mkdir(process.env.CW_PROFILE_SCREENSHOTS, {recursive:true});
    await day.scrollIntoViewIfNeeded();
    await page.waitForTimeout(300);
    await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-binge-1440.png`});
  }
});

test('My history period card shows covers on hover, steps back and drills from year into month', async (t) => {
  const {page, state} = await fixture(t, 'flat-dark', 1440);
  const today = dayOf(now);
  const day = Array.from({length:6}, (_, offset) => shiftDay(today, offset - 6)).reverse().find((value) => plays.some((item) => dayOf(item.sort_epoch) === value));
  const bar = page.locator(`.cw-journal-chart--week [data-period-bucket="${day}"]`);
  await bar.hover();
  assert.equal(await bar.evaluate((node) => node.classList.contains('is-peek')), true);
  const titles = new Set(plays.filter((item) => dayOf(item.sort_epoch) === day).map((item) => item.series_title || item.key));
  assert.equal(await page.locator('.cw-journal-peek-cover').count(), Math.min(6, titles.size));
  assert.match(await page.locator('.cw-journal-peek-label').textContent(), new RegExp(`${Number(day.slice(8))}.*play`));
  if (process.env.CW_PROFILE_SCREENSHOTS) await page.locator('.cw-journal-period').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-period-week.png`});
  assert.equal(await page.locator('[data-period-motion="forward"]').isDisabled(), true);
  await page.locator('[data-period-motion="back"]').click();
  await page.waitForFunction(() => !document.querySelector('[data-period-motion="forward"]').disabled);
  assert.equal(journals(state).at(-1).params.anchor, shiftDay(today, -7));
  assert.notEqual(await page.locator('.cw-journal-period-title strong').textContent(), 'Last 7 days');
  await page.locator('[data-period-motion="forward"]').click();
  await page.waitForFunction(() => document.querySelector('.cw-journal-period-title strong').textContent === 'Last 7 days');
  await page.locator('[data-period-kind="year"]').click();
  await page.locator('.cw-journal-chart--year').waitFor();
  assert.equal(await page.locator('.cw-journal-chart--year .cw-journal-cell').count(), 12);
  if (process.env.CW_PROFILE_SCREENSHOTS) await page.locator('.cw-journal-period').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-period-year.png`});
  await page.locator(`[data-period-open="${today.slice(0, 7)}-01"]`).click();
  await page.locator('.cw-journal-calendar').waitFor();
  assert.equal(journals(state).at(-1).params.anchor, `${today.slice(0, 7)}-01`);
  assert.equal(await page.locator('.cw-journal-period-switch [aria-pressed="true"]').textContent(), 'Month');
  assert.equal(await page.locator('.cw-journal-calendar .cw-journal-cell:not(.is-pad)').count(), new Date(Date.UTC(Number(today.slice(0, 4)), Number(today.slice(5, 7)), 0)).getUTCDate());
  assert.ok(await page.locator('.cw-journal-calendar button .cw-journal-cell-art').count() > 0);
  if (process.env.CW_PROFILE_SCREENSHOTS) await page.locator('.cw-journal-period').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-period-month.png`});
});

test('My history period card caps covers at six with a more count', async (t) => {
  const base = Math.floor(now / 86400) * 86400 + 60;
  const data = Array.from({length:8}, (_, index) => ({key:`movie:tmdb:${700 + index}`, type:'movie', title:`Film ${index + 1}`, year:2020, ids:{tmdb:String(700 + index)}, tmdb:String(700 + index), sort_epoch:Math.min(now - 60, base + index * 60), watch_count:1, watch_epochs:[], present:[{provider:'PLEX', instance:'default'}], missing:[]})).reverse();
  const {page} = await fixture(t, 'flat-dark', 1440, data);
  assert.equal(await page.locator('.cw-journal-peek-cover').count(), 6);
  assert.equal(await page.locator('.cw-journal-peek-more').textContent(), '+2 more');
});

test('Phones show a day covers on the first tap and jump on the second', async (t) => {
  const {page} = await fixture(t, 'flat-dark', 390);
  const today = dayOf(now);
  const day = Array.from({length:6}, (_, offset) => shiftDay(today, offset - 6)).find((value) => plays.some((item) => dayOf(item.sort_epoch) === value));
  const bar = page.locator(`.cw-journal-chart--week button[data-period-bucket="${day}"]`);
  await bar.tap();
  await page.waitForTimeout(150);
  assert.equal(await bar.evaluate((node) => node.classList.contains('is-peek')), true);
  assert.equal(await page.locator('.cw-journal-day.is-flash').count(), 0);
  await bar.tap();
  await page.locator(`.cw-journal-day.is-flash[data-journal-day="${day}"]`).waitFor();
});

test('Rewatch dates show in a tooltip from the icon before the watch date', async (t) => {
  const {page} = await fixture(t, 'flat-dark', 1440);
  const stamp = page.locator('#my-history-feed .cw-hist-row').first().locator('.cw-rewatch-stamp');
  assert.match(await stamp.getAttribute('aria-label'), /^Watched 2 times: /);
  await stamp.hover();
  const tip = page.locator('.cw-rewatch-tip');
  await tip.waitFor();
  assert.equal(await tip.locator('.cw-rewatch-tip-head strong').textContent(), 'Watched 2 times');
  const rows = await tip.locator('li').evaluateAll((nodes) => nodes.map((node) => [node.className, node.querySelector('b').textContent, node.querySelector('span').textContent, node.querySelector('small').textContent]));
  const full = (epoch) => new Intl.DateTimeFormat('en-US', {day:'numeric', month:'short', year:'numeric', hour:'2-digit', minute:'2-digit', second:'2-digit', timeZone:'UTC'}).format(new Date(epoch * 1000));
  assert.deepEqual(rows, [['is-current', '2', full(now - 4 * 3600), 'this play'], ['', '1', full(now - 400 * 86400), '1y ago']]);
  const box = await tip.boundingBox(), anchor = await stamp.boundingBox();
  assert.ok(box.y + box.height <= anchor.y, 'tooltip sits above the icon');
  if (process.env.CW_PROFILE_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-rewatch-tip.png`, clip:{x:box.x - 40, y:box.y - 20, width:box.width + 400, height:box.height + 120}});
  await page.mouse.move(5, 5);
  assert.equal(await tip.isHidden(), true);
});

test('Phones open the rewatch tooltip with a tap without opening the title', async (t) => {
  const {page} = await fixture(t, 'flat-dark', 390);
  const stamp = page.locator('#my-history-feed .cw-hist-row').first().locator('.cw-rewatch-stamp');
  await stamp.tap();
  const tip = page.locator('.cw-rewatch-tip');
  await tip.waitFor();
  assert.equal(await tip.locator('li').count(), 2);
  const box = await tip.boundingBox();
  assert.ok(box.x >= 0 && box.x + box.width <= 390, 'tooltip stays on screen');
  assert.equal(await page.locator('.cw-card-action-menu, [role="dialog"]:visible').count(), 0);
  await page.locator('#my-history-title').tap();
  assert.equal(await tip.isHidden(), true);
});

test('My history repaints the last plays and Week card instantly on a revisit', async (t) => {
  const {page, state} = await fixture(t, 'flat-dark', 1440);
  const first = await page.locator('#my-history-feed .cw-hist-row').count();
  state.hold = new Promise((resolve) => { state.release = resolve; });
  t.after(() => state.release?.());
  await page.reload();
  await page.locator('#my-history-feed .cw-hist-row').first().waitFor();
  await page.locator('#my-history-rail .cw-journal-period').waitFor();
  assert.equal(await page.locator('#my-history-feed .cw-hist-row').count(), first);
  assert.equal(await page.locator('#my-history-feed .cw-profile-skel, #my-history-rail .is-loading').count(), 0);
  assert.equal(await page.locator('.cw-journal-period-title strong').textContent(), 'Last 7 days');
  const pending = history(state).length;
  state.release();
  state.hold = null;
  await page.waitForFunction((count) => document.querySelectorAll('#my-history-feed .cw-hist-row').length === count, first);
  assert.ok(history(state).length >= pending);
});

for (const width of [1440, 390]) test(`My history shows a back to top pill and an updating note at ${width}px`, async (t) => {
  const {page, state} = await fixture(t, 'flat-dark', width);
  const top = page.locator('#my-history-newest');
  assert.equal(await top.isHidden(), true);
  await page.evaluate(() => window.scrollTo(0, innerHeight * 2.2));
  await top.waitFor({state:'visible'});
  assert.equal(await top.locator('[data-my-history-top-label]').textContent(), 'Back to top');
  const box = await top.boundingBox();
  assert.ok(Math.abs(box.x + box.width / 2 - width / 2) <= 8, 'pill is centred');
  const nav = await page.locator('#cw-mobile-bottom-nav').boundingBox().catch(() => null);
  if (nav && nav.height) assert.ok(box.y + box.height <= nav.y, 'pill sits above the bottom bar');
  if (process.env.CW_PROFILE_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/my-history-top-${width}.png`});
  await top.click();
  await top.waitFor({state:'hidden'});
  assert.equal(await page.evaluate(() => scrollY), 0);
  state.hold = new Promise((resolve) => { state.release = resolve; });
  t.after(() => state.release?.());
  await page.locator('[data-my-history-type="movie"]').click();
  await page.locator('#my-history-updating').waitFor({state:'visible'});
  assert.equal(await page.locator('#my-history-updating').textContent(), 'Updating…');
  state.release();
  state.hold = null;
  await page.locator('#my-history-updating').waitFor({state:'hidden'});
});

test('My history shows ratings on posters and switches to a poster view per month', async (t) => {
  const remakes = [1972, 2002].map((year, index) => ({key:`movie:solaris:${year}`, type:'movie', title:'Solaris', year, ids:{}, sort_epoch:now - 2 * 3600 - index * 60, watch_count:1, watch_epochs:[now - 2 * 3600 - index * 60], present:[{provider:'PLEX', instance:'default'}], missing:[]}));
  const rated = [...remakes, ...plays.map((item, index) => item.title === 'Arrival' ? {...item, tmdb:'329865', ...(index === 1 ? {user_rating:8} : {})} : item)];
  const {page, state} = await fixture(t, 'flat-dark', 1440, rated);
  const row = page.locator('#my-history-feed [data-timeline-key="movie:tmdb:2"]');
  assert.equal(await row.locator('.cw-hist-cell--art .cw-journal-score').textContent(), '8');
  assert.match(await row.locator('.cw-hist-cell--art').getAttribute('aria-label'), /Arrival · Rated 8\/10$/);
  assert.equal((await row.locator('.cw-hist-cell--type').textContent()).trim(), '');
  assert.equal(await page.locator('[data-my-history-view="list"]').getAttribute('aria-pressed'), 'true');
  await page.locator('[data-my-history-view="posters"]').click();
  await page.locator('#my-history-feed .cw-journal-poster').first().waitFor();
  assert.equal(await page.locator('#my-history-feed .cw-hist-row').count(), 0);
  assert.equal(await page.locator('[data-my-history-view="posters"]').getAttribute('aria-pressed'), 'true');
  const month = dayOf(now).slice(0, 7);
  await page.waitForLoadState('networkidle');
  const pages = Math.max(...history(state).map((query) => Number(query.params?.page || query.page || 1)));
  const loaded = rated.slice(0, 48 * pages).filter((item) => dayOf(item.sort_epoch).slice(0, 7) === month);
  const unique = new Set(loaded.map((item) => item.series_title ? `show:${item.show_ids.tmdb}` : `movie:${item.tmdb || `${item.title}|${item.year}`}`));
  const first = page.locator(`.cw-journal-month[data-journal-section="${month}"]`);
  assert.equal(await first.locator('.cw-journal-poster').count(), unique.size);
  assert.equal(await first.locator('.cw-journal-poster[aria-label^="Solaris"]').count(), 2);
  const arrival = first.locator('.cw-journal-poster[aria-label^="Arrival"]');
  assert.equal(await arrival.count(), 1);
  assert.equal(await arrival.locator('.cw-journal-score').textContent(), '8');
  assert.match(await arrival.getAttribute('aria-label'), /Rated 8\/10$/);
  const arrivalPlays = loaded.filter((item) => item.title === 'Arrival').length;
  if (arrivalPlays > 1) assert.equal(await arrival.locator('.cw-journal-poster-count').textContent(), `${arrivalPlays}×`);
  await page.evaluate(() => { window.CW.ProfileMediaModal = {canOpen:() => true, open:async (item) => { window.__opened = item; }}; });
  await first.locator('.cw-journal-poster[aria-label^="The Institute"]').click();
  const opened = await page.evaluate(() => window.__opened);
  const institute = loaded.find((item) => item.series_title === 'The Institute');
  assert.equal(opened.type, 'show');
  assert.equal(opened.title, 'The Institute');
  assert.equal(String(opened.tmdb), String(institute.show_ids.tmdb));
  assert.equal(opened.detail_view, null);
  assert.equal(await page.evaluate(() => localStorage.getItem('cw.history.view')), 'posters');
  await page.locator('[data-my-history-view="list"]').click();
  await page.locator('#my-history-feed .cw-hist-row').first().waitFor();
  assert.equal(await page.locator('#my-history-feed .cw-journal-poster').count(), 0);
  assert.equal(await page.locator('#my-history-feed .cw-journal-score').count(), 1);
});

test('Phones keep the history view switch on the search row', async (t) => {
  for (const width of [390, 1000]) {
    const {page} = await fixture(t, 'flat-light', width);
    const search = await page.locator('.cw-my-history-search').boundingBox();
    const views = await page.locator('.cw-my-history-views').boundingBox();
    const types = await page.locator('.cw-my-history-types').boundingBox();
    assert.ok(Math.abs((search.y + search.height / 2) - (views.y + views.height / 2)) < 2, `width ${width}`);
    assert.ok(views.x > search.x + search.width, `width ${width}`);
    assert.ok(views.x + views.width <= width, `width ${width}`);
    assert.ok(types.y >= search.y + search.height, `width ${width}`);
  }
});
