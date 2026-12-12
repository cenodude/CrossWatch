/* tests/header-first-paint.browser.mjs */
/* CrossWatch - The server sends the finished header, so the menu does not move while scripts load */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import test, {before, after} from 'node:test';
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {readFile} from 'node:fs/promises';
import {chromium} from 'playwright';
import {i18nHead, localeRoute} from './i18n-test-helper.mjs';

const rendered = JSON.parse(execFileSync('python', ['-c', `
import json, ui_frontend as ui
from cw_platform.config_base import load_config
from services import assistant
users = {'admin': {'is_admin': True, 'username': 'admin'}, 'reader': {'is_admin': False, 'username': 'reader', 'permissions': {'write': False, 'watchlist': False, 'playback': False}}, 'writer': {'is_admin': False, 'username': 'writer', 'permissions': {'write': True, 'watchlist': True, 'playback': True}}}
pages = {name: {'main': ui.get_index_html(include_admin=name == 'admin', user=user), 'hub': ui.get_hub_html(user)} for name, user in users.items()}
print(json.dumps({'pages': pages, 'mode': assistant.mode(assistant.settings(load_config() or {}))}))
`], {encoding:'utf8', maxBuffer:8*1024*1024}));

const CONTROLS = ['#tab-main', '#tab-profile', '#cw-desktop-more', '#tab-snapshots', '#tab-playlists', '#tab-tools', '#tab-settings', '#cw-ask-button', '#cw-notifications-button', '#cw-nav-profile-link'];
const SCRIPTS = ['helpers/mobile-experience', 'helpers/account-menu', 'helpers/mobile-settings', 'helpers/notifications', 'js/assistant-settings'];
let browser;
const assets = new Map();
before(async () => { browser = await chromium.launch({headless:true}); });
after(async () => { await browser?.close(); });

async function header(t, {role, shell, width, theme, scripts}) {
  const context = await browser.newContext({viewport:{width, height:900}, reducedMotion:'reduce'});
  t.after(() => context.close());
  const page = await context.newPage();
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  const html = await page.evaluate(({source, theme, head, scripts, list}) => {
    const doc = new DOMParser().parseFromString(source, 'text/html');
    doc.querySelectorAll('script').forEach(node => node.remove());
    doc.head.insertAdjacentHTML('afterbegin', head);
    doc.getElementById('cw-main-loading')?.remove();
    doc.documentElement.className = theme === 'original' ? 'cw-theme-original' : `cw-theme-${theme === 'flat-light' ? 'light' : 'dark'}`;
    if (theme !== 'original') doc.documentElement.dataset.cwTheme = theme;
    doc.getElementById(theme === 'original' ? 'cw-theme-flat-css' : 'cw-theme-original-css')?.remove();
    if (scripts) for (const path of list) {
      const script = doc.createElement('script');
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return '<!doctype html>' + doc.documentElement.outerHTML;
  }, {source:rendered.pages[role][shell], theme, head:i18nHead(), scripts, list:SCRIPTS.filter(path => role === 'admin' || path !== 'js/assistant-settings')});
  await page.route('https://header-paint.test/**', async route => {
    const path = new URL(route.request().url()).pathname;
    const locale = localeRoute(path);
    if (locale) return route.fulfill(locale);
    if (path.startsWith('/assets/')) {
      try {
        if (!assets.has(path)) assets.set(path, await readFile(new URL('..' + path, import.meta.url)));
        return route.fulfill({body:assets.get(path), contentType:path.endsWith('.css') ? 'text/css' : path.endsWith('.woff2') ? 'font/woff2' : path.endsWith('.svg') ? 'image/svg+xml' : 'text/javascript'});
      } catch { return route.fulfill({status:404, body:''}); }
    }
    if (path === '/api/assistant/settings') return route.fulfill({json:{ok:true, enabled:rendered.mode === 'full', base_url:'', model:'', has_key:false, ready:rendered.mode === 'full', wiki_help:rendered.mode !== 'off', mode:rendered.mode}});
    if (path.startsWith('/api/')) return route.fulfill({json:{ok:true}});
    return route.fulfill({contentType:'text/html', body:html});
  });
  await page.goto(`https://header-paint.test/${shell === 'main' ? '' : 'hub'}`);
  await page.evaluate(() => document.fonts.ready);
  if (scripts) await page.waitForFunction(() => !!window.CW?.Notifications && !!document.getElementById('cw-mobile-bottom-nav'));
  await page.waitForTimeout(150);
  const boxes = await page.evaluate(list => Object.fromEntries(list.map(selector => {
    const node = document.querySelector(selector);
    const box = node?.getBoundingClientRect();
    return [selector, box && box.width && box.height ? [Math.round(box.left), Math.round(box.top), Math.round(box.width), Math.round(box.height)] : null];
  })), CONTROLS);
  const counts = await page.evaluate(() => ({
    toggles: document.querySelectorAll('#cw-mobile-nav-toggle').length,
    panels: document.querySelectorAll('#cw-mobile-navigation').length,
    bells: document.querySelectorAll('#cw-notifications-button').length,
    asks: document.querySelectorAll('#cw-ask-button').length,
    more: document.querySelectorAll('#cw-desktop-more').length,
    icons: [...document.querySelectorAll('#cw-mobile-navigation .tab')].map(tab => tab.querySelectorAll(':scope > .cw-mobile-destination-icon').length),
    hints: [...document.querySelectorAll('#tab-tools, #tab-settings')].map(tab => tab.querySelectorAll('.cw-mobile-row-hint').length),
  }));
  assert.deepEqual(errors, []);
  return {boxes, counts};
}

const cases = [];
for (const role of ['admin', 'writer', 'reader']) for (const shell of ['main', 'hub']) for (const width of [1440, 1000]) cases.push({role, shell, width, theme:'flat-dark'});
cases.push({role:'admin', shell:'main', width:1440, theme:'original'}, {role:'admin', shell:'main', width:1440, theme:'flat-light'});

for (const item of cases) {
  test(`${item.theme} ${item.width} ${item.role} ${item.shell}: header controls stay in place when scripts run`, async t => {
    const plain = await header(t, {...item, scripts:false});
    const live = await header(t, {...item, scripts:true});
    assert.deepEqual(live.boxes, plain.boxes);
    assert.equal(live.counts.toggles, 1);
    assert.equal(live.counts.panels, 1);
    assert.equal(live.counts.bells, 1);
    assert.equal(live.counts.asks, item.role === 'admin' ? 1 : 0);
    assert.equal(live.counts.more, plain.counts.more);
    assert.ok(live.counts.icons.every(count => count <= 1));
    assert.ok(live.counts.hints.every(count => count === 1));
  });
}
