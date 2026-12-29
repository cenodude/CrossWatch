/* tests/import-export-navigation.test.mjs */
/* CrossWatch - Import and Export caller navigation tests */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {pageBackLink} from '../assets/js/page-return.js';
import './i18n-vm-setup.mjs';

const modals = readFileSync(new URL('../assets/js/modals.js', import.meta.url), 'utf8');
const importer = readFileSync(new URL('../assets/js/import-export/index.js', import.meta.url), 'utf8');
const interactive = readFileSync(new URL('../assets/js/interactive-sync.js', import.meta.url), 'utf8');

function fixture(href, mounted = true) {
  class BrowserLocation extends URL {
    get href() { return super.href; }
    set href(value) { super.href = new URL(value, super.href).href; }
  }
  const location = new BrowserLocation(href), navigations = [];
  const link = {setAttribute(key, value) { this[key] = value; }};
  const host = {querySelector: () => link};
  const context = {
    location, URLSearchParams, pageBackLink,
    window: {location, showTab: tab => navigations.push(tab)},
    document: {getElementById: () => mounted ? {} : null},
    history: {pushState(_state, _title, hash) { location.hash = hash; }},
    ModalRegistry: {close() {}},
  };
  vm.createContext(context);
  vm.runInContext(modals.slice(modals.indexOf('window.openExporter ='), modals.indexOf('window.openMaintenance =')), context);
  vm.runInContext(importer.slice(importer.indexOf('const esc ='), importer.indexOf('const human =')) +
    importer.slice(importer.indexOf('function updateBackLink('), importer.indexOf('let active;')), context);
  return {context, location, navigations, link, host, back() { context.updateBackLink(host); return link; }};
}

test('recovery shortcut retains the exact sync report and selected Plex instance', async () => {
  const caller = 'http://localhost/?main=1#interactive_sync?session=report-123';
  const f = fixture(caller);
  f.context.session = {pair: {source: 'SIMKL', target: 'PLEX', target_instance: 'second'}};
  f.context.name = 'recover-plex';
  const start = interactive.indexOf('    if (name === "recover-plex")');
  const end = interactive.indexOf('    if (name === "refresh")', start);
  vm.runInContext('(function () {' + interactive.slice(start, end) + '})()', f.context);
  await new Promise(resolve => setImmediate(resolve));
  const route = new URLSearchParams(f.location.hash.split('?')[1]);
  assert.equal(route.get('recovery'), '1');
  assert.equal(route.get('returnTo'), '/?main=1#interactive_sync?session=report-123');
  assert.equal(f.context.window.CW.pendingPlexRecovery.source_instance, 'second');
  assert.deepEqual(f.navigations, ['import_export']);
  assert.equal(f.back().href, '#interactive_sync?session=report-123');
  assert.match(f.link.innerHTML, /Interactive Sync$/);
  assert.equal(new URL(f.link.href, f.location.href).href, caller);
  const refreshed = fixture(f.location.href);
  assert.equal(refreshed.back().href, f.link.href);
});

test('reopening Import and Export preserves its original caller without a return loop', async () => {
  const f = fixture('http://localhost/#settings/maintenance');
  await f.context.window.openExporter();
  await f.context.window.openExporter({recovery: true});
  await f.context.window.openExporter();
  assert.equal(f.back().href, '#settings/maintenance');
  assert.match(f.link.innerHTML, /Maintenance$/);
  assert.equal(new URLSearchParams(f.location.hash.split('?')[1]).get('recovery'), '1');
});

test('navigation from another shell preserves the caller and opens the recovery tab', async () => {
  const f = fixture('http://localhost/profile', false);
  await f.context.window.openExporter({recovery: true});
  assert.equal(f.location.pathname, '/');
  assert.equal(f.location.search, '?main=1');
  assert.equal(f.back().href, '/profile');
  assert.match(f.link.innerHTML, /Profile$/);
});

test('direct recovery links and invalid return destinations use Main', () => {
  for (const returnTo of ['', 'https://example.com/', 'javascript:alert(1)', '/#import_export?recovery=1']) {
    const query = new URLSearchParams({recovery: '1', returnTo});
    const f = fixture('http://localhost/#import_export?' + query);
    assert.equal(f.back().href, '#main');
    assert.match(f.link.innerHTML, /Main$/);
  }
});

test('import/export styles wait for loading and reuse the ready stylesheet', async () => {
  const links = [];
  const context = vm.createContext({URL, window: {}, document: {
    createElement: () => ({remove() {}}), head: {appendChild(link) { links.push(link); }},
  }});
  const loader = importer.slice(importer.indexOf('let stylesReady;'), importer.indexOf('function updateBackLink('))
    .replace('import.meta.url', JSON.stringify('http://localhost/assets/js/import-export/index.js'));
  vm.runInContext(loader, context);
  let ready = false;
  const first = context.loadStyles();
  first.then(() => { ready = true; });
  assert.equal(context.loadStyles(), first);
  await Promise.resolve();
  assert.equal(ready, false);
  links[0].onload();
  assert.equal(await first, true);
  assert.equal(await context.loadStyles(), true);
  assert.equal(links.length, 1);
});

test('failed import/export stylesheet loads can retry', async () => {
  const links = [];
  const context = vm.createContext({URL, window: {}, document: {
    createElement: () => ({remove() { this.removed = true; }}), head: {appendChild(link) { links.push(link); }},
  }});
  const loader = importer.slice(importer.indexOf('let stylesReady;'), importer.indexOf('function updateBackLink('))
    .replace('import.meta.url', JSON.stringify('http://localhost/assets/js/import-export/index.js'));
  vm.runInContext(loader, context);
  const first = context.loadStyles();
  links[0].onerror();
  assert.equal(await first, false);
  assert.equal(links[0].removed, true);
  const retry = context.loadStyles();
  links[1].onload();
  assert.equal(await retry, true);
});

test('an already mounted page updates the back link when its caller changes', async () => {
  const f = fixture('http://localhost/#import_export?' + new URLSearchParams({returnTo: '/#editor'}));
  f.context.active = {host: f.host, openProvider() {}};
  const start = importer.indexOf('  async mount(host)');
  const end = importer.indexOf('    this.unmount();', start);
  vm.runInContext('globalThis.remount = async function(host) {' + importer.slice(importer.indexOf('\n', start), end) + '};', f.context);
  await f.context.remount(f.host);
  assert.equal(f.link.href, '#editor');
  f.location.hash = '#import_export?' + new URLSearchParams({returnTo: '/#interactive_sync?session=another'});
  await f.context.remount(f.host);
  assert.equal(f.link.href, '#interactive_sync?session=another');
});
