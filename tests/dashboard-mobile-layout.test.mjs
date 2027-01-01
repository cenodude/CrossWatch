/* tests/dashboard-mobile-layout.test.mjs */
/* CrossWatch - Sync page and Hub widgets read the saved layout of the account */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import './i18n-vm-setup.mjs';

const source = readFileSync(new URL('../assets/js/dashboard-widgets.js', import.meta.url), 'utf8');

function readLayout(saved, hub = false) {
  const context = vm.createContext({
    document: {readyState: 'loading', getElementById: id => hub && id === 'profile-hero' ? {} : null, querySelector: () => null, addEventListener() {}},
    window: {
      matchMedia: () => ({matches: false}),
      dispatchEvent() {},
      addEventListener() {},
      CW: saved && {UILayout: {get: (device, surface) => saved[surface], hidden: (surface, key) => !!saved[surface]?.hidden?.includes(key)}},
    },
    localStorage: {getItem: () => null, setItem() {}},
    CustomEvent: class {},
  });
  vm.runInContext(source.replace(/\}\)\(\);\s*$/, 'window.layoutTest = readLayout;})();'), context);
  return JSON.parse(JSON.stringify(context.window.layoutTest()));
}

test('the Sync page uses the saved order, sizes, views and hidden widgets', () => {
  const layout = readLayout({sync_widgets: {order: ['history', 'watchlist', 'ratings', 'scrobble'], hidden: ['scrobble'], size: {history: 'wide'}, view: {history: 'posters'}}});
  assert.deepEqual(layout.history, {order: 0, size: 'wide', view: 'posters', hidden: false});
  assert.deepEqual(layout.watchlist, {order: 1, size: 'large', view: 'cards', hidden: false});
  assert.equal(layout.scrobble.hidden, true);
});

test('the Hub follows its own layout and has no watchlist widget', () => {
  const layout = readLayout({sync_widgets: {order: [], hidden: ['history'], size: {history: 'large'}}, hub_overview: {hidden: ['ratings']}}, true);
  assert.equal(layout.watchlist, undefined);
  assert.deepEqual([layout.history.hidden, layout.history.size, layout.ratings.hidden], [false, 'small', true]);
});

test('without a saved layout every widget is shown', () => {
  assert.equal(Object.values(readLayout(null)).some(row => row.hidden), false);
});
