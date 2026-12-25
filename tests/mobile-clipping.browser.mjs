/* tests/mobile-clipping.browser.mjs */
/* CrossWatch - Hub lists with long titles and many providers at phone widths */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import './i18n-browser-setup.mjs';
import {describe, test} from "node:test";
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {readFile, mkdir} from "node:fs/promises";
import {chromium} from "playwright";
import {mobileClipProblems} from "./mobile-clip-check.mjs";

const template = execFileSync("python", ["-X", "utf8", "-c", "import ui_frontend; print(ui_frontend.get_hub_html({'is_admin':True,'username':'preview'}))"], {encoding: "utf8", maxBuffer: 4 * 1024 * 1024});
const providers = ["PLEX", "TRAKT", "SIMKL", "KODI", "SCROB", "JELLYFIN", "EMBY", "MDBLIST"].map(provider => ({provider, instance: "default"}));
const titles = ["Dr. Strangelove or: How I Learned to Stop Worrying and Love the Bomb", "Donaudampfschifffahrtsgesellschaft", "Up"];
const day = "2026-11-22T10:46:20Z", epoch = Date.parse(day) / 1000;
const items = [3, 4, 8].flatMap(count => titles.map((title, index) => {
  const id = String(count * 10 + index), present = providers.slice(0, count), episode = index < 2;
  return {
    key: `tmdb:${id}`, id: `tmdb:${id}`, type: episode ? "episode" : "movie", media_type: episode ? "episode" : "movie", title, series_title: title, year: 2010,
    ...(episode ? {season: 12, episode: 24, show_ids: {tmdb: id}} : {}), ids: {tmdb: id}, tmdb: id,
    present, missing: providers.slice(count), sources: present, providers: present.map(row => row.provider.toLowerCase()),
    watched_at: day, rated_at: day, added_at: day, collected_at: day, last_collected_at: day, sort_epoch: epoch, rating: 10,
    cw_note: {key: `movie:tmdb:${id}`, title, year: 2010, status: "watching", notes: "note"},
  };
}));
const next = titles.map((title, index) => ({
  key: `tmdb:${index + 1}:12:24`, type: "episode", title, year: 2010, season: 12, episode: 24, episode_title: title, air_date: "2015-01-08", date: "2026-01-08T00:00:00Z",
  show_ids: {tmdb: String(index + 1)}, art: {kind: "tv", tmdb: String(index + 1)}, accounts: providers,
  series: {aired: 100, watched: 10, left: 90, minutes_left: 4000, runtime: 45, status: "ended", new_seasons: [], seasons: []},
  cw_note: {key: `show:tmdb:${index + 1}`, title, year: 2010, status: index ? "" : "on_hold"},
}));
const views = [
  ...["history", "ratings", "watchlist"].flatMap(tab => ["grid", "list"].map(view => [tab, "timeline", view])),
  ...["grid", "list"].map(view => ["collection", "collection", view]),
  ...["grid", "list"].map(view => ["playback", "playback", view]),
  ...["runway", "deck"].map(view => ["upnext", "upnext", view]),
];

async function open(t, theme, tab) {
  const browser = await chromium.launch({headless: true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport: {width: 390, height: 844}, hasTouch: true, isMobile: true, reducedMotion: "reduce", timezoneId: "UTC"});
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const html = await page.evaluate(({source, theme}) => {
    const doc = new DOMParser().parseFromString(source, "text/html");
    doc.querySelectorAll("script").forEach(node => node.remove());
    if (theme === "original") doc.documentElement.removeAttribute("data-cw-theme");
    else doc.documentElement.dataset.cwTheme = theme;
    doc.documentElement.className = theme === "original" ? "cw-theme-original" : `cw-theme-${theme === "flat-light" ? "light" : "dark"}`;
    doc.querySelector(theme === "original" ? "#cw-theme-flat-css" : "#cw-theme-original-css")?.remove();
    const boot = doc.createElement("script");
    boot.textContent = "window.CW={AuthState:{read:()=>({isAdmin:true,permissions:{write:true}})}};";
    doc.body.append(boot);
    for (const path of ["helpers/provider-meta", "helpers/mobile-experience", "helpers/view-cache", "helpers/card-actions", "helpers/airing-card", "helpers/selection-bar", "helpers/profile-datetime", "helpers/month-bar", "helpers/icon-select", "js/profile-page"]) {
      const script = doc.createElement("script");
      script.src = `/assets/${path}.js`;
      doc.body.append(script);
    }
    return "<!doctype html>" + doc.documentElement.outerHTML;
  }, {source: template, theme});
  await page.route("https://mobile-clipping.test/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.startsWith("/assets/")) {
      try { return await route.fulfill({body: await readFile(new URL(".." + path, import.meta.url)), contentType: path.endsWith(".css") ? "text/css" : path.endsWith(".woff2") ? "font/woff2" : path.endsWith(".svg") ? "image/svg+xml" : path.endsWith(".png") ? "image/png" : "text/javascript"}); }
      catch { return route.fulfill({status: 404, body: ""}); }
    }
    if (path.startsWith("/art/")) return route.fulfill({contentType: "image/svg+xml", body: '<svg xmlns="http://www.w3.org/2000/svg" width="342" height="513"><rect width="342" height="513" fill="#294353"/></svg>'});
    if (!path.startsWith("/api/")) return route.fulfill({contentType: "text/html", body: html});
    let json = {ok: true};
    if (path === "/api/profile") json.user = {is_admin: true, username: "preview", permissions: {write: true}, preferences: {}, sessions: []};
    if (/^\/api\/profile\/(collection|history|ratings|watchlist)$/.test(path)) json = {ok: true, items, total: 124000, page: 1, page_size: 24, has_more: true, counts: {all: 124000, movie: 24000, episode: 100000}, stats: {plays: 124000}, providers: providers.map(row => ({provider: row.provider.toLowerCase(), count: 124000, missing: 12000})), partial: 12000, months: [{month: "2026-11", count: items.length}], cw_tracker: {instance: "default", instances: []}};
    if (path === "/api/playback_progress/items") json = {ok: true, items: items.map((item, index) => ({...item, instance_id: "default", remote_id: `play-${index}`, progress_percent: 45, providers: item.present.map(row => ({provider: row.provider, instance_id: "default"}))})), total: items.length, providers: providers.map(row => ({provider: row.provider, instance_id: "default", configured: true, read: true, included: true})), errors: [], summary: {total: items.length}};
    if (path === "/api/profile/airing") json = {ok: true, metadata_available: true, airing: [], returning: [], seasons: {}, next, cw_tracker: {instance: "default", instances: []}, _view: {ready: true, refreshing: false}};
    return route.fulfill({json});
  });
  await page.goto(`https://mobile-clipping.test/hub#${tab}`);
  await page.evaluate(() => document.fonts.ready);
  return page;
}

describe("Hub on phones", {concurrency: 4}, () => {
  for (const theme of ["original", "flat-dark", "flat-light"]) for (const [tab, kind, view] of views) {
    test(`${theme}: Hub ${tab} ${view} keeps titles, badges and buttons whole on phones`, async t => {
      const page = await open(t, theme, tab);
      const panel = page.locator(".cw-profile-panel.active");
      await panel.locator(`[data-${kind}-view="${view}"]`).evaluate(node => node.click());
      await panel.getByText(titles[1]).filter({visible: true}).first().waitFor();
    await panel.locator("details").evaluateAll(nodes => nodes.forEach(node => { node.open = true; }));
    await panel.getByText(titles[0]).filter({visible: true}).first().waitFor();
      for (const width of [320, 360, 390, 430]) {
        await page.setViewportSize({width, height: 844});
        await page.waitForTimeout(150);
        if (process.env.CW_CLIP_SCREENSHOTS) {
          await mkdir(process.env.CW_CLIP_SCREENSHOTS, {recursive: true});
          await page.screenshot({path: `${process.env.CW_CLIP_SCREENSHOTS}/${theme}-${tab}-${view}-${width}.png`, fullPage: true});
        }
        assert.deepEqual(await mobileClipProblems(page), [], `${tab} ${view} at ${width}px`);
      }
    });
  }
});
