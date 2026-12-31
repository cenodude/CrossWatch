/* tests/quick-add-info.browser.mjs */
/* CrossWatch - Media details opened from Quick add search results */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import test from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {chromium} from "playwright";

const PHONE = {viewport:{width:390,height:844},hasTouch:true,isMobile:true};
const RESULTS = [
  {tmdb:11,type:"movie",title:"First Movie",year:2020,overview:"A first description that is long enough to need more than one line in the list of results, even in the wide window on a desktop, because it keeps going and going until nobody wants to read any more of it.",vote_average:7.84,vote_count:900,genre_ids:[878,12,28]},
  {tmdb:12,type:"movie",title:"Second Movie",year:2021,overview:"Another one.",vote_average:0,vote_count:0,genre_ids:[999999]},
];
const SHOWS = [{tmdb:21,type:"show",title:"First Show",year:2022,overview:"A show.",vote_average:8.42,vote_count:50,genre_ids:[10765,18]}];
const SHOW_META = {title:"First Show",year:2022,overview:"The full show description.",ids:{tmdb:"21"},detail:{vote_average:8.4,number_of_seasons:2,number_of_episodes:16},seasons:[]};
const META = {title:"First Movie",year:2020,overview:"The full description.",score:81,vote_count:900,ids:{tmdb:"11",imdb:"tt0000011"},genres:["Drama"],detail:{vote_average:8.1},videos:[{site:"YouTube",key:"abc",type:"Trailer",name:"Trailer"}]};
const MARKS = {movie:{11:{history:{whole:true,episodes:0},watchlist:true,rating:8,collection:true},31:{history:{whole:true,episodes:0},watchlist:true}},show:{21:{history:{whole:false,episodes:3}}}};
const TRENDING = [{tmdb:11,title:"First Movie",year:2020},{tmdb:33,title:"Third Movie",year:2023}];
const WALL = [{tmdb:31,type:"movie",title:"Listed Movie",year:2019}];
const PROVIDER = {provider:"TRAKT",instance:"default",label:"Trakt",display:"Trakt",history_enabled:true,watchlist_enabled:true,ratings_enabled:true,rating_scale:{values:[1,2,3,4,5,6,7,8,9,10],max:10,display_factor:1}};

async function fixture(t, {compact = false, theme = "flat-dark", props = {query:"movie",queryType:"movie"}, marks = MARKS, marksDelay = 0, ...options} = {}) {
  const browser = await chromium.launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width:1100,height:850},reducedMotion:"reduce",...options});
  page.setDefaultTimeout(5000);
  const errors = [], calls = [], urls = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  await page.route("**/*", async route => {
    const url = new URL(route.request().url());
    if (url.hostname !== "quick-add.test") return route.fulfill({contentType:"text/html",body:""});
    if (url.pathname.startsWith("/assets/")) {
      const contentType = url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : url.pathname.endsWith(".svg") ? "image/svg+xml" : "text/javascript";
      try { return await route.fulfill({contentType,body:await readFile(new URL(".." + url.pathname, import.meta.url))}); }
      catch { return route.fulfill({status:404,body:""}); }
    }
    if (url.pathname.startsWith("/art/")) return route.fulfill({contentType:"image/svg+xml",body:'<svg xmlns="http://www.w3.org/2000/svg" width="180" height="270"/>'});
    if (url.pathname.startsWith("/api/")) {
      calls.push(url.pathname);
      urls.push(url.pathname + url.search);
      if (url.pathname === "/api/profile/title-marks" && marksDelay) await new Promise(resolve => setTimeout(resolve, marksDelay));
      if (url.pathname === "/api/profile/title-marks" && !marks) return route.fulfill({status:500,json:{ok:false}});
      const json = {
        "/api/metadata/search":{ok:true,results:url.searchParams.get("typ") === "show" ? SHOWS : RESULTS},
        "/api/metadata/bulk":{ok:true,results:{"movie:11":{ok:true,meta:META},"show:21":{ok:true,meta:SHOW_META}}},
        "/api/profile/title-marks":{ok:true,titles:marks?.[url.searchParams.get("type")] || {}},
        "/api/metadata/trending":{ok:true,results:url.searchParams.get("typ") === "movie" ? TRENDING : []},
        "/api/state/wall":{ok:true,items:WALL},
        "/api/manual/providers":{providers:[PROVIDER]},
        "/api/profile/title":{ok:true,watchlist:{present:[],missing:[]},synced:{present:[],missing:[]},ratings:{present:[],missing:[]}},
      }[url.pathname] || {ok:true};
      return route.fulfill({json});
    }
    if (url.pathname !== "/") return route.fulfill({status:404,body:""});
    return route.fulfill({contentType:"text/html",body:`<!doctype html><html data-cw-theme="${theme}"><head><meta name="viewport" content="width=device-width, initial-scale=1">
      ${["themes/tokens","css/base","crosswatch","css/layout","css/components","css/pages","css/interactive-sync","css/page-theme","fonts/material-symbols-rounded","js/modals/core/styles","themes/flat","themes/original-coverage"].map(file => `<link rel="stylesheet" href="/assets/${file}.css">`).join("")}
      </head><body>
      ${["helpers/mobile-experience","helpers/dialog-focus","helpers/profile-datetime","helpers/media-meta","helpers/trailer","js/item-actions","js/profile-media-modal"].map(file => `<script src="/assets/${file}.js"></script>`).join("")}
      <script type="module">
      import {ModalRegistry} from '/assets/js/modals/core/registry.js';
      ModalRegistry.register('manual-watched', () => import('/assets/js/modals/manual-watched/index.js'));
      window.openManualWatchedModal = props => ModalRegistry.open('manual-watched', props);
      window.ready = true;
      </script></body></html>`});
  });
  await page.goto("https://quick-add.test/");
  await page.waitForFunction(() => window.ready);
  if (compact) await page.evaluate(() => window.CW.ProfileMediaModal.setStyle("compact"));
  await page.evaluate(value => void window.openManualWatchedModal(value), props);
  await page.locator("[data-result-info]").first().waitFor();
  await page.evaluate(() => document.fonts.ready);
  const onTop = selector => page.locator(selector).first().evaluate(node => {
    const box = node.getBoundingClientRect();
    return node.contains(document.elementFromPoint(box.left + box.width / 2, box.top + box.height / 2));
  });
  const press = locator => options.hasTouch ? locator.tap() : locator.click();
  const openInfo = async () => {
    await press(page.locator("[data-result-info]").first());
    await page.locator("#cw-media-modal [data-mm-trailer]").waitFor();
  };
  return {page,calls,urls,onTop,press,openInfo,popup:page.locator("#cw-media-modal"),results:page.locator("[data-result-tmdb]")};
}

for (const [name, options] of [["desktop", {}], ["phone", PHONE]]) {
  test(`${name}: the info button opens details above Quick add and closing returns to the results`, async t => {
    const {page,calls,onTop,press,openInfo,popup,results} = await fixture(t, options);
    assert.equal(calls.includes("/api/metadata/bulk"), false);
    await openInfo();
    assert.equal(await onTop(".cw-mm-card"), true);
    assert.match(await popup.textContent(), /The full description/);
    await page.waitForTimeout(800);
    assert.equal(await popup.isVisible(), true);
    await press(popup.locator(".cw-mm-close"));
    await popup.waitFor({state:"hidden"});
    assert.equal(await results.count(), 2);
    assert.equal(await page.locator("[data-role=query]").inputValue(), "movie");
    await page.waitForTimeout(300);
    await press(results.first());
    await page.locator(".cw-mw-flow[data-step=what]").waitFor();
  });

  test(`${name}: the trailer opens above the details`, async t => {
    const {page,onTop,press,openInfo,popup} = await fixture(t, options);
    await openInfo();
    await press(popup.locator("[data-mm-trailer]"));
    await page.locator("#cw-trailer.show").waitFor();
    assert.equal(await onTop(".cw-trailer-close"), true);
    await press(page.locator(".cw-trailer-close"));
    assert.equal(await popup.isVisible(), true);
  });

  test(`${name}: rating from the details replaces the search with one working Quick add`, async t => {
    const {page,onTop,press,openInfo,popup} = await fixture(t, options);
    await openInfo();
    await press(popup.locator("[data-mm-rate]").first());
    await page.locator(".cw-mw-flow[data-step=details]").waitFor();
    await popup.waitFor({state:"hidden"});
    await page.waitForTimeout(500);
    assert.equal(await page.locator(".cx-backdrop").count(), 1);
    assert.equal(await onTop(".cw-mw-top"), true);
    assert.match(await page.locator(".cw-mw-top").textContent(), /First Movie/);
    assert.equal(await page.evaluate(() => document.documentElement.classList.contains("cw-mm-over")), false);
  });
}

test("Escape closes the trailer, the details and then Quick add", async t => {
  const {page,openInfo,popup} = await fixture(t);
  await openInfo();
  await popup.locator("[data-mm-trailer]").click();
  await page.locator("#cw-trailer.show").waitFor();
  await page.keyboard.press("Escape");
  assert.equal(await page.locator("#cw-trailer.show").count(), 0);
  assert.equal(await popup.isVisible(), true);
  await page.keyboard.press("Escape");
  assert.equal(await popup.isVisible(), false);
  assert.equal(await page.locator(".cw-mw").count(), 1);
  assert.equal(await page.locator(":focus").getAttribute("data-result-info"), "11");
  await page.keyboard.press("Escape");
  await page.locator(".cx-backdrop").waitFor({state:"detached"});
});

test("the phone back button closes only the details", async t => {
  const {page,openInfo,popup,results} = await fixture(t, PHONE);
  await openInfo();
  await page.waitForTimeout(100);
  await page.evaluate(() => history.back());
  await popup.waitFor({state:"hidden"});
  await page.waitForTimeout(200);
  assert.equal(await results.count(), 2);
  await page.evaluate(() => history.back());
  await page.locator(".cx-backdrop").waitFor({state:"detached"});
});

test("Tab stays inside the details while they are above Quick add", async t => {
  const {page,openInfo} = await fixture(t);
  await openInfo();
  for (const key of ["Tab","Shift+Tab"]) for (let i = 0; i < 25; i += 1) {
    await page.keyboard.press(key);
    assert.equal(await page.evaluate(() => !!document.activeElement.closest("#cw-media-modal")), true, `${key} ${i}`);
  }
});

test("an undo message stays reachable after the details close", async t => {
  const {page,onTop,openInfo,popup} = await fixture(t);
  await openInfo();
  await page.evaluate(() => {
    const toast = document.createElement("div");
    toast.className = "cw-ia-toast cw-page-item-actions";
    toast.innerHTML = "<button>Undo</button>";
    document.body.append(toast);
  });
  assert.equal(await onTop(".cw-ia-toast"), true);
  await popup.locator(".cw-mm-close").click();
  await popup.waitFor({state:"hidden"});
  assert.equal(await onTop(".cw-ia-toast"), true);
});

for (const [name, options] of [["desktop", {}], ["phone", PHONE]]) test(`${name}: results show the rating, genres and two lines of description`, async t => {
  const {page,calls} = await fixture(t, options);
  const rows = page.locator(".cw-mw-result-row");
  assert.equal((await rows.nth(0).locator(".cw-mw-result-facts").innerText()).replace(/\s+/g, " ").trim(), "star 7.8 Science fiction, Adventure");
  assert.equal(await rows.nth(1).locator(".cw-mw-result-facts").count(), 0);
  const lines = await rows.nth(0).locator(".cw-mw-overview").evaluate(node => Math.round(node.clientHeight / parseFloat(getComputedStyle(node).lineHeight)));
  assert.equal(lines, 2);
  assert.equal(calls.filter(path => path.startsWith("/api/metadata/")).join(), "/api/metadata/search");
});

test("shows get the same results and details as movies", async t => {
  const {page,onTop,popup} = await fixture(t);
  await page.locator('.cw-mw-chip[data-type="show"]').click();
  const row = page.locator(".cw-mw-result-row", {hasText:"First Show"});
  await row.waitFor();
  assert.equal((await row.locator(".cw-mw-result-facts").innerText()).replace(/\s+/g, " ").trim(), "star 8.4 Sci-fi & fantasy, Drama");
  await row.locator("[data-result-info]").click();
  await popup.getByText("The full show description.").first().waitFor();
  assert.equal(await onTop(".cw-mm-card"), true);
  assert.equal(await popup.locator('a[href="https://www.themoviedb.org/tv/21"]').count(), 1);
  assert.match(await popup.locator(".cw-mm-chips").innerText(), /2 seasons/i);
});

test("the compact media card links to TMDB instead", async t => {
  const {page} = await fixture(t, {compact:true});
  const link = page.locator("a[data-result-info]").first();
  assert.equal(await link.getAttribute("href"), "https://www.themoviedb.org/movie/11");
  assert.equal(await link.getAttribute("target"), "_blank");
  const [tab] = await Promise.all([page.waitForEvent("popup"), link.click()]);
  await tab.close();
  assert.equal(await page.locator(".cw-mw-flow[data-step=search]").count(), 1);
});

test("the info button stays inside its row in each theme and width", async t => {
  const {page} = await fixture(t, PHONE);
  for (const theme of ["original","flat-dark","flat-light"]) {
    await page.evaluate(value => {
      document.documentElement.dataset.cwTheme = value;
      document.documentElement.classList.toggle("cw-theme-original", value === "original");
    }, theme);
    for (const width of [1100,390,320]) {
      await page.setViewportSize({width,height:800});
      const row = await page.locator(".cw-mw-result-row").first().evaluate(node => {
        const box = node.getBoundingClientRect(), info = node.querySelector("[data-result-info]").getBoundingClientRect(), text = node.querySelector(".cw-mw-overview").getBoundingClientRect();
        return {inside:info.right <= box.right && info.top >= box.top && info.bottom <= box.bottom, clear:text.right <= info.left, size:info.width, fits:document.documentElement.scrollWidth <= innerWidth};
      });
      assert.deepEqual(row, {inside:true,clear:true,size:44,fits:true}, `${theme} ${width}`);
    }
  }
});

const words = async locator => (await locator.allInnerTexts()).map(text => text.replace(/\s+/g, " ").trim());

for (const [name, options] of [["desktop", {}], ["phone", PHONE]]) test(`${name}: results show what you already have`, async t => {
  const {page,urls} = await fixture(t, options);
  const rows = page.locator(".cw-mw-result-row");
  await rows.nth(0).locator(".cw-mw-mark").first().waitFor();
  assert.deepEqual(await words(rows.nth(0).locator(".cw-mw-mark")), ["check Watched","bookmark Watchlist","star Rated 8","video_library Collection"]);
  assert.equal(await rows.nth(1).locator(".cw-mw-mark").count(), 0);
  assert.deepEqual(urls.filter(url => url.includes("title-marks")), ["/api/profile/title-marks?type=movie&tmdb=11%2C12"]);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
});

test("a slow lookup does not hold back the results or replace them", async t => {
  const {page,results} = await fixture(t, {marksDelay:1500});
  assert.equal(await page.locator(".cw-mw-mark").count(), 0);
  await results.first().evaluate(node => { node.dataset.kept = "yes"; });
  await page.locator(".cw-mw-mark").first().waitFor();
  assert.equal(await results.first().getAttribute("data-kept"), "yes");
});

test("Quick add for one tracker account does not show other accounts", async t => {
  const {page,urls} = await fixture(t, {props:{query:"movie",queryType:"movie",tracker:{instance:"default"}}});
  await page.waitForTimeout(300);
  assert.equal(urls.some(url => url.includes("title-marks")), false);
  assert.equal(await page.locator(".cw-mw-mark").count(), 0);
});

test("a show counts the watched episodes", async t => {
  const {page} = await fixture(t);
  await page.locator('.cw-mw-chip[data-type="show"]').click();
  const row = page.locator(".cw-mw-result-row", {hasText:"First Show"});
  await row.locator(".cw-mw-mark").first().waitFor();
  assert.deepEqual(await words(row.locator(".cw-mw-mark")), ["check 3 episodes watched"]);
});

test("a show with only a watched season is partly watched", async t => {
  const {page} = await fixture(t, {props:{query:"show",queryType:"show"}, marks:{show:{21:{history:{whole:false,episodes:0}}}}});
  await page.locator(".cw-mw-mark").first().waitFor();
  assert.deepEqual(await words(page.locator(".cw-mw-mark")), ["check Partly watched"]);
});

test("results still work when the saved lists cannot be read", async t => {
  const {page,results} = await fixture(t, {marks:null});
  assert.equal(await results.count(), 2);
  assert.equal(await page.locator(".cw-mw-mark").count(), 0);
  await results.first().click();
  await page.locator(".cw-mw-flow[data-step=what]").waitFor();
});

for (const [name, options] of [["desktop", {}], ["phone", PHONE]]) test(`${name}: posters have an info button and show what you already have`, async t => {
  const {page,urls,onTop,press,popup} = await fixture(t, {props:{},...options});
  const listed = page.locator('[data-picks-row="foryou"] .cw-mw-pick-cell'), trending = page.locator('[data-picks-row="trending"] .cw-mw-pick-cell');
  assert.equal(await listed.count(), 1);
  assert.equal(await trending.count(), 2);
  await trending.nth(0).locator(".cw-mw-mark").first().waitFor();
  const labels = locator => locator.locator(".cw-mw-mark").evaluateAll(nodes => nodes.map(node => node.getAttribute("aria-label")));
  assert.deepEqual(await labels(trending.nth(0)), ["Watched","Watchlist","Rated 8","Collection"]);
  assert.deepEqual(await labels(trending.nth(1)), []);
  assert.deepEqual(await labels(listed.nth(0)), ["Watched"]);
  assert.deepEqual(urls.filter(url => url.includes("title-marks")), ["/api/profile/title-marks?type=movie&tmdb=31%2C11%2C33"]);
  await press(trending.nth(0).locator("[data-result-info]"));
  await popup.getByText("The full description.").first().waitFor();
  assert.equal(await onTop(".cw-mm-card"), true);
  assert.equal(await page.locator(".cw-mw-flow[data-step=search]").count(), 1);
  await press(popup.locator(".cw-mm-close"));
  await popup.waitFor({state:"hidden"});
  await page.waitForTimeout(300);
  await press(trending.nth(0).locator("[data-pick] .cw-mw-pick-title"));
  await page.locator(".cw-mw-flow[data-step=what]").waitFor();
  assert.match(await page.locator(".cw-mw-top").textContent(), /First Movie/);
});

test("poster buttons and marks fit the poster in each theme", async t => {
  const {page} = await fixture(t, {props:{},...PHONE});
  await page.locator(".cw-mw-pick-cell .cw-mw-mark").first().waitFor();
  for (const theme of ["original","flat-dark","flat-light"]) {
    await page.evaluate(value => {
      document.documentElement.dataset.cwTheme = value;
      document.documentElement.classList.toggle("cw-theme-original", value === "original");
    }, theme);
    const cell = await page.locator('[data-picks-row="trending"] .cw-mw-pick-cell').first().evaluate(node => {
      const rect = selector => node.querySelector(selector).getBoundingClientRect();
      const box = node.getBoundingClientRect(), info = rect("[data-result-info]"), marks = rect(".cw-mw-marks"), year = rect(".cw-mw-pick-year"), title = rect(".cw-mw-pick-title");
      return {inside:info.right <= box.right && info.top >= box.top && marks.right <= box.right, clear:marks.top >= year.bottom && marks.top >= info.bottom && marks.bottom <= title.top, year:year.right <= info.left, size:info.width, color:getComputedStyle(node.querySelector("[data-result-info] span")).color};
    });
    assert.deepEqual(cell, {inside:true,clear:true,year:true,size:44,color:"rgb(255, 255, 255)"}, theme);
  }
});

for (const [name, options] of [["desktop", {}], ["phone", PHONE]]) test(`${name}: the trailer opens above details inside a native dialog`, async t => {
  const {page,onTop,press,popup} = await fixture(t, options);
  await page.evaluate(() => window.cxCloseModal?.() ?? document.querySelector(".cx-backdrop")?.remove());
  await page.locator(".cx-backdrop").waitFor({state:"detached"});
  await page.evaluate(() => {
    const dialog = document.createElement("dialog");
    dialog.id = "host";
    dialog.className = "is-mapping-dialog";
    dialog.innerHTML = "<button>Inside</button>";
    document.body.append(dialog);
    window.CW.MobileUI.openDialog(dialog);
    window.CW.ProfileMediaModal.open({type:"movie",title:"First Movie",year:2020,ids:{tmdb:"11"}}, {host:dialog});
  });
  const trailer = page.locator("#cw-trailer.show"), open = async () => { await press(popup.locator("[data-mm-trailer]")); await trailer.waitFor(); };
  await open();
  assert.equal(await onTop(".cw-trailer-close"), true);
  assert.deepEqual(await page.locator("#cw-trailer").evaluate(node => { const box = node.getBoundingClientRect(); return [box.left,box.top,box.right > innerWidth - 20,box.bottom === innerHeight]; }), [0,0,true,true]);
  await press(page.locator(".cw-trailer-close"));
  await trailer.waitFor({state:"hidden"});
  assert.equal(await popup.isVisible(), true);
  await page.waitForTimeout(200);
  await open();
  if (options.hasTouch) await page.evaluate(() => history.back());
  else await page.keyboard.press("Escape");
  await trailer.waitFor({state:"hidden"});
  await page.waitForTimeout(200);
  assert.equal(await popup.isVisible(), true);
  assert.equal(await page.locator("#host[open]").count(), 1);
  await open();
  await page.evaluate(() => { const dialog = document.getElementById("host"); window.playing = document.getElementById("cw-trailer"); dialog.close(); });
  await page.waitForTimeout(200);
  assert.deepEqual(await page.evaluate(() => [window.playing.classList.contains("show"), window.playing.querySelectorAll("iframe").length]), [false,0]);
  await page.evaluate(() => document.getElementById("host").remove());
  await page.evaluate(() => window.CW.Trailer.open("https://player.vimeo.com/video/1", "Again"));
  assert.equal(await page.locator("#cw-trailer").count(), 1);
  assert.equal(await onTop(".cw-trailer-close"), true);
});
