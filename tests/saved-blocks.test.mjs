/* tests/saved-blocks.test.mjs */
/* CrossWatch - Blocked item links and pair selection */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import vm from "node:vm";
import {idUrl, keyDetails} from "../assets/js/editor/saved-mappings.js";
import {englishI18n} from "./i18n-test-helper.mjs";

const settle = () => new Promise(resolve => setImmediate(resolve));

test("ids link only when the page is certain", () => {
  assert.equal(idUrl("tmdb", "1346", "movie"), "https://www.themoviedb.org/movie/1346");
  assert.equal(idUrl("TMDB", 1346, "show"), "https://www.themoviedb.org/tv/1346");
  assert.equal(idUrl("tvdb", "81189", "show"), "https://thetvdb.com/dereferrer/series/81189");
  assert.equal(idUrl("imdb", "tt0903747", "episode"), "https://www.imdb.com/title/tt0903747/");
  for (const [name, value, type] of [["tmdb", "1", "episode"], ["tvdb", "1", ""], ["trakt", "1", "movie"],
    ["imdb", "javascript:alert(1)", "movie"], ["tmdb", "1/../x", "movie"], ["constructor", "1", "movie"]]) {
    assert.equal(idUrl(name, value, type), "", `${name}:${value}`);
  }
});

test("block keys tell the media type", () => {
  const read = key => { const d = keyDetails(key); return d && [d.name, d.value, d.type, d.idType, d.coordinates]; };
  assert.deepEqual(read("tmdb:1346"), ["tmdb", "1346", "movie", "movie", ""]);
  assert.deepEqual(read("tmdb:1346#show"), ["tmdb", "1346", "show", "show", ""]);
  assert.deepEqual(read("tmdb:1396#s01e02"), ["tmdb", "1396", "episode", "show", "S01E02"]);
  assert.deepEqual(read("tmdb:1396#s01e02@1700000000"), ["tmdb", "1396", "episode", "show", "S01E02"]);
  assert.deepEqual(read("tmdb:1396@trakt:42"), ["tmdb", "1396", "movie", "movie", ""]);
  assert.deepEqual(read("tvdb:81189#season:2"), ["tvdb", "81189", "season", "show", "S02"]);
  assert.deepEqual(read("imdb:tt0903747"), ["imdb", "tt0903747", "", "", ""]);
  for (const key of ["title:heat|year:1995", "trakt:1", "", null]) assert.equal(keyDetails(key), null);
});

test("a new block is saved for the chosen pair and a changed scope drops that pair", async () => {
  const source = readFileSync(new URL("../assets/js/editor/saved-mappings.js", import.meta.url), "utf8");
  const elements = new Map();
  const element = selector => {
    if (!elements.has(selector)) elements.set(selector, {value:"", textContent:"", innerHTML:"",
      addEventListener(){}, prepend(){}, setAttribute(){}});
    return elements.get(selector);
  };
  const tabs = ["mapping", "block"].map(view => ({dataset:{view}, setAttribute(){}}));
  const root = {open:false, setAttribute(){}, querySelector:element,
    querySelectorAll:selector => selector === "[data-view]" ? tabs : [],
    addEventListener(){}, showModal(){this.open = true;}};
  const posts = [];
  let destinationOnly = false, failing = false;
  let scopes = [{id:"p1", label:"TRAKT → SIMKL"}];
  const items = [{provider:"TRAKT", instance:"default", feature:"history", key:"tmdb:1346#show", corrected:null}];
  const sandbox = {
    document:{getElementById:() => ({}), createElement:tag => tag === "dialog" ? root : {},
      body:{append(){}}, addEventListener(){}},
    window:{__cwI18n:englishI18n(), CW:{OverviewProfile:{id:"", ready:Promise.resolve()}}, addEventListener(){}, removeEventListener(){}},
    URLSearchParams, AbortController, setTimeout, clearTimeout,
    fetch:async (url, options) => {
      if (options.method === "POST") { posts.push([url, JSON.parse(options.body)]); return {ok:true, json:async () => ({ok:true})}; }
      if (failing) return {ok:false, status:500, json:async () => ({})};
      const block = url.includes("entry_type=block");
      return {ok:true, status:200, json:async () => ({sources:[{provider:"TRAKT", instance:"default"}],
        total:block ? 1 : 0, items:block ? items : [], block_scopes:block ? scopes : [], destination_only:destinationOnly})};
    },
  };
  sandbox.globalThis = sandbox;
  vm.runInNewContext(source.replaceAll("export ", "").replace("if (data.items.length) resizeMappingColumns", "if (false) resizeMappingColumns"), sandbox);
  sandbox.open(null, null);
  await settle();
  tabs[1].onclick();
  await settle();
  assert.match(element(".sm-results").innerHTML, /href="https:\/\/www\.themoviedb\.org\/tv\/1346"/);
  assert.match(element(".sm-results").innerHTML, /<span class="sm-muted">Show<\/span>/);
  assert.match(element("[data-block-pair]").innerHTML, /<option value="p1">TRAKT → SIMKL<\/option>/);
  element("[data-source]").value = JSON.stringify(["TRAKT", "default"]);
  element("[data-feature]").value = "history";
  element("[data-block-key]").value = "tmdb:123#show";
  element("[data-block-pair]").value = "p1";
  element(".sm-add-block").onsubmit({preventDefault(){}});
  await settle(); await settle();
  assert.equal(posts[0][0], "/api/editor/mapping-block");
  assert.deepEqual(posts[0][1], {provider:"TRAKT", instance:"default", feature:"history", key:"tmdb:123#show", pair_id:"p1", blocked:true});
  assert.equal(element("[data-block-pair]").value, "p1");
  const button = element('.sm-add-block button[type="submit"]');
  const submit = () => element(".sm-add-block").onsubmit({preventDefault(){}});
  assert.equal(button.disabled, false);
  element("[data-feature]").onchange();
  assert.equal(element("[data-block-pair]").value, "");
  assert.equal(button.disabled, true);
  submit();
  await settle(); await settle();
  assert.equal(posts.length, 1);
  assert.equal(button.disabled, false);
  scopes = []; destinationOnly = true;
  element("[data-source]").onchange();
  await settle();
  assert.match(element(".sm-block-notice").textContent, /only a destination/);
  submit();
  await settle();
  assert.equal(posts.length, 1);
  destinationOnly = false; failing = true;
  element("[data-source]").onchange();
  await settle();
  assert.equal(button.disabled, true);
  assert.equal(element(".sm-block-notice").textContent, "");
});
