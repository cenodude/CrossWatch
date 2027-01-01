/* tests/item-actions.test.mjs */
/* CrossWatch - provider icon action request and result tests */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

const source = readFileSync(new URL("../assets/js/item-actions.js", import.meta.url), "utf8");

function load(responses, dataset = {}) {
  const calls = [];
  const focused = [];
  const element = () => ({ setAttribute() {}, addEventListener() {}, appendChild() {}, querySelector: () => null, querySelectorAll: () => [], classList: { add() {}, remove() {}, toggle() {} }, dataset: {}, style: {} });
  const clicks = [];
  const keydowns = [];
  const changes = [];
  const created = [];
  const context = {
    window: { CW: {}, setTimeout, clearTimeout },
    navigator: { language: "en-US" },
    document: {
      documentElement: { dataset, classList: { add() {}, remove() {} } },
      head: { appendChild() {} },
      body: { appendChild() {} },
      getElementById: () => null,
      createElement: () => {
        const node = element();
        node.querySelector = selector => selector.startsWith("[data-ia-score=") ? { focus: () => focused.push(selector) } : null;
        node.addEventListener = (type, handler) => {
          if (type === "click") clicks.push(handler);
          if (type === "keydown") keydowns.push(handler);
          if (type === "change") changes.push(handler);
        };
        created.push(node);
        return node;
      },
      addEventListener() {},
    },
    AbortController,
    URLSearchParams,
    fetch: async (url, init = {}) => {
      const body = init.body ? JSON.parse(init.body) : undefined;
      calls.push({ url, body });
      const next = responses.shift();
      const data = typeof next === "function" ? next(url, body) : next;
      return { ok: data?.status ? data.status < 400 : true, status: data?.status || 200, json: async () => data?.body ?? data };
    },
  };
  context.window.document = context.document;
  context.window.addEventListener = () => {};
  vm.runInNewContext(source.replace("  (window.CW ||= {}).ItemActions =", "  window.testActions = { identity, sendAdd, editorRemove, removeTask, progressTask };\n  (window.CW ||= {}).ItemActions ="), context);
  context.CSS = { escape: String };
  return { context, api: context.window.testActions, actions: context.window.CW.ItemActions, calls, created, clicks, keydowns, changes, focused };
}

test("identity keeps typed ids and drops nested objects", () => {
  const { api } = load([]);
  const out = api.identity({ key: "x", type: "tv", title: "Show", year: 2026, tmdb: "12", ids: { imdb: "tt1", show_ids: { tmdb: 9 }, bad: { a: 1 } }, present: [] });
  assert.deepEqual(JSON.parse(JSON.stringify(out)), { type: "show", title: "Show", year: 2026, ids: { imdb: "tt1", tmdb: "12" }, show_ids: { tmdb: 9 } });
});

test("adds report confirmations, skips and single-play providers", async () => {
  const { api, calls } = load([
    { results: [{ ok: true, result: { confirmed: 1 } }] },
    { results: [{ ok: false, error: "rewatch_not_supported" }] },
    { results: [{ ok: true, result: { confirmed: 0, unresolved: 1 } }] },
    { results: [{ ok: true, result: { confirmed: 0, skipped: 1 } }] },
  ]);
  const ref = { provider: "TRAKT", instance: "default" };
  assert.equal((await api.sendAdd("history", ref, { type: "movie" }, "Trakt", true)).ok, true);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[0].body)), { kind: "history", items: [{ type: "movie" }], providers: [ref], rewatch: true });
  const single = await api.sendAdd("history", ref, {}, "Plex", true);
  assert.equal(single.ok, false);
  assert.equal(single.skipped, true);
  assert.match(single.error, /keeps one play/);
  assert.match((await api.sendAdd("watchlist", ref, {}, "Trakt")).error, /could not match/);
  assert.equal((await api.sendAdd("watchlist", ref, {}, "Trakt")).note, "already there");
});

test("tracker removals go direct by id without a preview", async () => {
  const { api, calls } = load([
    { results: [{ ok: true, result: { removed: 1 } }] },
    { results: [{ ok: false, result: { unresolved: 1 } }] },
  ]);
  const ref = { provider: "SIMKL", instance: "default" };
  assert.equal((await api.editorRemove("ratings", ref, { type: "movie", ids: { tmdb: "1" } }, "SIMKL")).ok, true);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, "/api/editor/send");
  assert.equal(calls[0].body.direct, true);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[0].body.providers)), [ref]);
  assert.match((await api.editorRemove("ratings", ref, { type: "movie", ids: { tmdb: "1" } }, "SIMKL")).error, /did not find/);
});

test("media servers fall back to the preview and live match", async () => {
  const { api, calls } = load([
    { results: [{ ok: false, error: "needs_live_match", result: {} }] },
    { providers: [{ provider: "PLEX", instance: "default" }], preview_id: "abc" },
    { results: [{ ok: true, result: { removed: 1 } }] },
  ]);
  const ref = { provider: "PLEX", instance: "default" };
  assert.equal((await api.editorRemove("history", ref, { type: "movie", ids: { tmdb: "1" } }, "Plex")).ok, true);
  assert.deepEqual(calls.map((call) => call.url), ["/api/editor/send", "/api/editor/send/preview", "/api/editor/send"]);
  assert.equal(calls[2].body.preview_id, "abc");
  assert.equal(calls[2].body.direct, undefined);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[1].body.only)), [ref]);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[2].body.only)), [ref]);
});

test("watchlist removal goes through the same send path as the other features", async () => {
  const { api, calls } = load([{ results: [{ ok: true, result: { removed: 1 } }] }]);
  const task = api.removeTask("watchlist", { provider: "TRAKT", instance: "default" }, { key: "tmdb:11", type: "movie", ids: { tmdb: "11" } }, "Trakt");
  assert.equal((await task.exec()).ok, true);
  assert.deepEqual(calls.map((call) => call.url), ["/api/editor/send"]);
  assert.equal(calls[0].body.kind, "watchlist");
  assert.equal(calls[0].body.operation, "remove");
  assert.equal(calls[0].body.direct, true);
});

test("undated plays are skipped on providers that need a date", async () => {
  const { api } = load([{ results: [{ ok: false, error: "undated_not_supported" }] }]);
  const result = await api.sendAdd("history", { provider: "PLEX", instance: "default" }, { watched: true, _cw_watched_state: true }, "Plex");
  assert.equal(result.ok, false);
  assert.equal(result.skipped, true);
  assert.match(result.error, /needs a watch date/);
});

test("resume point actions post the record and report the provider message", async () => {
  const record = { provider: "PLEX", instance_id: "home", remote_id: "42", canonical_key: "tmdb:1", can_mark_watched: true };
  const { api, calls } = load([
    { ok: true },
    { status: 400, body: { ok: false, message: "Plex refused the change" } },
  ]);
  const watched = api.progressTask("mark_watched", { provider: "PLEX", instance: "home" }, record, "Plex");
  assert.equal((await watched.exec()).ok, true);
  assert.equal(calls[0].url, "/api/playback_progress/actions/mark_watched");
  assert.equal(watched.once, true);
  assert.equal(!!api.progressTask("remove", { provider: "PLEX", instance: "home" }, record, "Plex").once, false);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[0].body)), { provider: "PLEX", instance_id: "home", remote_id: "42", canonical_key: "tmdb:1", record });
  const removed = api.progressTask("remove", { provider: "PLEX", instance: "home" }, record, "Plex");
  await assert.rejects(removed.exec(), /Plex refused the change/);
  assert.equal(calls[1].url, "/api/playback_progress/actions/remove");
});

test("targets carry the accounts outside the pairs and whether a pair exists", async () => {
  const { actions } = load([{ providers: [], hidden: [], others: [{ provider: "mdblist", instance: "default", in_pair: false }], has_pair: false }]);
  const result = await actions.targets("ratings", { media_type: "movie" });
  assert.equal(result.hasPair, false);
  assert.equal(result.others[0].provider, "MDBLIST");
});

test("targets from an older reply count as paired with nothing extra", async () => {
  const { actions } = load([{ providers: [], hidden: [] }]);
  const result = await actions.targets("ratings", {});
  assert.equal(result.hasPair, true);
  assert.equal(result.others.length, 0);
});

const anchor = () => ({ isConnected: true, classList: { add() {}, remove() {} }, contains: () => false, focus() {}, getBoundingClientRect: () => ({ left: 0, top: 0, bottom: 0 }) });
const unpaired = { provider: "MDBLIST", instance: "default", in_pair: false };
const paired = { provider: "TRAKT", instance: "default", in_pair: true };

test("the coverage menu lists accounts outside the pairs as other accounts, not as missing", async () => {
  const { actions, created } = load([{ providers: [paired], hidden: [], others: [unpaired], has_pair: true }]);
  await actions.openMenu({ anchor: anchor(), feature: "ratings", item: { title: "Michael", type: "movie" }, refs: { present: [], missing: [{ provider: "MDBLIST", instance: "default" }] } });
  const html = created[0].innerHTML;
  const [mine, other] = html.split("Other accounts");
  assert.match(mine, /data-ia-ref="TRAKT:default"/);
  assert.doesNotMatch(mine, /data-ia-ref="MDBLIST:default"/);
  assert.match(other, /data-ia-ref="MDBLIST:default"/);
  assert.match(other, /Not synced/);
});

test("a coverage menu without any account names the title instead of every account", async () => {
  const { actions, created } = load([
    { providers: [], hidden: [], others: [unpaired], has_pair: false },
    { providers: [], hidden: [{ ...paired, reason: "type_unsupported" }], others: [], has_pair: true },
  ]);
  await actions.openMenu({ anchor: anchor(), feature: "ratings", item: { title: "Michael", type: "show" }, refs: { present: [], missing: [] } });
  let html = created[0].innerHTML;
  assert.doesNotMatch(html, /On every account|Rated here/);
  assert.ok(html.includes("<strong>Michael</strong><small>Not in a sync pair for ratings</small>"));
  assert.doesNotMatch(html, /None of your accounts can hold this/);
  assert.match(html.split("Other accounts")[1] || "", /data-ia-ref="MDBLIST:default"/);

  await actions.openMenu({ anchor: anchor(), feature: "ratings", item: { title: "S1E2", type: "episode" }, refs: { present: [], missing: [] } });
  html = created[0].innerHTML;
  assert.ok(html.includes("<strong>S1E2</strong></span>"));
  assert.match(html, /None of your accounts can hold this/);
});

test("Add all sends every missing paired account and leaves the others out", async () => {
  const { actions, calls, clicks } = load([
    { providers: [paired], hidden: [], others: [unpaired], has_pair: true },
    { results: [{ ok: true, result: { confirmed: 1 } }] },
  ]);
  await actions.openMenu({ anchor: anchor(), feature: "watchlist", item: { title: "Michael", type: "movie", ids: { tmdb: "1" } }, refs: { present: [], missing: [{ provider: "MDBLIST", instance: "default" }] } });
  clicks[0]({ target: { closest: () => ({ dataset: { iaAct: "add-all" } }) } });
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.equal(calls[1].url, "/api/editor/send");
  assert.deepEqual(JSON.parse(JSON.stringify(calls[1].body.providers)), [{ provider: "TRAKT", instance: "default" }]);
});

test("a title added once can be removed and says it is not in a pair", async () => {
  const { actions, created } = load([{ providers: [paired], hidden: [], others: [unpaired], has_pair: true }]);
  await actions.openMenu({ anchor: anchor(), feature: "ratings", item: { title: "Michael", type: "movie" }, focus: unpaired, refs: { present: [{ ...unpaired, rating: 8 }], missing: [] } });
  const html = created[0].innerHTML;
  assert.match(html, /<span>Remove rating<\/span>/);
  assert.match(html, /Not in a sync pair for ratings</);
});

test("one account menu leaves out the account name and hides Mark watched where dates cannot be stored", async () => {
  const plex = { provider: "PLEX", instance: "default", in_pair: true, dated_write: false };
  const trakt = { ...paired, dated_write: true };
  let { actions, created } = load([{ providers: [plex, trakt], hidden: [], others: [], has_pair: true }]);
  await actions.openMenu({ anchor: anchor(), feature: "history", item: { title: "Michael", type: "movie" }, focus: plex, refs: { present: [], missing: [plex] } });
  let html = created[0].innerHTML;
  assert.doesNotMatch(html, /data-ia-act="add-one"|cannot store a watch date|data-ia-act="when"/);
  ({ actions, created } = load([{ providers: [plex, trakt], hidden: [], others: [], has_pair: true }]));
  await actions.openMenu({ anchor: anchor(), feature: "history", item: { title: "Michael", type: "movie" }, focus: trakt, refs: { present: [], missing: [trakt] } });
  html = created[0].innerHTML;
  assert.match(html, /data-ia-act="add-one"/);
  ({ actions, created } = load([{ providers: [plex], hidden: [], others: [], has_pair: true }]));
  await actions.openMenu({ anchor: anchor(), feature: "history", item: { title: "Michael", type: "movie" }, focus: plex, refs: { present: [plex], missing: [] } });
  html = created[0].innerHTML;
  assert.match(html, /<span>Remove all watches for this title<\/span>/);
  assert.doesNotMatch(html, /title from/);
});

test("write access follows the role and view-as mode", () => {
  assert.equal(load([], { cwRole: "user" }).actions.canWrite(), false);
  assert.equal(load([], { cwRole: "user", cwPermWrite: "on" }).actions.canWrite(), true);
  assert.equal(load([], {}).actions.canWrite(), true);
});

test("compact stars preserve half scores and save directly to the focused provider", async () => {
  const target = {provider:"CROSSWATCH", instance:"default", rating_scale:{values:Array.from({length:20}, (_, i)=>(i+1)/2), max:10, display_factor:1}};
  const { actions, created, clicks, calls, focused } = load([{ providers: [target], hidden: [], others: [], has_pair: true }, { results: [{ ok: true, result: { confirmed: 1 } }] }]);
  await actions.openMenu({ anchor: anchor(), feature: "ratings", item: { title: "Movie", type: "movie" }, focus: target, refs: { present: [{ ...target, rating: 7.5 }], missing: [] } });
  assert.match(created[0].innerHTML, /data-ia-score-value>7.5</);
  assert.equal(focused[0], '[data-ia-score="7.5"]');
  assert.doesNotMatch(created[0].innerHTML, /Rated 7.5\/10/);
  assert.equal((created[0].innerHTML.match(/data-ia-act="score"/g) || []).length, 20);
  assert.doesNotMatch(created[0].innerHTML, /score-down|score-up/);
  clicks[0]({ target: { closest: () => ({ dataset: { iaAct: "score", iaScore: "0.5" } }) } });
  await new Promise(resolve => setTimeout(resolve, 0));
  assert.doesNotMatch(created[0].innerHTML, /Change to/);
  assert.equal(calls[1].url, "/api/editor/send");
  assert.equal(calls[1].body.items[0].rating, 0.5);
  assert.deepEqual(calls[1].body.providers, [{provider: "CROSSWATCH", instance: "default"}]);
});

test("whole-point providers expose full stars and cannot submit half points", async () => {
  const target = {provider:"SIMKL",instance:"default",rating_scale:{values:Array.from({length:10},(_,i)=>i+1),max:10,display_factor:1}};
  const {actions,created,clicks,calls} = load([{providers:[target]}, {results:[{ok:true,result:{confirmed:1}}]}]);
  await actions.openMenu({anchor:anchor(),feature:"ratings",item:{type:"movie"},focus:target,refs:{present:[{...target,rating:7}]}});
  assert.match(created[0].innerHTML,/cw-ia-stars is-whole/);
  assert.equal((created[0].innerHTML.match(/data-ia-act="score"/g)||[]).length,10);
  assert.doesNotMatch(created[0].innerHTML,/data-ia-score="7.5"/);
  clicks[0]({target:{closest:()=>({dataset:{iaAct:"score",iaScore:"7.5"}})}});
  assert.equal(calls.length,1);
  clicks[0]({target:{closest:()=>({dataset:{iaAct:"score",iaScore:"8"}})}});
  await new Promise(resolve=>setTimeout(resolve,0));
  assert.equal(calls[1].body.items[0].rating,8);
});

for (const focus of [false,true]) {
  test(`The ${focus ? "account" : "account list"} popup requires a server rating scale`, async () => {
    const target = {provider:"SIMKL",instance:"default"};
    const {actions,created,clicks,calls} = load([{providers:[target]}]);
    await actions.openMenu({anchor:anchor(),feature:"ratings",rating:7.5,item:{type:"movie"},focus:focus ? target : null,refs:{present:[],missing:[target]}});
    if (focus) assert.match(created[0].innerHTML,/Rating choices are unavailable/);
    assert.doesNotMatch(created[0].innerHTML,/data-ia-score="|data-ia-act="add-all"/);
    if (!focus) assert.match(created[0].innerHTML,/data-ia-on="0" disabled/);
    clicks[0]({target:{closest:()=>({dataset:{iaAct:"score",iaScore:"8"}})}});
    assert.equal(calls.length,1);
  });
}

for (const [provider,scale,score] of [
  ["SIMKL",{values:[1,2,3,4,5,6,7,8,9,10],max:10,display_factor:1},7.5],
  ["SILO",{values:[2,4,6,8,10],max:5,display_factor:0.5,round_step:2},7],
]) {
  for (const focused of [false,true]) {
    test(`${provider} missing ${focused ? "icon" : "coverage"} starts at the nearest valid score`, async () => {
      const target = {provider,instance:"default",rating_scale:scale};
      const cw = {provider:"CROSSWATCH",instance:"default",rating:score};
      const {actions,created,clicks,calls} = load([{providers:[target]},{results:[{ok:true,result:{confirmed:1}}]}]);
      await actions.openMenu({anchor:anchor(),feature:"ratings",rating:score,item:{type:"movie"},focus:focused ? target : null,refs:{present:[cw],missing:[target]}});
      if (!focused) {
        assert.doesNotMatch(created[0].innerHTML,/data-ia-score=|data-ia-act="add-all"/);
        clicks[0]({target:{closest:()=>({dataset:{iaAct:"choose-rating",iaRef:`${provider}:default`}})}});
      }
      assert.match(created[0].innerHTML,/data-ia-score="8"[^>]*aria-pressed="true"/);
      assert.equal(calls.length,1);
      clicks[0]({target:{closest:()=>({dataset:{iaAct:"score",iaScore:"8"}})}});
      await new Promise(resolve=>setTimeout(resolve,0));
      assert.equal(calls[1].body.items[0].rating,8);
      assert.equal(calls[1].body.providers[0].provider,provider);
    });
  }
}

test("five-star providers display native scores but send normalized values", async () => {
  const target={provider:"SILO",instance:"default",rating_scale:{values:[2,4,6,8,10],max:5,display_factor:0.5}};
  const {actions,created,clicks,calls}=load([{providers:[target]},{results:[{ok:true,result:{confirmed:1}}]}]);
  await actions.openMenu({anchor:anchor(),feature:"ratings",item:{type:"movie"},focus:target,refs:{present:[{...target,rating:8}]}});
  assert.match(created[0].innerHTML,/data-ia-score-value>4<\/b><small>\/5/);
  assert.equal((created[0].innerHTML.match(/data-ia-act="score"/g)||[]).length,5);
  clicks[0]({target:{closest:()=>({dataset:{iaAct:"score",iaScore:"10"}})}});
  await new Promise(resolve=>setTimeout(resolve,0));
  assert.equal(calls[1].body.items[0].rating,10);
});

test("unsupported rating responses explain the provider scale", async () => {
  const {api}=load([{results:[{ok:false,error:"unsupported_rating"}]}]);
  const result=await api.sendAdd("ratings",paired,{rating:7.5},"Trakt");
  assert.equal(result.ok,false);
  assert.match(result.error,/does not support that score/);
});

test("keyboard navigation follows the provider's allowed scores", async () => {
  const target={provider:"SIMKL",instance:"default",rating_scale:{values:Array.from({length:10},(_,i)=>i+1),max:10,display_factor:1}};
  const {actions,keydowns,focused}=load([{providers:[target]}]);
  await actions.openMenu({anchor:anchor(),feature:"ratings",item:{type:"movie"},focus:target,refs:{present:[{...target,rating:7}]}});
  keydowns[0]({key:"ArrowRight",preventDefault(){},target:{closest:()=>({dataset:{iaScore:"7"}})}});
  assert.equal(focused.at(-1),'[data-ia-score="8"]');
  keydowns[0]({key:"Home",preventDefault(){},target:{closest:()=>({dataset:{iaScore:"8"}})}});
  assert.equal(focused.at(-1),'[data-ia-score="1"]');
});

test("reaction providers offer their labels instead of numeric stars", async () => {
  const target={provider:"STREMIO",instance:"default",rating_scale:{values:[6,8],labels:{6:"Liked",8:"Loved"},max:10,display_factor:1}};
  const {actions,created}=load([{providers:[target]}]);
  await actions.openMenu({anchor:anchor(),feature:"ratings",item:{type:"movie"},focus:target,refs:{present:[]}});
  assert.match(created[0].innerHTML,/aria-label="Liked"/);
  assert.match(created[0].innerHTML,/aria-label="Loved"/);
  assert.doesNotMatch(created[0].innerHTML,/class="cw-ia-star/);
});

test("MDBList keeps half-star alignment while disabling the unsupported 0.5 score", async () => {
  const target={provider:"MDBLIST",instance:"default",rating_scale:{values:Array.from({length:19},(_,i)=>1+i/2),max:10,display_factor:1}};
  const {actions,created,clicks,calls}=load([{providers:[target]}]);
  await actions.openMenu({anchor:anchor(),feature:"ratings",item:{type:"movie"},focus:target,refs:{present:[]}});
  assert.match(created[0].innerHTML,/data-ia-score="0.5" disabled/);
  assert.match(created[0].innerHTML,/data-ia-score="1.5" aria-label/);
  clicks[0]({target:{closest:()=>({dataset:{iaAct:"score",iaScore:"0.5"}})}});
  assert.equal(calls.length,1);
});

const siloScale = {values:[2,4,6,8,10],max:5,display_factor:0.5,round_step:2};
const reactionScale = {values:[6,9],labels:{6:"Liked",9:"Loved"},bands:[{min:6,max:9,value:6},{min:9,max:10.5,value:9}],max:10,display_factor:1};

for (const [provider, scale, saved, label, selected] of [["SILO",siloScale,7,"4",8],["STREMIO",reactionScale,8,"Liked",6]]) {
  test(`${provider} displays cached scores using the adapter's grouping`, async () => {
    const target = {provider,instance:"default",rating_scale:scale};
    const {actions,created,focused,clicks,calls} = load([{providers:[target]}]);
    await actions.openMenu({anchor:anchor(),feature:"ratings",item:{type:"movie"},focus:target,refs:{present:[{...target,rating:saved}]}});
    assert.ok(created[0].innerHTML.includes(`data-ia-score-value>${label}</b>`));
    assert.equal(focused.at(-1),`[data-ia-score="${selected}"]`);
    clicks[0]({target:{closest:()=>({dataset:{iaAct:"score",iaScore:String(selected)}})}});
    assert.equal(calls.length,1);
  });
  test(`${provider} account badge displays the native saved score`, async () => {
    const target = {provider,instance:"default",rating_scale:scale};
    const {actions,created} = load([{providers:[target]}]);
    await actions.openMenu({anchor:anchor(),feature:"ratings",item:{type:"movie"},refs:{present:[{...target,rating:saved}]}});
    assert.ok(created[0].innerHTML.includes(`cw-ia-pill is-on">${provider === "SILO" ? "4/5" : "Liked"}</span>`));
  });
}

test("the account list rates one account at a time", async () => {
  const first = {provider:"SILO",instance:"default",rating_scale:siloScale};
  const second = {provider:"STREMIO",instance:"default",rating_scale:{...reactionScale,values:[7,9],labels:{7:"Liked",9:"Loved"},bands:[{min:7,max:9,value:7},{min:9,max:10.5,value:9}]}};
  const {actions,created,clicks,calls} = load([{providers:[first,second]},{results:[{ok:true,result:{confirmed:1}}]}]);
  await actions.openMenu({anchor:anchor(),feature:"ratings",item:{type:"movie"},refs:{present:[],missing:[first,second]}});
  assert.doesNotMatch(created[0].innerHTML,/Rate 0|data-ia-act="add-all"/);
  clicks[0]({target:{closest:()=>({dataset:{iaAct:"choose-rating",iaRef:"STREMIO:default"}})}});
  assert.match(created[0].innerHTML,/data-ia-score="9" aria-label="Loved"/);
  clicks[0]({target:{closest:()=>({dataset:{iaAct:"score",iaScore:"9"}})}});
  await new Promise(resolve=>setTimeout(resolve,0));
  assert.equal(calls[1].body.items[0].rating,9);
  assert.equal(calls[1].body.providers[0].provider,"STREMIO");
});


test("unknown-date exclusions are skipped rather than already present", async () => {
  const { api } = load([{ results: [{ ok: true, result: { skipped: 1 }, excluded: [{ reason: "unknown_watch_date_unsupported" }] }] }]);
  const result = await api.sendAdd("history", { provider: "PUNCHPLAY", instance: "default" }, { watched: true, _cw_watched_state: true }, "PunchPlay");
  assert.equal(result.ok, false);
  assert.equal(result.skipped, true);
  assert.match(result.error, /cannot preserve an unknown watch date/);
});

test("the rating menu shows the same words as the Tracker rating dialog", async () => {
  const scaled = { ...paired, rating_scale: { values: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10], max: 10, display_factor: 1 } };
  const { actions, created } = load([{ providers: [scaled], hidden: [], others: [], has_pair: true }]);
  await actions.openMenu({ anchor: anchor(), feature: "ratings", item: { title: "Michael", type: "movie" }, rating: 7, focus: { provider: "TRAKT", instance: "default" }, refs: { present: [], missing: [{ provider: "TRAKT", instance: "default" }] } });
  assert.match(created[0].innerHTML, /data-ia-score-word>Good stuff</);
});

test("rating without picking an account opens Quick add for exactly that title, season or episode", async () => {
  const { actions, context, calls } = load([]);
  const opened = [];
  context.window.openManualWatchedModal = (props) => opened.push(JSON.parse(JSON.stringify(props)));
  const rate = (item, rating) => actions.openMenu({ anchor: anchor(), feature: "ratings", item, rating, refs: { present: [], missing: [] } });
  await rate({ type: "movie", title: "Michael", year: 2026, ids: { tmdb: "1" } }, 7.5);
  await rate({ type: "show", title: "Severance", tmdb: "95396" }, null);
  await rate({ type: "season", title: "Severance", season: 0, show_ids: { tmdb: "95396" }, ids: { tmdb: "777" } }, 7);
  await rate({ type: "episode", title: "Severance", season: 1, episode: 2, show_ids: { tmdb: "95396" }, ids: { tmdb: "888" } }, 6);
  assert.deepEqual(opened, [
    { mode: "rate", action: "rating", item: { tmdb: "1", type: "movie", title: "Michael", year: 2026 }, rating: 7.5 },
    { mode: "rate", action: "rating", item: { tmdb: "95396", type: "show", title: "Severance", year: "" } },
    { mode: "rate", action: "rating", item: { tmdb: "95396", type: "show", title: "Severance", year: "" }, season: 0, rating: 7 },
    { mode: "rate", action: "rating", item: { tmdb: "95396", type: "show", title: "Severance", year: "" }, season: 1, episode: 2, rating: 6 },
  ]);
  assert.equal(calls.length, 0);
});

test("one account and titles without a TMDB id keep the popup", async () => {
  const { actions, context, created } = load([{ providers: [paired] }, { providers: [paired] }]);
  const opened = [];
  context.window.openManualWatchedModal = (props) => opened.push(props);
  await actions.openMenu({ anchor: anchor(), feature: "ratings", item: { type: "movie", title: "Michael", ids: { tmdb: "1" } }, focus: paired, refs: { present: [{ ...paired, rating: 8 }] } });
  await actions.openMenu({ anchor: anchor(), feature: "ratings", item: { type: "movie", title: "Home video" }, refs: { present: [] } });
  assert.equal(opened.length, 0);
  assert.match(created[0].innerHTML, /Choose rating/);
});

test("a failed watch from the popup offers no retry, a failed watchlist add does", async () => {
  const addOnce = async (feature) => {
    const { actions, clicks, created } = load([{ providers: [paired] }, { results: [{ ok: false, error: "send_failed" }] }]);
    await actions.openMenu({ anchor: anchor(), feature, item: { type: "movie", title: "Michael", ids: { tmdb: "1" } }, focus: paired, refs: { present: [], missing: [paired] } });
    clicks[0]({ target: { closest: () => ({ dataset: { iaAct: "add-one" } }) } });
    for (let i = 0; i < 4; i += 1) await new Promise((resolve) => setTimeout(resolve, 0));
    return created.map((node) => node.innerHTML || "").join("");
  };
  const history = await addOnce("history");
  assert.doesNotMatch(history, /data-ia-toast="retry"/);
  assert.match(history, /did not confirm the change/);
  assert.match(await addOnce("watchlist"), /data-ia-toast="retry"/);
});

test("whole title changes open Quick add and one account keeps its own popup", async () => {
  const opened = [];
  const { actions, context, created } = load([{ providers: [paired] }]);
  context.window.openManualWatchedModal = (props) => opened.push(JSON.parse(JSON.stringify(props)));
  const item = { type: "movie", title: "Michael", ids: { tmdb: "1" } };
  const other = { provider: "SIMKL", instance: "default" };
  await actions.openMenu({ anchor: anchor(), feature: "history", item, epoch: 1700000000, refs: { present: [paired], missing: [other] } });
  assert.deepEqual([opened[0].mode, opened[0].action, opened[0].direct, opened[0].accounts, opened[0].sameEpoch], ["manage", "history", true, [other], 1700000000]);
  await actions.openMenu({ anchor: anchor(), feature: "watchlist", item, refs: { present: [paired], missing: [] } });
  assert.deepEqual([opened[1].mode, opened[1].action, opened[1].direct, opened[1].accounts], ["manage", "watchlist", undefined, undefined]);
  await actions.openMenu({ anchor: anchor(), feature: "collection", item, add: true, refs: { present: [], missing: [other] } });
  assert.deepEqual([opened[2].action, opened[2].direct, opened[2].accounts, opened[2].pickAccounts], ["collection", true, undefined, true]);
  assert.deepEqual([JSON.parse(JSON.stringify(opened[1].itemAccounts)), opened[2].itemAccounts], [[{ provider: paired.provider, instance: paired.instance }], undefined]);
  await actions.openMenu({ anchor: anchor(), feature: "watchlist", item, focus: paired, refs: { present: [paired], missing: [] } });
  await actions.openMenu({ anchor: anchor(), feature: "watchlist", item: { type: "movie", title: "Home video" }, refs: { present: [paired], missing: [] } });
  assert.equal(opened.length, 3);
  assert.ok(created.length > 0);
});

test("one watch is removed by its date on accounts that keep separate watches", () => {
  const { actions } = load([]);
  const base = { type: "movie", title: "Michael", ids: { tmdb: "1" } };
  const separate = { rewatch_read: true, rewatch_write: true };
  const play = (provider, entry) => ({ epoch: 1767614400, present: [{ provider, instance: "default", epoch: 1767614400, ...entry }] });
  const run = (provider, entry, target = separate) => {
    const ref = { provider, instance: "default" };
    return [actions.clearsAllPlays(play(provider, entry), ref, target), actions.playItem(base, play(provider, entry), ref, target).key];
  };
  assert.deepEqual(run("MDBLIST", { key: "tmdb:1", event: false }), [false, "tmdb:1@1767614400"]);
  assert.deepEqual(run("MDBLIST", { key: "tmdb:1@1767614400", event: true }), [false, "tmdb:1@1767614400"]);
  assert.deepEqual(run("SIMKL", { key: "tmdb:1", event: false }, { ...separate, first_watch_wipes: true }), [true, undefined]);
  assert.deepEqual(run("JELLYFIN", { key: "tmdb:1", event: false }, { rewatch_read: false, rewatch_write: false }), [true, undefined]);
  assert.deepEqual(run("MDBLIST", { key: "tmdb:1", event: false, epoch: 0 }), [true, undefined]);
});

test("removing from Quick add can be undone for watchlist and ratings, never for watches", async () => {
  const item = { type: "movie", title: "Michael", ids: { tmdb: "1" } };
  const removed = { watchlist: { results: [{ result: { removed: 1 } }] }, ratings: { results: [{ result: { removed: 1 } }] }, history: { results: [{ result: { removed: 1 } }] } };
  const undo = async (feature, rating = null) => {
    const { actions, calls, created, clicks } = load([removed[feature], { results: [{ ok: true, result: { confirmed: 1 } }] }]);
    await actions.removeItems({ feature, item, entries: [{ ref: paired, item, name: "Trakt", rating }] });
    const offered = created.some((node) => String(node.innerHTML || "").includes('data-ia-toast="undo"'));
    const before = calls.length;
    if (offered) clicks.forEach((click) => click({ target: { closest: () => ({ dataset: { iaToast: "undo" } }) } }));
    for (let i = 0; i < 8; i += 1) await new Promise((resolve) => setTimeout(resolve, 0));
    return { offered, sent: JSON.parse(JSON.stringify(calls.slice(before))) };
  };
  const rating = await undo("ratings", 8.5);
  assert.equal(rating.offered, true);
  assert.deepEqual([rating.sent[0].url, rating.sent[0].body.kind, rating.sent[0].body.items[0].rating], ["/api/editor/send", "ratings", 8.5]);
  assert.equal((await undo("watchlist")).sent[0].body.kind, "watchlist");
  assert.equal((await undo("ratings")).offered, false);
  const history = await undo("history");
  assert.deepEqual([history.offered, history.sent], [false, []]);
});

test("the account menu leaves the account name out of the copy line", async () => {
  const { actions, created } = load([{ providers: [paired] }, { providers: [paired] }]);
  const item = { type: "movie", title: "Michael", ids: { tmdb: "1" } };
  await actions.openMenu({ anchor: anchor(), feature: "history", item, epoch: 1700000000, focus: paired, refs: { present: [], missing: [paired] } });
  const html = created.map((node) => node.innerHTML || "").join("");
  assert.match(html, /<span>Copy the watch of Nov 14, 2023<\/span>/);
  assert.doesNotMatch(html, / to TRAKT/);
});

test("a picked watch date takes an optional time with seconds", async () => {
  const trakt = { ...paired, dated_write: true };
  const { actions, calls, created, clicks, changes } = load([{ providers: [trakt], hidden: [], others: [], has_pair: true }, { results: [{ ok: true, result: { confirmed: 1 } }] }]);
  await actions.openMenu({ anchor: anchor(), feature: "history", item: { title: "Michael", type: "movie", ids: { tmdb: "1" } }, focus: trakt, refs: { present: [], missing: [trakt] } });
  clicks[0]({ target: { closest: () => ({ dataset: { iaAct: "when", iaWhen: "custom" } }) } });
  assert.match(created[0].innerHTML, /<input type="time" step="1" data-ia-act="time" value="">/);
  const input = (act, value) => ({ target: { value, matches: (selector) => selector.includes(`data-ia-act=${act}`) } });
  changes[0](input("date", "2026-03-04"));
  changes[0](input("time", "21:15:42"));
  clicks[0]({ target: { closest: () => ({ dataset: { iaAct: "add-one" } }) } });
  await new Promise((resolve) => setTimeout(resolve, 0));
  assert.equal(calls[1].body.items[0].watched_at, new Date("2026-03-04T21:15:42").toISOString().replace(/\.\d{3}Z$/, "Z"));
});

test("removals of one item on several accounts share one request", async () => {
  const trakt = { provider: "TRAKT", instance: "default" };
  const plex = { provider: "PLEX", instance: "default" };
  const { api, calls } = load([
    { results: [{ ...trakt, ok: true, result: { removed: 1 } }, { ...plex, ok: false, error: "needs_live_match", result: {} }] },
    { providers: [plex], preview_id: "abc" },
    { results: [{ ...plex, ok: true, result: { removed: 1 } }] },
  ]);
  const item = { key: "tmdb:1@1700000000", type: "movie", ids: { tmdb: "1" } };
  const done = await Promise.all([api.removeTask("history", trakt, item, "Trakt").exec(), api.removeTask("history", plex, item, "Plex").exec()]);
  assert.deepEqual(done.map((result) => result.ok), [true, true]);
  assert.deepEqual(calls.map((call) => call.url), ["/api/editor/send", "/api/editor/send/preview", "/api/editor/send"]);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[0].body.providers)), [trakt, plex]);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[1].body.only)), [plex]);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[2].body.providers)), [plex]);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[2].body.live_check)), [plex]);
});

test("a removal the live check finds already gone clears the saved record", async () => {
  const plex = { provider: "PLEX", instance: "default" };
  const item = { key: "tmdb:1", type: "movie", ids: { tmdb: "1" } };
  const run = async (cleared) => {
    const { api, calls } = load([
      { results: [{ ...plex, ok: false, error: "needs_live_match", result: {} }] },
      { providers: [], empty_reason: "no_matching_records" },
      { results: [cleared] },
    ]);
    return { result: await api.removeTask("watchlist", plex, item, "Plex").exec(), calls };
  };
  const gone = await run({ ...plex, ok: true, result: { removed: 1 } });
  assert.equal(gone.result.ok, true);
  assert.equal(gone.calls[2].body.leftovers, true);
  assert.deepEqual(JSON.parse(JSON.stringify(gone.calls[2].body.providers)), [plex]);
  const kept = await run({ ...plex, ok: false, error: "needs_live_match", result: {} });
  assert.equal(kept.result.ok, false);
  assert.match(kept.result.error, /Plex/);
});

test("a title already watched on the account says so instead of already there", async () => {
  const { api } = load([{ ok: true, results: [{ ok: true, result: { confirmed: 0, skipped: 1 }, excluded: [{ reason: "already_watched" }] }] }]);
  const out = await api.sendAdd("watchlist", { provider: "SIMKL", instance: "default" }, { type: "movie", ids: { tmdb: "1" } }, "SIMKL");
  assert.equal(out.ok, false);
  assert.equal(out.skipped, true);
  assert.equal(out.error, "Already watched on SIMKL, so it stays off the watchlist");
});

const flush = async (times = 12) => { for (let i = 0; i < times; i += 1) await new Promise((resolve) => setTimeout(resolve, 0)); };
const plain = (value) => JSON.parse(JSON.stringify(value));
const episodesOf = (count) => Array.from({ length: count }, (_, i) => ({ type: "episode", title: "Star Trek", season: 1, episode: i + 1, show_ids: { tmdb: "655" } }));
const trek = { type: "show", title: "Star Trek", ids: { tmdb: "655" } };

test("removing everything deletes the tracker first and Undo brings back only the tracker", async () => {
  const { actions, calls, created, clicks } = load([
    { ok: true, batch: "b1", count: 6 },
    { results: [{ provider: "TRAKT", instance: "default", result: { removed: 1 } }] },
    { results: [{ provider: "TRAKT", instance: "default", result: { removed: 30 } }] },
    { ok: true },
  ]);
  const result = await actions.removeEverything({
    item: trek, items: [trek], trackers: [{ instance: "default", name: "CW Tracker", total: 6 }],
    groups: [{ feature: "ratings", entries: [{ ref: paired, item: trek, name: "Trakt" }] }, { feature: "history", entries: episodesOf(30).map((item) => ({ ref: paired, item, name: "Trakt" })) }, { feature: "watchlist", entries: [] }],
  });
  assert.equal(result.failed.length, 0);
  assert.deepEqual(plain(calls.map((call) => [call.url, call.body.kind || "", (call.body.items || []).length])), [["/api/tracker/titles/delete", "", 1], ["/api/editor/send", "ratings", 1], ["/api/editor/send", "history", 30]]);
  assert.equal(calls[0].body.expected, 6);
  assert.match(created.map((node) => node.innerHTML || "").join(""), /Removed from 2 accounts/);
  clicks.forEach((click) => click({ target: { closest: () => ({ dataset: { iaToast: "undo" } }) } }));
  await flush();
  assert.deepEqual(plain(calls.slice(3)), [{ url: "/api/tracker/undo", body: { provider_instance: "default", batch: "b1" } }]);
});

test("accounts that need a match get groups of twenty and report the worst result", async () => {
  const plex = { provider: "PLEX", instance: "default" };
  const ok = (removed) => ({ results: [{ ...plex, ok: true, result: { removed } }] });
  const { api, calls } = load([
    { results: [{ ...plex, ok: false, error: "needs_live_match", result: {} }] },
    { providers: [plex], preview_id: "a" }, ok(20),
    { providers: [plex], preview_id: "b" }, { results: [{ ...plex, ok: false, result: { removed: 19, unresolved: 1 } }] },
    { providers: [plex], preview_id: "c" }, ok(5),
  ]);
  const result = await api.removeTask("history", plex, episodesOf(45), "Plex").exec();
  assert.deepEqual(plain([result.ok, result.error]), [false, "Plex: 44 of 45 removed"]);
  assert.deepEqual(calls.filter((call) => call.url.endsWith("/preview")).map((call) => call.body.items.length), [20, 20, 5]);
});

for (const [feature, provider] of [["ratings", "PLEX"], ["history", "KODI"]]) test(`${provider} ${feature} go in one request because every read takes the whole library`, async () => {
  const ref = { provider, instance: "default" };
  const { api, calls } = load([
    { results: [{ ...ref, ok: false, error: "needs_live_match", result: {} }] },
    { providers: [ref], preview_id: "a" }, { results: [{ ...ref, ok: true, result: { removed: 45 } }] },
  ]);
  const result = await api.removeTask(feature, ref, episodesOf(45), provider).exec();
  assert.equal(result.ok, true);
  assert.deepEqual(calls.filter((call) => call.url.endsWith("/preview")).map((call) => call.body.items.length), [45]);
});

test("a group that finds nothing still reports what the other groups removed", async () => {
  const plex = { provider: "PLEX", instance: "default" };
  const { api } = load([
    { results: [{ ...plex, ok: false, error: "needs_live_match", result: {} }] },
    { providers: [plex], preview_id: "a" }, { results: [{ ...plex, ok: true, result: { removed: 20 } }] },
    { providers: [] }, { results: [{ ...plex, ok: true, result: { removed: 0 } }] },
  ]);
  const result = await api.removeTask("history", plex, episodesOf(25), "Plex").exec();
  assert.deepEqual(plain([result.ok, result.error]), [false, "Plex: 20 of 25 removed"]);
});

test("one failing account does not stop the others and a changed tracker is not retried", async () => {
  const { actions, created } = load([{ status: 409, body: { ok: false, error: "titles_changed" } }, { results: [{ provider: "TRAKT", instance: "default", result: { removed: 1 } }] }]);
  const result = await actions.removeEverything({ item: trek, items: [trek], trackers: [{ instance: "default", name: "CW Tracker", total: 6 }], groups: [{ feature: "watchlist", entries: [{ ref: paired, item: trek, name: "Trakt" }] }] });
  assert.deepEqual([result.ok.length, result.failed.length], [1, 1]);
  assert.match(result.failed[0].result.error, /changed since you checked/);
  const html = created.map((node) => node.innerHTML || "").join("");
  assert.doesNotMatch(html, /data-ia-toast="retry"|data-ia-toast="undo"/);
});
