/* tests/profile-media-modal.test.mjs */
/* CrossWatch - Profile media modal watch status tests */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

const source = readFileSync(new URL("../assets/js/profile-media-modal.js", import.meta.url), "utf8");

function modal(presence = null, type = "movie", ItemActions = undefined) {
  const context = {
    window: { CW: { ItemActions, ProfileDateTime: { format: (date) => date.toISOString().slice(0, 10) } } },
    navigator: { language: "en-US" },
    document: { documentElement: { dataset: {} } },
  };
  vm.runInNewContext(source.replace("  (window.CW ||= {}).ProfileMediaModal =", "  window.testModal = { state, actions, openItemActions, openProgressActions, movieProgressBox, overviewTab, episodesTab, seasonProgress, upNext, episodeSlot, livesCard, episodeDetail, showResumePoints };\n  (window.CW ||= {}).ProfileMediaModal ="), context);
  const api = context.window.testModal;
  api.window = context.window;
  Object.assign(api.state, { item: { type, tmdb: "123" }, presence, progress: [] });
  return api;
}

const epoch = Date.parse("2026-01-02T12:00:00Z") / 1000;
const entry = (count, last_epoch = epoch, episodes = []) => ({ count, last_epoch, episodes, present: [{ provider: "TRAKT" }], missing: [] });

test("shared media cards show recent watch history without tracker edit controls", () => {
  const plays = Array.from({length:7}, (_, i) => ({epoch:epoch + i * 86400, season:1, episode:i + 1}));
  const api = modal({plays}, "show");
  let html = api.overviewTab();
  assert.match(html, /Watch history/);
  assert.ok(html.indexOf("Watch history") < html.indexOf("Details"));
  assert.equal((html.match(/class="cw-mm-trk-play"/g) || []).length, 5);
  assert.ok(html.indexOf("S1 E7") < html.indexOf("S1 E6"));
  assert.match(html, /Show 2 older plays/);
  assert.doesNotMatch(html, /data-mm-trk-edit|data-mm-trk=|data-mm-status-picker/);
  assert.match(html, /cw-mm-trk-plays is-readonly/);
  api.state.historyExpanded = true;
  html = api.overviewTab();
  assert.equal((html.match(/class="cw-mm-trk-play"/g) || []).length, 7);
  assert.match(html, /aria-expanded="true"/);
  assert.match(modal({plays:[{epoch}]}).overviewTab(), /cw-mm-trk-plays is-movie is-readonly/);
});

test("shared media history distinguishes loading, unavailable and empty history", () => {
  const api = modal();
  api.state.presenceLoading = true;
  assert.match(api.overviewTab(), /Loading watch history/);
  api.state.presenceLoading = false;
  assert.match(api.overviewTab(), /Watch history unavailable/);
  api.state.presence = {plays:[]};
  assert.match(api.overviewTab(), /No watch history yet/);
  api.state.item.type = "show";
  api.state.presence.plays = [{epoch, season:'<img src=x>', episode:1}];
  assert.doesNotMatch(api.overviewTab(), /<img src=x>/);
});

test("media details distinguish equivalent ratings from exact agreement and conflicts", () => {
  const api = modal({ratings:{rating:7.5,agree:true,rating_adjusted:true}});
  assert.match(api.actions(),/Equivalent scores/);
  assert.doesNotMatch(api.actions(),/Same everywhere|Scores differ/);
  api.state.presence.ratings.agree = false;
  assert.match(api.actions(),/Scores differ/);
  api.state.presence.ratings = {rating:8,agree:true,rating_adjusted:false};
  assert.match(api.actions(),/Same everywhere/);
});

test("a scrobbled movie is watched without synced history", () => {
  const api = modal({ synced: null, scrobble: entry(1) });
  const html = api.movieProgressBox();
  assert.match(html, /<b>Watched<\/b>/);
  assert.match(html, /Watched once/);
  assert.match(html, /width:100%/);
  assert.match(html, /2026-01-02/);
  assert.doesNotMatch(html, /Not watched yet/);
  assert.match(api.livesCard(), /History<\/strong><span>Not synced/);
});

test("movie counts do not add overlapping sources and use the latest watch date", () => {
  const api = modal({ synced: entry(2, epoch - 86400), scrobble: entry(2) });
  assert.match(api.movieProgressBox(), /Watched 2 times/);
  assert.match(api.movieProgressBox(), /2026-01-02/);
  api.state.presence.scrobble.count = 3;
  assert.match(api.movieProgressBox(), /Watched 3 times/);
});

test("history-only, unwatched and absent presence retain their watch status", () => {
  assert.match(modal({ synced: entry(1), scrobble: null }).movieProgressBox(), /Watched once/);
  for (const presence of [{}, { synced: null, scrobble: null }]) {
    const html = modal(presence).movieProgressBox();
    assert.match(html, /Not watched yet/);
    assert.match(html, /Not started/);
    assert.match(html, /width:0%/);
  }
});

test("a tile without a sync pair says so and offers the other accounts", () => {
  const api = modal({ ratings: null, collection: null, scrobble: null }, "movie", { canWrite: () => true });
  Object.assign(api.state, { actionTargets: { ratings: [], collection: [] }, actionOthers: { ratings: [{ provider: "MDBLIST", instance: "default" }], collection: [] }, actionPairless: new Set(["ratings", "collection"]) });
  const html = api.livesCard();
  assert.match(html, /Ratings<\/strong><span>No sync pair/);
  assert.match(html, /Collection<\/strong><span>No sync pair/);
  assert.match(html, /Scrobbled<\/strong><span>Not synced/);
  assert.equal((html.match(/data-ia-more/g) || []).length, 1);
});

test("the add button opens Quick add for the other accounts of that tile", async () => {
  const api = modal({ ratings: null }, "movie", { canWrite: () => true });
  Object.assign(api.state, { meta: { title: "Michael", year: 2026 }, actionOthers: { ratings: [{ provider: "MDBLIST", instance: "default" }] } });
  const opened = [];
  api.window.openManualWatchedModal = (props) => opened.push(props);
  await api.openItemActions({ hasAttribute: (name) => name === "data-ia-more", closest: () => ({ dataset: { mmLive: "ratings" } }), dataset: {} });
  assert.equal(opened.length, 1);
  assert.equal(opened[0].action, "rating");
  assert.equal(opened[0].item.type, "movie");
  assert.equal(opened[0].item.tmdb, "123");
  assert.equal(opened[0].item.title, "Michael");
  assert.deepEqual([...opened[0].only], ["MDBLIST:default"]);
});

test("the add button goes away once the title is on the only other account", () => {
  const api = modal({ ratings: { present: [{ provider: "MDBLIST", instance: "default", rating: 8 }], missing: [], rating: 8 } }, "movie", { canWrite: () => true });
  Object.assign(api.state, { actionTargets: { ratings: [] }, actionOthers: { ratings: [{ provider: "MDBLIST", instance: "default" }] }, actionPairless: new Set(["ratings"]) });
  const html = api.livesCard();
  assert.doesNotMatch(html, /data-ia-more/);
  assert.doesNotMatch(html, /No sync pair/);
});

test("a current rewatch keeps playback progress alongside the completed scrobble", () => {
  const api = modal({ scrobble: entry(1) });
  api.state.progress = [{ provider: "TRAKT", instance: "default", pct: 35 }];
  assert.match(api.movieProgressBox(), /<b>35%<\/b>/);
  assert.match(api.movieProgressBox(), /Watched once/);
});

function show(presence) {
  const api = modal(presence, "show");
  api.state.meta = { detail: { number_of_episodes: 3, seasons: [{ season: 1, episode_count: 3 }] } };
  api.state.seasons.set("1", { episodes: [1, 2, 3].map((episode) => ({ episode, name: "Episode " + episode })) });
  return api;
}

for (const tracker of [false, true]) test(`${tracker ? "Tracker" : "Media hub"} seasons show newest first without reversing next episodes`, () => {
  const api = show({ synced: entry(1, epoch, [{ season: 1, episode: 2, epoch }]) });
  api.state.meta.detail.seasons = [1, 0, 3, 2].map(season => ({season, episode_count:2}));
  if (tracker) api.state.tracker = {data:{plays:[{season:1, episode:2, date:new Date(epoch * 1000).toISOString()}]}};
  for (const season of [0, 2, 3]) api.state.seasons.set(String(season), {episodes:[]});
  assert.deepEqual([...api.seasonProgress().matchAll(/data-mm-season-toggle="(\d+)"/g)].map(match => Number(match[1])), [3, 2, 1]);
  api.state.overviewChosenSeason = 0;
  assert.deepEqual([...api.seasonProgress().matchAll(/data-mm-season-toggle="(\d+)"/g)].map(match => Number(match[1])), [3, 2, 1, 0]);
  assert.deepEqual([...api.episodesTab().matchAll(/data-mm-season="(\d+)"/g)].map(match => Number(match[1])), [3, 2, 1, 0]);
  assert.equal(api.upNext().first.season, 2);
  assert.equal(api.upNext().first.episode, 1);
  if (tracker) api.state.tracker.data.plays = [];
  else api.state.presence = {};
  assert.equal(api.upNext().first.season, 1);
  assert.equal(api.upNext().first.episode, 1);
  assert.deepEqual(api.state.meta.detail.seasons.map(row => row.season), [1, 0, 3, 2]);
});

test("season rows use actual watched episode positions and include resume-only activity", () => {
  const api = show({scrobble:entry(1, epoch, [{season:1,episode:3,epoch}])});
  api.state.meta.detail.seasons[0].air_date = "2026-01-02";
  api.state.progress = [{season:1,episode:2,pct:66,remaining:1320}];
  api.state.overviewSeason = 1;
  const html = api.seasonProgress();
  assert.match(html, /2026 · 3 episodes/);
  assert.match(html, /In progress/);
  assert.match(html, /width:0%[^]*width:66%[^]*width:100%/);
  assert.match(html, /Where you left off/);
  assert.match(html, /22m left/);
  assert.match(html, /66% watched/);
  assert.doesNotMatch(html, /data-mm-episode="1:1"/);
  assert.match(html, /Show all 3 episodes/);
  api.state.seasonEpisodesExpanded = true;
  assert.match(api.seasonProgress(), /data-mm-episode="1:1"/);
  assert.match(api.seasonProgress(), /Show less/);
  api.state.presence = {};
  assert.match(api.seasonProgress(), /In progress/);
  api.state.progress = [{season:1,episode:99,pct:66}];
  assert.match(api.seasonProgress(), /Not started/);
});

test("season episode previews retain complete history and escape metadata", () => {
  const api = show({});
  api.state.overviewSeason = 1;
  api.state.seasons.set("1", {episodes:Array.from({length:5}, (_, index) => ({episode:index+1,name:'<img src=x>',air_date:"2099-01-01"}))});
  let html = api.seasonProgress();
  assert.equal((html.match(/data-mm-episode=/g) || []).length, 3);
  assert.match(html, /Show all 5 episodes/);
  assert.match(html, /Upcoming/);
  assert.doesNotMatch(html, /<img src=x>/);
  api.state.seasonEpisodesExpanded = true;
  assert.equal((api.seasonProgress().match(/data-mm-episode=/g) || []).length, 5);
  api.state.seasons.set("1", {loading:true});
  assert.match(api.seasonProgress(), /Loading episodes/);
  api.state.seasons.set("1", {error:true});
  assert.match(api.seasonProgress(), /data-mm-season-retry="1"/);
  api.state.seasons.set("1", {episodes:[]});
  assert.match(api.seasonProgress(), /No episodes found/);
});

test("scrobbled episodes drive totals, next episode and watched badges", () => {
  const api = show({ scrobble: entry(1, epoch, [{ season: 1, episode: 1, epoch }]) });
  assert.match(api.overviewTab(), /1\/3 watched/);
  assert.match(api.overviewTab(), /aria-valuenow="33"/);
  assert.equal(api.upNext().label, "Continue watching");
  assert.equal(api.upNext().first.episode, 2);
  assert.match(api.seasonProgress(), /1\/3/);
  assert.equal((api.episodesTab().match(/cw-mm-eprow is-watched/g) || []).length, 1);
  assert.match(api.episodeSlot("Last watched", { season: 1, episode: 1 }), /Watched/);
});

test("episodes shared by history and scrobbles count once and retain the latest date", () => {
  const api = show({
    synced: entry(1, epoch - 86400, [{ season: 1, episode: 1, epoch: epoch - 86400 }]),
    scrobble: entry(2, epoch, [{ season: 1, episode: 1, epoch }, { season: 1, episode: 2, epoch }]),
  });
  assert.match(api.overviewTab(), /2\/3 watched/);
  assert.match(api.overviewTab(), /aria-valuenow="67"/);
  assert.match(api.seasonProgress(), /2\/3/);
  assert.equal(api.upNext().first.episode, 3);
  const html = api.episodesTab();
  assert.equal((html.match(/cw-mm-eprow is-watched/g) || []).length, 2);
  assert.match(html, /title="2026-01-02"/);
  assert.doesNotMatch(html, /title="2026-01-01"/);
});

test("unwatched shows start at the first episode and history-only shows still advance", () => {
  const empty = show({});
  assert.equal(empty.upNext().label, "Start watching");
  assert.match(empty.overviewTab(), /0\/3 watched/);
  const api = show({ synced: entry(1, epoch, [{ season: 1, episode: 1, epoch }]) });
  assert.equal(api.upNext().first.episode, 2);
  assert.match(api.overviewTab(), /1\/3 watched/);
});


test("pending and failed watch status never imply an unwatched title", () => {
  for (const api of [modal(), show(null)]) {
    api.state.presenceLoading = true;
    assert.match(api.overviewTab(), /Checking watch status/);
    assert.doesNotMatch(api.overviewTab(), /Not watched yet|Not started|0\/3 watched|Start watching/);
    api.state.presenceLoading = false;
    assert.match(api.overviewTab(), /Watch status unavailable/);
    assert.doesNotMatch(api.overviewTab(), /Not watched yet|Not started|0\/3 watched|Start watching/);
  }
});

function deferred() {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return {promise, resolve};
}

function loadingModal(playback = false) {
  const metas = [], requests = [], body = {innerHTML:"",scrollTop:0,querySelector:()=>null}, panel = {innerHTML:"",contains:()=>false};
  const root = {hidden:true,classList:{toggle(){}},addEventListener(){},querySelector:selector => selector === ".cw-mm-body" ? body : selector === ".cw-mm-panel" ? panel : selector === "[data-mm-status-picker][open]" ? null : {style:{},focus(){}},querySelectorAll:()=>[]};
  const context = {
    window:{addEventListener(){},requestAnimationFrame:callback=>queueMicrotask(callback),CW:{Meta:{get:() => {const d=deferred();metas.push(d);return d.promise;}},ProfileDateTime:{format:date=>date.toISOString()}}},
    navigator:{language:"en-US"},
    document:{createElement:()=>root,body:{appendChild(){}},addEventListener(){},documentElement:{dataset:{cwPermPlayback:playback ? "on" : "off"},classList:{add(){},remove(){}}}},
    fetch:url=>{const d=deferred();requests.push({url,...d});return d.promise;},
  };
  vm.runInNewContext(source.replace("  (window.CW ||= {}).ProfileMediaModal =", "  patchContent = (host, html) => { host.innerHTML = html; };\n  window.testExtra = { loadCollection, openPerson: (id) => go({ person: id, view: currentView() }), onClick, state, scheduleRender, step, go };\n  (window.CW ||= {}).ProfileMediaModal ="),context);
  return {api:context.window.CW.ProfileMediaModal,extra:context.window.testExtra,metas,requests,body,panel};
}

const tick = () => new Promise(resolve => setImmediate(resolve));
const response = data => ({ok:true,json:async()=>data});

test("metadata renders before slow presence and presence renders before slow metadata", async () => {
  for (const metadataFirst of [true,false]) {
    const f=loadingModal();
    const opening=f.api.open({type:"movie",tmdb:"1",title:"Example"});
    if (metadataFirst) f.metas[0].resolve({overview:"Description ready"});
    else f.requests[0].resolve(response({ok:true,scrobble:entry(1)}));
    await tick();
    assert.match(f.body.innerHTML, metadataFirst ? /Description ready/ : /Watched once/);
    assert.match(f.body.innerHTML, metadataFirst ? /Checking watch status/ : /Loading details/);
    if (metadataFirst) f.requests[0].resolve(response({ok:true,scrobble:entry(1)}));
    else f.metas[0].resolve({overview:"Description ready"});
    await opening;
    assert.match(f.body.innerHTML,/Description ready/);
    assert.match(f.body.innerHTML,/Watched once/);
  }
});

test("late responses from a closed title do not replace the current title", async () => {
  const f=loadingModal();
  const first=f.api.open({type:"movie",tmdb:"1",title:"First"});
  f.api.close();
  const second=f.api.open({type:"movie",tmdb:"2",title:"Second"});
  f.metas[1].resolve({title:"Second ready"});
  f.requests[1].resolve(response({ok:true}));
  await second;
  f.metas[0].resolve({title:"Stale title"});
  f.requests[0].resolve(response({ok:true,scrobble:entry(1)}));
  await first;
  assert.match(f.body.innerHTML,/Second ready/);
  assert.doesNotMatch(f.body.innerHTML,/Stale title|Watched once/);
});

test("shows prefetch the watched season before metadata and retry interrupted loads on reopen", async () => {
  const f=loadingModal();
  const item={type:"show",tmdb:"1",title:"Show"};
  const presence={ok:true,scrobble:entry(1,epoch,[{season:4,episode:2,epoch}])};
  const first=f.api.open(item);
  f.requests[0].resolve(response(presence));
  await tick();
  assert.match(f.requests[1].url,/season=4/);
  assert.match(f.body.innerHTML,/1 episode watched/);
  f.api.close();
  const second=f.api.open(item);
  f.requests[2].resolve(response(presence));
  await tick();
  assert.match(f.requests[3].url,/season=4/);
  f.metas[0].resolve(null);
  f.metas[1].resolve({detail:{number_of_episodes:3,seasons:[{season:4,episode_count:3}]}});
  f.requests[1].resolve(response({ok:true,episodes:[{episode:3,name:"Stale episode"}]}));
  f.requests[3].resolve(response({ok:true,episodes:[{episode:3,name:"Current episode"}]}));
  await Promise.all([first,second]);
  await tick();
  assert.match(f.body.innerHTML + f.panel.innerHTML,/Current episode/);
  assert.doesNotMatch(f.body.innerHTML + f.panel.innerHTML,/Stale episode/);
});


test("unmatched watches do not inflate progress or suggest an unwatched starting point", () => {
  const api = show({ scrobble: entry(2, epoch, [{ season: 4, episode: 1, epoch }, { season: 1, episode: 9, epoch }]) });
  assert.match(api.overviewTab(), /0\/3 watched/);
  assert.match(api.overviewTab(), /2 watched episodes could not be matched/);
  assert.doesNotMatch(api.overviewTab(), /Start watching/);
  assert.equal(api.upNext().first, null);
  assert.match(api.seasonProgress(), /0\/3/);
});

test("episode details use full metadata and only that episode's provider records", () => {
  const api = show({ scrobble: entry(2, epoch, [
    { season: 1, episode: 1, epoch, present: [{ provider: "PLEX" }] },
    { season: 1, episode: 2, epoch, present: [{ provider: "TRAKT" }] },
  ]) });
  api.state.seasons.get("1").episodes[0] = { episode: 1, name: "Pilot", overview: "Full synopsis & ending", runtime: 42, vote_average: 8.2, air_date: "2026-01-01" };
  api.state.episode = { season: 1, episode: 1 };
  const html = api.episodeDetail();
  assert.match(html, /data-mm-crumb="title"/);
  assert.match(html, /data-mm-crumb="season"/);
  assert.match(html, /Pilot/);
  assert.match(html, /Full synopsis &amp; ending/);
  assert.match(html, /42m/);
  assert.ok(html.includes("<b>8.2</b></span><span><strong>TMDB</strong>"));
  assert.match(html, /Watched/);
  assert.match(html, /PLEX/);
  assert.doesNotMatch(html, /TRAKT/);
  assert.match(api.episodesTab(), /<button[^>]+data-mm-episode="1:1"/);
});


test("episode credits show guests and their characters without series cast or empty sections", () => {
  const api = show({});
  api.state.episode = { season: 1, episode: 1 };
  api.state.meta.credits = { cast: [{ name: "Series regular" }] };
  const ep = api.state.seasons.get("1").episodes[0];
  assert.doesNotMatch(api.episodeDetail(), /Guest cast|writing credits|Series regular/);
  ep.guest_stars = [{ name: "Guest <One>", character: "A & B", profile_path: "/guest.jpg" }, { name: "Guest Two" }];
  ep.crew = [{ name: "Director One", job: "Director" }, { name: "Writer One", job: "Teleplay" }];
  const html = api.episodeDetail();
  assert.match(html, /Guest cast/);
  assert.match(html, /Guest &lt;One&gt;/);
  assert.match(html, /A &amp; B/);
  assert.match(html, /path=%2Fguest.jpg/);
  assert.match(html, /cw-mm-initials/);
  assert.match(html, /Director One/);
  assert.match(html, /Teleplay/);
  assert.doesNotMatch(html, /Series regular/);
});


test("stale upcoming episodes already watched are never recommended", () => {
  const api = show({ scrobble: entry(3, epoch, [1, 2, 3].map(episode => ({ season: 1, episode, epoch }))) });
  api.state.meta.detail.next_episode_to_air = { season_number: 1, episode_number: 2, name: "Stale upcoming", air_date: "2099-01-01" };
  assert.doesNotMatch(api.overviewTab(), /Stale upcoming|Upcoming/);
});

test("collection metadata is lazy and watch status is requested in a single batch", async () => {
  const f = loadingModal();
  const opening = f.api.open({ type: "movie", tmdb: "1", title: "Film" });
  f.metas[0].resolve({ detail: { belongs_to_collection: { id: 7, name: "Collection" } } });
  f.requests[0].resolve(response({ ok: true }));
  await opening;
  assert.equal(f.requests.length, 1);
  assert.match(f.body.innerHTML, /data-mm-collection/);
  const loading = f.extra.loadCollection();
  assert.match(f.requests[1].url, /collection=7/);
  f.requests[1].resolve(response({ ok: true, parts: [{ id: 1, title: "First" }, { id: 2, title: "Second" }] }));
  await tick();
  assert.match(f.requests[2].url, /movie-watch-status\?tmdb=1%2C2/);
  f.requests[2].resolve(response({ ok: true, watched: { "1": true, "2": null } }));
  await loading;
  assert.match(f.panel.innerHTML, /Status unavailable/);
  assert.doesNotMatch(f.panel.innerHTML.split('<details class="cw-collection-list"')[1], /Not watched|1 of 2 watched/);
});

test("leaving an actor ignores its late response and reuses metadata on reopening", async () => {
  const f = loadingModal();
  const opening = f.api.open({ type: "movie", tmdb: "1", title: "Film" });
  f.metas[0].resolve({ title: "Film" });
  f.requests[0].resolve(response({ ok: true }));
  await opening;
  const actor = f.extra.openPerson("12");
  assert.match(f.body.innerHTML, /Loading filmography/);
  f.extra.onClick({ target: { closest: selector => selector === "[data-mm-person-back]" ? {} : null } });
  f.requests[1].resolve(response({ ok: true, name: "Actor", credits: [] }));
  await actor;
  assert.doesNotMatch(f.body.innerHTML, /Also appears in/);
  await f.extra.openPerson("12");
  assert.equal(f.requests.length, 2);
  assert.match(f.body.innerHTML, /Actor/);
});

test("a show lists each paused episode with its provider", () => {
  const api = modal({ synced: null, scrobble: null }, "show");
  api.state.progress = [
    { rid: "0", provider: "PLEX", instance: "default", label: "Plex", pct: 48, remaining: 1500, updated: "", season: 2, episode: 4, episodeTitle: "The Long Night", record: { can_remove_progress: true } },
    { rid: "1", provider: "TRAKT", instance: "default", label: "Trakt", pct: 12, remaining: 0, updated: "", season: 1, episode: 1, episodeTitle: "", record: {} },
  ];
  const html = api.showResumePoints();
  assert.match(html, /Resume points/);
  assert.match(html, /S2E4<\/span><strong>The Long Night/);
  assert.match(html, /S1E1/);
  assert.match(html, /48%/);
  api.state.progress = [];
  assert.equal(api.showResumePoints(), "");
});

test("resume points group providers by episode and keep account actions and progress distinct", () => {
  const api = modal(null, "show", {canWrite:()=>true});
  api.state.progress = [
    {rid:"cw",provider:"CROSSWATCH",label:"CrossWatch",instance:"default",season:1,episode:1,episodeTitle:"S01E01",pct:65,remaining:1080},
    {rid:"plex",provider:"PLEX",label:"Plex",instance:"family",instanceLabel:"Family",season:1,episode:1,episodeTitle:"No Strings",pct:42,remaining:1500,record:{can_remove_progress:true}},
    {rid:"trakt",provider:"TRAKT",label:"Trakt",instance:"default",season:1,episode:1,episodeTitle:"No Strings",pct:60,remaining:1200},
    {rid:"next",provider:"PLEX",label:"Plex",instance:"default",season:1,episode:2,episodeTitle:"S01E02",pct:10},
    {rid:"unknown",provider:"PLEX",label:"Plex",instance:"default",pct:20},
    {rid:"unknown2",provider:"TRAKT",label:"Trakt",instance:"default",pct:30},
  ];
  const html = api.showResumePoints();
  assert.equal((html.match(/class="cw-mm-resume-episode"/g)||[]).length,4);
  assert.equal((html.match(/<strong>No Strings<\/strong>/g)||[]).length,1);
  assert.doesNotMatch(html,/S01E01|S01E02/);
  assert.match(html,/Plex · Family/);
  assert.match(html,/data-ia-ref="PLEX:family" data-ia-play="plex"/);
  for (const pct of [65,42,60,10,20,30]) assert.match(html,new RegExp(`aria-valuenow="${pct}"`));
  assert.match(html,/18m left/);
  assert.match(html,/25m left/);
  assert.equal((html.match(/data-mm-progress/g)||[]).length,1);
});

test("Tracker resume points and season previews only include the selected CrossWatch instance", () => {
  const api=show({});
  api.state.progress=[
    {provider:"CROSSWATCH",label:"CrossWatch",instance:"family",instanceLabel:"Family",season:1,episode:2,pct:35},
    {provider:"PUBLICMETADB",instance:"default",season:1,episode:2,pct:66},
    {provider:"crosswatch",instance:"default",season:1,episode:2,pct:80},
  ];
  api.state.tracker={label:"Family",data:{provider_instance:"family",plays:[],progress:[]}};
  const html=api.showResumePoints();
  assert.match(html,/CrossWatch · Family/);
  assert.doesNotMatch(html,/PUBLICMETADB/);
  assert.match(html,/35%/);
  assert.doesNotMatch(html,/66%|80%/);
  assert.equal((html.match(/class="cw-mm-resume-episode"/g)||[]).length,1);
  api.state.overviewSeason=1;
  assert.match(api.seasonProgress(),/35% watched/);
  api.state.progress=api.state.progress.slice(1);
  assert.doesNotMatch(api.seasonProgress(),/66% watched|80% watched/);
  assert.equal(api.showResumePoints(),"");
  api.state.progress=[];
  assert.equal(api.showResumePoints(),"");
  assert.doesNotMatch(api.seasonProgress(),/In progress/);
});

test("Tracker movie progress only includes its default CrossWatch instance alongside local watch history", () => {
  const api=modal({});
  api.state.progress=[{provider:"PUBLICMETADB",instance:"default",pct:66},{provider:"crosswatch",instance:"default",pct:35},{provider:"CROSSWATCH",instance:"family",pct:80}];
  api.state.tracker={data:{plays:[{date:"2026-11-13T12:00:00Z"}],progress:[]}};
  assert.doesNotMatch(api.movieProgressBox(),/PUBLICMETADB|66%|80%/);
  assert.match(api.movieProgressBox(),/35%/);
  assert.match(api.movieProgressBox(),/Watched once/);
});

test("Tracker progress actions only target the selected CrossWatch instance", () => {
  let menu;
  const api = modal({}, "movie", {canWrite:()=>true,openMenu:options=>{menu=options;}});
  api.state.tracker = {data:{provider_instance:"family"}};
  api.state.progress = [
    {rid:"cw",provider:"crosswatch",instance:"family",record:{can_remove_progress:true}},
    {rid:"other-cw",provider:"crosswatch",instance:"default",record:{can_remove_progress:true}},
    {rid:"plex",provider:"plex",instance:"family",record:{can_remove_progress:true}},
  ];
  api.openProgressActions({dataset:{iaPlay:"cw"}});
  assert.equal(menu.progressRows.length, 1);
  assert.equal(menu.progressRows[0].rid, "cw");
  assert.equal(menu.progressRows[0].instance, "family");
  assert.equal(menu.focusRow, "cw");
});

for (const type of ["movie", "show"]) for (const instance of [null, "default", "CW-P01"]) test(`Tracker ${type} progress requests are scoped to ${instance || "implicit default"}`, async () => {
  const f = loadingModal(true);
  const data = {provider_instance:instance,plays:[],ratings:[],watchlist:[],collection:[]};
  const opening = f.api.open({type,tmdb:"1",title:"Example"},{tracker:{data}});
  const progress = f.requests.find(request => request.url.includes("/playback_progress/items?"));
  const query = new URL(progress.url, "http://localhost").searchParams;
  assert.equal(query.get("provider"), "crosswatch");
  assert.equal(query.get("instance_id"), instance || "default");
  assert.equal(query.get(type === "movie" ? "tmdb" : "show_tmdb"), "1");
  progress.resolve(response({items:[]}));
  f.metas[0].resolve({});
  f.requests.find(request => request !== progress).resolve(response({ok:true}));
  await opening;
});

test("media cards outside the tracker keep progress from all providers", async () => {
  const f = loadingModal(true);
  const opening = f.api.open({type:"movie",tmdb:"1",title:"Example"});
  const progress = f.requests.find(request => request.url.includes("/playback_progress/items?"));
  const query = new URL(progress.url, "http://localhost").searchParams;
  assert.equal(query.has("provider"), false);
  assert.equal(query.has("instance_id"), false);
  progress.resolve(response({items:[{media_type:"movie",records:[
    {provider:"plex",instance_id:"family",ids:{tmdb:"1"},progress_percent:35},
    {provider:"crosswatch",instance_id:"default",ids:{tmdb:"1"},progress_percent:66},
  ]}]}));
  f.metas[0].resolve({});
  f.requests.find(request => request !== progress).resolve(response({ok:true}));
  await opening;
  await tick();
  assert.match(f.body.innerHTML,/35%/);
  assert.match(f.body.innerHTML,/66%/);
});

test("opened from the tracker the card shows that instance's plays and hands actions back", async () => {
  const f=loadingModal();
  const actions=[];
  const plays=[{key:"tmdb:1",date:"2026-11-04T08:56:00Z"},{key:"tmdb:1@1",date:"2026-08-13T06:56:00Z"}];
  const data={title:{art:{tmdb:"1"}},plays,ratings:[{rating:8}],watchlist:[],collection:[]};
  const opening=f.api.open({type:"movie",tmdb:"1",title:"Example"},{tracker:{label:"Desk",data,onAction:(action,key)=>actions.push([action,key])}});
  await tick();
  assert.match(f.body.innerHTML,/<small class="cw-mm-muted">Desk<\/small>/);
  assert.match(f.body.innerHTML,/Watched 2 times/);
  assert.doesNotMatch(f.body.innerHTML,/Checking watch status/);
  assert.match(f.body.innerHTML,/8\/10/);
  const target=selector=>({closest:wanted=>wanted.split(",").some(part=>selector.includes(part.replace(/^\[|\]$/g,"").split("=")[0]))?{dataset:selector.includes("edit")?{mmTrkEdit:"tmdb:1"}:{mmTrk:"rate"}}:null});
  f.extra.onClick({target:target("data-mm-trk")});
  f.extra.onClick({target:target("data-mm-trk-edit")});
  assert.deepEqual(actions,[["rate",""],["edit","tmdb:1"]]);
  f.api.updateTracker({...data,plays:plays.slice(0,1)});
  await tick();
  assert.match(f.body.innerHTML,/Watched once/);
  f.api.updateTracker({...data,title:{art:{tmdb:"2"}},plays:[]});
  assert.match(f.body.innerHTML,/Watched once/);
  f.metas[0].resolve({});
  f.requests[0].resolve(response({ok:true}));
  await opening;
});

test("background renders coalesce and queued updates cannot repaint a closed card", async () => {
  const f=loadingModal();
  const opening=f.api.open({type:"movie",tmdb:"1",title:"Example"});
  f.metas[0].resolve({overview:"Initial description"});
  f.requests[0].resolve(response({ok:true}));
  await opening;
  f.extra.state.meta.overview="Updated description";
  const panelUpdate=f.extra.scheduleRender(true);
  const fullUpdate=f.extra.scheduleRender();
  assert.equal(panelUpdate,fullUpdate);
  assert.equal(fullUpdate,f.extra.scheduleRender(true));
  await fullUpdate;
  assert.match(f.body.innerHTML,/Updated description/);
  f.extra.state.meta.overview="Should not render";
  const closedUpdate=f.extra.scheduleRender();
  f.api.close();
  await closedUpdate;
  assert.doesNotMatch(f.body.innerHTML,/Should not render/);
});

test("a stacked preview has no tracker box and no write actions", async () => {
  const f=loadingModal();
  const opening=f.api.open({type:"movie",tmdb:"1",title:"Example"},{stacked:true});
  assert.equal(f.extra.state.stacked,true);
  assert.equal(f.extra.state.tracker,null);
  f.metas[0].resolve({});
  f.requests[0].resolve(response({ok:true}));
  await opening;
  assert.doesNotMatch(f.body.innerHTML,/In your tracker/);
  f.api.close();
  assert.equal(f.extra.state.tracker,null);
});
