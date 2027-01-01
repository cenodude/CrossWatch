/* tests/profile-mobile.browser.mjs */
/* CrossWatch - Profile artwork and touch workflows at phone widths */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
import './i18n-browser-setup.mjs';
import test from "node:test";
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {readFile, mkdir} from "node:fs/promises";
import {chromium, webkit} from "playwright";
import {savedLayout} from "./ui-layout-test-helper.mjs";

const template = execFileSync("python", ["-c", "import ui_frontend; print(ui_frontend.get_hub_html({'is_admin':True,'username':'mobile','display_name':'Mobile preview'}))"], {encoding:"utf8",maxBuffer:1024*1024});
const profileTemplate = execFileSync("python", ["-c", "import ui_frontend; print(ui_frontend.get_profile_html({'is_admin':True,'username':'mobile','display_name':'Mobile preview'}))"], {encoding:"utf8",maxBuffer:1024*1024});
const items = ["The Grand Budapest Hotel", "A long episode title with plenty of words", "Arrival"].map((title,index)=>({key:`movie:tmdb:${index+1}`,type:"movie",title,year:2014,ids:{tmdb:String(index+1)},tmdb:String(index+1),sort_epoch:1793989800,watched_at:"2026-11-06T18:30:00Z",last_collected_at:1793989800,rating:8.5,watch_count:3,watch_epochs:[1793989800,1791311400,1757185800],providers:["PLEX","TRAKT"],sources_by_provider:{PLEX:["default"],TRAKT:["default"]},progress:45,can_update_progress:true,can_mark_watched:true,can_remove_progress:true,provider:"PLEX",provider_instance:"default",duration:120,remaining_minutes:66,media:{resolution:"4k",hdr:"dolby_vision",audio:"truehd"}}));

for (const theme of ['original','flat-dark','flat-light']) test(`${theme}: mobile More opens the available Hub tabs`, async t => {
  const {page} = await fixture(t,theme,390);
  const more = page.getByRole('button',{name:'More',exact:true});
  assert.equal(await more.locator('.cw-mobile-nav-label').textContent(),'More');
  await more.click();
  const menu = page.locator('.cw-mobile-context-destinations');
  const names=await page.locator('.cw-profile-tabs [data-profile-tab]').evaluateAll(nodes=>nodes.map(node=>node.querySelector('.material-symbols-rounded').textContent+node.querySelector('[data-tab-label]').textContent));
  assert.deepEqual(await menu.getByRole('button').allTextContents(),names);
  assert.equal(await menu.getByRole('link').textContent(),'dashboard_customizeCustomize');
  assert.equal(await page.locator('#tab-tools').isVisible(),false);
  if (process.env.CW_MENU_SCREENSHOTS) {
    await mkdir(process.env.CW_MENU_SCREENSHOTS,{recursive:true});
    await page.screenshot({path:`${process.env.CW_MENU_SCREENSHOTS}/${theme}-hub-context.png`});
  }
  await menu.getByRole('button',{name:'History',exact:true}).click();
  await page.waitForFunction(()=>document.body.dataset.profileView==='history');
  assert.equal(await more.getAttribute('aria-expanded'),'false');
  await more.click();
  assert.equal(await menu.getByRole('button',{name:'History',exact:true}).getAttribute('aria-current'),'page');
  assert.equal(await menu.evaluate(node=>[...node.children].every(item=>item.getBoundingClientRect().right<=innerWidth)),true);
  await page.setViewportSize({width:1440,height:900});
  assert.equal(await menu.getByRole('button',{name:'History',exact:true}).isVisible(),false);
  assert.equal(await page.locator('#tab-tools').isVisible(),true);
});

async function fixture(t,theme,width,{count=0,activity=false,history=false,hero=false,playback=false,library=false,liveRoutes=false,trending=false,emptyWall=false,playing=null}={}) {
  const browser=await (process.env.CW_PROFILE_BROWSER === "webkit" ? webkit : chromium).launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width,height:844},hasTouch:width<=760,isMobile:width<=760,reducedMotion:'reduce'});
  page.setDefaultTimeout(6000);
  const errors=[];
  page.on('pageerror',error=>errors.push(error.message));
  t.after(()=>assert.deepEqual(errors,[]));
  const state={empty:false,queries:[],playing,watchGate:null,gates:new Map(),username:'mobile'};
  if(hero) await page.clock.install();
  const fixtureItems = count ? Array.from({length:count},(_,index)=>({...items[index % items.length],key:`movie:tmdb:${index+1}`,title:`Movie ${index+1}`,tmdb:String(index+1),ids:{tmdb:String(index+1)}})) : items;
  const render=source=>page.evaluate(({source,theme,hero,activity})=>{
    const doc=new DOMParser().parseFromString(source,'text/html');
    doc.querySelectorAll('script').forEach(script=>script.remove());
    doc.documentElement.className=theme==='original'?'cw-theme-original':`cw-theme-${theme==='flat-light'?'light':'dark'}`;
    if(theme!=='original') doc.documentElement.dataset.cwTheme=theme;
    doc.getElementById(theme==='original'?'cw-theme-flat-css':'cw-theme-original-css')?.remove();
    const bootstrap=doc.createElement('script');
    bootstrap.textContent='window.CW={AuthState:{read:()=>({isAdmin:true,permissions:{write:true}})},Meta:{peek:()=>null,get:async()=>({year:2026,runtime_minutes:58,genres:["Drama","Mystery"],detail:{number_of_seasons:2,status:"Returning Series"}})}};';
    doc.body.append(bootstrap);
    for(const path of [...(activity?['helpers/provider-meta']:[]),'helpers/mobile-experience','helpers/card-actions','helpers/airing-card','helpers/selection-bar','helpers/profile-datetime','helpers/month-bar','helpers/icon-select','helpers/ui-layout','helpers/account-menu','helpers/mobile-settings',...(hero?['helpers/profile-select','js/overview-profile']:[]),'js/profile-page']) {
      const script=doc.createElement('script');
      script.src=`/assets/${path}.js`;
      doc.body.append(script);
    }
    return '<!doctype html>'+doc.documentElement.outerHTML;
  },{source,theme,hero,activity});
  const html=await render(template), profileHtml=await render(profileTemplate);
  await page.route('https://profile-mobile.test/**',async route=>{
    const url=new URL(route.request().url()),path=url.pathname;
    if(path.startsWith('/assets/')) {
      try{return route.fulfill({body:await readFile(new URL('..'+path,import.meta.url)),contentType:path.endsWith('.css')?'text/css':path.endsWith('.woff2')?'font/woff2':path.endsWith('.svg')?'image/svg+xml':'text/javascript'});}
      catch{return route.fulfill({status:404,body:''});}
    }
    if(path.startsWith('/art/')) return route.fulfill({contentType:'image/svg+xml',body:url.searchParams.get('kind')==='logo'?'<svg xmlns="http://www.w3.org/2000/svg" width="1000" height="150"><text x="0" y="120" font-size="110" font-family="sans-serif" fill="white">THE INSTITUTE</text></svg>':'<svg xmlns="http://www.w3.org/2000/svg" width="400" height="600"><rect width="400" height="600" fill="#243c57"/><circle cx="200" cy="200" r="100" fill="#447a89"/><path d="M0 600L200 250L400 600" fill="#c89162"/></svg>'});
    if(path.startsWith('/api/')) {
      const list=state.empty?[]:fixtureItems;
      state.queries.push({path,params:Object.fromEntries(url.searchParams)});
      if(state.gates.has(path)) await state.gates.get(path);
      if(path==='/api/watch/currently_watching') {
        state.watchStarted?.();
        if(state.watchGate) await state.watchGate;
      }
      let json={ok:true};
      if(path==='/api/profile') json={user:{is_admin:true,username:'mobile',display_name:'Mobile preview',permissions:{write:true},preferences:{},sessions:[]}};
      if(hero && path==='/api/app-auth/status') json={authenticated:true,user:{is_admin:true,username:'mobile',display_name:'Mobile preview'}};
      if(hero && path==='/api/user-profiles') json={items:[{id:'family',label:'Family'}]};
      if(path==='/api/watch/currently_watching') json={streams:state.playing?[state.playing,...(state.others||[])]:[],hub_revision:state.hubRevision || 'initial'};
      if(['/api/profile/collection','/api/profile/history','/api/profile/ratings','/api/profile/watchlist'].includes(path)) json={items:list,total:list.length,page:1,page_size:24,pages:1,counts:{total:list.length,movies:list.length},providers:['PLEX','TRAKT'],months:[]};
      if(history && path==='/api/profile/history') Object.assign(json,{
        items:list.map(item=>({...item,present:[{provider:'PLEX',instance:'default'}],missing:[{provider:'TRAKT',instance:'default'}],source:{provider:'PLEX',instance:'default'},targets:[{provider:'TRAKT',instance:'default'}],method:'watcher'})),
        stats:{watches:list.length,plays:list.length,full:0,partial:list.length,endpoints:2,scrobbles:list.length},
        counts:{all:list.length,movie:list.length,episode:0},
        providers:[{provider:'PLEX',count:list.length},{provider:'TRAKT',count:list.length}],
        months:list.length?[{month:'2025-01',count:1},{month:'2026-11',count:2}]:[],
      });
      if(library && ['/api/profile/watchlist','/api/profile/ratings','/api/profile/collection'].includes(path)) Object.assign(json,{
        items:list.map(item=>({...item,media_info:{resolution:'uhd_4k',hdr:'dolby_vision',audio:'dolby_atmos'},present:[{provider:'PLEX',instance:'default',rating:8.5}],missing:[{provider:'TRAKT',instance:'default'}]})),
        stats:{plays:list.length,full:0,partial:list.length,endpoints:2,mismatch:1,average:8.5},
        counts:{all:list.length,movie:list.length,ratings:{8.5:list.length}},
        providers:[{provider:'PLEX',count:list.length},{provider:'TRAKT',count:list.length}],
        months:list.length?[{month:'2025-01',count:1},{month:'2026-11',count:2}]:[],
      });
      if(path==='/api/playback_progress/items') json={items:list,total:list.length,providers:[],errors:[]};
      if(playback && path==='/api/playback_progress/items') Object.assign(json,{
        items:list.map((item,index)=>({...item,media_type:'movie',instance_id:'default',remote_id:`play-${index}`,progress_percent:45,providers:[{provider:'PLEX',instance_id:'default'}]})),
        providers:[{provider:'PLEX',instance_id:'default',configured:true,read:true,included:true},{provider:'TRAKT',instance_id:'default',configured:true,read:true,included:true}],
        errors:[{provider:'TRAKT',instance_id:'default',error_code:'provider_error',message:'Provider request failed',retryable:true}],
        months:list.length?[{month:'2025-01',count:1},{month:'2026-11',count:2}]:[],
        summary:{total:list.length,movies:list.length,almost_done:1,stale:1},
      });
      if(liveRoutes && path==='/api/playback_progress/items') json.items=json.items.slice(0,1).map(item=>({...item,
        live_state:'playing', live_progress_percent:76,
        live_routes:['crosswatch','trakt','simkl'].map(destination=>({kind:'watcher',source:'plex',source_instance:'default',source_label:'Living room',destination,destination_instance:'default',destination_label:destination==='trakt'?'My Trakt':'Default'})),
      }));
      if(path==='/api/dashboard/widgets') json={recent_history:{items:list},recent_scrobble:{items:list},latest_ratings:{items:list}};
      if(path==='/api/state/wall') json={items:list};
      if(trending && path==='/api/state/wall') json=emptyWall?{items:[],total:0}:{items:list,total:list.length};
      if(trending && path==='/api/metadata/trending') { const show=url.searchParams.get('typ')==='show'; json={ok:true,results:Array.from({length:8},(_,index)=>({tmdb:(show?950:900)+index,type:show?'show':'movie',title:`${show?'Show':'Trend'} ${index+1}`,year:2026,vote_average:7.4}))}; }
      if(path==='/api/profile/title') json={item:items[0],title:items[0].title};
      if(path==='/api/profile/preferences') json={preferences:{}};
      if(activity && path==='/api/events/feed') json={items:state.empty?[]:Array.from({length:8},(_,index)=>({id:String(index+1),kind:'sync',title:'Sync run completed',feature:index%2?'history':'watchlist',summary:'Sync run completed successfully, Plex -> Trakt, SIMKL, CrossWatch (Watchlist)',created_at:Math.floor(Date.now()/1000)-60-index*3600,event_count:14,status:index===1?'warning':'completed'})).map((row,index)=>index===2?{...row,kind:'watcher',domain:'scrobble',feature:'',title:'The Institute',item_title:'The Institute',summary:'The Institute -> PLEX, 94%',scrobble_destination:'PLEX',progress:'94%',route:'TRAKT -> PLEX',media_type:'episode',season:1,episode:5,event_count:3}:row)};
      if(activity && path==='/api/events/titles') { const now=Math.floor(Date.now()/1000), limit=Number(url.searchParams.get('limit')||50); json={items:state.empty?[]:url.searchParams.get('domain')==='scrobble'?[{id:90,domain:'scrobble',title:'The Institute',ident:'the institute|1|5',media_type:'episode',season:1,episode:5,ids:{show_tmdb:'1001'},source_provider:'PLEX',status:'running',progress:'62',last_event_at:now-30,kinds:['scrobble:watch'],destinations:[{provider:'TRAKT',instance:'default',state:'pending',group_id:7}]}]:Array.from({length:12},(_,index)=>({id:index+1,domain:'sync',run_id:`run-${index}`,title:[1,3].includes(index)?'The Institute':`Synced ${index+1}`,ident:index===1?'the institute|1|5':index===3?'the institute|1|4':`synced ${index+1}`,media_type:[1,3].includes(index)?'episode':'movie',season:[1,3].includes(index)?1:null,episode:index===1?5:index===3?4:null,year:2026,ids:{tmdb:String(700+index)},source_provider:'TRAKT',status:index===2?'failed':'completed',last_event_at:now-120-index*600-(state.activityShift||0),kinds:[index%2?'history:add':'watchlist:add'],destinations:[{provider:'SIMKL',instance:'default',state:'ok'},{provider:'CROSSWATCH',instance:'default',state:index===2?'fail':'ok'}]})).slice(0,limit)}; }
      if(activity && path==='/api/scheduling/status') json=state.empty?{}:{running:true,effective:{enabled:true,mode:'every_n_hours'},next_run_at:Date.now()/1000+10800};
      if (count && ['/api/profile/collection','/api/profile/history','/api/profile/ratings','/api/profile/watchlist','/api/playback_progress/items'].includes(path)) {
        const page = Number(url.searchParams.get('page') || 1), size = Number(url.searchParams.get('page_size') || 48);
        Object.assign(json,{items:list.slice((page-1)*size,page*size),page,page_size:size,pages:Math.ceil(list.length/size)});
      }
      if(state.providerRefs && path==='/api/profile/history') json.items=json.items.map(item=>({...item,present:state.providerRefs,missing:[]}));
      return route.fulfill({json});
    }
    return route.fulfill({contentType:'text/html',body:(path==='/profile'?profileHtml:html).replace('data-username="mobile"',`data-username="${state.username}"`)});
  });
  await page.goto('https://profile-mobile.test/hub');
  await page.locator('.cw-profile-tabs').waitFor({state:'attached'});
  await page.evaluate(()=>document.fonts.ready);
  return {page,state};
}

async function snapshot(page,name) {
  if(!process.env.CW_PROFILE_SCREENSHOTS) return;
  await mkdir(process.env.CW_PROFILE_SCREENSHOTS,{recursive:true});
  await page.locator('.cw-profile-panel.active').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/${name}.png`});
}

for(const width of [390,1440]) test(`Hub list cache restores pages and keeps unchanged artwork at ${width}px`,async t=>{
  const {page,state}=await fixture(t,'flat-dark',width,{history:true,library:true,playback:true});
  for(const tab of ['history','watchlist','ratings','collection','playback']) {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    const card=page.locator(`#profile-panel-${tab} .cw-hist-card, #profile-panel-${tab} .cw-collection-card, #profile-panel-${tab} :is(.cw-play-card,.cw-tape)`).first();
    await card.waitFor();
    await page.waitForFunction(()=>JSON.parse(sessionStorage.getItem('cw.hub.lists.v1')||'[]').length>0);
    await page.evaluate(()=>{
      const key='cw.hub.lists.v1',entries=JSON.parse(sessionStorage.getItem(key));
      entries.forEach(entry=>{entry.t=Date.now()-15*60*1000;});
      sessionStorage.setItem(key,JSON.stringify(entries));
    });
    let release;
    const gate=new Promise(resolve=>{release=resolve;});
    t.after(()=>release());
    const path=tab==='playback'?'/api/playback_progress/items':`/api/profile/${tab}`;
    state.gates.set(path,gate);
    await page.reload({waitUntil:'domcontentloaded'});
    await card.waitFor();
    await card.evaluate(el=>window.cachedListCard=el);
    const response=page.waitForResponse(r=>new URL(r.url()).pathname===path);
    state.gates.delete(path);release();await response;
    await page.waitForFunction(()=>!document.querySelector('[aria-busy="true"]'));
    assert.equal(await card.evaluate(el=>window.cachedListCard===el),true,tab);
  }
});

for(const theme of ['original','flat-dark','flat-light']) test(`Hub feature navigation uses sync colors in ${theme}`,async t=>{
  const {page}=await fixture(t,theme,390);
  for(const [tab,feature] of [['watchlist','watchlist'],['history','history'],['ratings','ratings'],['playback','progress'],['collection','collection']]) {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    await page.waitForFunction(({tab,feature})=>{
      const el=document.querySelector(`[data-profile-tab="${tab}"]`);
      const probe=document.createElement('span');probe.style.color=`rgb(var(--cw-feature-${feature}-rgb))`;document.body.append(probe);
      const expected=getComputedStyle(probe).color;probe.remove();return getComputedStyle(el).borderBottomColor===expected;
    },{tab,feature});
  }
  assert.equal(await page.locator('[data-cw-profile-menu-action="preferences"]').count(),0);
});

for(const width of [390,1440]) test(`Hub restores cached cards before profile and provider requests at ${width}px`,async t=>{
  const {page,state}=await fixture(t,'flat-dark',width,{activity:true});
  await page.locator('#profile-progress .cw-cw-card[data-profile-poster-key]').first().waitFor();
  await page.waitForFunction(()=>Object.keys(localStorage).some(key=>key.includes('.overview') && JSON.parse(localStorage.getItem(key)).payload.progress));
  await page.evaluate(()=>{
    for(const key of Object.keys(localStorage).filter(key=>key.includes('.overview'))) {
      const entry=JSON.parse(localStorage.getItem(key));entry.t=Date.now()-15*60*1000;localStorage.setItem(key,JSON.stringify(entry));
    }
  });
  let release;
  const gate=new Promise(resolve=>{release=resolve;});
  t.after(()=>release());
  for(const path of ['/api/profile','/api/dashboard/widgets','/api/state/wall','/api/insights','/api/status','/api/profile/collection','/api/playback_progress/items','/api/events/feed']) state.gates.set(path,gate);
  state.queries=[];
  state.playing={type:'movie',title:'Live movie',ids:{tmdb:'3'},state:'playing',progress:35,duration:120};
  await page.reload({waitUntil:'domcontentloaded'});
  await page.locator('#profile-progress .cw-cw-card[data-profile-poster-key]').first().waitFor();
  await page.locator('#profile-watchlist .cw-hub-feature-poster[data-profile-poster-key]').first().waitFor();
  await page.locator('#profile-now-title').filter({hasText:'Live movie'}).waitFor();
  assert.ok(state.queries.some(query=>query.path==='/api/profile'));
  await page.evaluate(()=>{
    window.savedProgressCard=document.querySelector('#profile-progress .cw-cw-card[data-profile-poster-key]');
    window.savedProgressImage=window.savedProgressCard.querySelector('img');
    window.savedWatchlistCard=document.querySelector('#profile-watchlist .cw-hub-feature-poster[data-profile-poster-key]');
    window.cardReplacements=0;
    new MutationObserver(records=>{window.cardReplacements+=records.reduce((sum,record)=>sum+record.removedNodes.length,0);}).observe(document.querySelector('#profile-progress'),{childList:true});
  });
  state.gates.clear();
  const refreshed=page.waitForResponse(response=>new URL(response.url()).pathname==='/api/playback_progress/items');
  release();
  await refreshed;
  await page.waitForFunction(()=>document.querySelector('#profile-display-name').textContent==='Mobile preview');
  assert.equal(await page.evaluate(()=>window.savedProgressCard===document.querySelector('#profile-progress .cw-cw-card[data-profile-poster-key]') && window.savedProgressImage===window.savedProgressCard.querySelector('img') && window.savedWatchlistCard===document.querySelector('#profile-watchlist .cw-hub-feature-poster[data-profile-poster-key]') && window.cardReplacements===0),true);
  assert.equal(await page.locator('#profile-now-title').textContent(),'Live movie');
});

test('Hub renders fast sections while a provider request is pending',async t=>{
  const {page,state}=await fixture(t,'flat-dark',390);
  await page.locator('#profile-progress .cw-cw-card[data-profile-poster-key]').first().waitFor();
  await page.evaluate(()=>localStorage.clear());
  let release;
  const gate=new Promise(resolve=>{release=resolve;});
  t.after(()=>release());
  state.gates.set('/api/profile/collection',gate);
  await page.reload({waitUntil:'domcontentloaded'});
  await page.locator('#profile-watchlist .cw-hub-feature-poster[data-profile-poster-key]').first().waitFor();
  await page.locator('#profile-progress .cw-cw-card[data-profile-poster-key]').first().waitFor();
  assert.equal(await page.locator('#profile-watchlist .cw-hub-feature-poster[data-profile-poster-key]').count(),1);
  release();
});

test('Hub clears cold loading placeholders when overview requests fail',async t=>{
  const {page}=await fixture(t,'flat-dark',390);
  await page.locator('#profile-progress [data-profile-poster-key]').first().waitFor();
  await page.evaluate(()=>localStorage.clear());
  await page.route('**/api/**',async route=>{
    const path=new URL(route.request().url()).pathname;
    if(['/api/dashboard/widgets','/api/state/wall','/api/playback_progress/items'].includes(path)) return route.fulfill({status:503,json:{error:'Unavailable'}});
    await route.fallback();
  });
  await page.reload({waitUntil:'domcontentloaded'});
  await page.getByText('No recent progress yet.',{exact:true}).waitFor();
  await page.getByText('No watchlist items yet.',{exact:true}).waitFor();
  assert.equal(await page.locator('#profile-progress [data-profile-poster-key],#profile-watchlist [data-profile-poster-key]').count(),0);
});

test('Hub updates progress in place and removes completed items after revalidation',async t=>{
  const {page,state}=await fixture(t,'flat-dark',390);
  await page.waitForFunction(()=>Object.keys(localStorage).some(key=>key.includes('.overview') && JSON.parse(localStorage.getItem(key)).payload.progress));
  let release;
  const gate=new Promise(resolve=>{release=resolve;});
  t.after(()=>release());
  state.gates.set('/api/dashboard/widgets',gate);
  await page.route('**/api/playback_progress/items?**',async route=>{
    await gate;
    await route.fulfill({json:{items:[{...items[2],progress:70},items[0]]}});
  });
  await page.reload({waitUntil:'domcontentloaded'});
  await page.locator('#profile-progress [data-profile-poster-key]').nth(2).waitFor();
  await page.evaluate(()=>{
    window.keptCard=document.querySelectorAll('#profile-progress [data-profile-poster-key]')[2];
    window.keptImage=window.keptCard.querySelector('img');
    window.keptPosterKey=window.keptCard.dataset.profilePosterKey;
    window.unchangedCard=document.querySelector('#profile-progress [data-profile-poster-key]');
  });
  release();
  await page.waitForFunction(()=>document.querySelector('#profile-progress [role="progressbar"]').getAttribute('aria-valuenow')==='70');
  assert.equal(await page.locator('#profile-progress [data-profile-poster-key]').count(),2);
  assert.equal(await page.evaluate(()=>{
    const cards=document.querySelectorAll('#profile-progress [data-profile-poster-key]');
    return cards[0]===window.keptCard && cards[0].querySelector('img')===window.keptImage && cards[0].dataset.profilePosterKey===window.keptPosterKey && cards[1]===window.unchangedCard;
  }),true);
});

test('Hub does not display cached cards belonging to another account',async t=>{
  const {page,state}=await fixture(t,'flat-dark',390);
  await page.locator('#profile-progress .cw-cw-card[data-profile-poster-key]').first().waitFor();
  await page.waitForFunction(()=>Object.keys(localStorage).some(key=>key.includes('.overview')));
  let release;
  const gate=new Promise(resolve=>{release=resolve;});
  t.after(()=>release());
  for(const path of ['/api/dashboard/widgets','/api/state/wall','/api/playback_progress/items']) state.gates.set(path,gate);
  state.username='another-user';
  await page.reload({waitUntil:'domcontentloaded'});
  await page.locator('#profile-progress .cw-profile-skeleton,.cw-profile-panel.active').first().waitFor();
  await page.waitForFunction(()=>document.querySelector('.cw-profile-shell').dataset.username==='another-user');
  assert.equal(await page.locator('#profile-progress .cw-cw-card[data-profile-poster-key]').count(),0);
  assert.equal(await page.locator('#profile-watchlist .cw-hub-feature-poster[data-profile-poster-key]').count(),0);
  release();
  await page.locator('#profile-progress .cw-cw-card[data-profile-poster-key]').first().waitFor();
});

async function openRecordTools(panel) {
  if(await panel.evaluate(el=>el.classList.contains('has-mobile-tools')) && !await panel.locator('.cw-hub-mobile-sheet').evaluate(el=>el.open)) await panel.locator('.cw-hub-mobile-filter').click();
}

async function pullHub(page,{dx=0,dy=100,scroll=0}={}) {
  await page.evaluate(({dx,dy,scroll})=>{
    window.scrollTo(0,scroll);
    const target=document.querySelector('.cw-profile-shell');
    const start=new Touch({identifier:1,target,clientX:150,clientY:100});
    const end=new Touch({identifier:1,target,clientX:150+dx,clientY:100+dy});
    for(const [type,touches,changedTouches] of [['touchstart',[start],[start]],['touchmove',[end],[end]],['touchend',[],[end]]]) {
      target.dispatchEvent(new TouchEvent(type,{bubbles:true,cancelable:true,touches,targetTouches:touches,changedTouches}));
    }
  },{dx,dy,scroll});
}

async function clickRecordControl(panel,selector) {
  if(selector.endsWith("-refresh")) {
    if(panel.page().viewportSize().width<=760) {
      const sheet=panel.locator('.cw-hub-mobile-sheet');
      if(await sheet.evaluate(el=>el.open)) await sheet.getByRole('button',{name:'Done',exact:true}).click();
      await pullHub(panel.page());
    } else await panel.page().locator("#profile-hub-refresh").click();
    return;
  }
  if(await panel.page().locator('#profile-hub-metrics').locator(selector).count()) {
    if(panel.page().viewportSize().width<=760) {
      await openRecordTools(panel);
      await panel.locator('#profile-playback-progress').selectOption('90:100',{force:true});
      await panel.locator('.cw-hub-mobile-sheet').getByRole('button',{name:'Done',exact:true}).click();
    } else await panel.page().locator('#profile-hub-metrics').locator(selector).click();
    return;
  }
  const mobile=await panel.evaluate(el=>el.classList.contains('has-mobile-tools'));
  const sheet=panel.locator('.cw-hub-mobile-sheet');
  if(!mobile && selector.includes('filters-toggle')) {
    await panel.locator('.cw-hub-mobile-filter').click();
    return;
  }
  if(mobile && selector.includes('filters-toggle')) {
    if(await sheet.evaluate(el=>el.open)) await sheet.getByRole('button',{name:'Done',exact:true}).click();
    else await openRecordTools(panel);
    return;
  }
  if(mobile && selector.includes('data-timeline-source')) {
    await panel.getByRole('combobox',{name:'History source'}).selectOption('scrobble');
    return;
  }
  if(!mobile && await panel.locator(selector).evaluate(el=>!!el.closest('.cw-hub-filterpop[hidden]'))) await panel.locator('.cw-hub-mobile-filter').click();
  await openRecordTools(panel);
  await panel.locator(selector).click();
  if(mobile && await sheet.evaluate(el=>el.open)) await sheet.getByRole('button',{name:'Done',exact:true}).click();
}

test('Hub mobile tools keep filters accessible without crowding the media lists',async t=>{
  const {page}=await fixture(t,'flat-dark',390,{history:true,playback:true,library:true});
  for(const key of ['history','watchlist','ratings','playback','collection']) {
    await page.locator(`[data-profile-tab="${key}"]`).click();
    const panel=page.locator(`#profile-panel-${key}`);
    const sheet=panel.locator('.cw-hub-mobile-sheet');
    await panel.locator('.cw-hist-card,:is(.cw-play-card,.cw-tape),.cw-collection-card').first().waitFor();
    assert.equal(await panel.locator('.cw-hub-records-head').isVisible(),false);
    assert.equal(await panel.locator('.cw-hub-records-controls').isVisible(),false);
    assert.equal(await page.locator(`[data-profile-tab="${key}"] .cw-tab-count`).textContent(),'3');
    const toolbar=await panel.locator('.cw-hub-records-toolbar').boundingBox();
    assert.ok(toolbar.height<=48);
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
    await panel.locator('.cw-hub-mobile-filter').click();
    assert.equal(await sheet.evaluate(el=>el.open),true);
    assert.equal(await sheet.locator('[data-timeline-filters-toggle]:visible,[data-playback-filters-toggle]:visible').count(),0);
    assert.equal(await sheet.evaluate(el=>el.scrollWidth>el.clientWidth+1),false);
    if(process.env.CW_PROFILE_SCREENSHOTS) {
      await mkdir(process.env.CW_PROFILE_SCREENSHOTS,{recursive:true});
      await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/mobile-sheet-${key}.png`});
    }
    const provider=page.locator(`#profile-${key}-provider`);
    const wrap=provider.locator('xpath=following-sibling::*[1]');
    await wrap.locator('button').click();
    await sheet.locator('.cw-icon-select-menu:not(.hidden) [data-value]').filter({hasText:/plex/i}).first().click();
    await page.waitForFunction(key=>document.querySelector(`#profile-${key}-provider`).value.toUpperCase().includes('PLEX'),key);
    await sheet.getByRole('button',{name:'Done',exact:true}).click();
    const clear=panel.locator('.cw-hub-mobile-active button[aria-label^="Remove"]');
    await clear.first().waitFor();
    await clear.first().click();
    await page.waitForFunction(key=>document.querySelector(`#profile-${key}-provider`).value==='',key);
    await panel.locator('.cw-hub-mobile-filter').click();
    await sheet.locator('[data-timeline-type="movie"],[data-playback-type="movie"],[data-collection-type="movie"]').click();
    await sheet.getByRole('button',{name:'Done',exact:true}).click();
    await panel.getByRole('button',{name:'Remove Movies filter',exact:true}).click();
    await page.waitForFunction(key=>!document.querySelector(`#profile-panel-${key} .cw-hub-mobile-active [aria-label="Remove Movies filter"]`),key);
    if(key==='history') {
      await panel.getByRole('combobox',{name:'History source'}).selectOption('scrobble');
      await panel.locator('.cw-hist-route').first().waitFor();
      await panel.locator('.cw-hub-mobile-filter').click();
      assert.equal(await page.locator('#profile-history-filters').isVisible(),false);
      await page.keyboard.press('Escape');
      assert.equal(await sheet.evaluate(el=>el.open),false);
      await panel.getByRole('combobox',{name:'History source'}).selectOption('synced');
    }
    if(key==='playback') assert.equal(await panel.getByRole('button',{name:'Provider needs attention'}).isVisible(),true);
    await panel.evaluate(el=>el.scrollIntoView({block:'start'}));
    await snapshot(page,`mobile-tools-${key}`);
  }
  const panel=page.locator('#profile-panel-collection');
  await panel.locator('.cw-hub-mobile-filter').click();
  await page.setViewportSize({width:1440,height:900});
  await page.waitForFunction(()=>!document.querySelector('#profile-panel-collection').classList.contains('has-mobile-tools'));
  assert.equal(await panel.locator('.cw-hub-mobile-sheet').evaluate(el=>el.open),false);
  assert.notEqual(await panel.locator('.cw-hub-records-head').evaluate(el=>getComputedStyle(el).display),'none');
  assert.equal(await panel.locator('.cw-hub-records-tail').isVisible(),true);
  assert.equal(await panel.locator('.cw-hub-mobile-filter').isVisible(),true);
  assert.equal(await panel.locator('#profile-collection-provider').count(),1);
  await page.setViewportSize({width:390,height:844});
  await panel.locator('.cw-hub-mobile-filter').click();
  await page.locator('#profile-collection-sort').selectOption('title',{force:true});
  await panel.locator('.cw-hub-mobile-sheet').getByRole('button',{name:'Done',exact:true}).click();
  await panel.getByRole('button',{name:/Remove.*Title.*filter/i}).waitFor();
});

for(const width of [390,1440]) test(`Hub header follows playback and falls back to last watched at ${width}px`,async t=>{
  const {page,state}=await fixture(t,'flat-dark',width,{hero:true});
  const heading=page.locator('#profile-hero-media');
  await heading.locator('img:not([hidden])').waitFor();
  assert.equal(await heading.locator('img').evaluate(el=>getComputedStyle(el).backgroundColor),'rgba(0, 0, 0, 0)');
  assert.equal(await page.locator('.cw-media-hero-kicker').textContent(),'My Media Hub');
  assert.equal(await page.locator('.cw-media-hero-brand #profile-display-name').textContent(),'Mobile preview');
  assert.equal(await page.locator('.cw-profile-avatar-badge').count(),0);
  assert.equal(await page.locator('#profile-hero-chips').isVisible(),width>760);
  assert.match(await heading.innerText(),/2026.*Movie/);
  assert.equal(await page.locator('.cw-profile-last').isVisible(),true);
  assert.match(await page.locator('#profile-last-meta').innerText(),/ago/);
  const bounds=await page.locator('#profile-hero').boundingBox();
  assert.ok(bounds.height>=(width<=760?140:220));
  assert.equal(await page.locator('#profile-hero').evaluate(el=>el.scrollWidth>el.clientWidth+1),false);
  state.playing={type:'episode',title:'The Institute',series_title:'The Institute',ids:{tmdb_show:'99'},season:2,episode:1,state:'playing',progress:65,duration:58,source:{provider:'PLEX'},targets:[{provider:'TRAKT'}]};
  await page.clock.runFor(15000);
  await page.locator('#profile-hero.is-playing').waitFor();
  await heading.locator('img[alt="The Institute"]:not([hidden])').waitFor();
  assert.match(await heading.locator('img').getAttribute('src'),/tv\/99\?kind=logo/);
  assert.match(await page.locator('#profile-hero-now').getAttribute('style'),/tv\/99\?.*kind=backdrop/);
  assert.match(await heading.innerText(),/2026.*TV Series.*S02E01/);
  assert.equal(await page.locator('#profile-hero-extra').isVisible(),width>760);
  assert.equal(await page.locator('.cw-profile-last').isVisible(),false);
  assert.equal(await page.locator('#profile-now-fill').evaluate(el=>el.style.width),'65%');
  assert.match(await page.locator('#profile-now-left').innerText(),/20 min left/);
  assert.equal(await page.locator('#profile-now-provider .cw-profile-provider-badge').count(),2);
  await page.evaluate(()=>{window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>window.__openedHero=item.title};});
  await heading.click();
  assert.equal(await page.evaluate(()=>window.__openedHero),'The Institute');
  if(process.env.CW_PROFILE_SCREENSHOTS){
    await mkdir(process.env.CW_PROFILE_SCREENSHOTS,{recursive:true});
    await page.locator('#profile-hero').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-header-${width}.png`});
  }
  assert.equal(await page.locator('#profile-now-nav').isVisible(),false);
  state.playing={...state.playing,routes:['mdblist','crosswatch','simkl'].map((destination,index)=>({id:`w${index}`,kind:'watcher',source:'plex',source_instance:'default',destination,destination_instance:'default'}))};
  state.others=[{type:'movie',title:'Arrival',ids:{tmdb:'329865'},state:'paused',progress:30,duration:116,source:{provider:'JELLYFIN'},routes:[{id:'j1',kind:'webhook',source:'jellyfin',source_instance:'default',destination:'trakt',destination_instance:'default'}]}];
  await page.clock.runFor(15000);
  await page.locator('#profile-now-routes').filter({hasText:'Plex → MDBList, CrossWatch +1'}).waitFor();
  assert.equal(await page.locator('#profile-now-meta [data-now-text]').textContent(),'S02E01');
  assert.match(await page.locator('#profile-now-routes').getAttribute('title'),/Watcher: Plex \(Default\) → SIMKL \(Default\)/i);
  assert.equal(await page.locator('#profile-now-provider').isVisible(),false);
  assert.equal(await page.locator('#profile-now-nav [data-now-count]').textContent(),'1 / 2');
  await page.locator('#profile-now-routes').click();
  assert.equal(await page.locator('#profile-now-routes').getAttribute('aria-expanded'),'true');
  assert.equal(await page.locator('#profile-now-route-list .cw-profile-now-route').count(),4);
  assert.equal(await page.locator('#profile-now-route-list [aria-pressed="true"]').count(),3);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('#profile-hero').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-header-routes-${width}.png`});
  await page.keyboard.press('Escape');
  assert.equal(await page.locator('#profile-now-route-list').isVisible(),false);
  await page.locator('#profile-now-routes').click();
  await page.locator('#profile-now-route-list .cw-profile-now-route').nth(3).click();
  assert.equal(await page.locator('#profile-now-title').textContent(),'Arrival');
  assert.equal(await page.locator('#profile-now-route-list').isVisible(),false);
  await page.locator('#profile-now-nav [data-now-step="-1"]').click();
  assert.equal(await page.locator('#profile-now-title').textContent(),'The Institute');
  await page.locator('#profile-now-nav [data-now-step="1"]').click();
  assert.equal(await page.locator('#profile-now-title').textContent(),'Arrival');
  assert.equal(await page.locator('#profile-now-nav [data-now-count]').textContent(),'2 / 2');
  await page.clock.runFor(15000);
  assert.equal(await page.locator('#profile-now-title').textContent(),'Arrival');
  await page.locator('#profile-now-nav [data-now-step="-1"]').click();
  assert.equal(await page.locator('#profile-now-title').textContent(),'The Institute');
  state.others=[];
  state.playing=null;
  await page.clock.runFor(15000);
  await page.locator('#profile-hero:not(.is-playing)').waitFor();
  await heading.locator('img[alt="The Grand Budapest Hotel"]:not([hidden])').waitFor();
  assert.equal(await page.locator('.cw-profile-last').isVisible(),true);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('#profile-hero').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-header-idle-${width}.png`});
  await page.route('**/art/tmdb/movie/1?kind=logo*',route=>route.fulfill({status:404,body:''}));
  await page.reload();
  await page.waitForFunction(()=>{const image=document.querySelector('#profile-hero-media img');return image?.alt==='The Grand Budapest Hotel'&&image.complete&&!image.naturalWidth;});
  await heading.locator('strong:not([hidden])').waitFor();
  assert.match(await heading.locator('strong').innerText(),/The Grand Budapest Hotel/);
  state.empty=true;
  await page.reload();
  await page.locator('#profile-hero.no-last').waitFor();
  assert.equal(await heading.locator('img').isVisible(),false);
  assert.equal(await page.locator('.cw-profile-last').isVisible(),false);
});

test('Hub header shares slow playback polls and retains loaded artwork',async t=>{
  const {page,state}=await fixture(t,'flat-dark',1440,{hero:true});
  const heading=page.locator('#profile-hero-media');
  await heading.locator('img:not([hidden])').waitFor();
  state.playing={type:'movie',title:'Arrival',ids:{tmdb:'3'},state:'playing',progress:30,duration:120};
  await page.clock.runFor(15000);
  await heading.locator('img[alt="Arrival"]:not([hidden])').waitFor();
  await page.waitForFunction(()=>document.querySelector('#profile-now-fill').style.width==='30%');
  state.playing={...state.playing,progress:35};
  let release;
  state.watchGate=new Promise(resolve=>{release=resolve;});
  t.after(()=>release());
  const reads=()=>state.queries.filter(query=>query.path==='/api/watch/currently_watching').length;
  const before=reads();
  const started=new Promise(resolve=>{state.watchStarted=resolve;});
  await page.clock.runFor(15000);
  await started;
  assert.equal(reads(),before+1);
  await page.clock.runFor(30000);
  assert.equal(reads(),before+1);
  state.watchGate=null;
  release();
  await page.waitForFunction(()=>document.querySelector('#profile-now-fill').style.width==='35%');
  const artRequests=[];
  page.on('request',request=>{if(new URL(request.url()).pathname.startsWith('/art/')) artRequests.push(request.url());});
  await page.evaluate(()=>{
    window.__heroLogo=document.querySelector('#profile-hero-media img');
    window.__heroLogoChanges=0;
    new MutationObserver(records=>{window.__heroLogoChanges+=records.length;}).observe(window.__heroLogo,{attributes:true,attributeFilter:['src','hidden']});
  });
  state.playing={...state.playing,progress:40};
  await page.clock.runFor(15000);
  await page.waitForFunction(()=>document.querySelector('#profile-now-fill').style.width==='40%');
  assert.equal(reads(),before+2);
  assert.equal(await page.evaluate(()=>window.__heroLogo===document.querySelector('#profile-hero-media img')&&window.__heroLogoChanges===0),true);
  assert.deepEqual(artRequests,[]);
});

for(const width of [1440,2250]) for(const count of [3,12]) test(`Hub media grids match Tracker sizing at ${width}px with ${count} items`,async t=>{
  const {page}=await fixture(t,'flat-dark',width,{count,history:true,playback:true,library:true});
  for(const key of ['history','watchlist','ratings','playback','collection']) {
    await page.locator(`[data-profile-tab="${key}"]`).click();
    const panel=page.locator(`#profile-panel-${key}`);
    if(key==='playback') await clickRecordControl(panel,'[data-playback-view="grid"]');
    const card=panel.locator(key==='collection'?'.cw-collection-card':'.cw-hist-card').first();
    await card.waitFor();
    const size=await card.boundingBox();
    if(key==='collection') {
      assert.ok(size.width<=240,JSON.stringify({key,size}));
    } else {
      assert.ok(await card.evaluate(el=>el.scrollWidth<=el.clientWidth+1),`${key} card overflows`);
    }
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
    if(count===12) await snapshot(page,`hub-sizing-${key}-${width}`);
  }
});

for(const width of [390,980,1440]) test(`Hub Progress keeps provider actions, filters and timeline at ${width}px`,async t=>{
  const {page,state}=await fixture(t,'flat-dark',width,{playback:true});
  await page.evaluate(()=>{
    window.CW.ItemActions={openMenu:args=>{window.__providerAction=args;}};
    window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>window.__openedMedia=item};
  });
  if(width<=760) await page.locator('[data-profile-tab="playback"]').click();
  else await page.locator('[data-profile-tab="playback"]').click();
  const panel=page.locator('#profile-panel-playback');
  await panel.locator('.cw-tape').first().waitFor();
  await clickRecordControl(panel,'[data-playback-view="grid"]');
  await panel.locator('.cw-play-card').first().waitFor();
  assert.equal(await panel.locator('.cw-collection-tile').count(),0);
  assert.equal(await panel.locator('.cw-hub-records-stat').count(),4);
  assert.equal(await page.locator('#profile-playback-timeline').isVisible(),false);
  assert.match(await page.locator('#profile-playback-errors').innerText(),/TRAKT.*Could not refresh/is);
  assert.equal(await panel.locator('.cw-play-progress strong').first().evaluate(el=>getComputedStyle(el).fontWeight),'400');
  const columns=await panel.locator('.cw-hist-day-body').first().evaluate(el=>getComputedStyle(el).gridTemplateColumns.split(' ').length);
  const gridWidth=await panel.locator('.cw-hist-day-body').first().evaluate(el=>el.getBoundingClientRect().width);
  assert.equal(columns,width<=760?2:Math.floor((gridWidth+16)/256));
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
  await panel.locator('[data-profile-poster-key]').first().click();
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
  await panel.locator('[data-ia-chip]').first().click();
  assert.ok(await page.evaluate(()=>!!window.__providerAction));
  await panel.locator('[data-playback-menu]').first().click();
  await page.locator('.cw-card-action-menu [data-playback-action="update_progress"]').click();
  await page.locator('#profile-playback-edit[open]').waitFor();
  assert.match(await page.locator('#profile-playback-edit-sub').innerText(),/1 provider record/);
  await page.locator('#profile-playback-edit .cw-tool-foot [data-playback-dialog-cancel]').click();
  await panel.locator('[data-playback-select]:enabled').first().waitFor();
  await panel.locator('[data-playback-select]').first().check({force:true});
  assert.equal(await page.locator('#profile-playback-bulk').isVisible(),true);
  await panel.locator('[data-playback-select]').first().uncheck({force:true});
  await clickRecordControl(panel,'[data-playback-filters-toggle]');
  const filters=page.locator('#profile-playback-filters-panel');
  for(const row of await filters.locator('.cw-play-filterrow:visible').all()) {
    const bounds=await row.boundingBox();
    assert.ok(bounds.x>=0&&bounds.x+bounds.width<=width);
  }
  const providerRequest=page.waitForResponse(r=>r.url().includes('/api/playback_progress/items?')&&new URL(r.url()).searchParams.get('provider')==='PLEX');
  await page.locator('#profile-playback-provider').selectOption('PLEX:default',{force:true});
  await providerRequest;
  assert.equal(await page.locator('#profile-playback-filters-count').innerText(),'1');
  await clickRecordControl(panel,'[data-playback-filters-toggle]');
  await clickRecordControl(panel,'[data-playback-filter="progress"]');
  await page.waitForFunction(()=>document.querySelector('[data-playback-filter="progress"]')?.getAttribute('aria-pressed')==='true');
  await clickRecordControl(panel,'[data-playback-timeline]');
  await page.locator('#profile-playback-timeline .cw-hist-bars').waitFor();
  assert.equal(await panel.locator('[data-playback-timeline]').getAttribute('aria-label'),'Hide timeline');
  await page.locator('#profile-playback-timeline [data-timeline-zoom="1"]').click();
  const saved=await page.evaluate(()=>JSON.parse(localStorage.getItem('cw.profile.playback')));
  assert.equal(saved.timeline,true);
  await clickRecordControl(panel,'[data-playback-timeline]');
  await snapshot(page,`hub-progress-${width}`);
  await clickRecordControl(panel,'[data-playback-view="list"]');
  await panel.locator('.cw-play-row').first().waitFor();
  const progressRow=panel.locator('.cw-play-row').first();
  assert.equal(await progressRow.locator('.cw-hist-cell--when').isVisible(),true);
  assert.equal(await progressRow.locator('.cw-play-cell--progress').isVisible(),true);
  assert.match(await progressRow.locator('.cw-play-cell--progress').innerText(),/45%/);
  const rowBounds=await progressRow.boundingBox();
  for(const cell of await progressRow.locator(':scope > .cw-hist-cell').all()) {
    const bounds=await cell.boundingBox();
    assert.ok(bounds&&bounds.x>=rowBounds.x&&bounds.x+bounds.width<=rowBounds.x+rowBounds.width+1);
  }
  await snapshot(page,`hub-progress-list-${width}`);
  await progressRow.locator('[data-profile-poster-key]').click();
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
  await progressRow.evaluate(el=>el.scrollIntoView({block:'center',behavior:'instant'}));
  await progressRow.locator('.cw-tl-select').click();
  assert.equal(await progressRow.locator('[data-playback-select]').isChecked(),true);
  assert.equal(await page.locator('#profile-playback-bulk').isVisible(),true);
  await progressRow.locator('.cw-tl-select').click();
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
  await page.reload();
  if(width<=760) await page.locator('[data-profile-tab="playback"]').click();
  else await page.locator('[data-profile-tab="playback"]').click();
  await panel.locator('.cw-play-row').first().waitFor();
  assert.equal(await page.locator('#profile-playback-timeline').isVisible(),false);
  assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('cw.profile.playback')).zoom),saved.zoom);
  state.empty=true;
  await clickRecordControl(panel,'#profile-playback-refresh');
  await panel.locator('.cw-page-empty').waitFor();
  await snapshot(page,`hub-progress-empty-${width}`);
});

for(const theme of ['original','flat-dark','flat-light'])for(const width of [390,1440])test(`Hub selection stays readable in ${theme} at ${width}px`,async t=>{
  const {page}=await fixture(t,theme,width,{history:true});
  await page.locator('[data-profile-tab="history"]').click();
  const card=page.locator('#profile-panel-history .cw-tl-card').first();
  await card.waitFor();
  const background=await card.evaluate(node=>getComputedStyle(node).backgroundColor);
  const select=card.locator('.cw-tl-select');
  if(width<=760)assert.ok((await select.boundingBox()).width>=44);
  await select.click();
  assert.equal(await select.locator('input').isChecked(),true);
  await page.mouse.move(0,0);
  assert.equal(await card.evaluate(node=>getComputedStyle(node).backgroundColor),background);
  const contrast=await select.evaluate(node=>{
    const luminance=colour=>colour.match(/[\d.]+/g).slice(0,3).map(Number).map(value=>value/255).map(value=>value<=.04045?value/12.92:((value+.055)/1.055)**2.4).reduce((total,value,index)=>total+value*[.2126,.7152,.0722][index],0);
    const mark=getComputedStyle(node.querySelector('.material-symbols-rounded'));
    const background=getComputedStyle(node).backgroundColor;
    const values=[luminance(mark.webkitTextFillColor),luminance(background==='rgba(0, 0, 0, 0)'?getComputedStyle(node,'::before').backgroundColor:background)].sort((a,b)=>b-a);
    return (values[0]+.05)/(values[1]+.05);
  });
  assert.ok(contrast>=3,`Selected tick contrast: ${contrast}`);
  await page.keyboard.press('Tab');
  await select.locator('input').focus();
  assert.notEqual(await select.evaluate(node=>getComputedStyle(node).outlineStyle),'none');
  await snapshot(page,`hub-selection-${theme}-${width}`);
  await page.keyboard.press('Space');
  assert.equal(await select.locator('input').isChecked(),false);
});

for(const width of [390,1440]) test(`Hub History preserves filters, provider actions and timeline at ${width}px`,async t=>{
  const {page,state}=await fixture(t,'flat-dark',width,{history:true});
  await page.evaluate(()=>{
    window.CW.ItemActions={openMenu:args=>{window.__providerAction={feature:args.feature,refs:args.refs,focus:args.focus};}};
    window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>window.__openedMedia=item};
  });
  if(width<=760) await page.locator('[data-profile-tab="history"]').click();
  else await page.locator('[data-profile-tab="history"]').click();
  const panel=page.locator('#profile-panel-history');
  await panel.locator('.cw-hist-card').first().waitFor();
  assert.equal(await page.locator('#profile-history-title').textContent(),'History');
  assert.equal(await page.locator('#profile-history-metrics .cw-hub-records-stat').count(),4);
  assert.equal(await page.locator('#profile-history-timeline').isVisible(),false);
  assert.equal(await panel.locator('.cw-hist-name').first().evaluate(el=>getComputedStyle(el).fontWeight),'500');
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
  const stamp=panel.locator('.cw-hist-card').first().locator('.cw-hist-time .cw-rewatch-stamp');
  if(width<=760) await stamp.tap(); else await stamp.click();
  const tip=page.locator('.cw-rewatch-tip');
  await tip.waitFor();
  assert.equal(await tip.locator('.cw-rewatch-tip-head strong').textContent(),'Watched 3 times');
  assert.equal(await tip.locator('li').count(),3);
  assert.equal(await page.evaluate(()=>window.__openedMedia),undefined);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-rewatch-tip-${width}.png`});
  await page.keyboard.press('Escape');
  assert.equal(await tip.isHidden(),true);
  await panel.locator('[data-ia-chip]').first().click();
  assert.equal(await page.evaluate(()=>window.__providerAction.feature),'history');
  assert.equal(await page.evaluate(()=>window.__providerAction.refs.missing[0].provider),'TRAKT');
  await panel.locator('[data-profile-poster-key]').first().click();
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
  await clickRecordControl(panel,'[data-timeline-filters-toggle]');
  assert.equal(await page.locator('#profile-history-filters').isVisible(),true);
  const coverageRequest=page.waitForResponse(r=>r.url().includes('/api/profile/history?')&&new URL(r.url()).searchParams.get('coverage')==='partial');
  await page.locator('#profile-history-coverage').selectOption('partial',{force:true});
  await coverageRequest;
  assert.equal(await panel.locator('[data-timeline-filters-toggle]').textContent(),'Filters · 1');
  await clickRecordControl(panel,'[data-timeline-filters-toggle]');
  await clickRecordControl(panel,'[data-timeline-toggle]');
  await page.locator('#profile-history-timeline .cw-hist-bars').waitFor();
  assert.equal(await page.locator('#profile-history-timeline [data-timeline-month-jump]').count(),2);
  await panel.locator('.cw-hist-day-head').first().waitFor();
  assert.equal(await panel.locator('.cw-hist-day-head').first().evaluate(el=>getComputedStyle(el).position),'sticky');
  const chip=await panel.locator('.cw-hist-time').first().textContent();
  assert.match(chip,/[A-Za-z]/,chip);
  const zoom=page.locator('#profile-history-timeline .cw-hist-zoom-level');
  const initialZoom=await zoom.textContent();
  await page.locator('#profile-history-timeline [data-timeline-zoom="1"]').click();
  assert.notEqual(await zoom.textContent(),initialZoom);
  const monthRequest=page.waitForResponse(r=>r.url().includes('/api/profile/history?')&&new URL(r.url()).searchParams.get('month')==='2025-01');
  await page.locator('[data-timeline-month-jump="2025-01"]').click();
  await monthRequest;
  const saved=await page.evaluate(()=>JSON.parse(localStorage.getItem('cw.profile.history')));
  assert.equal(saved.timeline,true);
  await snapshot(page,`hub-history-${width}`);
  const syncedAccent=await panel.evaluate(el=>getComputedStyle(el).getPropertyValue('--hist-tone-rgb'));
  await clickRecordControl(panel,'[data-timeline-source="scrobble"]');
  await panel.locator('.cw-hist-route').first().waitFor();
  assert.equal(await panel.locator('[data-timeline-filters-toggle]').isVisible(),false);
  assert.equal(await page.locator('#profile-history-filters').isVisible(),false);
  assert.notEqual(await panel.evaluate(el=>getComputedStyle(el).getPropertyValue('--hist-tone-rgb')),syncedAccent);
  assert.match(await panel.locator('[data-hub-route-actions]').first().getAttribute('aria-label'),/Sent to 1/);
  assert.doesNotMatch(await panel.locator('.cw-hist-route').first().textContent(),/Sent to/);
  await panel.locator('[data-hub-route-actions]').first().click();
  await page.getByRole('menuitem',{name:'View media details'}).click();
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
  await clickRecordControl(panel,'[data-timeline-view="list"]');
  await panel.locator('.cw-hist-row').first().waitFor();
  assert.equal(await panel.locator('.cw-hist-cell--when').first().isVisible(),true);
  assert.equal(await panel.locator('.cw-hist-cell--title strong').first().evaluate(el=>getComputedStyle(el).fontWeight),'500');
  await snapshot(page,`hub-history-list-${width}`);
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
  await page.reload();
  await page.locator('#profile-history-timeline .cw-hist-bars').waitFor();
  assert.equal(await page.evaluate(()=>JSON.parse(localStorage.getItem('cw.profile.history')).zoom),saved.zoom);
  state.empty=true;
  await clickRecordControl(panel,'#profile-history-refresh');
  await panel.locator('.cw-page-empty').waitFor();
  assert.equal(await page.locator('#profile-history-timeline').isVisible(),false);
});

for(const width of [390,1440]) test(`Hub library pages preserve filters, sorting and timelines at ${width}px`,async t=>{
  const {page,state}=await fixture(t,'flat-dark',width,{library:true});
  await page.evaluate(()=>{
    window.CW.ItemActions={canWrite:()=>true,openMenu:args=>window.__providerAction=args.feature,openHistory:args=>window.__providerAction=args.action};
    window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>window.__openedMedia=item};
  });
  for(const key of ['watchlist','ratings','collection']) {
    state.empty=false;
    if(width<=760) await page.locator(`[data-profile-tab="${key}"]`).click();
    else await page.locator(`[data-profile-tab="${key}"]`).click();
    const panel=page.locator(`#profile-panel-${key}`), collection=key==='collection';
    await panel.locator(collection?'.cw-collection-card':'.cw-hist-card').first().waitFor();
    assert.equal(await panel.locator('.cw-hub-records-stat').count(),4);
    assert.equal(await panel.locator('.cw-collection-tile').count(),0);
    assert.equal(await page.locator(`#profile-${key}-timeline`).isVisible(),false);
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
    await snapshot(page,`hub-${key}-${width}`);
    const card=panel.locator(collection?'.cw-collection-card':'.cw-hist-card').first();
    const selectBounds=await card.locator('.cw-tl-select').boundingBox();
    const cardBounds=await card.boundingBox();
    assert.ok(selectBounds.x<cardBounds.x+cardBounds.width/2);
    assert.equal(await card.locator('.cw-card-actions').isVisible(),true);
    if(collection) {
      await card.locator('[data-collection-actions]').click();
      await page.getByRole('menuitem',{name:'Add to other accounts'}).click();
      assert.equal(await page.evaluate(()=>window.__providerAction),'collection');
      assert.equal(await panel.locator('.cw-collection-quality img[alt="4K"]').count(),items.length);
      await openRecordTools(panel);
      const sortRequest=page.waitForResponse(r=>r.url().includes('/api/profile/collection?')&&new URL(r.url()).searchParams.get('sort')==='title');
      await page.locator('#profile-collection-sort').selectOption('title',{force:true});
      await sortRequest;
      await page.locator('#profile-collection-sort').selectOption('collected_at',{force:true});
      if(width<=760) await panel.locator('.cw-hub-mobile-sheet').getByRole('button',{name:'Done',exact:true}).click();
    } else {
      await panel.locator('[data-ia-chip]').first().click();
      assert.equal(await page.evaluate(()=>window.__providerAction),key);
      await clickRecordControl(panel,'[data-timeline-filters-toggle]');
      const coverageRequest=page.waitForResponse(r=>r.url().includes(`/api/profile/${key}?`)&&new URL(r.url()).searchParams.get('coverage')==='partial');
      await page.locator(`#profile-${key}-coverage`).selectOption('partial',{force:true});
      await coverageRequest;
      await clickRecordControl(panel,'[data-timeline-filters-toggle]');
      if(key==='ratings') {
        assert.equal(await panel.locator('[data-timeline-rating="10"]').isDisabled(),true);
        if(width>760) await panel.locator('[data-timeline-scores]').click();
        const ratingRequest=page.waitForResponse(r=>r.url().includes('/api/profile/ratings?')&&new URL(r.url()).searchParams.get('rating')==='8.5');
        await clickRecordControl(panel,'[data-timeline-rating="8.5"]');
        await ratingRequest;
        assert.equal(await panel.locator('[data-timeline-rating="8.5"]').getAttribute('aria-pressed'),'true');
      }
    }
    if(key!=='watchlist') {
      await clickRecordControl(panel,collection?'[data-collection-timeline]':'[data-timeline-toggle]');
      await page.locator(`#profile-${key}-timeline .cw-hist-bars`).waitFor();
      assert.equal(await page.locator(`#profile-${key}-timeline [data-timeline-month-jump]`).count(),2);
      assert.equal(await page.evaluate(key=>JSON.parse(localStorage.getItem(`cw.profile.${key}`)).timeline,key),true);
    }
    await clickRecordControl(panel,collection?'[data-collection-view="list"]':'[data-timeline-view="list"]');
    await panel.locator(collection?'.cw-collection-row:not(.cw-collection-row--head)':'.cw-hist-row').first().waitFor();
    if(key==='watchlist') assert.equal(await panel.locator('.cw-hist-cell--when').first().isVisible(),false);
    await snapshot(page,`hub-${key}-list-${width}`);
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
    state.empty=true;
    await clickRecordControl(panel,`#profile-${key}-refresh`);
    await panel.locator('.cw-page-empty').waitFor();
  }
});

for (const width of [390,1440]) test(`Hub shared navigation order and icons at ${width}px`, async t => {
  const {page} = await fixture(t, 'flat-dark', width);
  const tabs = page.locator('.cw-profile-tabs [data-profile-tab]:not([data-profile-tab="account"])');
  assert.deepEqual(await tabs.evaluateAll(nodes => nodes.map(node => node.dataset.profileTab)), ['overview','upnext','playback','watchlist','history','ratings','collection','compare']);
  assert.deepEqual(await tabs.locator('[data-tab-label]').allTextContents(), ['Overview','Up Next','Continue watching','Watchlist','History','Ratings','Collection','Compare']);
  assert.deepEqual(await tabs.locator('.material-symbols-rounded').allTextContents(), ['space_dashboard','queue_play_next','play_circle','bookmark','history','star','video_library','compare']);
  if (width > 760) {
    const style = await tabs.first().locator('.material-symbols-rounded').evaluate(el => ({size:getComputedStyle(el).fontSize,axes:getComputedStyle(el).fontVariationSettings}));
    assert.equal(style.size, '19px');
    assert.match(style.axes, /"FILL" 0/);
  }
  await page.locator('[data-profile-tab="watchlist"]').click();
  await page.locator('#profile-panel-watchlist.active').waitFor();
  await mkdir('.tmp/shared-navigation', {recursive:true});
  await page.locator('.cw-profile-tabs').screenshot({path:`.tmp/shared-navigation/hub-${width}.png`});
});

for (const width of [390,1440]) test(`Account menu opens dedicated Profile and returns to Hub at ${width}px`, async t => {
  const {page} = await fixture(t,'flat-dark',width);
  if (width <= 760) await page.locator('#cw-mobile-profile').click();
  else {
    await page.locator('#cw-nav-profile-link').click();
    await page.locator('[data-cw-profile-menu-action="account"]').click();
  }
  await page.locator('#profile-panel-account.active').waitFor();
  assert.equal(new URL(page.url()).pathname, '/profile');
  assert.equal(await page.locator('[data-profile-tab]').count(),0);
  if (width <= 760) assert.equal(await page.locator('#cw-mobile-profile').getAttribute('aria-current'),'page');
  else {
    await page.locator('#cw-nav-profile-link').click();
    assert.equal(await page.locator('[data-cw-profile-menu-action="account"]').getAttribute('aria-current'), 'page');
    await page.keyboard.press('Escape');
  }
  await page.locator(width<=760?'[data-mobile-route="profile/overview"]':'#tab-profile').click();
  await page.locator('#profile-panel-overview.active').waitFor();
  assert.equal(new URL(page.url()).pathname, '/hub');
  await page.locator('[data-profile-tab="history"]').click();
  await page.locator('#profile-panel-history.active').waitFor();
});

test('My Media Hub shortcut stays selected and preserves the current section on reload', async t => {
  const {page} = await fixture(t,'flat-dark',390);
  await page.route('**/api/profile',route=>route.fulfill({json:savedLayout(['profile/overview','settings/sync']).save()}));
  await page.evaluate(()=>localStorage.setItem('cw.mobile.shortcuts.v1',JSON.stringify(['profile/overview','settings/sync'])));
  await page.reload();
  const hub = page.locator('#cw-mobile-bottom-nav [data-mobile-route="profile/overview"]');
  await page.locator('#profile-panel-overview.active').waitFor();
  assert.equal(await hub.getAttribute('aria-current'), 'page');
  await page.locator('[data-profile-tab="history"]').click();
  await page.locator('#profile-panel-history.active').waitFor();
  assert.equal(await hub.getAttribute('aria-current'), 'page');
  await hub.focus();
  await page.keyboard.press('Enter');
  await page.locator('#profile-panel-history.active').waitFor();
  await page.waitForFunction(()=>document.querySelector('#cw-mobile-bottom-nav [data-mobile-route="profile/overview"]').getAttribute('aria-current')==='page');
  await page.reload();
  await page.locator('#profile-panel-history.active').waitFor();
  assert.equal(await hub.getAttribute('aria-current'), 'page');
});

for(const theme of ['original','flat-dark','flat-light']) {
  for(const [width, height] of [[320,740],[390,844],[740,360],[844,390],[932,430],[768,1024],[1024,768],[1194,834],[1366,1024],[1440,900]]) {
    test(`${theme}: profile covers and controls at ${width}x${height}`,async t=>{
      const {page,state}=await fixture(t,theme,width);
      await page.setViewportSize({width, height});
      for(const section of ['overview','collection','history','ratings','watchlist','playback']) {
        if(width<=760) await page.locator(`[data-profile-tab="${section}"]`).click();
        else await page.locator(`[data-profile-tab="${section}"]`).click();
        const panel=page.locator(`#profile-panel-${section}`);
        await panel.waitFor();
        if(['collection','history','ratings','watchlist','playback'].includes(section)) {
          const first=panel.locator('.cw-collection-card,.cw-hist-card,.cw-tape').first();
          await first.waitFor();
          await first.scrollIntoViewIfNeeded();
          await page.waitForFunction(()=>{const img=document.querySelector('.cw-profile-panel.active .cw-hist-art img');return !img||img.classList.contains('is-loaded');});
        }
        await snapshot(page,`${theme}-${width}-${section}`);
        assert.equal(await page.evaluate(w=>document.documentElement.scrollWidth>w+1,width),false,section);
        if(width<=760&&section==='overview') {
          assert.ok((await panel.locator('.cw-cw-card').first().boundingBox()).width>=180);
          const cover=await panel.locator('.cw-cw-art').first().boundingBox();
          const badge=await panel.locator('.cw-cw-providers .cw-profile-provider-badge').first().boundingBox();
          assert.ok(badge.width<=22&&badge.height<cover.height/4);
          const poster=await panel.locator('.cw-hub-feature-poster').first().boundingBox();
          const title=await panel.locator('.cw-hub-feature-copy h3').first().boundingBox();
          assert.ok(poster.x+poster.width<=title.x);
        }
        if(width<=760&&['collection','history','ratings','watchlist','playback'].includes(section)) {
          const select=panel.locator('.cw-tl-select').first();
          assert.ok((await select.boundingBox()).width>=44);
          assert.equal(await select.evaluate(el=>getComputedStyle(el,'::before').width),'22px');
          await select.tap();
          assert.equal(await select.locator('input').isChecked(),true);
          await snapshot(page,`${theme}-${width}-${section}-selected`);
          await select.tap();
          if(section==='ratings') {
            const box=await select.boundingBox();
            const rating=await panel.locator('.cw-media-card-score').first().boundingBox();
            assert.ok(box.x+box.width<=rating.x);
          }
          if(section==='playback') {
            await panel.locator('[data-playback-menu]').first().tap();
            await page.locator('.cw-card-action-menu [data-playback-action="update_progress"]').tap();
            await page.locator('#profile-playback-edit[open]').waitFor();
            const dialog=await page.locator('#profile-playback-edit').boundingBox();
            assert.ok(dialog.x>=0&&dialog.x+dialog.width<=width&&dialog.y>=0&&dialog.y+dialog.height<=height+1,JSON.stringify(dialog));
            if(process.env.CW_PROFILE_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/${theme}-${width}-dialog.png`});
            await page.locator('#profile-playback-edit .cw-tool-foot [data-playback-dialog-cancel]').tap();
          }
          const list=panel.locator('[data-timeline-view="list"],[data-playback-view="list"],[data-collection-view="list"]');
          if(await list.count()) {
            await openRecordTools(panel);
            await list.tap();
            await panel.locator('.cw-hist-row,.cw-collection-row').first().waitFor();
            assert.equal(await page.evaluate(w=>document.documentElement.scrollWidth>w+1,width),false,`${section} list`);
          }
        }
      }
      state.empty=true;
      if(width<=760) await page.locator('[data-profile-tab="watchlist"]').click();
      else await page.locator('[data-profile-tab="watchlist"]').click();
      await clickRecordControl(page.locator('#profile-panel-watchlist'),'#profile-watchlist-refresh');
      await page.locator('#profile-watchlist-list .cw-page-empty').waitFor();
      await snapshot(page,`${theme}-${width}-empty`);
    });
  }
}


for (const width of [390,1440]) test(`Hub Overview flips between recent activity and trending at ${width}px`, async t => {
  const {page}=await fixture(t,'flat-dark',width,{count:12,activity:true,trending:true});
  const card=page.locator('#profile-side-flip');
  await page.waitForFunction(()=>document.querySelector('.cw-hub-flip-front [data-hub-flip]')?.hidden===false);
  assert.equal(await card.getAttribute('data-face'),'activity');
  await page.locator('.cw-hub-flip-front [data-hub-flip]').click();
  await page.waitForFunction(()=>document.querySelector('#profile-side-flip')?.dataset.face==='trending');
  await page.waitForFunction(()=>document.querySelectorAll('#profile-trending .cw-hub-spot-pick').length===8);
  assert.equal(await page.locator('.cw-hub-flip-front').getAttribute('aria-hidden'),'true');
  assert.equal(await page.locator('#profile-trending .cw-hub-spot-hero h3').textContent(),'Trend 1');
  assert.equal(await page.locator('#profile-trending .cw-hub-spot-rank').textContent(),'1');
  await page.locator('#profile-trending [data-spot-pick="2"]').click();
  assert.equal(await page.locator('#profile-trending .cw-hub-spot-hero h3').textContent(),'Trend 3');
  assert.equal(await page.locator('#profile-trending .cw-hub-spot-rank').textContent(),'3');
  assert.equal(await page.locator('#profile-trending [data-spot-pick="2"]').getAttribute('aria-pressed'),'true');
  assert.equal(await page.locator('#profile-trending [aria-pressed="true"]').count(),1);
  if(process.env.CW_PROFILE_SCREENSHOTS) { await page.waitForTimeout(700); await page.locator('#profile-side-flip').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-trending-${width}.png`}); }
  await page.locator('.cw-hub-flip-back [data-hub-flip]').click();
  assert.equal(await card.getAttribute('data-face'),'activity');
  assert.equal(await page.locator('.cw-hub-flip-back').getAttribute('aria-hidden'),'true');
  await page.waitForFunction(()=>document.querySelectorAll('#profile-activity .cw-hub-act-row').length===5);
  assert.match(await page.locator('#profile-activity .cw-hub-act-row').first().innerText(),/The Institute.*Played 62%/s);
  assert.equal(await page.locator('#profile-activity .is-live').count(),0);
  await page.reload();
  await page.waitForFunction(()=>document.querySelector('.cw-hub-flip-front [data-hub-flip]')?.hidden===false);
  assert.equal(await card.getAttribute('data-face'),'activity');
  await page.evaluate(()=>{window.openManualWatchedModal=props=>{window.__quickAdd=props;};});
  await page.locator('.cw-hub-flip-front [data-hub-flip]').click();
  assert.equal(await card.getAttribute('data-face'),'trending');
  await page.locator('#profile-side-flip [data-trend-type="show"]').click();
  await page.waitForFunction(()=>document.querySelector('#profile-trending .cw-hub-spot-hero h3')?.textContent==='Show 1');
  assert.equal(await page.locator('#profile-side-flip [data-trend-type="show"]').getAttribute('aria-pressed'),'true');
  await page.locator('#profile-trending .cw-hub-spot-hero [data-trend-add]').click();
  assert.deepEqual(await page.evaluate(()=>window.__quickAdd),{action:'watchlist',item:{tmdb:'950',type:'show',title:'Show 1',year:'2026'}});
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
});

test('Hub Overview shows trending titles when the watchlist is empty', async t => {
  const {page}=await fixture(t,'flat-dark',1440,{count:12,activity:true,trending:true,emptyWall:true});
  await page.locator('#profile-watchlist .cw-hub-feature.is-trending').waitFor();
  assert.equal(await page.locator('#profile-watchlist .cw-hub-feature-copy h3').innerText(),'Trend 1');
  assert.equal(await page.locator('#profile-watchlist .cw-hub-feature-pick').count(),4);
  assert.match(await page.locator('#profile-watchlist .cw-hub-feature-note').innerText(),/TMDB/);
  assert.equal(await page.locator('#profile-side-flip').getAttribute('data-face'),'activity');
  assert.equal(await page.locator('.cw-hub-flip-front [data-hub-flip]').isHidden(),true);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('.cw-hub-blocks').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-trending-empty.png`});
});

for (const width of [390,1440,2250]) test(`Hub Overview keeps provider actions and bounded previews at ${width}px`, async t => {
  const {page,state} = await fixture(t,'flat-dark',width,{count:12,activity:true,playing:{type:'episode',title:'The Institute',series_title:'The Institute',season:1,episode:5,state:'playing',progress:62,duration:58}});
  await page.waitForFunction(()=>document.querySelectorAll('#profile-watchlist .cw-hub-feature').length===1);
  await page.waitForFunction(expected=>document.querySelectorAll('#profile-progress .cw-cw-card').length===expected,width<=760?3:4);
  await page.waitForFunction(()=>document.querySelectorAll('#profile-activity .cw-hub-spot-pick').length===10);
  const activityRows=page.locator('#profile-activity .cw-hub-act-row');
  assert.equal(await activityRows.count(),5);
  assert.match(await activityRows.first().innerText(),/The Institute.*S01E05.*Playing 62%/s);
  assert.match(await activityRows.first().getAttribute('class'),/is-live/);
  assert.equal(await page.locator('#profile-activity .cw-hub-act-bar').getAttribute('aria-valuenow'),'62');
  assert.match(await activityRows.nth(2).innerText(),/The Institute.*S01E05.*Watched/s);
  assert.equal(await activityRows.nth(3).locator('.cw-hub-act-logo i.is-fail').count(),1);
  assert.match(await page.locator('#profile-activity .cw-hub-spot-pick').first().getAttribute('class'),/is-live/);
  assert.equal(await page.locator('#profile-activity .cw-hub-spot-art:not(.is-leaving)').first().getAttribute('data-activity-art'),'the institute|1|5');
  assert.equal(await page.locator('#profile-activity .cw-hub-spot-rank').count(),0);
  assert.equal(await page.locator('#profile-activity .cw-profile-activity-schedule').count(),1);
  assert.doesNotMatch(await page.locator('#profile-activity').innerText(),/every.n.hours|Scheduler running/);
  await activityRows.nth(3).hover();
  assert.equal(await page.locator('#profile-activity .cw-hub-spot-art:not(.is-leaving)').first().getAttribute('data-activity-art'),'synced 3');
  assert.match(await page.locator('#profile-activity .cw-hub-spot-pick[data-activity-key="synced 3"]').getAttribute('class'),/is-lit/);
  await page.mouse.move(0,0);
  assert.equal(await page.locator('#profile-activity .cw-hub-spot-art:not(.is-leaving)').first().getAttribute('data-activity-art'),'the institute|1|5');
  const institutePick=page.locator('#profile-activity .cw-hub-spot-pick[data-activity-show="show|the institute"]');
  assert.equal(await institutePick.count(),1);
  await activityRows.nth(4).hover();
  assert.equal(await page.locator('#profile-activity .cw-hub-spot-art:not(.is-leaving)').first().getAttribute('data-activity-art'),'the institute|1|4');
  assert.match(await institutePick.getAttribute('class'),/is-lit/);
  assert.doesNotMatch(await activityRows.nth(2).getAttribute('class'),/is-lit/);
  await institutePick.hover();
  assert.deepEqual(await page.locator('#profile-activity .cw-hub-act-row.is-lit').evaluateAll(nodes=>nodes.map(node=>node.dataset.activityLine)),['0','2','4']);
  await page.mouse.move(0,0);
  await activityRows.nth(3).focus();
  const before=await activityRows.nth(3).locator('.cw-hub-act-time').innerText();
  state.activityShift=7200;
  await page.evaluate(()=>window.dispatchEvent(new CustomEvent('cw:overview-profile-changed')));
  await page.waitForFunction(text=>document.querySelectorAll('#profile-activity .cw-hub-act-time')[3]?.innerText!==text,before);
  assert.equal(await page.evaluate(()=>document.activeElement?.dataset.activityLine),'3');
  assert.equal(await page.locator('#profile-activity .cw-hub-spot-art:not(.is-leaving)').first().getAttribute('data-activity-art'),'synced 3');
  await page.evaluate(()=>{window.openEvents=props=>{window.__activityEvent=props;};});
  await activityRows.nth(3).click();
  assert.deepEqual(await page.evaluate(()=>window.__activityEvent),{domain:'sync',visibility:'all',runId:'run-2'});
  assert.equal(await page.locator('#profile-progress [role="progressbar"]').first().getAttribute('aria-valuenow'),'45');
  assert.equal(await page.locator('#profile-watchlist .cw-hub-providers').first().locator('[data-provider]').count(),2);
  assert.match(await page.locator('.cw-hub-feature-poster img').first().getAttribute('src'),/kind=poster/);
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
  const progress=await page.locator('.cw-hub-continue:has(#profile-progress)').boundingBox();
  const watchlist=await page.locator('#profile-watchlist').boundingBox();
  assert.ok(watchlist.y>=progress.y+progress.height);
  if(width>760) {
    const activity=await page.locator('#profile-activity').boundingBox();
    assert.ok(Math.abs(watchlist.y-activity.y)<2);
    assert.ok(Math.abs(activity.height-watchlist.height)<2,JSON.stringify({activity,watchlist}));
  }
  await page.evaluate(()=>{window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>window.__openedMedia=item};});
  await page.locator('.cw-hub-feature-poster').first().click();
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),'Movie 1');
  await page.locator('.cw-cw-card').first().click();
  assert.equal(await page.evaluate(()=>window.__openedMedia.progress),45);
  assert.equal(await page.locator('.cw-cw-title').first().evaluate(el=>getComputedStyle(el).fontWeight),'500');
  assert.equal(await page.locator('#profile-activity .cw-hub-act-what strong').first().evaluate(el=>getComputedStyle(el).fontWeight),'600');
  const avatar=page.getByRole('link',{name:'Open user settings'});
  assert.equal(await avatar.getAttribute('href'),'/profile');
  await avatar.click();
  await page.locator('#profile-panel-account.active').waitFor();
  await page.goBack();
  await page.locator('#profile-panel-overview.active').waitFor();
  await avatar.focus();
  await page.keyboard.press('Enter');
  await page.locator('#profile-panel-account.active').waitFor();
  await page.goBack();
  await page.locator('#profile-panel-overview.active').waitFor();
  if(process.env.CW_PROFILE_SCREENSHOTS) {
    await mkdir(process.env.CW_PROFILE_SCREENSHOTS,{recursive:true});
    await page.locator('#profile-panel-overview img').evaluateAll(images=>Promise.all(images.map(img=>{img.loading='eager';return img.decode().catch(()=>{});})));
    await page.evaluate(()=>window.scrollTo(0,0));
    await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-overview-${width}.png`,fullPage:true});
    await page.locator("#profile-activity").locator("..").screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-activity-${width}.png`});
  }
  const fan=page.locator('#profile-watchlist .cw-hub-feature-pick');
  assert.equal((await page.locator('#profile-watchlist').evaluate(host=>[...host.parentElement.querySelectorAll('.cw-hub-section-head h2 :is(.cw-hub-title-full,.cw-hub-title-short)')].filter(node=>getComputedStyle(node).display!=='none').map(node=>node.textContent).join(''))).trim(),width>760?'Recently added to watchlist':'Watchlist');
  if(width>760) {
    assert.equal(await fan.count(),6);
    assert.equal(await fan.evaluateAll(nodes=>nodes.filter(node=>node.offsetParent).length),width>=2000?6:4);
    assert.equal(await page.locator('#profile-watchlist').evaluate(host=>{const fan=host.querySelector('.cw-hub-feature-fan').getBoundingClientRect();const main=host.querySelector('.cw-hub-feature-foot-main').getBoundingClientRect();const card=host.querySelector('.cw-hub-feature').getBoundingClientRect();return fan.left>=main.right&&fan.right<=card.right+1;}),true);
    await fan.first().click();
    assert.equal(await page.locator('#profile-watchlist .cw-hub-feature-copy h3').innerText(),'Movie 2');
    await page.waitForTimeout(600);
    assert.equal(await page.locator('#profile-watchlist').evaluate(host=>{const head=host.parentElement.querySelector('.cw-hub-section-head h2');const box=head.getBoundingClientRect();return head.contains(document.elementFromPoint(box.left+box.width/2,box.top+box.height/2));}),true);
    assert.deepEqual(await fan.evaluateAll(nodes=>nodes.map(node=>node.title)),['Movie 1','Movie 3','Movie 4','Movie 5','Movie 6','Movie 7']);
    assert.equal(await page.evaluate(()=>Object.keys(localStorage).filter(key=>key.endsWith('.feature.v2')).map(key=>localStorage.getItem(key)).join()),'movie:tmdb:2');
    if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('#profile-watchlist').locator('..').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-feature-${width}.png`});
  } else {
    assert.equal(await fan.evaluateAll(nodes=>nodes.filter(node=>node.offsetParent).length),10);
    assert.equal(await fan.first().getAttribute('aria-pressed'),'true');
    assert.equal(await page.locator('#profile-watchlist .cw-hub-feature-fan').evaluate(rail=>rail.scrollWidth>rail.clientWidth),true);
    await fan.nth(1).click();
    assert.equal(await page.locator('#profile-watchlist .cw-hub-feature-copy h3').innerText(),'Movie 2');
    assert.equal(await fan.nth(1).getAttribute('aria-pressed'),'true');
    assert.equal(await page.locator('#profile-watchlist [aria-pressed="true"]').count(),1);
    if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('#profile-watchlist').locator('..').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/hub-feature-${width}.png`});
  }
  state.empty=true;
  await page.evaluate(()=>{localStorage.clear();sessionStorage.clear();});
  await page.reload();
  await page.locator('#profile-watchlist .cw-page-empty').waitFor();
  assert.equal(await page.locator('#profile-progress .cw-cw-card').count(),0);
  await page.locator('#profile-activity .cw-page-empty').waitFor();
  assert.equal(await page.locator('#profile-activity .cw-hub-spot-pick').count(),0);
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
});

test("Media Hub uses compact mobile previews and independent paged lists", async t => {
  const {page,state} = await fixture(t,'flat-dark',390,{count:55});
  await page.waitForFunction(()=>document.querySelectorAll('#profile-progress .cw-cw-card').length===3);
  assert.equal(await page.locator('#profile-progress').evaluate(el=>el.scrollWidth>el.clientWidth),true);
  const sections = [['history','/api/profile/history',48],['ratings','/api/profile/ratings',48],['watchlist','/api/profile/watchlist',48],['collection','/api/profile/collection',24],['playback','/api/playback_progress/items',48]];
  for (const [section,path,desktopSize] of sections) {
    const requested = page.waitForResponse(response=>new URL(response.url()).pathname===path && new URL(response.url()).searchParams.get('page_size')==='20');
    await page.locator(`[data-profile-tab="${section}"]`).click();
    await requested;
    const selector = page.locator(`#profile-${section}-page-size`);
    assert.equal(await selector.inputValue(),'20');
    const changed = page.waitForResponse(response=>new URL(response.url()).pathname===path && new URL(response.url()).searchParams.get('page_size')==='10');
    await selector.selectOption('10',{force:true});
    await changed;
    const saved = await page.evaluate(key=>JSON.parse(localStorage.getItem(key)),`cw.profile.${section}`);
    assert.equal(saved.mobilePageSize,10);
    assert.equal(saved.pageSize,desktopSize);
  }
  const unrelatedReads = state.queries.filter(query=>sections.slice(0,4).some(([,path])=>path===query.path)).length;
  const desktop = page.waitForResponse(response=>new URL(response.url()).pathname==='/api/playback_progress/items' && new URL(response.url()).searchParams.get('page_size')==='48');
  await page.setViewportSize({width:1440,height:900});
  await desktop;
  assert.equal(await page.locator('#profile-playback-page-size').inputValue(),'48');
  assert.equal(state.queries.filter(query=>sections.slice(0,4).some(([,path])=>path===query.path)).length,unrelatedReads);
  await page.setViewportSize({width:390,height:844});
  await page.reload();
  await page.locator('[data-profile-tab="playback"]').click();
  await page.locator('#profile-panel-playback.active').waitFor();
  assert.equal(await page.locator('#profile-playback-page-size').inputValue(),'10');
});

for(const width of [390,1440]) test(`Hub card actions and provider overflow remain usable at ${width}px`,async t=>{
  const {page,state}=await fixture(t,'flat-dark',width,{history:true,playback:true});
  state.providerRefs=['PLEX','TRAKT','SIMKL','MDBLIST','CROSSWATCH','JELLYFIN','EMBY','KODI','TOFA','SILO'].map(provider=>({provider,instance:'default'}));
  await page.evaluate(()=>{
    window.CW.ItemActions={openMenu:args=>{window.__providerAction=args.focus;}};
    window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>window.__openedMedia=item};
  });
  if(width<=760) await page.locator('[data-profile-tab="history"]').click();
  else await page.locator('[data-profile-tab="history"]').click();
  const card=page.locator('#profile-history-list .cw-hist-card').first();
  await card.waitFor();
  const strip=card.locator('.cw-provider-strip'),more=strip.locator('[data-provider-overflow]');
  await more.waitFor();
  const shown=await strip.locator('[data-ia-chip]:visible').count();
  assert.ok(shown<10);
  assert.equal(await more.innerText(),`+${10-shown}`);
  const bounds=await strip.boundingBox();
  for(const chip of await strip.locator(':scope > :visible').all()) {
    const box=await chip.boundingBox();
    assert.ok(box.x+box.width<=bounds.x+bounds.width+1);
    assert.ok(box.y>=bounds.y && box.y+box.height<=bounds.y+bounds.height+1);
  }
  await more.click();
  assert.equal(await page.getByRole('menuitem').count(),10-shown);
  await page.keyboard.press('End');
  assert.match(await page.locator(':focus').innerText(),/Silo/i);
  await page.keyboard.press('Enter');
  assert.equal(await page.evaluate(()=>window.__providerAction.provider),'SILO');
  assert.equal(await page.locator('.cw-card-action-menu:popover-open').count(),0);
  if(width===1440) {
    await card.evaluate(el=>el.style.width='600px');
    await more.waitFor({state:'hidden'});
    assert.equal(await strip.locator('[data-ia-chip]:visible').count(),10);
    await card.evaluate(el=>el.style.width='');
    await more.waitFor();
  }
  await card.locator('button.cw-card-actions').click();
  assert.equal(await page.getByRole('menuitem',{name:'View media details'}).count(),1);
  await page.keyboard.press('Escape');
  if(width<=760) await page.locator('[data-profile-tab="playback"]').click();
  else await page.locator('[data-profile-tab="playback"]').click();
  const progress=page.locator('#profile-panel-playback [data-playback-menu]').first();
  await progress.click();
  assert.equal(await page.getByRole('menuitem',{name:'Edit progress'}).count(),1);
  assert.equal(await page.getByRole('menuitem',{name:'Mark as watched'}).count(),1);
  assert.equal(await page.getByRole('menuitem',{name:'Remove resume point'}).count(),1);
  const menu=await page.locator('.cw-card-action-menu:popover-open').boundingBox();
  assert.ok(menu.x>=0 && menu.x+menu.width<=width);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/card-actions-open-${width}.png`});
  await page.keyboard.press('Escape');
  assert.equal(await progress.getAttribute('aria-expanded'),'false');
  await page.evaluate(()=>{document.documentElement.dataset.cwRole='user';document.documentElement.dataset.cwPermWrite='off';});
  await progress.click();
  assert.equal(await page.getByRole('menuitem',{name:'Edit progress'}).count(),0);
  await page.getByRole('menuitem',{name:'View media details'}).click();
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
});

for(const theme of ['original','flat-dark','flat-light']) test(`${theme}: Hub Continue Watching long press opens playback actions and refreshes after changes`,async t=>{
  const {page,state}=await fixture(t,theme,390,{playback:true});
  await page.evaluate(()=>{
    window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>{window.__openedMedia=item;}};
  });
  const cover=page.locator('#profile-progress .cw-cw-art').first();
  await cover.scrollIntoViewIfNeeded();
  const bounds=await cover.boundingBox();
  const point={x:bounds.x+bounds.width/2,y:bounds.y+bounds.height/2};
  const cdp=await page.context().newCDPSession(page);
  const sheet=page.locator('.cw-card-action-menu:popover-open');
  await cdp.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[point]});
  await sheet.waitFor();
  await cdp.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});
  assert.equal(await sheet.getAttribute('role'),'dialog');
  assert.equal(await sheet.locator('h2').innerText(),items[0].title);
  assert.equal(await page.evaluate(()=>window.__openedMedia),undefined);
  assert.equal(await sheet.getByRole('menuitem',{name:'Remove resume point',exact:true}).count(),1);
  await sheet.getByRole('menuitem',{name:'Edit progress',exact:true}).click();
  const edit=page.locator('#profile-playback-edit');
  await edit.waitFor({state:'visible'});
  await edit.getByRole('button',{name:'Cancel',exact:true}).click();
  await edit.waitFor({state:'hidden'});
  await cover.dispatchEvent('pointerdown',{pointerId:42,pointerType:'touch',isPrimary:true,button:0});
  await sheet.waitFor();
  await cover.dispatchEvent('pointerup',{pointerId:42,pointerType:'touch',isPrimary:true});
  let sent;
  await page.route('**/api/playback_progress/actions/mark_watched',route=>{
    sent=route.request().postDataJSON();
    state.empty=true;
    return route.fulfill({json:{ok:true}});
  });
  await sheet.getByRole('menuitem',{name:'Mark as watched',exact:true}).click();
  await page.locator('#profile-progress .cw-cw-card').first().waitFor({state:'hidden'});
  assert.equal(sent.provider,'PLEX');
  assert.equal(sent.record.remote_id,'play-0');
  assert.equal(await page.locator('[data-profile-tab="overview"]').evaluate(el=>el.classList.contains('active')),true);
});

test('Hub Continue Watching keeps taps and swipes and limits read-only long presses to details',async t=>{
  const {page}=await fixture(t,'flat-dark',390,{playback:true});
  await page.evaluate(()=>{
    window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>{window.__openedMedia=item;}};
  });
  const cover=page.locator('#profile-progress .cw-cw-art').first();
  await cover.scrollIntoViewIfNeeded();
  await cover.dispatchEvent('pointerdown',{pointerId:43,pointerType:'touch',isPrimary:true,button:0,clientX:100,clientY:100});
  await cover.dispatchEvent('pointermove',{pointerId:43,pointerType:'touch',isPrimary:true,clientX:125,clientY:100});
  await page.waitForTimeout(450);
  assert.equal(await page.locator('.cw-card-action-menu:popover-open').count(),0);
  await cover.dispatchEvent('pointerup',{pointerId:43,pointerType:'touch',isPrimary:true});
  await cover.tap();
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
  await page.evaluate(()=>{
    window.__openedMedia=null;
    document.documentElement.dataset.cwRole='user';
    document.documentElement.dataset.cwPermWrite='off';
  });
  await cover.dispatchEvent('pointerdown',{pointerId:44,pointerType:'touch',isPrimary:true,button:0});
  const sheet=page.locator('.cw-card-action-menu:popover-open');
  await sheet.waitFor();
  await cover.dispatchEvent('pointerup',{pointerId:44,pointerType:'touch',isPrimary:true});
  assert.deepEqual(await sheet.getByRole('menuitem').allTextContents(),['infoView media details']);
  await sheet.getByRole('menuitem',{name:'View media details',exact:true}).click();
  await page.waitForFunction(()=>window.__openedMedia?.title);
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
});

test('Mobile Hub cover long press opens existing actions without activating the title',async t=>{
  const {page}=await fixture(t,'flat-dark',390,{playback:true,history:true});
  await page.evaluate(()=>{
    window.__buzz=[];
    Object.defineProperty(navigator,'vibrate',{configurable:true,value:value=>{window.__buzz.push(value);return true;}});
    window.CW.ProfileMediaModal={canOpen:()=>true,open:item=>{window.__openedMedia=item;}};
  });
  await page.locator('[data-profile-tab="playback"]').click();
  const cover=page.locator('#profile-panel-playback .cw-tape-art').first();
  await cover.scrollIntoViewIfNeeded();
  const bounds=await cover.boundingBox();
  const point={x:bounds.x+bounds.width/2,y:bounds.y+bounds.height/2};
  const cdp=await page.context().newCDPSession(page);
  const sheet=page.locator('.cw-card-action-menu:popover-open');
  await cdp.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[point]});
  await page.waitForTimeout(200);
  assert.equal(await sheet.count(),0);
  await sheet.waitFor();
  await cdp.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});
  assert.equal(await sheet.isVisible(),true);
  assert.equal(await page.evaluate(()=>window.__openedMedia),undefined);
  assert.deepEqual(await page.evaluate(()=>window.__buzz),[20]);
  assert.equal(await sheet.getByRole('menuitem',{name:'Edit progress',exact:true}).count(),1);
  await page.touchscreen.tap(point.x,Math.min(point.y,100));
  await sheet.waitFor({state:'hidden'});
  await page.waitForFunction(()=>!history.state?.cwCardActions);
  assert.equal(await page.evaluate(()=>window.__openedMedia),undefined);
  await cover.tap();
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
  await page.evaluate(()=>{window.__openedMedia=null;localStorage.setItem('cw.mobile.haptics','0');});
  await cover.dispatchEvent('pointerdown',{pointerId:22,pointerType:'touch',isPrimary:true,button:0,clientX:100,clientY:100});
  await cover.dispatchEvent('pointermove',{pointerId:22,pointerType:'touch',isPrimary:true,clientX:100,clientY:125});
  await page.waitForTimeout(450);
  assert.equal(await sheet.count(),0);
  await cover.dispatchEvent('pointerup',{pointerId:22,pointerType:'touch',isPrimary:true});
  await cover.dispatchEvent('pointerdown',{pointerId:23,pointerType:'touch',isPrimary:true,button:0});
  await cover.dispatchEvent('pointercancel',{pointerId:23,pointerType:'touch',isPrimary:true});
  await page.waitForTimeout(450);
  assert.equal(await sheet.count(),0);
  await cover.dispatchEvent('pointerdown',{pointerId:24,pointerType:'touch',isPrimary:true,button:0});
  await sheet.waitFor();
  await cover.dispatchEvent('pointerup',{pointerId:24,pointerType:'touch',isPrimary:true});
  assert.deepEqual(await page.evaluate(()=>window.__buzz),[20]);
  await page.goBack();
  await sheet.waitFor({state:'hidden'});
  await page.waitForFunction(()=>!history.state?.cwCardActions);
  await page.evaluate(()=>{document.documentElement.dataset.cwRole='user';document.documentElement.dataset.cwPermWrite='off';});
  await cover.dispatchEvent('pointerdown',{pointerId:25,pointerType:'touch',isPrimary:true,button:0});
  await sheet.waitFor();
  assert.equal(await sheet.getByRole('menuitem',{name:'Edit progress',exact:true}).count(),0);
  await cover.dispatchEvent('pointerup',{pointerId:25,pointerType:'touch',isPrimary:true});
  await sheet.getByRole('menuitem',{name:'View media details',exact:true}).click();
  await page.waitForFunction(()=>window.__openedMedia?.title);
  assert.equal(await page.evaluate(()=>window.__openedMedia.title),items[0].title);
});

test('Hub list rows open the same menu after a hold anywhere on the row and shrink while pressed',async t=>{
  const {page}=await fixture(t,'flat-dark',390,{playback:true,history:true});
  await page.locator('[data-profile-tab="history"]').click();
  await page.evaluate(()=>document.querySelector('#profile-panel-history [data-timeline-view="list"]')?.click());
  const row=page.locator('#profile-panel-history article.cw-hist-row').first();
  await row.waitFor();
  await row.evaluate(node=>node.scrollIntoView({block:'center'}));
  await page.waitForTimeout(250);
  const sheet=page.locator('.cw-card-action-menu:popover-open');
  const title=row.locator('strong').first();
  const press={pointerId:31,pointerType:'touch',isPrimary:true,button:0,clientX:200,clientY:300};
  await title.dispatchEvent('pointerdown',press);
  assert.equal(await row.evaluate(node=>node.getAnimations().length),1);
  await title.dispatchEvent('pointermove',{...press,clientY:330});
  await page.waitForTimeout(600);
  assert.equal(await sheet.count(),0);
  assert.equal(await row.evaluate(node=>node.getAnimations().length),0);
  const chip=row.locator('[data-ia-chip]').first();
  if(await chip.count()){
    await chip.dispatchEvent('pointerdown',press);
    await page.waitForTimeout(450);
    assert.equal(await sheet.count(),0);
    await chip.dispatchEvent('pointerup',press);
  }
  await title.dispatchEvent('pointerdown',press);
  await sheet.waitFor();
  await title.dispatchEvent('pointerup',press);
  assert.equal(await sheet.getByRole('menuitem',{name:'View media details',exact:true}).count(),1);
});

test('Mobile card action sheets dismiss without navigating or changing playback',async t=>{
  const {page}=await fixture(t,'flat-dark',390,{playback:true});
  await page.locator('[data-profile-tab="playback"]').click();
  const trigger=page.locator('#profile-panel-playback [data-playback-menu]').first();
  const sheet=page.locator('.cw-card-action-menu:popover-open');
  const url=page.url();
  await trigger.click();
  await sheet.waitFor();
  assert.equal(await sheet.getAttribute('role'),'dialog');
  assert.equal(await sheet.locator('h2').innerText(),items[0].title);
  const bounds=await sheet.boundingBox();
  const grip=await sheet.locator('.cw-card-action-grip').boundingBox();
  const title=await sheet.locator('h2').boundingBox();
  assert.ok(Math.abs(grip.x+grip.width/2-195)<1);
  assert.ok(title.y>grip.y+grip.height && title.x<32);
  assert.equal(bounds.x,0);
  assert.equal(bounds.width,390);
  assert.equal(Math.round(bounds.y+bounds.height),844);
  assert.equal(await page.evaluate(()=>document.documentElement.classList.contains('cw-card-sheet-open')),true);
  await page.keyboard.press('End');
  await page.keyboard.press('Tab');
  assert.match(await page.locator(':focus').innerText(),/View media details/);
  if(process.env.CW_PROFILE_SCREENSHOTS) {
    await mkdir(process.env.CW_PROFILE_SCREENSHOTS,{recursive:true});
    await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/mobile-actions-sheet.png`});
  }
  await page.goBack();
  await sheet.waitFor({state:'hidden'});
  assert.equal(page.url(),url);
  assert.equal(await trigger.evaluate(el=>el===document.activeElement),true);
  assert.equal(await page.evaluate(()=>document.documentElement.classList.contains('cw-card-sheet-open')),false);
  await trigger.click();
  await page.touchscreen.tap(8,100);
  await sheet.waitFor({state:'hidden'});
  await page.waitForFunction(()=>!history.state?.cwCardActions);
  assert.equal(page.url(),url);
  await trigger.click();
  const head=await sheet.locator('header').boundingBox();
  const cdp=await page.context().newCDPSession(page);
  await cdp.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[{x:195,y:head.y+15}]});
  await cdp.send('Input.dispatchTouchEvent',{type:'touchMove',touchPoints:[{x:195,y:head.y+95}]});
  await cdp.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});
  await sheet.waitFor({state:'hidden'});
  await page.waitForFunction(()=>!history.state?.cwCardActions);
  assert.equal(await page.locator('body > [inert]').count(),0);
  assert.equal(page.url(),url);
});

test('Mobile Hub uses compact shelves, sticky tabs and two-column progress', async t => {
  const {page} = await fixture(t,'flat-dark',390,{count:12,playback:true});
  await page.locator('.cw-cw-card').first().waitFor();
  const art = await page.locator('.cw-cw-art').first().boundingBox();
  assert.ok(Math.abs(art.width - 240) < 3,JSON.stringify(art));
  assert.ok(Math.abs(art.height - 135) < 3);
  const copy = await page.locator('.cw-cw-copy').first().boundingBox();
  assert.ok(copy.y >= art.y + art.height);
  assert.ok(Math.abs((await page.locator('.cw-hub-feature-poster').first().boundingBox()).width - 96) < 2);
  await mkdir('.tmp/mobile-implementation',{recursive:true});
  await page.screenshot({path:'.tmp/mobile-implementation/hub-overview.png'});
  await page.locator('[data-profile-tab="playback"]').click();
  await clickRecordControl(page.locator('#profile-panel-playback'),'[data-playback-view="grid"]');
  await page.locator('#profile-panel-playback .cw-hist-card').first().waitFor();
  const cards = await page.locator('#profile-panel-playback .cw-hist-card').evaluateAll(els => els.slice(0,2).map(el => {const r=el.getBoundingClientRect();return {x:r.x,y:r.y,width:r.width};}));
  assert.ok(Math.abs(cards[0].y - cards[1].y) < 2);
  assert.ok(cards[0].width < 190 && cards[0].width > 140);
  await page.evaluate(()=>window.scrollTo(0,document.querySelector('.cw-profile-tabs').getBoundingClientRect().top+window.scrollY));
  const nav = await page.locator('.cw-profile-tabs').boundingBox();
  const header = await page.locator('body > header').boundingBox();
  assert.ok(Math.abs(nav.y - header.height) < 2, JSON.stringify({nav,header}));
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth > innerWidth),false);
  await page.screenshot({path:'.tmp/mobile-implementation/hub-progress.png'});
});


test('Hub shows observed live destinations without inventing resume actions', async t => {
  const {page}=await fixture(t,'flat-dark',1440,{playback:true,liveRoutes:true,activity:true});
  const icons=page.locator('.cw-cw-card').first().locator('.cw-cw-providers [data-provider]');
  await page.waitForFunction(()=>document.querySelectorAll('.cw-cw-card .cw-cw-providers [data-provider]').length===4);
  assert.deepEqual(await icons.evaluateAll(nodes=>nodes.map(node=>node.dataset.provider)),['plex','crosswatch','trakt','simkl']);
  assert.match(await page.locator('.cw-cw-card').first().locator('[data-provider="trakt"]').getAttribute('title'),/My Trakt: active watcher route/);
  await page.locator('[data-profile-tab="playback"]').click();
  await clickRecordControl(page.locator('#profile-panel-playback'),'[data-playback-view="grid"]');
  const card=page.locator('#profile-panel-playback .cw-hist-card').first();
  await card.waitFor();
  const chips=card.locator('.cw-provider-strip > .cw-hist-provider:not(.cw-provider-more)');
  assert.equal(await chips.count(),4);
  assert.match(await chips.nth(2).getAttribute('title'),/My Trakt: active watcher route/);
  assert.equal(await chips.nth(2).evaluate(node=>node.tagName),'SPAN');
  await card.locator('[data-playback-menu]').click();
  await page.locator('.cw-card-action-menu [data-playback-action="update_progress"]').click();
  await page.locator('#profile-playback-edit[open]').waitFor();
  assert.match(await page.locator('#profile-playback-edit-sub').innerText(),/1 provider record/);
});


for(const width of [390,1440]) test(`Hub tab changes preserve vertical scroll at ${width}px`,async t=>{
  const {page}=await fixture(t,'flat-dark',width,{history:true,library:true,playback:true});
  await page.locator('#profile-progress [data-profile-poster-key]').first().waitFor();
  await page.evaluate(width=>{document.documentElement.style.scrollBehavior='auto';window.scrollTo(0,width<=760?0:40);},width);
  const top=await page.evaluate(()=>window.scrollY);
  for(const tab of ['history','watchlist','ratings','playback','collection','overview']) {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    await page.locator(`#profile-panel-${tab}.active`).waitFor();
    await page.waitForTimeout(250);
    const actual=await page.evaluate(()=>window.scrollY);
    assert.ok(Math.abs(actual-top)<=1,`${tab} moved the page from ${top} to ${actual}`);
  }
  await page.goBack();
  await page.locator('#profile-panel-collection.active').waitFor();
  assert.ok(Math.abs(await page.evaluate(()=>window.scrollY)-top)<=1);
  await page.goForward();
  await page.locator('#profile-panel-overview.active').waitFor();
  assert.ok(Math.abs(await page.evaluate(()=>window.scrollY)-top)<=1);
});

test('Hub direct history navigation loads only the selected list and hero preview',async t=>{
  const {page,state}=await fixture(t,'flat-dark',390,{history:true});
  state.queries=[];
  await page.goto('https://profile-mobile.test/hub?direct=1#history');
  await page.locator('#profile-panel-history .cw-hist-card').first().waitFor();
  await page.waitForFunction(()=>document.querySelector('#profile-display-name').textContent==='Mobile preview');
  const paths=state.queries.map(query=>query.path);
  for(const path of ['/api/state/wall','/api/playback_progress/items','/api/insights','/api/profile/collection','/api/events/feed','/api/events/titles']) assert.equal(paths.includes(path),false,path);
  assert.ok(state.queries.some(query=>query.path==='/api/dashboard/widgets' && query.params.include==='history,scrobble'));
});

test('Hub Progress keeps cached providers available and reserves warnings for failures',async t=>{
  const {page}=await fixture(t,'flat-dark',1440);
  let phase='loading',reads=0;
  await page.route('**/api/playback_progress/items?**',route=>{
    reads++;
    if(phase==='offline') return route.abort('failed');
    return route.fulfill({json:{
      items, total:items.length,
      providers:[{provider:'PLEX',instance_id:'default',configured:true,read:true,included:true}],
      loading:phase==='loading'?[{provider:'PLEX',instance_id:'default',cached:true}]:[],
      errors:phase==='failed'?[{provider:'PLEX',instance_id:'default',error_code:'provider_error',message:'Provider request failed',retryable:true}]:[],
    }});
  });
  await page.locator('[data-profile-tab="playback"]').click();
  await page.locator('#profile-playback-list [data-profile-poster-key]').first().waitFor();
  assert.equal(await page.locator('#profile-playback-errors').isVisible(),false);
  assert.equal(await page.getByText('Providers loading',{exact:true}).count(),0);
  assert.match(await page.locator('#profile-playback-metrics').innerText(),/1\/1/);
  assert.equal(await page.locator('#profile-hub-refresh').evaluate(node=>node.classList.contains('is-spinning')),true);
  phase='offline';
  await page.waitForFunction(()=>document.querySelector('#profile-playback-sync').dataset.state==='failed');
  assert.equal(await page.locator('#profile-hub-refresh').evaluate(node=>node.classList.contains('is-spinning')),false);
  assert.equal(await page.locator('#profile-playback-list :is(.cw-play-card,.cw-tape)').count(),items.length);
  phase='failed';
  await page.locator('#profile-hub-refresh').click();
  await page.locator('#profile-playback-errors').getByText(/Could not refresh/).waitFor();
  assert.ok(reads>=2);
  phase='ready';
  await page.locator('#profile-hub-refresh').click();
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').classList.contains('is-spinning'));
  assert.equal(await page.locator('#profile-playback-errors').isVisible(),false);
  assert.match(await page.locator('#profile-playback-metrics').innerText(),/1\/1/);
});

test('Hub overview polls unfinished provider reads without replacing cached cards',async t=>{
  const {page}=await fixture(t,'flat-dark',390);
  await page.locator('#profile-progress [data-profile-poster-key]').first().waitFor();
  let reads=0;
  await page.route('**/api/playback_progress/items?**',async route=>{
    reads++;
    await route.fulfill({json:{items:items.slice(0,1),loading:reads===1?[{provider:'PLEX',instance_id:'default'}]:[]}});
  });
  await page.reload({waitUntil:'domcontentloaded'});
  await page.waitForFunction(()=>document.querySelectorAll('#profile-progress [data-profile-poster-key]').length===1);
  await page.evaluate(()=>{window.progressCard=document.querySelector('#profile-progress [data-profile-poster-key]');});
  await page.waitForResponse(response=>new URL(response.url()).pathname==='/api/playback_progress/items' && reads>=2);
  assert.equal(await page.evaluate(()=>window.progressCard===document.querySelector('#profile-progress [data-profile-poster-key]')),true);
});

for(const theme of ['original','flat-dark','flat-light']) for(const width of [1440]) test(`${theme} ${width}: Hub summary owns tab metrics and refresh`,async t=>{
  const {page,state}=await fixture(t,theme,width,{hero:true,library:true});
  const bar=page.locator('#profile-hub-summary');
  await page.locator('.cw-profile-last:not(.hidden)').waitFor();
  assert.equal(await page.locator('.cw-media-hero-topbar .cw-profile-last').count(),1);
  await page.locator('[data-profile-tab="watchlist"]').click();
  await bar.getByText('Everywhere',{exact:true}).waitFor();
  assert.equal(await page.locator('#profile-watchlist-metrics').isVisible(),false);
  assert.equal(await page.locator('#profile-watchlist-refresh').isVisible(),false);
  assert.equal(await bar.getByRole('button',{name:/Refresh/i}).isVisible(),true);
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
  assert.equal(await bar.evaluate(el=>el.scrollWidth>el.clientWidth+1),false);
  await bar.getByRole('button').filter({hasText:'Everywhere'}).click();
  await page.waitForFunction(()=>document.querySelector('#profile-watchlist-metrics button.active') && document.querySelector('#profile-hub-metrics button.active'));
  assert.equal(await bar.locator('button.active').count(),1);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('#profile-hero').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/summary-${theme}-${width}.png`});
  state.empty=true;
  await page.locator('#profile-hub-refresh').click();
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').disabled);
  assert.equal(await bar.evaluate(el=>el.scrollWidth>el.clientWidth+1),false);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('#profile-hero').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/summary-empty-${theme}-${width}.png`});
  assert.equal(state.queries.some(query=>query.params.summary_only || query.path==='/api/insights'),false);
  await page.route('**/api/playback_progress/items?**',route=>route.fulfill({json:{items,total:items.length,providers:[],loading:[],errors:[{provider:'TRAKT',instance_id:'default',message:'Provider timed out. Showing saved results.'}],checked_at:(Date.now()-600000)/1000}}));
  await page.locator('[data-profile-tab="playback"]').click();
  await page.locator('#profile-hub-issues summary').getByText(/^1 provider couldn.t refresh$/).waitFor();
  await page.locator('#profile-hub-issues summary').click();
  const issue=await page.locator('#profile-hub-issues>div').boundingBox();
  const heroBounds=await page.locator('#profile-hero').boundingBox();
  assert.ok(issue.x>=heroBounds.x && issue.x+issue.width<=heroBounds.x+heroBounds.width+1);
  assert.ok(issue.y>=heroBounds.y && issue.y+issue.height<=heroBounds.y+heroBounds.height+1);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('#profile-hero').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/summary-errors-${theme}-${width}.png`});
  await page.route('**/api/playback_progress/items?**',route=>route.fulfill({status:500,json:{ok:false}}));
  await page.locator('#profile-hub-refresh').click();
  await page.locator('#profile-hub-notice').getByText(/^Couldn.t refresh · showing saved data$/).waitFor();
  assert.equal(await page.locator('#profile-hub-issues').isVisible(),false);
  assert.equal(await page.getByText(/showing saved data/).count(),1);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.locator('#profile-hero').screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/summary-saved-${theme}-${width}.png`});
});

test('Hub summary checks visible Progress every five minutes and supports immediate refresh',async t=>{
  const {page}=await fixture(t,'flat-dark',1440,{hero:true});
  const queries=[];
  await page.route('**/api/playback_progress/items?**',async route=>{
    queries.push(Object.fromEntries(new URL(route.request().url()).searchParams));
    await route.fulfill({json:{items,total:items.length,summary:{total:items.length,stale:1},providers:[],loading:[],errors:[],checked_at:await page.evaluate(()=>Date.now()/1000)}});
  });
  await page.locator('[data-profile-tab="playback"]').click();
  await page.locator('#profile-panel-playback.active :is(.cw-play-card,.cw-tape)').first().waitFor();
  await page.locator('#profile-hub-freshness').getByText('Last checked just now',{exact:true}).waitFor();
  assert.equal(queries.length,1);
  await page.evaluate(()=>window.retainedProgressCard=document.querySelector('#profile-playback-list :is(.cw-play-card,.cw-tape)'));
  await page.clock.fastForward(60000);
  assert.equal(queries.length,1);
  await page.clock.fastForward(239000);
  assert.equal(queries.length,1);
  const automatic=page.waitForResponse(response=>response.url().includes('/api/playback_progress/items'));
  await page.clock.fastForward(31000);
  await automatic;
  assert.equal(queries.length,2);
  assert.notEqual(queries[1].force_refresh,'true');
  await page.locator('#profile-hub-refresh').click();
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').disabled);
  assert.equal(queries.length,3);
  assert.equal(queries[2].force_refresh,'true');
  assert.equal(await page.evaluate(()=>window.retainedProgressCard===document.querySelector('#profile-playback-list :is(.cw-play-card,.cw-tape)')),true);
  await page.evaluate(()=>{Object.defineProperty(document,'hidden',{value:true,configurable:true});document.dispatchEvent(new Event('visibilitychange'));});
  await page.clock.fastForward(330000);
  assert.equal(queries.length,3);
  const visible=page.waitForResponse(response=>response.url().includes('/api/playback_progress/items'));
  await page.evaluate(()=>{Object.defineProperty(document,'hidden',{value:false,configurable:true});document.dispatchEvent(new Event('visibilitychange'));});
  await visible;
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').disabled);
  assert.equal(queries.length,4);
});


for(const theme of ['original','flat-dark','flat-light']) test(`${theme}: Mobile Hub keeps its header across tabs, hides summary and refreshes by pulling down`,async t=>{
  const {page,state}=await fixture(t,theme,390,{hero:true});
  await page.locator('#profile-progress [data-profile-poster-key]').first().waitFor();
  assert.equal(await page.locator('#profile-hub-summary').isVisible(),false);
  for(const tab of ['watchlist','history','ratings','collection','overview']) {
    await page.locator(`[data-profile-tab="${tab}"]`).click();
    await page.locator(`#profile-panel-${tab}.active`).waitFor();
    assert.equal(await page.locator('#profile-hero').isVisible(),true,tab);
    assert.equal(await page.locator('#profile-hub-summary').isVisible(),false,tab);
  }
  await page.locator('[data-profile-tab="playback"]').click();
  await page.locator('#profile-panel-playback.active :is(.cw-play-card,.cw-tape)').first().waitFor();
  assert.equal(await page.locator('#profile-hero').isVisible(),true);
  const before=state.queries.filter(query=>query.path==='/api/playback_progress/items').length;
  await pullHub(page,{dy:35});
  await pullHub(page,{dx:30,dy:20});
  await page.evaluate(()=>document.body.style.minHeight='2000px');
  await pullHub(page,{scroll:150});
  assert.equal(state.queries.filter(query=>query.path==='/api/playback_progress/items').length,before);
  let release;
  state.gates.set('/api/playback_progress/items',new Promise(resolve=>release=resolve));
  await pullHub(page);
  await page.locator('.cw-hub-pull-refresh.is-spinning').waitFor();
  assert.equal(state.queries.filter(query=>query.path==='/api/playback_progress/items').at(-1).params.force_refresh,'true');
  assert.equal(await page.locator('#profile-hub-summary').isVisible(),false);
  if(process.env.CW_PROFILE_SCREENSHOTS) await page.screenshot({path:`${process.env.CW_PROFILE_SCREENSHOTS}/mobile-pull-${theme}.png`});
  release();
  await page.locator('.cw-hub-pull-refresh').waitFor({state:'hidden'});
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
});


for (const tab of ['playback', 'watchlist']) test(`Hub refreshes ${tab} on local changes without forcing provider reads`, async t => {
  const {page,state}=await fixture(t,'flat-dark',1440,{hero:true,library:true});
  await page.locator('[data-profile-tab="'+tab+'"]').click();
  await page.locator('#profile-panel-'+tab+' :is(.cw-play-card,.cw-tape), #profile-panel-'+tab+' .cw-hist-card').first().waitFor();
  const path=tab==='playback'?'/api/playback_progress/items':'/api/profile/watchlist';
  const reads=()=>state.queries.filter(query=>query.path===path);
  const before=reads().length;
  const initial=page.waitForResponse(response=>response.url().includes('/api/watch/currently_watching'));
  await page.clock.runFor(15000);
  await (await initial).finished();
  await page.clock.runFor(1000);
  assert.equal(reads().length,before);
  state.hubRevision='watch-or-sync-completed';
  const changed=page.waitForResponse(response=>new URL(response.url()).pathname===path);
  const notice=page.waitForResponse(response=>response.url().includes('/api/watch/currently_watching'));
  await page.clock.runFor(15000);
  await (await notice).finished();
  await page.clock.runFor(1000);
  await changed;
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').disabled);
  assert.equal(reads().length,before+1);
  assert.notEqual(reads().at(-1).params.force_refresh,'true');
  await page.clock.runFor(30000);
  assert.equal(reads().length,before+1);
  await page.evaluate(()=>{Object.defineProperty(document,'hidden',{value:true,configurable:true});document.dispatchEvent(new Event('visibilitychange'));});
  state.hubRevision='completed-while-hidden';
  await page.clock.runFor(30000);
  assert.equal(reads().length,before+1);
  const resumed=page.waitForResponse(response=>new URL(response.url()).pathname===path);
  const resumeNotice=page.waitForResponse(response=>response.url().includes('/api/watch/currently_watching'));
  await page.evaluate(()=>{Object.defineProperty(document,'hidden',{value:false,configurable:true});document.dispatchEvent(new Event('visibilitychange'));});
  await (await resumeNotice).finished();
  await page.clock.runFor(1000);
  await resumed;
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').disabled);
  assert.equal(reads().length,before+2);
});


test('Hub rechecks inactive Progress after a known change without fetching it in the background', async t => {
  const {page,state}=await fixture(t,'flat-dark',1440,{hero:true,library:true});
  await page.locator('[data-profile-tab="playback"]').click();
  await page.locator('#profile-panel-playback :is(.cw-play-card,.cw-tape)').first().waitFor();
  await page.locator('[data-profile-tab="watchlist"]').click();
  await page.locator('#profile-panel-watchlist .cw-hist-card').first().waitFor();
  const reads=()=>state.queries.filter(query=>query.path==='/api/playback_progress/items');
  const before=reads().length;
  const initial=page.waitForResponse(response=>response.url().includes('/api/watch/currently_watching'));
  await page.clock.runFor(15000);
  await (await initial).finished();
  await page.clock.runFor(1000);
  state.hubRevision='watched-while-browsing-watchlist';
  const notice=page.waitForResponse(response=>response.url().includes('/api/watch/currently_watching'));
  const changed=page.waitForResponse(response=>response.url().includes('/api/profile/watchlist'));
  await page.clock.runFor(15000);
  await (await notice).finished();
  await page.clock.runFor(1000);
  await changed;
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').disabled);
  assert.equal(reads().length,before);
  await page.locator('[data-profile-tab="playback"]').click();
  await page.waitForTimeout(250);
  assert.equal(reads().length,before+1);
  assert.notEqual(reads().at(-1).params.force_refresh,'true');
});


test('Hub manual refresh keeps spinning until the saved data check finishes', async t => {
  const {page}=await fixture(t,'flat-dark',1440,{hero:true,library:true});
  await page.addScriptTag({path:'assets/helpers/view-cache.js'});
  let checking=false;
  await page.route(/\/api\/profile\/ratings\?/, route=>{
    const retry=new URL(route.request().url()).searchParams.has('retry_view');
    const refreshing=retry || false;
    if(retry) checking=true;
    else checking=false;
    return route.fulfill({json:{ok:true,items,total:items.length,page:1,page_size:48,providers:[],counts:{all:items.length},_view:{ready:true,refreshing,building:false,version:'ratings',checked_at:Date.now()/1000,retry_after:2}}});
  });
  await page.locator('[data-profile-tab="ratings"]').click();
  await page.locator('#profile-panel-ratings .cw-hist-card').first().waitFor();
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').classList.contains('is-spinning'));
  await page.locator('#profile-hub-refresh').click();
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').disabled);
  assert.equal(checking,true);
  assert.equal(await page.locator('#profile-hub-refresh').evaluate(node=>node.classList.contains('is-spinning')),true);
  await page.clock.runFor(2500);
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').classList.contains('is-spinning'));
  assert.equal(checking,false);
});

test('Hub tab returns keep fresh results without spinning or rechecking providers', async t => {
  const {page,state}=await fixture(t,'flat-dark',1440,{hero:true,library:true});
  await page.addScriptTag({path:'assets/helpers/view-cache.js'});
  const reads=[];
  await page.route(/\/api\/profile\/(watchlist|ratings)\?/, route=>{
    const path=new URL(route.request().url()).pathname;
    reads.push(path);
    return route.fulfill({json:{ok:true,items,total:items.length,page:1,page_size:48,providers:[],counts:{all:items.length},_view:{ready:true,refreshing:false,version:path,checked_at:Date.now()/1000}}});
  });
  for(const tab of ['watchlist','ratings']) {
    await page.locator('[data-profile-tab="'+tab+'"]').click();
    await page.locator('#profile-panel-'+tab+' .cw-hist-card').first().waitFor();
    await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').classList.contains('is-spinning'));
  }
  await page.clock.runFor(2000);
  await page.evaluate(()=>{
    window.loadingSeen=false;
    new MutationObserver(()=>{loadingSeen ||= document.querySelector('#profile-hub-refresh').classList.contains('is-spinning');}).observe(document.querySelector('#profile-hub-refresh'),{attributes:true});
  });
  await page.locator('[data-profile-tab="watchlist"]').click();
  await page.clock.runFor(100);
  assert.deepEqual(reads,['/api/profile/watchlist','/api/profile/ratings']);
  assert.equal(await page.evaluate(()=>loadingSeen),false);
  const progressReads=()=>state.queries.filter(query=>query.path==='/api/playback_progress/items').length;
  const before=progressReads();
  await page.locator('[data-profile-tab="overview"]').click();
  await page.clock.runFor(100);
  assert.equal(progressReads(),before);
  assert.equal(await page.evaluate(()=>loadingSeen),false);
  await page.locator('[data-profile-tab="watchlist"]').click();
  await page.locator('#profile-hub-refresh').click();
  await page.waitForFunction(()=>!document.querySelector('#profile-hub-refresh').disabled);
  assert.equal(reads.length,3);
});


for (const width of [390,1440]) test(`Hub history selects every filtered title and copies them with their own dates at ${width}px`, async t => {
  const {page}=await fixture(t,'flat-dark',width,{history:true});
  const records=items.map(item=>({...item,present:[{provider:'TRAKT',instance:'default'}],missing:[{provider:'SIMKL',instance:'default'}]}));
  await page.route('**/api/profile/history?**',route=>{
    const params=new URL(route.request().url()).searchParams;
    return route.fulfill({json:{ok:true,source:'synced',items:records,total:records.length,page:1,page_size:48,counts:{all:records.length},stats:{plays:records.length,partial:records.length},providers:[],endpoints:[{provider:'TRAKT',instance:'default',count:records.length},{provider:'SIMKL',instance:'default',count:0}],months:[],selection:params.has('include_keys')?records.map(({key,type,title,year,ids,sort_epoch,present})=>({key,type,title,year,ids,sort_epoch,present})):undefined,_view:{ready:true,refreshing:false,version:1}}});
  });
  await page.evaluate(()=>{window.openManualWatchedModal=props=>{window.__quickAdd=props;};});
  await page.locator('[data-profile-tab="history"]').click();
  const panel=page.locator('#profile-panel-history');
  await panel.locator('.cw-hist-card,.cw-hist-row').first().waitFor();
  const selectAll=panel.locator('.cw-hub-select-all');
  assert.equal(await selectAll.isVisible(),false);
  const search=page.locator('#profile-history-search');
  await search.fill('a',{force:true});
  await search.dispatchEvent('change');
  await selectAll.waitFor({state:'visible'});
  await search.fill('',{force:true});
  await search.dispatchEvent('change');
  await selectAll.waitFor({state:'hidden'});
  await page.locator('#profile-history-coverage').selectOption('partial',{force:true});
  await selectAll.waitFor({state:'visible'});
  assert.equal(await selectAll.textContent(),`Select all ${records.length}`);
  await selectAll.click();
  const bar=page.locator('#profile-history-bulk');
  await bar.waitFor({state:'visible'});
  assert.equal(await bar.locator('[data-timeline-count]').textContent(),String(records.length));
  await page.waitForFunction(()=>document.querySelector('#profile-panel-history .cw-hub-select-all').textContent==='Unselect all');
  await selectAll.click();
  await bar.waitFor({state:'hidden'});
  await page.waitForFunction(count=>document.querySelector('#profile-panel-history .cw-hub-select-all').textContent===`Select all ${count}`,records.length);
  await selectAll.click();
  await bar.waitFor({state:'visible'});
  await page.waitForFunction(()=>document.querySelector('#profile-panel-history .cw-hub-select-all').textContent==='Unselect all');
  await search.fill('zz',{force:true});
  await search.dispatchEvent('change');
  await page.waitForFunction(count=>document.querySelector('#profile-panel-history .cw-hub-select-all').textContent===`Select all ${count}`,records.length);
  await search.fill('',{force:true});
  await search.dispatchEvent('change');
  await bar.locator('[data-timeline-copy]').click();
  const opened=await page.evaluate(()=>{
    const ctx=window.__quickAdd.rowsCtx;
    return {mode:window.__quickAdd.mode,kind:ctx.state.kind,operation:ctx.operation,onlyMissing:ctx.onlyMissing,dates:ctx.dates,
      rows:ctx.selectedRowsForSend('add').length,item:ctx.rowToSendItem(ctx.selectedRowsForSend('add')[0]),
      simkl:ctx.missingCount({provider:'SIMKL',instance:'default'}),trakt:ctx.missingCount({provider:'TRAKT',instance:'default'}),plex:ctx.missingCount({provider:'PLEX',instance:'default'})};
  });
  assert.deepEqual(opened,{mode:'rows',kind:'history',operation:'add',onlyMissing:true,dates:true,rows:records.length,
    item:{type:'movie',title:records[0].title,year:2014,ids:{tmdb:'1'},watched_at:'2026-11-06T18:30:00Z'},simkl:records.length,trakt:0,plex:null});
});

for (const width of [390,1440]) test(`Hub marks missing titles reviewed and can undo it at ${width}px`, async t => {
  const {page}=await fixture(t,'flat-dark',width,{history:true});
  const trakt={provider:'TRAKT',instance:'default'}, simkl={provider:'SIMKL',instance:'default'};
  const reviewed=new Set(), posts=[];
  const record=item=>reviewed.has(item.key)?{...item,present:[trakt],missing:[],acknowledged:[simkl]}:{...item,present:[trakt],missing:[simkl]};
  await page.route('**/api/profile/history?**',route=>{
    const params=new URL(route.request().url()).searchParams;
    const rows=items.map(record).filter(item=>params.get('coverage')==='acknowledged'?reviewed.has(item.key):params.get('missing')==='SIMKL:default'?!reviewed.has(item.key):true);
    const open=items.length-reviewed.size;
    return route.fulfill({json:{ok:true,source:'synced',items:rows,total:rows.length,page:1,page_size:48,counts:{all:items.length},stats:{plays:items.length,partial:open,...(reviewed.size?{acknowledged:reviewed.size}:{})},providers:[],endpoints:[{provider:'TRAKT',instance:'default',count:items.length,missing:0},{provider:'SIMKL',instance:'default',count:0,missing:open}],months:[],_view:{ready:true,refreshing:false,version:String(reviewed.size)}}});
  });
  await page.route('**/api/profile/history/acknowledge',route=>{
    const payload=route.request().postDataJSON();
    posts.push(payload);
    payload.keys.forEach(key=>payload.undo?reviewed.delete(key):reviewed.add(key));
    return route.fulfill({json:{ok:true,count:payload.keys.length}});
  });
  await page.locator('[data-profile-tab="history"]').click();
  const panel=page.locator('#profile-panel-history');
  await panel.locator('.cw-hist-card').first().waitFor();
  await panel.locator('.cw-hist-card').first().locator('[data-hub-details]').click();
  await page.getByRole('menuitem',{name:'Mark missing on SIMKL as reviewed',exact:true}).click();
  await panel.locator('.cw-hist-card').first().locator('.cw-hist-provider.is-acknowledged').waitFor();
  assert.deepEqual(posts[0],{source:'synced',keys:[items[0].key]});
  await page.locator('#profile-history-coverage').selectOption('acknowledged',{force:true});
  await page.waitForFunction(()=>document.querySelectorAll('#profile-history-list .cw-hist-card').length===1);
  await panel.locator('.cw-tl-select').first().click();
  const undo=page.locator('#profile-history-bulk [data-timeline-review]');
  await undo.waitFor({state:'visible'});
  assert.equal((await undo.textContent()).replace('notifications_active','').trim(),'Undo review');
  await undo.click();
  await page.waitForFunction(()=>document.querySelectorAll('#profile-history-list .cw-hist-card').length===0);
  assert.deepEqual(posts[1],{source:'synced',keys:[items[0].key],undo:true});
  await page.locator('#profile-history-coverage').selectOption('all',{force:true});
  await page.waitForFunction(n=>document.querySelectorAll('#profile-history-list .cw-hist-card').length===n,items.length);
  await panel.locator('.cw-tl-select').first().click();
  await page.locator('#profile-history-bulk').waitFor({state:'visible'});
  assert.equal(await undo.isVisible(),false);
  await page.locator('#profile-history-coverage').selectOption('missing:SIMKL:default',{force:true});
  await undo.waitFor({state:'visible'});
  assert.equal((await undo.textContent()).replace('notifications_off','').trim(),'Mark reviewed');
});

for (const width of [390,1440]) test(`Hub scrobble cleanup deletes only selected log entries at ${width}px`, async t => {
  const {page,state}=await fixture(t,'flat-dark',width,{history:true});
  await page.addScriptTag({path:'assets/helpers/view-cache.js'});
  let records=items.map((item,index)=>({...item,id:`event-${index}`,key:`scrobble:event-${index}`,source:{provider:'PLEX',instance:'default'},targets:[{provider:'TRAKT',instance:'default'}],method:'watcher'}));
  const deletes=[];
  let fail=false;
  await page.route('**/api/profile/history?**',route=>{
    const params=new URL(route.request().url()).searchParams;
    return route.fulfill({json:{ok:true,source:params.get('source'),items:records,total:records.length,page:1,page_size:48,counts:{all:records.length},stats:{plays:records.length},providers:[],months:[],selection:params.has('include_keys')?records:undefined,_view:{ready:true,refreshing:false,version:String(records.length)}}});
  });
  await page.route('**/api/profile/history/scrobbles/remove',route=>{
    const payload=route.request().postDataJSON();
    deletes.push(payload);
    if(fail) return route.fulfill({status:500,json:{ok:false,error:'Could not delete scrobble log entries'}});
    records=records.filter(item=>!payload.ids.includes(item.id));
    return route.fulfill({json:{ok:true,removed:payload.ids.length}});
  });
  await page.locator('[data-profile-tab="history"]').click();
  const panel=page.locator('#profile-panel-history');
  await clickRecordControl(panel,'[data-timeline-source="scrobble"]');
  await panel.locator('.cw-hist-card').first().waitFor();
  const selectDelete=async()=>{
    await panel.locator('[data-hub-route-actions]').first().click();
    await page.getByRole('menuitem',{name:'Delete log entry',exact:true}).click();
  };
  const confirmNext = async (action, accept = true) => {
    if (width > 760) page.once('dialog', dialog => accept ? dialog.accept() : dialog.dismiss());
    await action();
    if (width <= 760) {
      const dialog = page.locator('.cw-page-confirm');
      await dialog.waitFor();
      assert.match(await dialog.textContent(),/Watch history.*stays unchanged/);
      await dialog.getByRole('button',{name:accept ? 'Delete' : 'Cancel',exact:true}).click();
      await dialog.waitFor({state:'detached'});
    }
  };
  await confirmNext(selectDelete, false);
  assert.equal(deletes.length,0);
  fail=true;
  await confirmNext(selectDelete);
  await page.getByText('Could not delete scrobble log entries',{exact:true}).waitFor();
  assert.equal(await panel.locator('.cw-hist-card').count(),3);
  fail=false;
  const removed=page.waitForResponse(response=>response.url().endsWith('/api/profile/history/scrobbles/remove'));
  await confirmNext(selectDelete);
  await removed;
  await page.waitForFunction(()=>document.querySelectorAll('#profile-history-list .cw-hist-card').length===2);
  assert.deepEqual(deletes.at(-1),{ids:['event-0']});
  await panel.locator('.cw-tl-select').first().click();
  await page.locator('#profile-history-bulk .cw-selection-pick').click();
  await page.getByRole('menuitem',{name:'All results',exact:true}).click();
  await page.waitForFunction(()=>document.querySelector('#profile-history-bulk [data-timeline-count]').textContent==='2');
  await confirmNext(() => page.getByRole('button',{name:'Delete selected scrobble log entries',exact:true}).click());
  await page.waitForFunction(()=>!document.querySelector('#profile-history-list .cw-hist-card'));
  assert.deepEqual(new Set(deletes.at(-1).ids),new Set(['event-1','event-2']));
  assert.equal(state.queries.some(query=>query.path.startsWith('/api/editor/')&&query.path!=='/api/editor/origin/accounts'),false);
  await page.locator('[data-profile-tab="ratings"]').click();
  await page.locator('[data-profile-tab="history"]').click();
  await page.waitForTimeout(100);
  assert.equal(await panel.locator('.cw-hist-card').count(),0);
});


test('Mobile Hub restores tab scroll and search across section switches and reloads', async t => {
  const {page,state} = await fixture(t,'flat-dark',390,{history:true,count:20});
  await page.locator('[data-profile-tab="history"]').click();
  const search = page.locator('#profile-history-search');
  await search.fill('Movie');
  await page.waitForResponse(response => response.url().includes('/api/profile/history?') && new URL(response.url()).searchParams.get('search') === 'Movie');
  await page.locator('#profile-history-list .cw-hist-card').first().waitFor();
  await page.evaluate(() => window.scrollTo(0,300));
  await page.waitForFunction(() => Math.abs(scrollY-300)<3);
  await page.locator('[data-profile-tab="ratings"]').evaluate(node => node.click());
  await page.waitForFunction(() => document.body.dataset.profileView === 'ratings');
  await page.locator('[data-profile-tab="history"]').evaluate(node => node.click());
  await page.waitForFunction(() => document.body.dataset.profileView === 'history' && Math.abs(scrollY-300)<3);
  assert.equal(await search.inputValue(),'Movie');
  await page.reload();
  await page.waitForFunction(() => document.body.dataset.profileView === 'history');
  await page.waitForFunction(() => document.querySelector('#profile-history-search').value === 'Movie');
  assert.equal(state.queries.filter(item => item.path === '/api/profile/history').at(-1).params.search,'Movie');
  await page.waitForFunction(() => Math.abs(scrollY-300)<3);
  await page.locator('#cw-mobile-bottom-nav [data-mobile-route="profile/overview"]').click();
  assert.equal(await page.evaluate(() => document.body.dataset.profileView),'history');
});
