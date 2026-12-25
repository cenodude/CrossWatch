/* tests/home-last-synced.browser.mjs */
/* CrossWatch - Home lanes last synced strip, empty text and result rows */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */

import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {chromium} from 'playwright';
import {englishFrontendSource} from './i18n-test-helper.mjs';

const source=englishFrontendSource();
const start=source.indexOf('<!doctype html>');
const html=source.slice(start,source.indexOf('</html>',start)+7);
const providers=['PLEX','TRAKT','SIMKL','JELLYFIN','EMBY','MDBLIST','ANILIST'];
const days=30;
const zero=()=>Array(days).fill(0);
const lane=titles=>({added:zero(),removed:zero(),updated:zero(),week:1,month:1,last:[0,0,0],titles});
const activity=prefix=>({available:true,days,start:0,art:true,runs:zero(),features:{
  watchlist:lane({
    28:{count:5,items:[[`${prefix} Movie`,'movie',501],['Gone Show','tv',502,{op:'remove'}],['Movie 3','movie',503]]},
    20:{count:1,items:[['Older Movie','movie',505]]},
  }),
  ratings:lane({26:{count:1,items:[['Rated Movie','movie',506,{rating:'8.0'}]]}}),
  history:lane({29:{count:2,items:[['Long Show','tv',507,{season:1,episode:3}],['No Art','','',{episodes:4}]]}}),
}});
const finished={run_id:'r1',running:false,exit_code:0,finished_at:Math.floor(Date.now()/1000)-46800,features:Object.fromEntries(['watchlist','ratings','history','progress'].map(key=>[key,{added:0,removed:0,updated:0}])),timeline:{}};

async function openPage(t,{width=1600,theme='flat-dark',summary=finished,enabled=['watchlist','ratings','history','progress'],count=7}={}){
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width,height:1100}});
  page.setDefaultTimeout(6000);
  const used=providers.slice(0,count);
  const errors=[],state={summary,prefix:'Today'};
  page.on('pageerror',e=>errors.push(e.message));
  const body=await page.evaluate(([source,theme])=>{
    const doc=new DOMParser().parseFromString(source,'text/html');
    doc.querySelectorAll('script').forEach(el=>el.remove());
    doc.documentElement.dataset.cwTheme=theme;
    doc.documentElement.dataset.tab='main';
    doc.documentElement.className=theme==='flat-light'?'cw-theme-light':'cw-theme-dark';
    doc.querySelector('#stats-card').classList.remove('collapsed');
    return '<!doctype html>'+doc.documentElement.outerHTML;
  },[html,theme]);
  await page.route('http://home-latest.test/**',async route=>{
    const url=new URL(route.request().url());
    if(url.pathname.startsWith('/art/')) return route.fulfill({body:await readFile(new URL('../assets/img/placeholder_poster.svg',import.meta.url)),contentType:'image/svg+xml'});
    if(url.pathname.startsWith('/assets/')) {
      try{return route.fulfill({body:await readFile(new URL('..'+url.pathname,import.meta.url)),contentType:url.pathname.endsWith('.css')?'text/css':url.pathname.endsWith('.svg')?'image/svg+xml':url.pathname.endsWith('.woff2')?'font/woff2':'text/javascript'});}
      catch{return route.fulfill({status:404,body:''});}
    }
    if(url.pathname==='/api/insights') return route.fulfill({json:{features:{watchlist:{now:6,week:2,month:5,added:0,removed:0,providers:Object.fromEntries(used.map(p=>[p,5])),providers_active:Object.fromEntries(used.map(p=>[p,true]))}},history:[],activity:activity(state.prefix)}});
    if(url.pathname==='/api/run/summary') return route.fulfill({json:state.summary});
    if(url.pathname==='/api/pairs') return route.fulfill({json:[{id:'p',features:Object.fromEntries(enabled.map(key=>[key,{enable:true}]))}]});
    if(url.pathname==='/api/config') return route.fulfill({json:{ui:{},pairs:[]}});
    if(url.pathname.startsWith('/api/')) return route.fulfill({json:{ok:true}});
    return route.fulfill({contentType:'text/html',body});
  });
  await page.goto('http://home-latest.test/');
  await page.evaluate(providers=>{
    localStorage.setItem('insights.feature','watchlist');
    window._cfgCache={tmdb_configured:true};
    window.CW={AuthState:{read:()=>({isAdmin:true})}};
    window.getConfiguredProviders=()=>providers;
    window.EventSource=class extends EventTarget{readyState=1;close(){}};
    window.events=[];
    window.openEvents=options=>{window.events.push(options);};
  },used);
  for(const path of ['helpers/provider-meta.js','helpers/media-meta.js','js/syncbar.js','js/run-summary-stream.js','js/main.js','js/insights.js']) await page.addScriptTag({url:`/assets/${path}`});
  await page.evaluate(()=>window.UX.refresh());
  return {page,errors,state};
}

const strip=(page,key)=>page.evaluate(key=>{const el=document.querySelector(`#ux-lanes .lane[data-lane-key="${key}"] .lane-last`);return el?.getClientRects().length?[...el.querySelectorAll('.lane-last-when,.lane-last-title>*,.lane-last-more')].filter(node=>node.getClientRects().length).map(node=>node.textContent):null;},key);
const settled=page=>page.evaluate(()=>new Promise(done=>{let node=null,since=0;const step=()=>{const now=performance.now(),current=document.querySelector('#ux-lanes .lanes');if(current!==node){node=current;since=now;}if(now-since>500)done();else requestAnimationFrame(step);};step();}));
const laneText=(page,key)=>page.evaluate(key=>document.querySelector(`#ux-lanes .lane[data-lane-key="${key}"] .lane-body`).innerText.trim(),key);
const fits=page=>page.evaluate(()=>[...document.querySelectorAll('#ux-lanes .lane')].every(lane=>{const el=lane.querySelector('.lane-last');return !el?.getClientRects().length||(el.getBoundingClientRect().bottom<=lane.getBoundingClientRect().bottom-10&&el.getBoundingClientRect().top>=lane.querySelector('.lane-body').getBoundingClientRect().bottom);}));
const height=page=>page.evaluate(()=>document.querySelector('#ux-lanes .lane').getBoundingClientRect().height);

for(const theme of ['original','flat-dark','flat-light']) test(`idle lanes keep their status and show what was last synced (${theme})`,async t=>{
  const {page,errors}=await openPage(t,{theme});
  await settled(page);
  assert.equal((await page.locator('#ux-lanes').textContent()).includes('Awaiting results'),false);
  await page.evaluate(()=>refreshInsights(true));
  await page.locator('#ux-lanes .lane-last').first().waitFor();
  await settled(page);
  for(const key of ['watchlist','ratings','history','progress']) assert.equal(await laneText(page,key),'No changes');
  assert.deepEqual(await strip(page,'watchlist'),['Last synced yesterday','Today Movie','Added','+4 more']);
  assert.deepEqual(await strip(page,'ratings'),['Last synced 3 days ago','Rated Movie','8/10']);
  assert.deepEqual(await strip(page,'history'),['Last synced today','Long Show','S01E03','+1 more']);
  assert.equal(await strip(page,'progress'),null);
  assert.equal(await strip(page,'playlists'),null);
  assert.equal(await page.locator('[data-lane-key="watchlist"] .lane-last-art span').count(),3);
  assert.equal(await fits(page),true);
  await page.screenshot({path:`.tmp/home-last-synced-${theme}.png`});
  await page.locator('[data-lane-key="ratings"] .lane-last').click();
  await page.locator('[data-lane-key="watchlist"] .lane-last').focus();
  await page.keyboard.press('Enter');
  assert.deepEqual(await page.evaluate(()=>window.events.map(e=>[e.what,e.mode,e.runId,e.q])),[['ratings','titles','',''],['watchlist','titles','','']]);
  assert.deepEqual(errors,[]);
});

for(const [count,width] of [[3,1600],[7,1100],[7,800]]) test(`the strip only uses free space (${count} providers, ${width}px)`,async t=>{
  const {page,errors}=await openPage(t,{count,width});
  await page.evaluate(()=>refreshInsights(true));
  await page.locator('#ux-lanes .lane-last').first().waitFor({state:'attached'});
  await settled(page);
  const used=await height(page);
  assert.equal(await fits(page),true);
  await page.screenshot({path:`.tmp/home-last-synced-${count}-${width}.png`});
  await page.evaluate(()=>document.querySelectorAll('.lane-last').forEach(el=>el.remove()));
  assert.equal(await height(page),used);
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
  assert.deepEqual(errors,[]);
});

test('low lanes use the small strip and very low lanes none',async t=>{
  const {page,errors}=await openPage(t);
  await page.evaluate(()=>refreshInsights(true));
  await page.locator('#ux-lanes .lane-last').first().waitFor();
  await settled(page);
  const at=async px=>{
    await page.evaluate(px=>{document.querySelector('#layout').style.alignItems='start';document.querySelector('#ux-lanes').style.cssText=`flex:none;height:${px*2+12}px`;},px);
    await page.waitForTimeout(150);
    return page.evaluate(()=>{const el=document.querySelector('[data-lane-key="watchlist"] .lane-last');return [Math.round(el.parentElement.getBoundingClientRect().height),!!el.getClientRects().length,el.classList.contains('is-small')];});
  };
  assert.deepEqual(await at(184),[184,true,false]);
  assert.equal(await fits(page),true);
  assert.deepEqual(await at(128),[128,true,true]);
  assert.equal(await fits(page),true);
  assert.deepEqual(await strip(page,'watchlist'),['Last synced yesterday','Today Movie','Added']);
  await page.locator('#ops-card').screenshot({path:'.tmp/home-last-synced-small.png'});
  assert.equal((await at(90))[1],false);
  assert.deepEqual(errors,[]);
});

test('a sync hides the strips, results replace them and another profile never sees them',async t=>{
  const {page,errors,state}=await openPage(t);
  await page.evaluate(()=>refreshInsights(true));
  await page.locator('#ux-lanes .lane-last').first().waitFor();
  state.summary={run_id:'r2',running:true,timeline:{start:true,pre:true},features:{}};
  await page.evaluate(()=>window.UX.refresh());
  await page.waitForFunction(()=>window.syncBar.isRunning());
  await settled(page);
  assert.equal(await page.locator('#ux-lanes .lane-last').count(),0);
  assert.equal(await laneText(page,'watchlist'),'Awaiting results…');
  state.summary={...finished,run_id:'r3',features:{ratings:{added:1,updated:1,removed:1,spotlight_add:[{type:'movie',title:'Fresh Movie',ids:{tmdb:9},rating:7.5}],spotlight_update:[{type:'movie',title:'Changed Movie',ids:{tmdb:8}}],spotlight_remove:[{type:'movie',title:'Lost Movie',ids:{tmdb:7},rating:3}]},watchlist:{added:30},history:{updated:2}}};
  await page.evaluate(()=>window.UX.refresh());
  await page.waitForFunction(()=>document.querySelector('[data-lane-key="ratings"]').textContent.includes('Fresh Movie'));
  await settled(page);
  assert.deepEqual(await page.locator('[data-lane-key="ratings"] .spot-rating').allTextContents(),['7.5/10']);
  assert.equal(await strip(page,'ratings'),null);
  assert.equal(await laneText(page,'watchlist'),'30 changes');
  assert.equal(await laneText(page,'history'),'2 updated');
  await page.screenshot({path:'.tmp/home-last-synced-results.png'});
  state.summary=finished;
  await page.evaluate(()=>window.UX.refresh());
  await page.waitForFunction(()=>document.querySelector('[data-lane-key="watchlist"] .lane-last'));
  state.prefix='Other';
  assert.equal(await page.evaluate(()=>{window.dispatchEvent(new CustomEvent('cw:overview-profile-changed'));return document.querySelector('#ux-lanes').textContent.includes('Today Movie');}),false);
  await page.waitForFunction(()=>document.querySelector('#ux-lanes').textContent.includes('Other Movie'));
  assert.deepEqual(errors,[]);
});

test('lanes wait when no sync has run',async t=>{
  const {page,errors}=await openPage(t,{summary:{running:false,features:{},timeline:{}}});
  await page.evaluate(()=>refreshInsights(true));
  await settled(page);
  assert.equal(await laneText(page,'watchlist'),'Awaiting results…');
  assert.equal(await page.locator('#ux-lanes .lane-last').count(),0);
  assert.deepEqual(errors,[]);
});
