/* tests/home-pull-refresh.browser.mjs */
/* CrossWatch - Home pull to refresh and mobile refresh button checks */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {chromium} from 'playwright';
import {englishFrontendSource} from './i18n-test-helper.mjs';

const source=englishFrontendSource();
const mainHTML=source.slice(source.indexOf('<!doctype html>'),source.indexOf('</html>',source.indexOf('<!doctype html>'))+7);

async function route(page,html) {
  await page.route('http://home.test/**',async route=>{
    const url=new URL(route.request().url());
    if(url.pathname.startsWith('/assets/')) {
      try{return route.fulfill({body:await readFile(new URL('..'+url.pathname,import.meta.url)),contentType:url.pathname.endsWith('.css')?'text/css':url.pathname.endsWith('.woff2')?'font/woff2':'text/javascript'});}
      catch{return route.fulfill({status:404,body:''});}
    }
    if(url.pathname.startsWith('/api/')) return route.fulfill({json:{}});
    return route.fulfill({contentType:'text/html',body:html});
  });
}

async function drag(session,from,to,steps=8) {
  await session.send('Input.dispatchTouchEvent',{type:'touchStart',touchPoints:[from]});
  for(let step=1;step<=steps;step++) await session.send('Input.dispatchTouchEvent',{type:'touchMove',touchPoints:[{x:from.x+(to.x-from.x)*step/steps,y:from.y+(to.y-from.y)*step/steps}]});
  await session.send('Input.dispatchTouchEvent',{type:'touchEnd',touchPoints:[]});
}

test('pull down at the top of mobile Home refreshes every block once',async t=>{
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width:390,height:844},hasTouch:true,isMobile:true});
  page.setDefaultTimeout(5000);
  const errors=[];
  page.on('pageerror',error=>errors.push(error.message));
  await route(page,'<!doctype html><html data-tab="main" data-cw-theme="flat-dark"><head><meta name="viewport" content="width=device-width,initial-scale=1"><link rel="stylesheet" href="/assets/crosswatch.css"><link rel="stylesheet" href="/assets/css/pages.css"><link rel="stylesheet" href="/assets/css/page-theme.css"></head><body><header style="height:56px">CrossWatch</header><main style="height:3000px"><div id="ux-progress"></div><div id="ux-lanes"></div><div id="ux-spotlight"></div></main></body></html>');
  await page.goto('http://home.test/');
  await page.evaluate(()=>{window.EventSource=class extends EventTarget{readyState=1;close(){}};});
  for(const path of ['assets/js/syncbar.js','assets/js/run-summary-stream.js','assets/js/main.js']) await page.addScriptTag({content:await readFile(new URL(`../${path}`,import.meta.url),'utf8')});
  await page.evaluate(()=>{
    window.calls={widgets:0,insights:0,summary:0,playing:0,watchlist:0};
    window.CW={...(window.CW||{}),DashboardWidgets:{refresh:()=>{window.calls.widgets++;return Promise.resolve(true);}}};
    window.Insights={refreshInsights:()=>{window.calls.insights++;return Promise.resolve();}};
    window.UX.refresh=()=>{window.calls.summary++;return Promise.resolve();};
    window.updatePlayingCard=()=>{window.calls.playing++;return Promise.resolve();};
    window.addEventListener('watchlist:refresh',()=>window.calls.watchlist++);
  });
  assert.equal(await page.evaluate(()=>document.documentElement.classList.contains('cw-home-pull-on')),true);
  assert.equal(await page.evaluate(()=>getComputedStyle(document.documentElement).overscrollBehaviorY),'contain');
  const session=await page.context().newCDPSession(page);
  await drag(session,{x:195,y:200},{x:195,y:420});
  await page.waitForFunction(()=>window.calls.widgets===1);
  assert.deepEqual(await page.evaluate(()=>window.calls),{widgets:1,insights:1,summary:1,playing:1,watchlist:1});
  await page.waitForFunction(()=>!document.querySelector('#cw-home-pull.is-on'));
  await drag(session,{x:100,y:300},{x:360,y:340});
  await drag(session,{x:195,y:200},{x:195,y:250});
  await page.evaluate(()=>window.scrollTo(0,400));
  await drag(session,{x:195,y:200},{x:195,y:420});
  await page.waitForTimeout(200);
  assert.deepEqual(await page.evaluate(()=>window.calls),{widgets:1,insights:1,summary:1,playing:1,watchlist:1});
  await page.evaluate(()=>{window.scrollTo(0,0);document.documentElement.dataset.tab='settings';document.dispatchEvent(new Event('tab-changed'));});
  assert.equal(await page.evaluate(()=>document.documentElement.classList.contains('cw-home-pull-on')),false);
  await drag(session,{x:195,y:200},{x:195,y:420});
  await page.waitForTimeout(200);
  assert.equal(await page.evaluate(()=>window.calls.widgets),1);
  assert.deepEqual(errors,[]);
});

for(const [width,pull,hidden] of [[390,true,true],[390,false,false],[1440,true,false]]) test(`Home refresh buttons ${hidden?'hide':'show'} at ${width}px ${pull?'with':'without'} pull refresh`,async t=>{
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width,height:900}});
  page.setDefaultTimeout(5000);
  const html=await page.evaluate(([source,pull])=>{
    const doc=new DOMParser().parseFromString(source,'text/html');
    doc.querySelectorAll('script').forEach(el=>el.remove());
    doc.documentElement.classList.toggle('cw-home-pull-on',pull);
    doc.documentElement.dataset.cwTheme='flat-dark';
    doc.documentElement.dataset.tab='main';
    doc.querySelector('#stats-card')?.classList.remove('collapsed');
    return '<!doctype html>'+doc.documentElement.outerHTML;
  },[mainHTML,pull]);
  await route(page,html);
  await page.goto('http://home.test/');
  for(const id of ['recent-history-refresh','latest-ratings-refresh','recent-scrobble-refresh','recent-syncs-refresh']) {
    assert.equal(await page.locator(`#${id}`).count(),1,id);
    assert.equal(await page.locator(`#${id}`).evaluate(node=>getComputedStyle(node).display==='none'),hidden,id);
  }
  assert.notEqual(await page.locator('#activity-view-all').evaluate(node=>getComputedStyle(node).display),'none');
});
