/* tests/streaming-services.browser.mjs */
/* CrossWatch - Streaming services window and browser approval */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {chromium} from 'playwright';

const instances=[{id:'default',label:'Default'},{id:'second',label:'Second'}];
const none={ready:0,unclear_title:0,unclear_episode:0,no_progress:0,unfinished:0,reading:0,matching:0,playing:0,extra:0,total:0};

function library(connected=true) {
  const state={calls:[],decided:null,fail:false,service:{},percent:80};
  const services=()=>connected||state.kept?[
    {id:'netflix',label:'Netflix',history:true,live:true,tested:true,enabled:true,profile:'Sam',counts:{...none,ready:70,total:70},total:70,checked_at:1798489931,read_at:1798489931,full_done:1798489931,problem:null,...state.service},
    {id:'viaplay',label:'Viaplay',history:true,live:true,tested:false,enabled:true,profile:'Sam',counts:none,total:null,problem:'login'},
    {id:'crunchyroll',label:'Crunchyroll',history:true,live:true,tested:false,enabled:false,profile:'',counts:none,total:null,problem:null}]:[];
  const api=(path,body)=>{
    if(path==='/status')return {instance:'default',connected,browsers:[],matching:false,services:services(),watched_percent:state.percent,watched_range:[50,95]};
    if(path==='/connect/abc'){
      if(body===null)return {name:'Chrome on Windows',code:'JULH9D',state:'waiting',instances};
      state.decided=body||'cancelled';
      return {ok:true};
    }
    state.calls.push([path,body]);
    if(body?.enabled===false)state.service={enabled:false};
    if(body?.watched_percent)state.percent=body.watched_percent;
    return {ok:true};
  };
  return {state,api};
}

async function open(t,{theme='flat-dark',width=1100,path='/',connected=true,marker=''}={}) {
  const data=library(connected),browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width,height:800}}),errors=[];
  page.setDefaultTimeout(10000);
  page.on('pageerror',error=>errors.push(error.message));
  t.after(()=>assert.deepEqual(errors,[]));
  await page.addInitScript(theme=>localStorage.setItem('cw.ui.theme',theme),theme);
  if(marker)await page.addInitScript(id=>setTimeout(()=>{document.documentElement.dataset.fetcherRequest=id;},300),marker);
  await page.route('https://streaming.test/**',async route=>{
    const request=route.request(),url=new URL(request.url());
    if(url.pathname.startsWith('/assets/')) {
      const type={css:'text/css',js:'text/javascript',mjs:'text/javascript',svg:'image/svg+xml',woff2:'font/woff2'}[url.pathname.split('.').pop()]||'application/octet-stream';
      try {return route.fulfill({contentType:type,body:await readFile(new URL('..'+url.pathname,import.meta.url))});}
      catch {return route.fulfill({status:404,body:''});}
    }
    if(url.pathname.startsWith('/api/import/fetcher')) {
      const body=request.method()==='GET'?null:request.method()==='DELETE'?undefined:JSON.parse(request.postData()||'{}');
      if(url.pathname.endsWith('/connect/old'))return route.fulfill({status:404,json:{detail:'This connection request has expired. Start again in the extension.'}});
      if(data.state.fail&&body)return route.fulfill({status:500,json:{detail:'It went wrong.'}});
      return route.fulfill({json:data.api(url.pathname.slice('/api/import/fetcher'.length),body)});
    }
    if(url.pathname.startsWith('/api/'))return route.fulfill({json:{ok:false,providers:[],sources:[],targets:[]}});
    if(url.pathname==='/fetcher/connect')return route.fulfill({contentType:'text/html',body:'<!doctype html><html><head><meta charset="utf-8"><link rel="stylesheet" href="/assets/themes/tokens.css"><link rel="stylesheet" href="/assets/css/fetcher-connect.css"></head><body><main id="fetcher-connect"></main><script type="module" src="/assets/js/fetcher-connect.js"></script></body></html>'});
    const styles=['themes/tokens','css/base','crosswatch','css/layout','css/components','css/pages','css/page-theme','ui-shell','themes/flat','themes/original-coverage','fonts/material-symbols-rounded','css/auth-providers'];
    return route.fulfill({contentType:'text/html',body:`<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">${styles.map(file=>`<link rel="stylesheet" href="/assets/${file}.css">`).join('')}</head><body><div id="sec-fetcher" style="padding:16px"><div class="fetcher-window" id="host"></div></div><script type="module">import {mountFetcherWindow} from '/assets/js/fetcher-window.js';window.shown=mountFetcherWindow(document.querySelector('#host'));window.done=window.shown.show('default');</script></body></html>`});
  });
  await page.goto(`https://streaming.test${path}`);
  if(path==='/')await page.evaluate(theme=>{if(theme!=='original')document.documentElement.dataset.cwTheme=theme;},theme);
  return {page,...data};
}

for(const theme of ['original','flat-dark','flat-light'])for(const width of [1100,390])test(`shows the chosen services and turns one off ${theme} ${width}`,async t=>{
  const {page,state}=await open(t,{theme,width}),rows=page.locator('.fw-services li');
  await rows.first().waitFor();
  assert.equal(await rows.count(),2);
  assert.match(await rows.nth(0).innerText(),/Netflix[^]*Sam · /);
  assert.match(await rows.nth(1).innerText(),/Viaplay[^]*Beta/i);
  assert.equal(await rows.nth(1).locator('.fw-warn').count(),1);
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
  await rows.nth(0).locator('[data-do="check"]').click();
  await page.waitForFunction(()=>!document.querySelector('.fw-services button[disabled]'));
  await rows.nth(0).locator('[data-do="off"]').click();
  await page.waitForFunction(()=>document.querySelectorAll('.fw-services li:first-child button').length===1);
  assert.deepEqual(state.calls,[['/service/netflix',{check:true}],['/service/netflix',{enabled:false}]]);
});

test('the percentage from which something counts as watched is saved',async t=>{
  const {page,state}=await open(t),choice=page.getByLabel('Counts as watched from');
  await choice.waitFor();
  assert.equal(await choice.inputValue(),'80');
  assert.deepEqual(await choice.locator('option').allTextContents(),['50%','55%','60%','65%','70%','75%','80%','85%','90%','95%']);
  await choice.selectOption('90');
  await page.waitForFunction(()=>!document.querySelector('.fw-services button[disabled]'));
  assert.deepEqual(state.calls,[['/settings',{watched_percent:90}]]);
  assert.equal(await choice.inputValue(),'90');
  state.fail=true;
  await choice.selectOption('60');
  await page.locator('.fw-message:not([hidden])').waitFor();
  assert.equal(await choice.inputValue(),'90');
});

test('removing asks first and a failed action is shown',async t=>{
  const {page,state}=await open(t),answers=[false,true];
  page.on('dialog',dialog=>answers.shift()?dialog.accept():dialog.dismiss());
  const remove=page.locator('[data-service="netflix"][data-do="forget"]');
  await remove.click();
  assert.deepEqual(state.calls,[]);
  await remove.click();
  await page.waitForFunction(()=>!document.querySelector('.fw-services button[disabled]'));
  assert.deepEqual(state.calls,[['/service/netflix',{forget:true}]]);
  state.fail=true;
  await page.locator('[data-service="netflix"][data-do="check"]').click();
  await page.locator('.fw-message:not([hidden])').waitFor();
  assert.equal(await page.locator('.fw-message').textContent(),'It went wrong.');
});

test('a bar moves only while something is read, not while it waits',async t=>{
  const {page,state}=await open(t),bar=page.locator('#host progress');
  await page.locator('.fw-services li').first().waitFor();
  assert.equal(await bar.count(),0);
  state.service={asked_at:1798489999};
  await page.evaluate(()=>document.dispatchEvent(new Event('visibilitychange')));
  await page.waitForTimeout(600);
  assert.equal(await bar.count(),0);
  state.service={full_done:null,total:140};
  await bar.waitFor({timeout:9000});
  assert.equal(await bar.getAttribute('value'),'50');
});

test('stored entries without a browser can be removed, not checked',async t=>{
  const {page,state}=await open(t,{connected:false}),row=page.locator('.fw-services li').first();
  await page.locator('.fw-none:not([hidden])').waitFor();
  state.kept=true;
  await page.evaluate(()=>window.shown.show('default'));
  await row.waitFor();
  assert.deepEqual(await row.locator('button').evaluateAll(nodes=>nodes.map(node=>node.dataset.do)),['off','forget']);
});

test('an expired request does not ask to connect',async t=>{
  const {page}=await open(t,{path:'/fetcher/connect?id=old'});
  await page.locator('#fetcher-connect h1').waitFor();
  assert.equal(await page.locator('#fetcher-connect h1').textContent(),'Not connected');
  assert.match(await page.locator('#fetcher-connect').innerText(),/This connection request has expired/);
  assert.equal(await page.locator('#fetcher-connect button').count(),0);
});

test('without a browser it says so',async t=>{
  const {page}=await open(t,{connected:false});
  await page.locator('.fw-none:not([hidden])').waitFor();
  assert.equal(await page.locator('.fw-services li').count(),0);
});

for(const theme of ['original','flat-dark','flat-light'])for(const marker of ['abc','other'])test(`connects a browser ${marker==='abc'?'without':'with'} a code ${theme}`,async t=>{
  const {page,state}=await open(t,{theme,width:390,path:'/fetcher/connect?id=abc',marker});
  await page.locator('[data-connect]').waitFor();
  assert.equal(await page.locator('.fc-code').count(),marker==='abc'?0:1);
  if(marker!=='abc')assert.equal(await page.locator('.fc-code strong').textContent(),'JULH9D');
  await page.locator('select[name="instance"]').selectOption('second');
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
  await page.locator('[data-connect]').click();
  await page.locator('[data-connect]').waitFor({state:'detached'});
  assert.deepEqual(state.decided,{instance:'second'});
});
