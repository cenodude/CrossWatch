/* tests/stats-activity-rail.browser.mjs */
/* CrossWatch - Statistics activity poster rail and poster click checks */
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

const days=30;
const titles={
  29:{count:2,items:[['Today Movie','movie',501],['Today Show','tv',502]]},
  27:{count:2,items:[['Older Movie','movie',503],['Today Movie','movie',501]]},
  20:{count:1,items:[['No Art Title','movie','']]},
};
const activity=(art,extra=0)=>({available:true,days,start:5,art,runs:Array.from({length:days},(_,i)=>i%3?0:1),features:{watchlist:{added:Array.from({length:days},(_,i)=>i===29?2:0),removed:Array(days).fill(0),updated:Array(days).fill(0),week:2,month:5,last:[2,0,0],titles:extra?{...titles,10:{count:extra,items:Array.from({length:extra},(_,i)=>[`Extra ${i+1}`,'movie',600+i])}}:titles}}});

async function openPage(t,{width=1440,height=1000,theme='flat-dark',art=true,cardHeight='',extra=0}={}){
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width,height:1200}});
  page.setDefaultTimeout(6000);
  const errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  const body=await page.evaluate(([source,theme,cardHeight])=>{
    const doc=new DOMParser().parseFromString(source,'text/html');
    doc.querySelectorAll('script').forEach(el=>el.remove());
    doc.documentElement.dataset.cwTheme=theme;
    doc.documentElement.dataset.tab='main';
    doc.documentElement.className=theme==='flat-light'?'cw-theme-light':'cw-theme-dark';
    const stats=doc.querySelector('#stats-card');
    stats.classList.remove('collapsed');
    const main=doc.createElement('main');
    main.id='layout';
    main.append(stats);
    doc.body.replaceChildren(main);
    const style=doc.createElement('style');
    style.textContent=`body{padding:12px}#layout{display:block;padding:0}#stats-card{max-width:650px;margin:auto;${cardHeight?`height:${cardHeight} !important`:''}}`;
    doc.head.append(style);
    return '<!doctype html>'+doc.documentElement.outerHTML;
  },[html,theme,cardHeight]);
  await page.route('http://stats-rail.test/**',async route=>{
    const url=new URL(route.request().url());
    if(url.pathname.startsWith('/art/')) return route.fulfill({body:await readFile(new URL('../assets/img/placeholder_poster.svg',import.meta.url)),contentType:'image/svg+xml'});
    if(url.pathname.startsWith('/assets/')) {
      try{return route.fulfill({body:await readFile(new URL('..'+url.pathname,import.meta.url)),contentType:url.pathname.endsWith('.css')?'text/css':url.pathname.endsWith('.svg')?'image/svg+xml':url.pathname.endsWith('.woff2')?'font/woff2':'text/javascript'});}
      catch{return route.fulfill({status:404,body:''});}
    }
    if(url.pathname==='/api/insights') return route.fulfill({json:{features:{watchlist:{now:5,week:2,month:5,added:2,removed:0,providers:{PLEX:5},providers_active:{PLEX:true}}},history:[],activity:activity(art,extra)}});
    if(url.pathname==='/api/config') return route.fulfill({json:{ui:{},pairs:[]}});
    if(url.pathname.startsWith('/api/')) return route.fulfill({json:{ok:true}});
    return route.fulfill({contentType:'text/html',body});
  });
  await page.goto('http://stats-rail.test/');
  await page.evaluate(()=>{
    localStorage.setItem('insights.feature','watchlist');
    window.CW={AuthState:{read:()=>({isAdmin:true})}};
    window.getConfiguredProviders=()=>['PLEX'];
    window.opened=[];
    window.events=[];
    window.CW.ProfileMediaModal={canOpen:item=>!!item.ids?.tmdb,open:item=>{window.opened.push(item);}};
    window.openEvents=options=>{window.events.push(options);};
  });
  await page.addScriptTag({url:'/assets/helpers/provider-meta.js'});
  await page.addScriptTag({url:'/assets/helpers/media-meta.js'});
  await page.addScriptTag({url:'/assets/js/insights.js'});
  await page.evaluate(()=>refreshInsights(true));
  await page.locator('#stat-activity-rail .cw-stats-rail-item').first().waitFor({state:'attached'});
  return {page,errors};
}

const visibleRail=page=>page.locator('#stat-activity-rail .cw-stats-rail-item').evaluateAll(nodes=>nodes.filter(node=>node.getClientRects().length>0).map(node=>node.title));

for (const theme of ['original','flat-dark','flat-light']) test(`Statistics rail fills the free space with the latest titles (${theme})`,async t=>{
  const {page,errors}=await openPage(t,{theme,cardHeight:'1000px'});
  await page.waitForFunction(()=>!document.querySelector('#stat-activity-rail').classList.contains('is-off'));
  assert.deepEqual(await visibleRail(page),['Today Movie','Today Show','Older Movie','No Art Title']);
  assert.deepEqual(await page.locator('#stat-activity-rail .cw-stats-rail-age').allInnerTexts(),['Today','Today','2d','9d']);
  assert.equal(await page.locator('#stat-activity-rail .cw-stats-rail-item').nth(3).locator('img').count(),0);
  assert.equal(await page.locator('#stat-activity-rail .cw-stats-rail-item').nth(3).locator('.cw-stats-rail-title').innerText(),'No Art Title');
  const box=await page.evaluate(()=>{
    const rail=document.querySelector('#stat-activity-rail').getBoundingClientRect();
    const card=document.querySelector('#stats-activity').getBoundingClientRect();
    return {bottom:rail.bottom,card:card.bottom,strip:document.querySelector('#stat-activity-strip').getBoundingClientRect().height};
  });
  assert.ok(box.bottom<=box.card+1);
  assert.ok(box.strip<=40);
  const hatch=await page.locator('#stat-activity-strip .cw-stats-activity-day.is-nodata').first().evaluate(el=>getComputedStyle(el).backgroundImage);
  assert.equal(hatch,'none');
  await page.screenshot({path:`.tmp/stats-rail-${theme}.png`});

  await page.locator('#stat-activity-rail .cw-stats-rail-item').first().click();
  assert.deepEqual(await page.evaluate(()=>window.opened.map(item=>[item.title,item.type,item.ids.tmdb])),[['Today Movie','movie','501']]);
  await page.locator('#stat-activity-rail .cw-stats-rail-item').nth(1).focus();
  await page.keyboard.press('Enter');
  assert.deepEqual(await page.evaluate(()=>window.opened.at(-1).type),'show');
  await page.locator('#stat-activity-rail .cw-stats-rail-item').nth(3).click();
  assert.deepEqual(await page.evaluate(()=>window.events),[{domain:'sync',mode:'titles',visibility:'all',what:'watchlist',q:'No Art Title'}]);
  assert.deepEqual(errors,[]);
});

test('Statistics rail hides when the card has no free space and posters in the stack open the modal',async t=>{
  const {page,errors}=await openPage(t);
  await page.waitForFunction(()=>document.querySelector('#stat-activity-rail').classList.contains('is-off'));
  assert.equal(await page.locator('#stat-activity-rail').evaluate(el=>getComputedStyle(el).visibility),'hidden');
  const stack=page.locator('#stat-activity-art img');
  await stack.last().waitFor();
  await stack.last().click();
  assert.equal(await page.evaluate(()=>window.opened.at(-1)?.title),'Today Movie');
  assert.deepEqual(errors,[]);
});

for (const art of [true,false]) test(`Statistics rail is a swipe row on mobile ${art?'with':'without'} art`,async t=>{
  const {page,errors}=await openPage(t,{width:390,height:900,art,extra:10});
  const rail=page.locator('#stat-activity-rail');
  await rail.waitFor();
  assert.equal(await rail.evaluate(el=>getComputedStyle(el).display),'flex');
  assert.equal((await visibleRail(page)).length,14);
  const box=await rail.evaluate(el=>({scroll:el.scrollWidth>el.clientWidth,top:el.getBoundingClientRect().top>=document.querySelector('.cw-stats-activity-axis').getBoundingClientRect().bottom,page:document.documentElement.scrollWidth>innerWidth}));
  assert.deepEqual(box,{scroll:true,top:true,page:false});
  const width=await page.locator('#stats-card').evaluate(el=>el.getBoundingClientRect().width);
  await rail.evaluate(el=>{el.scrollLeft=400;});
  await page.locator('#stat-activity-strip .cw-stats-activity-day').last().click();
  assert.equal(await page.locator('#stats-card').evaluate(el=>el.getBoundingClientRect().width),width);
  await page.screenshot({path:`.tmp/stats-rail-mobile-${art?'art':'list'}.png`});
  await rail.locator('.cw-stats-rail-item').first().scrollIntoViewIfNeeded();
  await rail.locator('.cw-stats-rail-item').first().click();
  assert.equal(await page.evaluate(()=>window.opened.at(-1)?.title),'Today Movie');
  assert.deepEqual(errors,[]);
});

test('Statistics rail shows titles without art when art is off',async t=>{
  const {page,errors}=await openPage(t,{art:false,cardHeight:'1000px'});
  await page.waitForFunction(()=>!document.querySelector('#stat-activity-rail').classList.contains('is-off'));
  assert.equal(await page.locator('#stat-activity-rail img').count(),0);
  assert.equal(await page.locator('#stat-activity-rail').evaluate(el=>el.classList.contains('is-list')),true);
  assert.deepEqual(await visibleRail(page),['Today Movie','Today Show','Older Movie','No Art Title']);
  const rows=await page.locator('#stat-activity-rail .cw-stats-rail-item').evaluateAll(nodes=>nodes.map(node=>{const box=node.getBoundingClientRect(),age=node.querySelector('.cw-stats-rail-age').getBoundingClientRect(),title=node.querySelector('.cw-stats-rail-title').getBoundingClientRect();return {height:box.height,left:Math.round(box.left),below:age.top>=title.bottom,icon:node.querySelector('.cw-stats-rail-mark').textContent};}));
  assert.ok(rows.every(row=>row.height<=48 && row.below),JSON.stringify(rows));
  assert.equal(new Set(rows.map(row=>row.left)).size,2,JSON.stringify(rows));
  assert.deepEqual(rows.map(row=>row.icon),['movie','tv','movie','movie']);
  assert.equal(await page.locator('#stat-activity-rail .cw-stats-rail-age').first().innerText(),'Today');
  await page.screenshot({path:'.tmp/stats-rail-list.png'});
  await page.locator('#stat-activity-rail .cw-stats-rail-item').first().click();
  assert.equal(await page.evaluate(()=>window.opened.at(-1)?.title),'Today Movie');
  assert.deepEqual(errors,[]);
});

test('Statistics rail shrinks the covers to fit when a full poster row does not fit',async t=>{
  const {page,errors}=await openPage(t,{cardHeight:'790px'});
  const rail=page.locator('#stat-activity-rail');
  await page.waitForFunction(()=>document.querySelector('#stat-activity-rail').classList.contains('is-fit') && !document.querySelector('#stat-activity-rail').classList.contains('is-off'));
  const box=await rail.evaluate(el=>({height:el.clientHeight,items:[...el.children].filter(node=>node.getClientRects().length).map(node=>{const r=node.getBoundingClientRect();return {h:r.height,w:r.width,img:!!node.querySelector('img'),top:Math.round(r.top)};})}));
  assert.ok(box.height>=40 && box.height<90,JSON.stringify(box));
  assert.equal(box.items.length,4);
  assert.ok(box.items.every(item=>item.h<=box.height && Math.abs(item.w*1.5-item.h)<2),JSON.stringify(box));
  assert.equal(new Set(box.items.map(item=>item.top)).size,1);
  assert.equal(box.items.filter(item=>item.img).length,3);
  assert.equal(await rail.locator('.cw-stats-rail-mark').count(),0);
  await page.screenshot({path:'.tmp/stats-rail-small.png'});
  await rail.locator('.cw-stats-rail-item').first().click();
  assert.equal(await page.evaluate(()=>window.opened.at(-1)?.title),'Today Movie');
  await page.locator('#stats-card').evaluate(el=>el.style.setProperty('height','1000px','important'));
  await page.waitForFunction(()=>!document.querySelector('#stat-activity-rail').classList.contains('is-fit'));
  assert.equal(await rail.evaluate(el=>getComputedStyle(el).getPropertyValue('--cw-rail-w')),'');
  assert.deepEqual(errors,[]);
});
