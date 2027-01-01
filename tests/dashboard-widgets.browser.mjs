/* tests/dashboard-widgets.browser.mjs */
/* CrossWatch - Overview widget presentation and Main isolation checks */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */

import './i18n-browser-setup.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {readFile,mkdir} from 'node:fs/promises';
import {chromium} from 'playwright';
import {englishFrontendSource} from './i18n-test-helper.mjs';

const profileHTML=execFileSync('python',['-c',"import ui_frontend; print(ui_frontend.get_hub_html({'is_admin':True,'username':'preview'}))"],{encoding:'utf8',maxBuffer:1024*1024});
const mainSource=englishFrontendSource();
const mainHTML=mainSource.slice(mainSource.indexOf('<!doctype html>'),mainSource.indexOf('</html>',mainSource.indexOf('<!doctype html>'))+7);

for(const [profile,width,theme='flat-dark'] of [[true,1440],[true,390],[false,1440],[false,390],[true,390,'original'],[true,390,'flat-light']]) test(`${theme}: ${profile?'Overview':'Main'} shared widgets at ${width}px`,async t=>{
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width,height:1000},hasTouch:width<760});
  page.setDefaultTimeout(5000);
  const errors=[],queries=[];
  page.on('pageerror',error=>errors.push(error.message));
  const state={empty:false};
  const html=await page.evaluate(({source,profile,theme})=>{
    const doc=new DOMParser().parseFromString(source,'text/html');
    doc.querySelectorAll('script').forEach(el=>el.remove());
    doc.documentElement.dataset.cwTheme=theme;
    doc.documentElement.dataset.tab='main';
    doc.documentElement.className=theme==='flat-light'?'cw-theme-light':theme==='original'?'cw-theme-original':'cw-theme-dark';
    const widgets=doc.querySelector('#dashboard-widgets-card');
    const host=doc.createElement('main');
    host.id=profile?'profile-panel-overview':'layout';
    host.append(widgets);
    doc.body.replaceChildren(host);
    doc.body.className=profile?'cw-profile-page':'';
    if(profile){const hero=doc.createElement('div');hero.id='profile-hero';doc.body.prepend(hero);}
    const style=doc.createElement('style');
    style.textContent='body{padding:60px 24px}#profile-panel-overview{display:block}';
    doc.head.append(style);
    return '<!doctype html>'+doc.documentElement.outerHTML;
  },{source:profile?profileHTML:mainHTML,profile,theme});
  await page.route('http://widgets.test/**',async route=>{
    const url=new URL(route.request().url());
    if(url.pathname.startsWith('/assets/')) {
      try{return route.fulfill({body:await readFile(new URL('..'+url.pathname,import.meta.url)),contentType:url.pathname.endsWith('.css')?'text/css':url.pathname.endsWith('.svg')?'image/svg+xml':url.pathname.endsWith('.woff2')?'font/woff2':'text/javascript'});}
      catch{return route.fulfill({status:404,body:''});}
    }
    if(url.pathname.startsWith('/art/')) return route.fulfill({contentType:'image/svg+xml',body:'<svg xmlns="http://www.w3.org/2000/svg" width="320" height="180"><rect width="320" height="180" fill="#243c57"/><circle cx="220" cy="70" r="60" fill="#477c88"/><path d="M0 180L100 40L210 180" fill="#b89468"/></svg>'});
    if(url.pathname.startsWith('/api/')) {
      queries.push({path:url.pathname,params:Object.fromEntries(url.searchParams)});
      let json={ok:true};
      if(url.pathname==='/api/config') json={ui:{show_watchlist_preview:false,recent_history_display:'count:4',latest_ratings_display:'count:5',recent_activity_display:'count:5'},pairs:[]};
      if(url.pathname==='/api/dashboard/widgets') {
        const items=state.empty?[]:Array.from({length:8},(_,i)=>({title:['The Institute','House of the Dragon','A Story of Derry'][i%3],tmdb:String(i+1),type:'episode',art_type:'tv',episode_label:'S02E01',year:2026,rating:8,progress:65,sort_epoch:1794568000,method:'watcher',source:{provider:'PLEX',instance:'default'},targets:[{provider:'TRAKT',instance:'default'}],sources:[{provider:'CROSSWATCH',instance:'default'}]}));
        json={ok:true,...Object.fromEntries(['recent_history','latest_ratings','recent_scrobble'].map(key=>[key,{items,total:items.length}]))};
      }
      return route.fulfill({json});
    }
    return route.fulfill({contentType:'text/html',body:html});
  });
  await page.goto('http://widgets.test/');
  await page.evaluate(()=>{
    window.CW={AuthState:{read:()=>({isAdmin:true,preferences:{scrobble_display:'count:3',ratings_display:'auto'}})},OverviewProfile:{id:''},ItemActions:{canWrite:()=>true,openMenu:options=>{window.__action={feature:options.feature,title:options.item.title};}},ProfileMediaModal:{canOpen:()=>true,open:item=>{window.__opened=item;}}};
  });
  await page.addScriptTag({url:'/assets/helpers/provider-meta.js'});
  await page.addScriptTag({url:'/assets/js/dashboard-widgets.js'});
  if (!profile && width < 760) {
    await page.evaluate(()=>CW.DashboardWidgets.refresh({force:true}));
    assert.equal(await page.locator('#dashboard-widgets-card').isVisible(),false);
    assert.equal(queries.filter(q=>q.path==='/api/dashboard/widgets').length,0);
    await page.setViewportSize({width:1440,height:1000});
    await page.locator('#recent-history-list [data-cw-widget-item]').first().waitFor();
    assert.equal(await page.locator('#dashboard-widgets-card').isVisible(),true);
    await page.setViewportSize({width,height:1000});
    assert.equal(await page.locator('#dashboard-widgets-card').isVisible(),false);
    assert.deepEqual(errors,[]);
    return;
  }
  const first=page.locator('#recent-history-list [data-cw-widget-item]').first();
  await first.waitFor();
  if(profile) {
    if(width<760){
      const count=await page.locator('#recent-history-count-chip').boundingBox();
      const refresh=await page.locator('#recent-history-refresh').boundingBox();
      assert.equal(refresh.height,count.height);
      assert.equal(refresh.width,count.height);
      assert.equal(await page.locator('#recent-history-refresh').evaluate(el=>getComputedStyle(el,'::after').top),'-8px');
    }
    for(const id of ['recent-history-list','latest-ratings-grid','recent-scrobble-list']) {
      assert.equal(await page.locator(`#${id} > :not(.cw-hub-widget-more)`).count(),3,id);
      assert.equal(await page.locator(`#${id} .cw-hub-widget-more`).count(),1);
    }
    assert.notEqual(await page.locator('#recent-history-widget').evaluate(el=>getComputedStyle(el).backgroundColor),'rgba(0, 0, 0, 0)');
    assert.equal(await page.locator('#latest-ratings-grid .cw-rating-grid-score').count(),3);
    const art=await first.locator('.cw-history-thumb').boundingBox();
    assert.ok(width>=760 ? art.width>88 && art.height>56 : art.width>=80 && art.height>=80,JSON.stringify(art));
    const heights=await page.locator('#recent-history-widget,#latest-ratings-widget,#recent-scrobble-widget').evaluateAll(nodes=>nodes.map(node=>Math.round(node.getBoundingClientRect().height)));
    if(width>=760) assert.equal(new Set(heights).size,1,JSON.stringify(heights));
    await first.locator('.cw-history-thumb').click();
    assert.equal(await page.evaluate(()=>window.__opened.title),'The Institute');
    assert.ok(queries.filter(q=>q.path==='/api/dashboard/widgets').every(q=>Number(q.params.history_limit)<=3));
  } else {
    assert.equal(await page.locator('#recent-history-list .cw-history-widget-item').count(),4);
    assert.equal(await page.locator('#latest-ratings-grid .cw-rating-grid-score').count(),5);
    assert.equal(await page.locator('#recent-scrobble-list [data-cw-widget-item]').count(),3);
    assert.ok(queries.filter(q=>q.path==='/api/dashboard/widgets').every(q=>Number(q.params.history_limit)<=4 && Number(q.params.ratings_limit)<=5 && Number(q.params.scrobble_limit)<=3));
  }
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
  if(process.env.CW_WIDGET_SCREENSHOTS){
    await mkdir(process.env.CW_WIDGET_SCREENSHOTS,{recursive:true});
    await page.screenshot({path:`${process.env.CW_WIDGET_SCREENSHOTS}/${theme}-${profile?'overview':'main'}-${width}.png`,fullPage:true});
  }
  state.empty=true;
  await page.evaluate(()=>window.CW.DashboardWidgets.refresh({force:true}));
  if(profile) {
    await page.waitForFunction(()=>document.querySelector('#recent-history-widget').hasAttribute('data-empty'));
    assert.equal(await page.locator('#recent-history-widget').isVisible(),false);
  } else await page.locator('#recent-history-list .cw-dash-empty').waitFor();
  if(process.env.CW_WIDGET_SCREENSHOTS)await page.screenshot({path:`${process.env.CW_WIDGET_SCREENSHOTS}/${theme}-${profile?'overview':'main'}-${width}-empty.png`,fullPage:true});
  assert.deepEqual(errors,[]);
});

test('Main keeps cached widgets when the overview profile scope does not change',async t=>{
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width:1440,height:1000}});
  page.setDefaultTimeout(5000);
  const errors=[],queries=[];
  page.on('pageerror',error=>errors.push(error.message));
  const html=await page.evaluate(source=>{
    const doc=new DOMParser().parseFromString(source,'text/html');
    doc.querySelectorAll('script').forEach(el=>el.remove());
    doc.documentElement.dataset.cwTheme='flat-dark';
    doc.documentElement.dataset.tab='main';
    const host=doc.createElement('main');
    host.id='layout';
    host.append(doc.querySelector('#dashboard-widgets-card'));
    doc.body.replaceChildren(host);
    return '<!doctype html>'+doc.documentElement.outerHTML;
  },mainHTML);
  await page.route('http://widgets.test/**',async route=>{
    const url=new URL(route.request().url());
    if(url.pathname.startsWith('/assets/')) {
      try{return route.fulfill({body:await readFile(new URL('..'+url.pathname,import.meta.url)),contentType:url.pathname.endsWith('.css')?'text/css':'text/javascript'});}
      catch{return route.fulfill({status:404,body:''});}
    }
    if(url.pathname.startsWith('/api/')) {
      queries.push({path:url.pathname,params:Object.fromEntries(url.searchParams)});
      let json={ok:true};
      if(url.pathname==='/api/config') json={ui:{show_watchlist_preview:false,recent_history_display:'count:4'},pairs:[]};
      if(url.pathname==='/api/dashboard/widgets') {
        const profile=url.searchParams.get('user_profile')||'all';
        const items=Array.from({length:4},(_,i)=>({title:`${profile} ${i}`,tmdb:String(i+1),type:'movie',year:2026,sort_epoch:1794568000,sources:[{provider:'CROSSWATCH',instance:'default'}]}));
        json={ok:true,version:`v-${profile}`,...Object.fromEntries(['recent_history','latest_ratings','recent_scrobble'].map(key=>[key,{items,total:items.length}]))};
      }
      return route.fulfill({json});
    }
    return route.fulfill({contentType:'text/html',body:html});
  });
  await page.goto('http://widgets.test/');
  await page.evaluate(()=>{
    window.CW={AuthState:{read:()=>({isAdmin:true,preferences:{}})},OverviewProfile:{id:''}};
  });
  await page.addScriptTag({url:'/assets/helpers/provider-meta.js'});
  await page.addScriptTag({url:'/assets/js/dashboard-widgets.js'});
  const titles=()=>page.locator('#recent-history-list .cw-history-copy strong').allTextContents();
  await page.locator('#recent-history-list [data-cw-widget-item]').first().waitFor();
  assert.equal((await titles())[0],'all 0');
  const widgetCalls=()=>queries.filter(q=>q.path==='/api/dashboard/widgets').length;
  const before=widgetCalls();
  await page.evaluate(()=>window.dispatchEvent(new CustomEvent('cw:overview-profile-changed')));
  await page.waitForTimeout(300);
  assert.equal((await titles())[0],'all 0');
  assert.equal(widgetCalls(),before);
  assert.ok(await page.evaluate(()=>!!localStorage.getItem('cw.dashboardWidgets.data.v1')));
  await page.evaluate(()=>{window.CW.OverviewProfile.id='home';window.dispatchEvent(new CustomEvent('cw:overview-profile-changed'));});
  await page.waitForFunction(()=>document.querySelector('#recent-history-list .cw-history-copy strong')?.textContent==='home 0');
  assert.equal(queries.filter(q=>q.path==='/api/dashboard/widgets').at(-1).params.user_profile,'home');
  assert.deepEqual(errors,[]);
});

test('Main widgets refresh when the page is shown again',async t=>{
  const browser=await chromium.launch({headless:true});
  t.after(()=>browser.close());
  const page=await browser.newPage({viewport:{width:1440,height:1000}});
  page.setDefaultTimeout(5000);
  const errors=[],queries=[];
  page.on('pageerror',error=>errors.push(error.message));
  const now=Date.parse('2026-12-20T12:00:00Z');
  await page.clock.install({time:now});
  const state={version:'v1',titles:['First']};
  const html=await page.evaluate(source=>{
    const doc=new DOMParser().parseFromString(source,'text/html');
    doc.querySelectorAll('script').forEach(el=>el.remove());
    doc.documentElement.dataset.cwTheme='flat-dark';
    doc.documentElement.dataset.tab='main';
    const host=doc.createElement('main');
    host.id='layout';
    host.append(doc.querySelector('#dashboard-widgets-card'));
    doc.body.replaceChildren(host);
    return '<!doctype html>'+doc.documentElement.outerHTML;
  },mainHTML);
  await page.route('http://widgets.test/**',async route=>{
    const url=new URL(route.request().url());
    if(url.pathname.startsWith('/assets/')) {
      try{return route.fulfill({body:await readFile(new URL('..'+url.pathname,import.meta.url)),contentType:url.pathname.endsWith('.css')?'text/css':'text/javascript'});}
      catch{return route.fulfill({status:404,body:''});}
    }
    if(url.pathname.startsWith('/api/')) {
      queries.push({path:url.pathname,params:Object.fromEntries(url.searchParams)});
      let json={ok:true};
      if(url.pathname==='/api/config') json={ui:{show_watchlist_preview:false,recent_history_display:'count:4'},pairs:[]};
      if(url.pathname==='/api/dashboard/widgets') {
        if(url.searchParams.get('known_version')===state.version) json={ok:true,not_modified:true,version:state.version};
        else {
          const items=state.titles.map((title,i)=>({title,tmdb:String(i+1),type:'movie',year:2026,sort_epoch:Math.floor(now/1000)-86400-i,sources:[{provider:'CROSSWATCH',instance:'default'}]}));
          json={ok:true,version:state.version,...Object.fromEntries(['recent_history','latest_ratings','recent_scrobble'].map(key=>[key,{items,total:items.length}]))};
        }
      }
      return route.fulfill({json});
    }
    return route.fulfill({contentType:'text/html',body:html});
  });
  await page.goto('http://widgets.test/');
  await page.evaluate(()=>{window.CW={AuthState:{read:()=>({isAdmin:true,preferences:{}})},OverviewProfile:{id:''}};});
  await page.addScriptTag({url:'/assets/helpers/provider-meta.js'});
  await page.addScriptTag({url:'/assets/js/dashboard-widgets.js'});
  const first=page.locator('#recent-history-list .cw-history-copy').first();
  await first.waitFor();
  const widgetCalls=()=>queries.filter(q=>q.path==='/api/dashboard/widgets');
  const before=await first.locator('span').first().textContent();
  const calls=widgetCalls().length;
  await page.evaluate(()=>document.dispatchEvent(new Event('visibilitychange')));
  await page.waitForTimeout(200);
  assert.equal(widgetCalls().length,calls);
  await page.clock.fastForward(86400000);
  await page.evaluate(()=>document.dispatchEvent(new Event('visibilitychange')));
  for(let i=0;i<50&&widgetCalls().length===calls;i++) await page.waitForTimeout(100);
  assert.equal(widgetCalls().at(-1).params.known_version,'v1');
  await page.waitForFunction(text=>document.querySelector('#recent-history-list .cw-history-copy span')?.textContent!==text,before);
  assert.equal(await first.locator('strong').textContent(),'First');
  state.version='v2';
  state.titles=['Second','First'];
  await page.clock.fastForward(61000);
  await page.evaluate(()=>window.dispatchEvent(new PageTransitionEvent('pageshow',{persisted:true})));
  await page.waitForFunction(()=>document.querySelector('#recent-history-list .cw-history-copy strong')?.textContent==='Second');
  assert.deepEqual(errors,[]);
});
