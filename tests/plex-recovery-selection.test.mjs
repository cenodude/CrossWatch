/* tests/plex-recovery-selection.test.mjs */
/* CrossWatch - Plex recovery selection tests */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import test from "node:test";
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

const source=readFileSync(new URL("../assets/js/import-export/plex-recovery.js",import.meta.url),"utf8").replace(/^import .*$/m,"");
const renderChips=()=>{},pickChip=()=>{};

function matchFixture() {
  const nodes=new Map(),handlers=new Map(),calls=[];
  const $=id=>{
    if(!nodes.has(id))nodes.set(id,{value:"",innerHTML:"",textContent:"",disabled:false,open:false,
      showModal(){this.open=true;},close(){this.open=false;}});
    return nodes.get(id);
  };
  const elements=Object.fromEntries(["title","tmdb","tvdb","imdb","season","episode","media_type","catalog"].map(key=>{
    const label={hidden:false},node={value:"",required:false,closest:()=>label,dispatchEvent(){}};
    return [key,node];
  }));
  $("#pr-match form").elements=elements;
  const sandbox=vm.createContext({$,URLSearchParams,Event,editing:null,matchSequence:0,matchDialogSequence:0,matchQuery:"",matchResults:[],
    job:{id:"scan",revision:0},data:{revision:0},lifetime:{signal:{aborted:false}},matchRevision:null,all:true,chosen:new Set(["0"]),excluded:new Set(),offset:0,
    option:(value,label)=>`${value}:${label}`,esc:String,page:async()=>{},
    FormData:class {constructor(form){this.form=form;}*[Symbol.iterator](){for(const [key,node] of Object.entries(this.form.elements))yield [key,node.value];}},
    on(node,event,fn){if(!handlers.has(node))handlers.set(node,{});handlers.get(node)[event]=fn;},
    async request(path,body){calls.push({path,body});if(path.includes("match-groups"))return {catalogs:[{id:"tmdb",label:"TMDb"}]};
      if(path.includes("match-search"))return {results:[{title:"Miss Hokusai",type:"movie",year:2015,ids:{tmdb:"123"}}]};return {id:"scan",revision:1};}});
  vm.runInContext(source.slice(source.indexOf("  function matchTypeChanged("),source.indexOf('  on(host,"click"')),sandbox);
  return {sandbox,$,elements,calls,fire:(node,event,data={})=>handlers.get(node)[event](data)};
}

test("individual recovery matching selects movie IDs and submits conversion without importing",async()=>{
  const f=matchFixture(),{sandbox:s,$,elements:e,calls}=f;
  await s.edit({id:"0",media_type:"episode",original_title:"Sarusuberi: Miss Hokusai",season:1,episode:1,show_ids:{tmdb:"old"}});
  assert.equal(e.season.required,true);
  e.catalog.value="tmdb";e.media_type.value="movie";
  f.fire(e.media_type,"change");
  assert.equal(e.tmdb.value,"");
  assert.equal(e.season.closest().hidden,true);
  assert.equal(e.season.required,false);
  await f.fire($("#pr-match-search"),"click");
  const query=new URLSearchParams(calls[1].path.split("?")[1]);
  assert.equal(query.get("media_type"),"movie");assert.equal(query.get("row_id"),"0");
  f.fire($("#pr-match-results"),"click",{target:{closest:()=>({dataset:{matchResult:"0"}})}});
  assert.equal(e.tmdb.value,"123");assert.equal(e.title.value,"Miss Hokusai");
  await f.fire($("#pr-match form"),"submit",{submitter:{value:"save"},currentTarget:$("#pr-match form"),preventDefault(){}});
  assert.equal(calls[2].path,"/scan/match");
  assert.equal(calls[2].body.media_type,"movie");
  assert.equal(calls[2].body.match_query,"Sarusuberi: Miss Hokusai");
  assert.equal(calls[2].body.season,null);assert.equal(calls[2].body.episode,null);
  assert.equal(s.job.revision,1);assert.equal(s.chosen.size,0);
  assert(!calls.some(call=>call.path.includes("commit")));
});

test("an open match form keeps the revision of the displayed item",async()=>{
  const f=matchFixture();
  await f.sandbox.edit({id:"0",media_type:"movie",original_title:"Original",ids:{tmdb:"42"}});
  f.sandbox.job.revision=1;
  await f.fire(f.$("#pr-match form"),"submit",{submitter:{value:"save"},currentTarget:f.$("#pr-match form"),preventDefault(){}});
  assert.equal(f.calls.at(-1).path,"/scan/match");
  assert.equal(f.calls.at(-1).body.revision,0);
});

for(const fail of [false,true]) {
  test(`a late match ${fail ? "failure" : "success"} leaves a newer dialog intact`,async()=>{
    const f=matchFixture();
    await f.sandbox.edit({id:"0",media_type:"movie",original_title:"First",ids:{tmdb:"42"}});
    const request=f.sandbox.request;
    let finish;
    f.sandbox.request=(path,body)=>path.endsWith("/match") ? new Promise((resolve,reject)=>{finish=fail ? reject : resolve;}) : request(path,body);
    const pending=f.fire(f.$("#pr-match form"),"submit",{submitter:{value:"save"},currentTarget:f.$("#pr-match form"),preventDefault(){}});
    f.fire(f.$("#pr-match"),"close");
    await f.sandbox.edit({id:"1",media_type:"movie",original_title:"Second",ids:{tmdb:"99"}});
    f.$("#pr-match-error").textContent="Second dialog";
    finish(fail ? new Error("Old request failed") : {id:"scan",revision:1});
    await pending;
    assert.equal(f.$("#pr-match").open,true);
    assert.equal(f.elements.title.value,"Second");
    assert.equal(f.$("#pr-match-error").textContent,"Second dialog");
  });
}

test("a late match response cannot replace a newer recovery",async()=>{
  const f=matchFixture();
  await f.sandbox.edit({id:"0",media_type:"movie",original_title:"First",ids:{tmdb:"42"}});
  let finish;
  f.sandbox.request=()=>new Promise(resolve=>{finish=resolve;});
  const pending=f.fire(f.$("#pr-match form"),"submit",{submitter:{value:"save"},currentTarget:f.$("#pr-match form"),preventDefault(){}});
  f.sandbox.job={id:"new-scan",revision:7};
  finish({id:"scan",revision:1});
  await pending;
  assert.equal(f.sandbox.job.id,"new-scan");
  assert.equal(f.sandbox.job.revision,7);
});

for(const fail of [false,true]) {
  test(`changing match type during a save ${fail ? "failure" : "success"} keeps the form usable`,async()=>{
    const f=matchFixture();
    await f.sandbox.edit({id:"0",media_type:"movie",original_title:"First",ids:{tmdb:"42"}});
    let finish;
    f.sandbox.request=()=>new Promise((resolve,reject)=>{finish=fail ? reject : resolve;});
    const pending=f.fire(f.$("#pr-match form"),"submit",{submitter:{value:"save"},currentTarget:f.$("#pr-match form"),preventDefault(){}});
    f.elements.media_type.value="episode";
    f.fire(f.elements.media_type,"change");
    finish(fail ? new Error("Save failed") : {id:"scan",revision:1});
    await pending;
    assert.equal(f.$("#pr-match-save").disabled,false);
    assert.equal(f.$("#pr-match").open,true);
    assert.equal(f.elements.media_type.value,"episode");
    assert.equal(f.sandbox.matchRevision,fail ? 0 : 1);
  });
}

test("reopening the same row isolates pending saves",async()=>{
  const f=matchFixture(),row={id:"0",media_type:"movie",original_title:"First",ids:{tmdb:"42"}};
  await f.sandbox.edit(row);
  const request=f.sandbox.request,finish=[];
  f.sandbox.request=(path,body)=>path.endsWith("/match") ? new Promise((resolve,reject)=>{finish.push(reject);}) : request(path,body);
  const submit=()=>f.fire(f.$("#pr-match form"),"submit",{submitter:{value:"save"},currentTarget:f.$("#pr-match form"),preventDefault(){}});
  const first=submit();
  f.fire(f.$("#pr-match"),"close");
  await f.sandbox.edit(row);
  const second=submit();
  finish[0](new Error("First save failed"));await first;
  assert.equal(f.$("#pr-match-save").disabled,true);
  assert.equal(f.$("#pr-match-error").textContent,"");
  finish[1](new Error("Second save failed"));await second;
  assert.equal(f.$("#pr-match-save").disabled,false);
  assert.equal(f.$("#pr-match-error").textContent,"Second save failed");
});

test("reopening the same row discards the old catalog response",async()=>{
  const f=matchFixture(),row={id:"0",media_type:"movie",original_title:"First",ids:{tmdb:"42"}},finish=[];
  f.sandbox.request=()=>new Promise(resolve=>{finish.push(resolve);});
  const first=f.sandbox.edit(row);
  f.fire(f.$("#pr-match"),"close");
  const second=f.sandbox.edit(row);
  finish[1]({catalogs:[{id:"new",label:"New catalog"}]});await second;
  finish[0]({catalogs:[]});await first;
  assert.equal(f.elements.catalog.innerHTML,"new:New catalog");
  assert.equal(f.$("#pr-match-search").disabled,false);
  assert.equal(f.$("#pr-match-error").textContent,"");
});

test("changing type or closing the dialog discards in-flight recovery search results",async()=>{
  const f=matchFixture(),{sandbox:s,$,elements:e}=f;
  await s.edit({id:"0",media_type:"episode",original_title:"Series",season:1,episode:1});
  e.catalog.value="tmdb";
  let finish;
  s.request=()=>new Promise(resolve=>{finish=resolve;});
  const pending=f.fire($("#pr-match-search"),"click");
  e.media_type.value="movie";f.fire(e.media_type,"change");
  finish({results:[{title:"Old show",type:"show",ids:{tmdb:"99"}}]});await pending;
  assert.equal($("#pr-match-results").innerHTML,"");assert.equal(s.matchQuery,"");
  assert.equal($("#pr-match-search").disabled,false);
  const closing=f.fire($("#pr-match-search"),"click");
  f.fire($("#pr-match"),"close");
  finish({results:[{title:"Old movie",type:"movie",ids:{tmdb:"99"}}]});await closing;
  assert.equal($("#pr-match-results").innerHTML,"");assert.equal(s.matchQuery,"");
});

function fixture() {
  const nodes=new Map(),handlers={};
  const $=selector=>{
    if(!nodes.has(selector)) nodes.set(selector,{innerHTML:"",textContent:""});
    return nodes.get(selector);
  };
  const sandbox=vm.createContext({$,renderChips,pickChip,host:{},all:false,chosen:new Set(),excluded:new Set(),busy:false,reading:false,loading:false,
    rows:[{id:"0",title:"Known",status:"ready"},{id:"1",title:"Guess",status:"needs_review"},{id:"2",title:"Invalid",status:"invalid"}],
    data:{summary:{total:3,ready:1,by_status:{needs_review:1}},filtered_total:3},offset:0,
    filters:()=>({status:"all"}),controls(){},on(_host,type,handler){handlers[type]=handler;}});
  vm.runInContext(source.slice(0,source.indexOf("export function mountPlexRecovery")),sandbox);
  for (const [start,end] of [["  function count()","  function controls()"],["  function render()","  async function page("],['  on(host,"click"','  on($("#pr-search")']]) {
    vm.runInContext(source.slice(source.indexOf(start),source.indexOf(end)),sandbox);
  }
  const click=id=>handlers.click({target:{closest:()=>({id,disabled:false,dataset:{},closest:()=>null})}});
  const check=(id,checked)=>handlers.change({target:{dataset:{select:id},checked}});
  const row=id=>$("#pr-rows").innerHTML.split("</tr>").find(html=>html.includes(`data-select="${id}"`));
  return {sandbox,click,check,row};
}

test("recovered rewatches stay in one selectable row with watch counts",()=>{
  const {sandbox,row}=fixture();
  sandbox.rows=[{id:"0",title:"Movie",status:"ready",watched_at:"2026-01-03T12:00:00Z",watch_count:3,pending_watch_count:2,existing_watch_count:1}];
  sandbox.render();
  assert.match(row("0"),/3 watches · 2 new · 1 existing/);
  assert.equal((row("0").match(/data-select=/g) || []).length,1);
});

test("folded watch details expose missing dates without expanding the main list",()=>{
  const {sandbox,row}=fixture();
  sandbox.rows=[{id:"0",title:"Movie",status:"ready",watch_count:5,pending_watch_count:3,existing_watch_count:1,missing_date_count:1,
    watch_details:[{watched_at:null,status:"invalid"},{watched_at:"2026-01-01T12:00:00Z",status:"exists"}]}];
  sandbox.render();
  assert.match(row("0"),/5 watches · 3 new · 1 existing · 1 missing date/);
  assert.match(row("0"),/<details><summary>Watch details<\/summary>/);
  assert.match(row("0"),/Skipped: missing date/);
  assert.match(row("0"),/Already in tracker/);
  assert.doesNotMatch(row("0"),/<details open/);
});

for (const provider of ["tautulli","tracearr"]) {
  test(`${provider} recovery cannot start without a selected user`,()=>{
    const nodes=new Map();
    const $=key=>{if(!nodes.has(key))nodes.set(key,{value:"default"});return nodes.get(key);};
    $("#pr-kind").value=provider;
    const options={targets:[{id:"default",connected:true}],[provider]:[{id:"default",user:""}]};
    const sandbox=vm.createContext({$,options,window:{},host:{querySelectorAll:()=>[]},busy:false,reading:false,loading:false,
      job:null,otherRecovery:false,NEW_TRACKER:"new",upload:null,receipt:null,data:null,rows:[],offset:0,count:()=>0,number:String});
    vm.runInContext(source.slice(source.indexOf("  function controls()"),source.indexOf("  function render()")),sandbox);
    sandbox.controls();
    assert.equal($("#pr-start").disabled,true);
    options[provider][0].user="7";
    sandbox.controls();
    assert.equal($("#pr-start").disabled,false);
  });
}

test("Select all skips title guesses; checking a guess adds only that explicit selection",async()=>{
  const {sandbox,click,check,row}=fixture();
  await click("pr-all");
  assert.equal(sandbox.count(),1);
  assert.match(row("0"),/ checked /);
  assert.doesNotMatch(row("1"),/ checked | disabled/);
  assert.match(row("1"),/Confirm title match and select Guess/);
  check("1",true);
  assert.equal(sandbox.count(),2);
  assert.deepEqual([...sandbox.chosen],["1"]);
  assert.match(row("1"),/ checked /);
  check("0",false);
  assert.equal(sandbox.count(),1);
  check("1",false);
  assert.equal(sandbox.count(),0);
  check("2",true);
  assert.equal(sandbox.count(),0);
});

test("bulk recovery sends the chosen media type and search evidence to the recovery API",async()=>{
  const calls=[], context={revision:4,rows:[{id:"group",item:{type:"show",title:"Miss Hokusai"}}],total:1};
  const sandbox=vm.createContext({busy:false,controls(){},message(){},filters:()=>({q:""}),
    job:{id:"scan",revision:4},window:{},document:{querySelector:()=>true},
    lifetime:{signal:{aborted:false}},URLSearchParams,matchingWorkspace:null,
    request:async(path,body)=>{calls.push({path,body});return context;},
    mappingModule:{openMappingWorkspace(options){sandbox.workspace=options;return {};}}});
  const code=source.slice(source.indexOf("  async function bulkMatch()"),source.indexOf("  function matchTypeChanged("))
    .replace(/await import\(`[^`]+`\)/,"mappingModule");
  vm.runInContext(code,sandbox);
  await sandbox.bulkMatch();
  assert.equal(sandbox.workspace.recovery,true);
  await sandbox.workspace.mappingApi.search({id:"group",item:{type:"movie"}},"Miss Hokusai","tmdb",{language:"ja-JP"});
  const query=new URLSearchParams(calls.at(-1).path.split("?")[1]);
  assert.equal(query.get("media_type"),"movie");
  assert.equal(query.get("group_id"),"group");
  assert.equal(query.get("language"),"ja-JP");
  await sandbox.workspace.mappingApi.save([{row_id:"group",item:{type:"movie",title:"Miss Hokusai",ids:{tmdb:267970}},
    matchSearch:{catalog:"tmdb",match_query:"Miss Hokusai",language:"ja-JP"}}]);
  assert.equal(calls.at(-1).path,"/scan/match-groups");
  assert.deepEqual(JSON.parse(JSON.stringify(calls.at(-1).body)),{revision:4,edits:[{group_id:"group",title:"Miss Hokusai",
    ids:{tmdb:"267970"},media_type:"movie",catalog:"tmdb",match_query:"Miss Hokusai",language:"ja-JP"}]});
  assert.equal(calls.some(call=>call.path.endsWith("/commit")),false);
  sandbox.job={id:"new",revision:9};sandbox.busy=true;
  await sandbox.workspace.onSaved({id:"scan",revision:5,matched_events:1});
  sandbox.workspace.onClose();
  assert.equal(sandbox.job.id,"new");
  assert.equal(sandbox.busy,true);
});

test("a delayed bulk matching context cannot open on a newer recovery",async()=>{
  let finish;
  const sandbox=vm.createContext({busy:false,controls(){},message(){},filters:()=>({q:""}),
    job:{id:"scan",revision:4},window:{},document:{querySelector:()=>true},
    lifetime:{signal:{aborted:false}},URLSearchParams,matchingWorkspace:null,
    request:()=>new Promise(resolve=>{finish=resolve;}),
    mappingModule:{openMappingWorkspace(){assert.fail("Old matching context must not open");}}});
  const code=source.slice(source.indexOf("  async function bulkMatch()"),source.indexOf("  function matchTypeChanged("))
    .replace(/await import\(`[^`]+`\)/,"mappingModule");
  vm.runInContext(code,sandbox);
  const pending=sandbox.bulkMatch();
  sandbox.job={id:"new",revision:9};
  finish({revision:4,rows:[{id:"old"}],total:1});
  await pending;
  assert.equal(sandbox.matchingWorkspace,null);
  assert.equal(sandbox.busy,true);
});

test("bulk selection resets individual guesses and review-only bulk selection stays empty",async()=>{
  const {sandbox,click,check}=fixture();
  check("1",true);
  assert.equal(sandbox.count(),1);
  await click("pr-all");
  assert.equal(sandbox.chosen.size,0);
  sandbox.filters=()=>({status:"needs_review"});
  await click("pr-all");
  assert.equal(sandbox.count(),0);
  check("1",true);
  assert.equal(sandbox.count(),1);
  await click("pr-none");
  assert.equal(sandbox.count(),0);
});

test("import uses its returned receipt and revision without another receipt request",async()=>{
  const calls=[];
  const sandbox=vm.createContext({busy:false,job:{id:"scan",revision:4,target_instance:"tracker"},
    data:{revision:3},receipt:null,all:false,chosen:new Set(["0"]),excluded:new Set(),lifetime:{signal:{aborted:false}},
    number:String,CustomEvent:function(){},window:{dispatchEvent(){}},filters:()=>({status:"all",q:""}),
    controls(){},message(){},async page(){calls.push("page");},
    async request(path,body){
      calls.push(path);
      assert.equal(body.revision,3);
      if(path.endsWith("/receipt"))throw new Error("Tracker temporarily unavailable");
      return {ok:true,applied:2,revision:5,imported_keys:["tmdb:1@1700000000","tmdb:1@1700100000"]};
    }});
  vm.runInContext(source.slice(source.indexOf("  async function commit()"),source.indexOf("  async function acceptTitleMatches()")),sandbox);
  await sandbox.commit();
  assert.deepEqual(calls,["/scan/commit","page"]);
  assert.equal(sandbox.job.revision,5);
  assert.deepEqual(JSON.parse(JSON.stringify(sandbox.receipt)),{provider:"CROSSWATCH",instance:"tracker",feature:"history",
    keys:["tmdb:1@1700000000","tmdb:1@1700100000"]});
  assert.equal(sandbox.chosen.size,0);
  assert.equal(sandbox.busy,false);
});

for(const action of ["commit","acceptTitleMatches"]) {
  for(const fail of [false,true]) {
    test(`a late ${action} ${fail ? "failure" : "success"} cannot change a newer recovery`,async()=>{
      let finish;
      const sandbox=vm.createContext({busy:false,job:{id:"old",revision:0,target_instance:"tracker"},
        data:{revision:0,summary:{by_status:{needs_review:1}}},receipt:null,
        all:false,chosen:new Set(["0"]),excluded:new Set(),lifetime:{signal:{aborted:false}},
        number:String,CustomEvent:function(){},window:{dispatchEvent(){},confirm:()=>true},
        controls(){},message(){},filters:()=>({status:"all",q:""}),
        request:()=>new Promise((resolve,reject)=>{finish=fail ? reject : resolve;}),
        page(){assert.fail("Old responses must not refresh a new recovery");},
        poll(){assert.fail("Old failures must not poll a new recovery");}});
      vm.runInContext(source.slice(source.indexOf("  async function commit()"),source.indexOf("  async function bulkMatch()")),sandbox);
      const pending=sandbox[action]();
      await new Promise(setImmediate);
      sandbox.job={id:"new",revision:9};
      sandbox.busy=true;
      finish(fail ? Object.assign(new Error("Old failure"),{status:503}) : {id:"old",ok:true,applied:1,revision:1,imported_keys:["old"],accepted:1});
      await pending;
      assert.equal(sandbox.job.id,"new");
      assert.equal(sandbox.job.revision,9);
      assert.equal(sandbox.receipt,null);
      assert.equal(sandbox.busy,true);
    });
  }
}

test("an uncertain import result refreshes server state without repeating the import",async()=>{
  const calls=[],messages=[];
  const sandbox=vm.createContext({busy:false,job:{id:"scan",revision:4,target_instance:"tracker"},
    data:{revision:4},all:false,chosen:new Set(["0"]),excluded:new Set(),lifetime:{signal:{aborted:false}},
    controls(){},filters:()=>({status:"all",q:""}),message:text=>messages.push(text),
    async request(path){calls.push(path);throw Object.assign(new Error("Connection lost"),{status:503});},
    async poll(){calls.push("refresh");sandbox.job.revision=5;}});
  vm.runInContext(source.slice(source.indexOf("  async function commit()"),source.indexOf("  async function acceptTitleMatches()")),sandbox);
  await sandbox.commit();
  assert.deepEqual(calls,["/scan/commit","refresh"]);
  assert.equal(sandbox.job.revision,5);
  assert.equal(sandbox.busy,false);
  assert.match(messages.at(-1),/Connection lost/);
});

test("accepting title matches confirms the filtered batch without importing or selecting it",async()=>{
  const nodes=new Map(),calls=[];
  const $=id=>{if(!nodes.has(id))nodes.set(id,{value:"needs_review",dispatchEvent(){}});return nodes.get(id);};
  const sandbox=vm.createContext({$,Event,CustomEvent,number:String,busy:false,all:true,chosen:new Set(["old"]),excluded:new Set(["skip"]),
    job:{id:"scan",revision:5},data:{revision:4,summary:{by_status:{needs_review:125}}},lifetime:{signal:{aborted:false}},
    window:{confirm(text){calls.push(["confirm",text]);return true;},dispatchEvent(){}},controls(){},
    filters:()=>({q:"Antlers",status:$("#pr-result").value}),
    async request(path,body){calls.push([path,body]);return {revision:5,accepted:125};},
    async page(){calls.push(["page"]);},message(text){calls.push(["message",text]);}});
  vm.runInContext(source.slice(source.indexOf("  async function acceptTitleMatches()"),source.indexOf("  async function bulkMatch()")),sandbox);
  await sandbox.acceptTitleMatches();
  assert.match(calls[0][1],/125.*across all pages/);
  assert.equal(calls[1][0],"/scan/accept-title-matches");
  assert.equal(calls[1][1].q,"Antlers");
  assert.equal(calls[1][1].revision,4);
  assert.equal($("#pr-result").value,"ready");
  assert.equal(sandbox.job.revision,5);
  assert.equal(sandbox.all,false);
  assert.equal(sandbox.chosen.size,0);
  assert.equal(sandbox.excluded.size,0);
  assert.equal(sandbox.busy,false);
  assert(!calls.some(([path])=>path.includes("commit")));
  calls.length=0;
  sandbox.window.confirm=()=>false;
  await sandbox.acceptTitleMatches();
  assert.equal(calls.length,0);
});

test("live activity shows candidate counts and escapes recent titles",()=>{
  const nodes=new Map();
  const $=id=>{if(!nodes.has(id))nodes.set(id,{});return nodes.get(id);};
  const job={activity:{checked:40,found:5,skipped:35,current_item:"Series <Special>",current_action:"Looking up identity"},
    recent:[{title:"Old movie",result:"Skipped: still in Plex"},{title:"<img src=x onerror=alert(1)>",result:"Found: needs a match"}]};
  const sandbox=vm.createContext({$,job});
  vm.runInContext(source.slice(0,source.indexOf("export function mountPlexRecovery")),sandbox);
  vm.runInContext(source.slice(source.indexOf("  function renderActivity()"),source.indexOf("  async function start()")),sandbox);
  sandbox.renderActivity();
  assert.equal($("#pr-activity").hidden,false);
  assert.match($("#pr-live-counts").textContent,/40 checked.*5 found for review.*35 skipped/);
  assert.equal($("#pr-current").textContent,"Looking up identity: Series <Special>");
  const html=$("#pr-recent").innerHTML;
  assert(!html.includes("<img"));
  assert(html.indexOf("&lt;img")<html.indexOf("Old movie"));
  job.stage="title_matching";
  job.activity.current_action="Last checked";
  sandbox.renderActivity();
  assert.match($("#pr-live-counts").textContent,/40 database rows checked.*5 found for review.*35 skipped/);
  assert.equal($("#pr-current").textContent,"Last checked: Series <Special>");
  job.activity={};job.recent=[];
  sandbox.renderActivity();
  assert.equal($("#pr-activity").hidden,true);
  assert.equal($("#pr-recent-wrap").hidden,true);
});


function searchFixture() {
  const nodes=new Map(),handlers={},pending=[],timers=new Map();
  let active=null, timerId=0;
  const $=id=>{
    if(!nodes.has(id)) {
      const node={id:id.slice(1),value:"",dataset:{},closest:selector=>selector === ".ie-filters" && ["#pr-search","#pr-result"].includes(id),
        focus(){active=this;},selectionStart:3};
      let disabled=false;
      Object.defineProperty(node,"disabled",{get:()=>disabled,set(value){disabled=value;if(value && active===node)active=null;}});
      nodes.set(id,node);
    }
    return nodes.get(id);
  };
  $("#pr-source").value=$("#pr-target").value="default";
  $("#pr-result").value="all";
  const sandbox=vm.createContext({$,renderChips,window:{},host:{querySelectorAll:()=>[...nodes.values()]},URLSearchParams,NEW_TRACKER:"new",
    busy:false,reading:false,loading:false,otherRecovery:false,all:false,chosen:new Set(["0"]),excluded:new Set(),
    job:{id:"scan"},data:{summary:{ready:1},filtered_total:1},rows:[],offset:0,sequence:0,searchTimer:null,
    options:{targets:[{id:"default",connected:true}]},receipt:null,lifetime:{signal:{aborted:false}},
    setTimeout(fn){timers.set(++timerId,fn);return timerId;},clearTimeout(id){timers.delete(id);},
    request(path){return new Promise((resolve,reject)=>pending.push({path,resolve,reject}));},
    message(text){sandbox.error=text;},render(){sandbox.controls();},on(_el,type,fn){handlers[type]=fn;}});
  vm.runInContext(source.slice(0,source.indexOf("export function mountPlexRecovery")),sandbox);
  for(const [start,end] of [["  function filters()","  function render()"],["  async function page(","  async function poll()"],['  on($("#pr-search"),"input"','  $("#pr-result").innerHTML']]) {
    vm.runInContext(source.slice(source.indexOf(start),source.indexOf(end)),sandbox);
  }
  return {sandbox,$,pending,get active(){return active;},
    input(value){$("#pr-search").value=value;handlers.input();},
    flush(){const tasks=[...timers.values()];timers.clear();return Promise.all(tasks.map(fn=>fn()));}};
}

for(const changed of [false,true]) {
  test(`refreshing a ${changed ? "changed" : "unchanged"} review ${changed ? "clears" : "keeps"} previous approvals`,async()=>{
    const f=searchFixture();
    f.sandbox.job.revision=1;
    f.sandbox.data.revision=1;
    f.sandbox.all=true;
    f.sandbox.excluded.add("excluded");
    const pending=f.sandbox.page();
    f.pending[0].resolve({revision:changed ? 2 : 1,rows:[],summary:{ready:1},filtered_total:1});
    await pending;
    assert.equal(f.sandbox.all,!changed);
    assert.equal(f.sandbox.chosen.size,changed ? 0 : 1);
    assert.equal(f.sandbox.excluded.size,changed ? 0 : 1);
  });
}

test("search keeps focus during debounce and requests, and blocks stale selections",async()=>{
  const f=searchFixture(), search=f.$("#pr-search");
  search.focus();
  f.input("Bet");
  assert.equal(f.active,search);
  assert.equal(search.disabled,false);
  assert.equal(f.$("#pr-import").disabled,true);
  assert.equal(f.sandbox.chosen.size,0);
  const first=f.flush();
  assert.equal(f.active,search);
  assert.equal(search.selectionStart,3);
  f.pending[0].resolve({rows:[{id:"first"}],summary:{ready:1}});
  await first;
  assert.equal(f.active,search);
  f.input("Better");
  const second=f.flush();
  assert.equal(f.active,search);
  f.pending[1].resolve({rows:[{id:"second"}],summary:{ready:1}});
  await second;
  assert.equal(f.active,search);
  assert.equal(f.sandbox.rows[0].id,"second");
});

test("typing invalidates older results before debounce and ignores out-of-order failures",async()=>{
  const f=searchFixture();
  f.input("B");const first=f.flush();
  f.input("Be");
  f.pending[0].resolve({rows:[{id:"stale"}]});await first;
  assert.equal(f.sandbox.rows.length,0);
  assert.equal(f.sandbox.loading,true);
  const second=f.flush();
  f.input("Better");const third=f.flush();
  f.pending[2].resolve({rows:[{id:"latest"}],summary:{}});await third;
  f.pending[1].reject(new Error("old failure"));await second;
  assert.equal(f.sandbox.rows[0].id,"latest");
  assert.equal(f.sandbox.error,undefined);
  assert.equal(f.sandbox.loading,false);
});

test("failed current search clears stale rows and leaves search focused for retry",async()=>{
  const f=searchFixture(), search=f.$("#pr-search");
  search.focus();f.input("Better");const done=f.flush();
  f.pending[0].reject(new Error("Search failed"));await done;
  assert.equal(f.sandbox.rows.length,0);
  assert.equal(f.$("#pr-import").disabled,true);
  assert.equal(f.active,search);
  assert.equal(f.sandbox.error,"Search failed");
});


test("returning restores the server recovery without starting or discarding it",async()=>{
  const nodes=new Map(),calls=[];
  const $=id=>{if(!nodes.has(id))nodes.set(id,{value:""});return nodes.get(id);};
  const sandbox=vm.createContext({$,job:null,otherRecovery:false,stoppingRecovery:false,controls(){},
    request:async path=>{calls.push(path);return {job:{id:"existing",source_instance:"plex2",target_instance:"tracker2"},busy:true};},
    updateScope(){},poll:async()=>{calls.push("poll");},message(){}});
  vm.runInContext(source.slice(source.indexOf("  async function resume()"),source.indexOf("  async function closeRecovery()")),sandbox);
  await sandbox.resume();
  assert.equal(sandbox.job.id,"existing");
  assert.equal($("#pr-source").value,"plex2");
  assert.equal($("#pr-target").value,"tracker2");
  assert.deepEqual(calls,["/active","poll"]);
  sandbox.job=null;
  sandbox.request=async()=>({job:null,busy:true});
  await sandbox.resume();
  assert.equal(sandbox.otherRecovery,true);
  assert.equal(sandbox.job,null);
});

test("an inaccessible owned recovery can be closed without loading its private rows",async()=>{
  const nodes=new Map(),calls=[];
  const $=id=>{if(!nodes.has(id))nodes.set(id,{});return nodes.get(id);};
  const sandbox=vm.createContext({$,job:null,otherRecovery:false,stoppingRecovery:false,reading:true,data:{rows:["private"]},rows:["private"],receipt:{keys:["private"]},
    all:true,chosen:new Set(["private"]),excluded:new Set(),
    controls(){},render(){calls.push("render");},message(text){calls.push(text);},
    request:async()=>({job:{id:"existing",status:"error",unavailable:true,message:"Close this recovery."},busy:true}),
    poll(){assert.fail("Unavailable history must not be polled");},updateScope(){}});
  vm.runInContext(source.slice(source.indexOf("  async function resume()"),source.indexOf("  async function closeRecovery()")),sandbox);
  await sandbox.resume();
  assert.equal(sandbox.job.id,"existing");
  assert.equal(sandbox.reading,false);
  assert.equal(sandbox.data,null);
  assert.equal(sandbox.rows.length,0);
  assert.equal(sandbox.receipt,null);
  assert.ok(calls.includes("Close this recovery."));
});

test("opening a shortcut preserves the active recovery and its source",()=>{
  const sandbox=vm.createContext({window:{CW:{pendingPlexRecovery:{source_instance:"another"}}},
    job:{id:"existing"},options:{},busy:false,reading:true,loading:false,
    $(){assert.fail("An active recovery must not change source");}});
  vm.runInContext(source.slice(source.indexOf("  function openRequestedSource()"),source.indexOf("  function updateScope()")),sandbox);
  sandbox.openRequestedSource();
  assert.equal(sandbox.job.id,"existing");
  assert.equal(sandbox.window.CW.pendingPlexRecovery,null);
});

test("recovery notifications open a resumable route",()=>{
  const sandbox=vm.createContext({window:{}});
  const core=readFileSync(new URL("../assets/helpers/core.js",import.meta.url),"utf8");
  vm.runInContext(core.slice(core.indexOf("  function routeHash("),core.indexOf("  function ",core.indexOf("  function routeHash(")+10)),sandbox);
  sandbox.window.location={hash:"#import_export?recovery=1"};
  assert.equal(sandbox.routeHash("import_export"),"#import_export?recovery=1");
});


function pollingFixture() {
  const nodes=new Map(),paths=[],pages=[];
  const $=id=>{
    if(!nodes.has(id))nodes.set(id,{style:{},setAttribute(){},removeAttribute(){},querySelector(){return {style:{}};}});
    return nodes.get(id);
  };
  const current={id:"scan",import_id:"scan",status:"review",revision:1,auto_match:{id:"auto",status:"running",done:1,total:300}};
  const sandbox=vm.createContext({$,job:{...current},data:{...current},offset:100,receipt:{keys:[]},
    all:false,chosen:new Set(),excluded:new Set(),
    pollSequence:0,timer:null,reading:false,lifetime:{signal:{aborted:false}},
    window:{dispatchEvent(){}},CustomEvent:function(){},clearTimeout(){},setTimeout:()=>1,
    number:String,controls(){},renderActivity(){},message(){},render(){},
    request:async path=>{paths.push(path);return path.endsWith("/receipt") ? {keys:[]} : {...current};},
    page:async offset=>{pages.push(offset);sandbox.data={...current};}});
  vm.runInContext(source.slice(source.indexOf("  async function poll()"),source.indexOf("  function renderActivity()")),sandbox);
  return {sandbox,current,paths,pages};
}

test("a newer status clears old approvals before the delayed preview arrives",async()=>{
  const f=pollingFixture();
  f.sandbox.all=true;f.sandbox.chosen.add("old");f.sandbox.excluded.add("skip");
  f.current.revision=2;
  let finish, started;
  const ready=new Promise(resolve=>{started=resolve;});
  const request=f.sandbox.request;
  f.sandbox.request=path=>path.endsWith("/receipt") ? new Promise(resolve=>{finish=resolve;started();}) : request(path);
  const pending=f.sandbox.poll();
  await ready;
  assert.equal(f.sandbox.all,false);
  assert.equal(f.sandbox.chosen.size,0);
  assert.equal(f.sandbox.excluded.size,0);
  finish({keys:[]});
  await pending;
});

test("auto progress polling preserves page and fetches rows only when the preview changes",async()=>{
  const f=pollingFixture();
  await f.sandbox.poll();
  f.current.auto_match.done=2;
  await f.sandbox.poll();
  assert.deepEqual(f.paths,["/scan","/scan"]);
  assert.deepEqual(f.pages,[]);
  assert.equal(f.sandbox.offset,100);
  f.current.revision=2;
  await f.sandbox.poll();
  assert.deepEqual(f.pages,[100]);
  assert.equal(f.paths.at(-1),"/scan/receipt");
  await f.sandbox.poll();
  assert.deepEqual(f.pages,[100]);
  f.sandbox.data=null;
  await f.sandbox.poll();
  assert.deepEqual(f.pages,[100,100]);
});

for(const failure of ["status","receipt"]) {
  test(`temporary ${failure} failure keeps review polling recoverable`,async()=>{
    const f=pollingFixture(),timers=[];
    f.sandbox.data=null;
    f.sandbox.setTimeout=(fn,delay)=>{timers.push({fn,delay});return timers.length;};
    const request=f.sandbox.request;
    let fail=true;
    f.sandbox.request=async path=>{
      if(fail && (failure === "status" || path.endsWith("/receipt"))) {
        fail=false;
        throw Object.assign(new Error("Temporarily unavailable"),{status:503});
      }
      return request(path);
    };
    await f.sandbox.poll();
    assert.equal(timers.length,1);
    assert.equal(timers[0].delay,5000);
    await timers[0].fn();
    assert.deepEqual(f.pages,[100]);
  });
}

test("title matching displays its phase, candidate count and accessible progress",async()=>{
  const f=pollingFixture();
  const attributes={};
  const fill={style:{}};
  const bar=f.sandbox.$("#pr-bar");
  bar.setAttribute=(name,value)=>{attributes[name]=value;};
  bar.removeAttribute=name=>{delete attributes[name];};
  bar.querySelector=()=>fill;
  Object.assign(f.current,{status:"reading",stage:"title_matching",message:"Searching Plex for title matches",done:1,total:2});
  await f.sandbox.poll();
  assert.equal(f.sandbox.$("#pr-stage").textContent,"Database scan complete · Searching Plex for title matches");
  assert.equal(f.sandbox.$("#pr-count").textContent,"1 / 2 candidates checked");
  assert.equal(attributes["aria-valuetext"],"1 / 2 candidates checked");
  assert.equal(attributes["aria-valuenow"],"50");
  assert.equal(fill.style.width,"50%");
  Object.assign(f.current,{stage:"matching",message:"Matching removed-item history",done:5,total:9});
  await f.sandbox.poll();
  assert.equal(f.sandbox.$("#pr-count").textContent,"5 / 9");
  assert.equal(f.sandbox.$("#pr-stage").textContent,"Matching removed-item history");
  Object.assign(f.current,{stage:"review",total:0});
  await f.sandbox.poll();
  assert.equal(f.sandbox.$("#pr-count").textContent,"Checking duplicates and existing watch events…");
  assert.equal(attributes["aria-valuenow"],undefined);
});

test("late progress response cannot reopen a closed recovery",async()=>{
  const f=pollingFixture();
  let finish;
  f.sandbox.request=()=>new Promise(resolve=>{finish=resolve;});
  const pending=f.sandbox.poll();
  ++f.sandbox.pollSequence;
  f.sandbox.job=null;
  finish(f.current);
  await pending;
  assert.equal(f.sandbox.job,null);
  assert.deepEqual(f.pages,[]);
});

test("closing recovery waits for its worker without restoring the review",async()=>{
  const states=[{job:null,busy:true,stopping:true},{job:null,busy:false}],messages=[],timers=[];
  const sandbox=vm.createContext({job:null,otherRecovery:false,stoppingRecovery:false,timer:null,
    request:async()=>states.shift(),controls(){},message:text=>messages.push(text),
    clearTimeout(){},setTimeout:fn=>{timers.push(fn);return timers.length;},poll(){assert.fail("Closed jobs must not be polled");}});
  vm.runInContext(source.slice(source.indexOf("  async function resume()"),source.indexOf("  async function closeRecovery()")),sandbox);
  await sandbox.resume();
  assert.equal(sandbox.job,null);
  assert.equal(sandbox.otherRecovery,true);
  assert.match(messages[0],/last provider request/);
  await timers[0]();
  assert.equal(sandbox.job,null);
  assert.equal(sandbox.otherRecovery,false);
  assert.match(messages.at(-1),/start a new scan/);
});

function expiredFixture() {
  const f=searchFixture(),calls=[];
  Object.assign(f.sandbox,{api:"/api/import/plex-recovery",pollSequence:0,timer:null,stoppingRecovery:false,
    editing:{id:"old"},matchingWorkspace:{destroy(){calls.push("destroy");}},CustomEvent:function(){},
    fetch:async(url,options)=>{calls.push({url,options});return {ok:false,status:404,json:async()=>({detail:"Recovery expired or not found. Start another scan."})};}});
  f.sandbox.window.dispatchEvent=()=>{};
  f.$("#pr-match").close=()=>{calls.push("close dialog");};
  vm.runInContext(source.slice(source.indexOf("  async function request("),source.indexOf("  function message(")),f.sandbox);
  vm.runInContext(source.slice(source.indexOf("  function render()"),source.indexOf("  async function page(")),f.sandbox);
  return {...f,calls};
}

test("expired recovery responses release controls and clear stale previews for every session action",async()=>{
  for(const path of ["/scan","/scan/rows?q=old","/scan/match-groups","/scan/match","/scan/commit","/scan/receipt","/scan/auto-match"]) {
    const f=expiredFixture();
    Object.assign(f.sandbox,{busy:true,reading:true,loading:true,all:true,receipt:{keys:["old"]}});
    f.$("#pr-search").value="old";
    await assert.rejects(f.sandbox.request(path),{status:404});
    assert.equal(f.sandbox.job,null,path);
    assert.equal(f.sandbox.data,null);
    assert.equal(f.sandbox.receipt,null);
    assert.equal(f.sandbox.editing,null);
    assert.equal(f.sandbox.matchingWorkspace,null);
    assert.equal(f.sandbox.chosen.size,0);
    assert.equal(f.sandbox.all,false);
    assert.equal(f.$("#pr-start").disabled,false);
    assert.equal(f.$("#pr-source").disabled,false);
    assert.equal(f.$("#pr-target").disabled,false);
    assert.equal(f.$("#pr-close").hidden,true);
    assert.equal(f.$("#pr-review").hidden,true);
    assert.equal(f.$("#pr-progress").hidden,true);
    assert.equal(f.$("#pr-search").value,"");
    assert.match(f.sandbox.error,/Start another scan/);
    assert.ok(f.calls.includes("destroy"));
  }
});

test("an expired results page can start a new scan without remounting",async()=>{
  const f=expiredFixture();
  await f.sandbox.page();
  assert.equal(f.$("#pr-start").disabled,false);
  f.sandbox.fetch=async(url,options)=>{
    f.calls.push({url,options});
    return {ok:true,json:async()=>({id:"new-scan",status:"reading"})};
  };
  f.sandbox.poll=async()=>{};
  vm.runInContext(source.slice(source.indexOf("  async function start()"),source.indexOf("  async function resume()")),f.sandbox);
  await f.sandbox.start();
  assert.equal(f.sandbox.job.id,"new-scan");
  assert.equal(f.sandbox.reading,true);
  assert.equal(f.$("#pr-start").disabled,true);
  assert.equal(f.calls.at(-1).options.method,"POST");
  assert.deepEqual(JSON.parse(f.calls.at(-1).options.body),{source_instance:"default",target_instance:"default"});
});

test("a delayed close response leaves a newer recovery untouched",async()=>{
  let finish;
  const sandbox=vm.createContext({job:{id:"old"},busy:false,timer:null,pollSequence:0,lifetime:{signal:{aborted:false}},
    clearTimeout(){},controls(){},message(){},
    request:()=>new Promise(resolve=>{finish=resolve;}),
    resetRecovery(){assert.fail("The new recovery must remain open");},
    render(){assert.fail("The old close must not render the new recovery");}});
  vm.runInContext(source.slice(source.indexOf("  async function closeRecovery()"),source.indexOf("  async function commit()")),sandbox);
  const pending=sandbox.closeRecovery();
  sandbox.job={id:"new"};
  finish({ok:true});
  await pending;
  assert.equal(sandbox.job.id,"new");
  assert.equal(sandbox.busy,true);
});

test("closing an already expired recovery unlocks the next scan",async()=>{
  const f=expiredFixture();
  vm.runInContext(source.slice(source.indexOf("  async function closeRecovery()"),source.indexOf("  async function commit()")),f.sandbox);
  await f.sandbox.closeRecovery();
  assert.equal(f.sandbox.job,null);
  assert.equal(f.$("#pr-start").disabled,false);
  assert.equal(f.$("#pr-close").hidden,true);
});

test("unrelated errors and expired responses from an older scan preserve the current recovery",async()=>{
  for(const [path,status,detail] of [["/old-scan/rows",404,"Recovery expired or not found. Start another scan."],
    ["/scan/match-search",404,"Unresolved movie or series not found"],["/scan/rows",502,"Provider unavailable"]]) {
    const f=expiredFixture();
    f.sandbox.fetch=async()=>({ok:false,status,json:async()=>({detail})});
    await assert.rejects(f.sandbox.request(path),{status});
    assert.equal(f.sandbox.job.id,"scan");
    assert.equal(f.sandbox.chosen.size,1);
    assert.ok(!f.calls.includes("destroy"));
  }
});

test("Plex database scans send the upload and account, or ask the server for its database",async()=>{
  for (const [db,expected] of [["upload",{source_instance:"default",target_instance:"default",source:"plex_db",upload_id:"u1",db_account:7}],
                               ["server",{source_instance:"default",target_instance:"default",source:"plex_db"}]]) {
    const values={"#pr-kind":"plex_db","#pr-db":db,"#pr-db-account":"7","#pr-source":"default","#pr-target":"default"};
    const bodies=[];
    const sandbox=vm.createContext({$:id=>({value:values[id]}),upload:{upload_id:"u1"},busy:false,reading:false,data:null,rows:[],receipt:null,NEW_TRACKER:"new",
      all:false,chosen:new Set(),excluded:new Set(),CustomEvent:function(){},window:{dispatchEvent(){}},controls(){},message(){},render(){},
      async poll(){},async request(path,body){bodies.push(JSON.stringify(body));return {id:"scan",status:"reading"};}});
    vm.runInContext(source.slice(source.indexOf("  async function start()"),source.indexOf("  async function resume()")),sandbox);
    await sandbox.start();
    assert.deepEqual(JSON.parse(bodies[0]),expected);
    assert.equal(sandbox.upload === null,db === "upload");
  }
});

test("uploading a database lists its accounts, preselects the Plex user and reports unreadable files",async()=>{
  const nodes=new Map();
  const $=id=>{if(!nodes.has(id))nodes.set(id,{value:"",innerHTML:"",textContent:""});return nodes.get(id);};
  $("#pr-source").value="default";
  const messages=[],sent=[];
  const sandbox=vm.createContext({$,api:"/api/import/plex-recovery",esc:String,number:String,FormData:class{append(key){sent.push(key);}},
    options:{lookups:[{id:"default",user:"Owner"}]},upload:null,busy:false,lifetime:{signal:{aborted:false}},
    controls(){},updateScope(){},message:(text,error)=>messages.push([text,!!error]),
    fetch:async(url,init)=>{sent.push(url,init.method);return {ok:true,json:async()=>({upload_id:"u1",filename:"lib.db",
      accounts:[{id:7,name:"friend",plays:9},{id:1,name:"owner",plays:3}]})};}});
  vm.runInContext(source.slice(source.indexOf("  async function uploadDatabase("),source.indexOf("  async function closeRecovery()")),sandbox);
  await sandbox.uploadDatabase({name:"lib.db"});
  assert.equal(sandbox.upload.upload_id,"u1");
  assert.match($("#pr-db-account").innerHTML,/friend · 9 plays.*owner · 3 plays/);
  assert.equal($("#pr-db-account").value,"1");
  assert.deepEqual(sent,["file","/api/import/plex-recovery/database","POST"]);
  assert.match(messages.at(-1)[0],/lib\.db is ready/);
  assert.equal(sandbox.busy,false);
  sandbox.fetch=async()=>({ok:false,json:async()=>({detail:"No Plex library database was found in this file."})});
  await sandbox.uploadDatabase({name:"notes.txt"});
  assert.equal(sandbox.upload,null);
  assert.equal($("#pr-db-account").innerHTML,"");
  assert.deepEqual(messages.at(-1),["No Plex library database was found in this file.",true]);
});
