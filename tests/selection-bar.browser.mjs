/* tests/selection-bar.browser.mjs */
/* CrossWatch - Shared Editor and Tracker selection bar interactions and layout */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import './i18n-browser-setup.mjs';
import assert from "node:assert/strict";
import {readFile, readdir} from "node:fs/promises";
import test from "node:test";
import {chromium, webkit} from "playwright";

async function fixture(t, view, total = 75) {
  const browser = await (process.env.CW_SELECTION_BROWSER === "webkit" ? webkit : chromium).launch({headless:true});
  t.after(() => browser.close());
  const page = await browser.newPage({viewport:{width:1500,height:900}});
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(() => assert.deepEqual(errors, []));
  const rows = Array.from({length:total}, (_, i) => ({key:`tmdb:${i + 1}`,type:"movie",title:`Movie ${String(i + 1).padStart(3,"0")}`,year:2026,ids:{tmdb:String(i + 1)},date:"2026-11-01T20:00:00Z"}));
  const modules = (await readdir(new URL("../assets/js/editor/", import.meta.url))).filter(name => name.endsWith(".js") && !["episode-groups.js","episode-alignment.js","mapping.js","origin.js","saved-mappings.js"].includes(name));
  await page.route("**/*", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.startsWith("/assets/")) {
      try { return await route.fulfill({contentType:url.pathname.endsWith(".css") ? "text/css" : url.pathname.endsWith(".woff2") ? "font/woff2" : "text/javascript",body:await readFile(new URL(".." + url.pathname, import.meta.url))}); }
      catch { return route.fulfill({status:404,body:""}); }
    }
    if (url.pathname.startsWith("/api/")) {
      let json = {ok:true};
      if (url.pathname === "/api/editor/state/providers") json = {providers:["CROSSWATCH"]};
      if (url.pathname === "/api/editor") json = {ok:true,provider:"CROSSWATCH",provider_instance:"default",items:Object.fromEntries(rows.map(row=>[row.key,row])),manual_blocks:[],manual_adds:{}};
      if (url.pathname.includes("provider-instances")) json = {instances:[{id:"default",label:"Default"}]};
      if (url.pathname === "/api/editor/send/options") json = {providers:[]};
      return route.fulfill({json});
    }
    const scripts = [...modules.map(name=>`editor/${name}`),"editor.js"];
    return route.fulfill({contentType:"text/html",body:`<!doctype html><html data-cw-theme="flat-dark"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
      ${["themes/tokens","css/base","crosswatch","css/layout","css/components","css/pages","css/page-theme","fonts/material-symbols-rounded","ui-shell","themes/flat","themes/original-coverage"].map(file=>`<link rel="stylesheet" href="/assets/${file}.css">`).join("")}
      </head><body><div id="layout"><section id="page-${view}" class="cw-themed-page"></section></div>
      <script src="/assets/helpers/selection-bar.js"></script>
      <script src="/assets/helpers/card-actions.js"></script>
      ${scripts.map(file=>`<script src="/assets/js/${file}"></script>`).join("")}</body></html>`});
  });
  await page.goto(`https://selection.test/${view}`);
  await page.locator("#cw-tbody tr").first().waitFor();
  return {page,bar:page.locator(".cw-selection-bar")};
}

async function pickAll(page, bar) {
  await bar.locator(".cw-selection-pick").click();
  await page.getByRole("menuitem",{name:"All results",exact:true}).click();
}

test("Editor selects visible and filtered results and preserves block/unblock actions", async t => {
  const {page,bar} = await fixture(t,"editor");
  await bar.waitFor({state:"hidden"});
  assert.equal(await bar.isVisible(),false);
  await page.locator("#cw-select-page").check();
  assert.equal(await bar.locator("strong").textContent(),"50");
  assert.equal(await bar.getByRole("button",{name:"Copy or remove",exact:true}).isVisible(),true);
  await pickAll(page,bar);
  assert.equal(await bar.locator("strong").textContent(),"75");
  await bar.getByRole("button",{name:"Clear",exact:true}).click();
  await bar.waitFor({state:"hidden"});
  assert.equal(await bar.isVisible(),false);
  await page.locator("#cw-filter").fill("Movie 00");
  await page.waitForTimeout(350);
  await page.locator("#cw-select-page").check();
  await pickAll(page,bar);
  assert.equal(await bar.locator("strong").textContent(),"9");
  await bar.getByRole("button",{name:"Ignore",exact:true}).click();
  await bar.waitFor({state:"hidden"});
  assert.equal(await bar.isVisible(),false);
  assert.equal(await page.locator("#cw-change-bar").isVisible(),true);
  await page.locator("#cw-select-page").check();
  assert.equal(await bar.getByRole("button",{name:"Undo ignore",exact:true}).isVisible(),true);
  assert.equal(await bar.getByRole("button",{name:"Ignore",exact:true}).isVisible(),false);
  await page.setViewportSize({width:390,height:900});
  await page.evaluate(()=>{document.body.classList.add("cw-has-bottom-nav");window.scrollTo(0,document.body.scrollHeight);});
  await page.waitForTimeout(100);
  const changes = await page.locator("#cw-change-bar").boundingBox();
  const selection = await bar.boundingBox();
  assert.ok(changes.y+changes.height<selection.y);
  await bar.getByRole("button",{name:"Undo ignore",exact:true}).click();
  await bar.waitFor({state:"hidden"});
  assert.equal(await bar.isVisible(),false);
});

for (const view of ["editor"]) {
  test(`${view} selection bar fits all themes, stays visible on scroll, and clears the mobile navigation`, async t => {
    const {page,bar} = await fixture(t,view);
    await page.locator(view === "editor" ? "#cw-select-page" : '[data-trk-pick="0"]').check();
    for (const theme of ["original","flat-dark","flat-light"]) {
      for (const [width,height] of [[1500,900],[1194,834],[844,390],[740,360],[667,375],[390,844]]) {
        await page.setViewportSize({width,height});
        await page.evaluate(({theme,width})=>{
          if (theme === "original") document.documentElement.removeAttribute("data-cw-theme");
          else document.documentElement.setAttribute("data-cw-theme",theme);
          document.body.classList.toggle("cw-has-bottom-nav",width<=760);
        },{theme,width});
        await page.evaluate(()=>window.scrollTo(0,document.body.scrollHeight));
        await page.waitForTimeout(100);
        const box = await bar.boundingBox();
        assert.ok(box.x>=0 && box.x+box.width<=width);
        assert.ok(box.y>0 && box.y+box.height<=height-(width<=760?65:0));
        for (const button of await bar.locator("button:visible").all()) {
          await button.scrollIntoViewIfNeeded();
          const rect = await button.boundingBox();
          assert.ok(rect.x>=box.x && rect.x+rect.width<=box.x+box.width);
          assert.ok(rect.y>=box.y && rect.y+rect.height<=box.y+box.height);
        }
        await bar.screenshot({path:`.tmp/selection-${view}-${theme}-${width}.png`});
      }
    }
    await page.locator(`#page-${view}`).evaluate(el=>el.hidden=true);
    await bar.waitFor({state:"hidden"});
    assert.equal(await bar.isVisible(),false);
  });
}

for (const view of ["editor"]) {
  test(`${view} motion handles clear and immediate reselection, and respects reduced motion`, async t => {
    const {page,bar} = await fixture(t,view);
    const pick = view === "editor" ? "#cw-select-page" : '[data-trk-pick="0"]';
    await page.locator(pick).check();
    await bar.evaluate(async el=>{await Promise.allSettled(el.getAnimations().map(animation=>animation.finished));});
    const countMotion = await bar.evaluate(el=>{
      el.querySelector("#cw-bulk-all").click();
      return el.querySelector("strong").getAnimations().map(animation=>animation.effect.getTiming().duration);
    });
    if (view === "editor") assert.deepEqual(countMotion,[160]);
    else await page.waitForFunction(()=>document.querySelector(".cw-selection-count strong")?.textContent === "75");
    const exit = await bar.evaluate(el=>{
      getComputedStyle(el).opacity;
      el.querySelector(".cw-selection-clear").click();
      return {inert:el.inert,hidden:el.hidden,pointerEvents:getComputedStyle(el).pointerEvents,durations:el.getAnimations().map(animation=>animation.effect.getTiming().duration)};
    });
    assert.equal(exit.inert,true);
    assert.equal(exit.hidden,true);
    assert.equal(exit.pointerEvents,"none");
    assert.ok(exit.durations.includes(120));
    await page.locator(pick).evaluate(el=>el.click());
    await page.waitForTimeout(200);
    assert.equal(await bar.isVisible(),true);
    assert.equal(await bar.evaluate(el=>el.inert),false);
    await page.emulateMedia({reducedMotion:"reduce"});
    await bar.getByRole("button",{name:"Clear",exact:true}).click();
    assert.equal(await bar.isVisible(),false);
    await page.locator(pick).check();
    assert.equal(await bar.evaluate(el=>el.getAnimations({subtree:true}).length),0);
    await pickAll(page,bar);
    await page.waitForFunction(()=>document.querySelector(".cw-selection-count strong")?.textContent === "75");
    assert.equal(await bar.evaluate(el=>el.getAnimations({subtree:true}).length),0);
  });
}
