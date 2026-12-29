/* tests/editor-hub-link.test.mjs */
/* CrossWatch - Editor rows link to the same title in the Hub */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

function linkFor(row, state, {policy = true, merged = false} = {}) {
  const elements = [];
  const element = tag => {
    const node = {tag, children:[], style:{setProperty(name, value) { this[name] = value; }}, dataset:{}, isConnected:true, _text:"",
      classList:{add(name) { node.className = `${node.className || ""} ${name}`.trim(); }, toggle() {}},
      get textContent() { return node._text + node.children.map(child => child.textContent || "").join(""); },
      set textContent(value) { node._text = String(value); node.children = []; },
      appendChild(child) { this.children.push(child); }, append(...children) { this.children.push(...children); },
      prepend(...children) { this.children.unshift(...children); },
      replaceChildren(...children) { this._text = ""; this.children = [...children]; },
      hasAttribute(name) { return Object.hasOwn(this, name); },
      querySelectorAll(selector) { return this.children.flatMap(child => [...(selector.split(",").includes(child.tag) ? [child] : []), ...(child.querySelectorAll?.(selector) || [])]); },
      addEventListener() {}, removeAttribute(name) { delete this[name]; },
      setAttribute(name, value) { this[name] = value; }};
    elements.push(node);
    return node;
  };
  const context = vm.createContext({window:{}, document:{createElement:element}});
  vm.runInContext(readFileSync(new URL("../assets/js/editor/table.js", import.meta.url), "utf8"), context);
  context.window.CW.Editor.Table.createRowElement({_rid:1, raw:{}, ...row}, {state, merged,
    isPolicySource:() => policy, isRowLocked:() => false, canReplaceRow:() => false, canTraceOrigin:() => false});
  return elements.find(node => node.tag === "a");
}

test("a provider row opens its title in a new Hub tab on the matching page", () => {
  const link = linkFor({type:"movie", title:"Heat & Dust"}, {kind:"ratings", snapshot:"TRAKT", instance:"default"});
  assert.equal(link.href, "/hub#ratings?q=Heat%20%26%20Dust");
  assert.equal(link.target, "_blank");
  assert.equal(link.rel, "noopener");
  assert.equal(link["aria-label"], "Open in the Hub");
  assert.match(link.innerHTML, /bar_chart/);
});

test("episodes search on the show, history opens synced and progress opens playback", () => {
  assert.equal(linkFor({type:"episode", title:"South Park - S29E06", raw:{series_title:"South Park"}}, {kind:"history", snapshot:"PLEX", instance:"default"}).href, "/hub#history/synced?q=South%20Park&type=show");
  assert.equal(linkFor({type:"season", title:"South Park - S29", raw:{series_title:"South Park"}}, {kind:"history", snapshot:"PLEX", instance:"default"}).href, "/hub#history/synced?q=South%20Park&type=show");
  assert.equal(linkFor({type:"movie", title:"Arrival"}, {kind:"history", snapshot:"PLEX", instance:"default"}).href, "/hub#history/synced?q=Arrival");
  assert.equal(linkFor({type:"episode", title:"South Park - S29E06", raw:{series_title:"South Park"}}, {kind:"watchlist", snapshot:"PLEX", instance:"default"}).href, "/hub#watchlist?q=South%20Park");
  assert.equal(linkFor({type:"movie", title:"Arrival"}, {kind:"progress", snapshot:"PLEX", instance:"default"}).href, "/hub#playback?q=Arrival");
  assert.equal(linkFor({type:"movie", title:"Arrival"}, {kind:"collection", snapshot:"PLEX", instance:"default"}).href, "/hub#collection?q=Arrival");
});

test("CrossWatch rows also pick their tracker in the Hub", () => {
  assert.equal(linkFor({type:"movie", title:"Arrival"}, {kind:"watchlist", snapshot:"CROSSWATCH", instance:"work"}).href, "/hub#watchlist?q=Arrival&tracker=work");
});

test("rows without a title, other views and raw edits get no Hub link", () => {
  assert.equal(linkFor({type:"movie", title:""}, {kind:"watchlist", snapshot:"TRAKT", instance:"default"}), undefined);
  assert.equal(linkFor({type:"movie", title:"Arrival"}, {kind:"playlists", snapshot:"TRAKT", instance:"default"}), undefined);
  assert.equal(linkFor({type:"movie", title:"Arrival"}, {kind:"watchlist", snapshot:"TRAKT", instance:"default"}, {policy:false}), undefined);
});
