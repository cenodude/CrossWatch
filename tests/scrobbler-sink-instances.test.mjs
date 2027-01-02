/* tests/scrobbler-sink-instances.test.mjs */
/* CrossWatch - Scrobbler Sink Instance Tests */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import {existsSync, readFileSync} from "node:fs";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

function modal(name, setup = "") {
  const source = readFileSync(new URL(`../assets/js/modals/scrobbler-${name}/index.js`, import.meta.url), "utf8")
    .replace(/^import .*;\r?\n/gm, "")
    .replace(/export default \{ mount, unmount \};/, "")
    .replace(/export (async )?function/g, "$1function");
  const context = vm.createContext({window: {}, console});
  vm.runInContext(setup, context);
  vm.runInContext(source, context);
  return (script) => JSON.parse(JSON.stringify(vm.runInContext(script, context)));
}

const overview = {
  eligible_sources: [{provider: "plex", profiles: [{instance: "default", eligible: true}, {instance: "P01", eligible: true}]}],
  destination_availability: [{provider: "plex", profiles: [{instance: "default", configured: true}, {instance: "P01", configured: true}]}],
};

test("both dialogs show the shared provider logos", () => {
  const meta = readFileSync(new URL("../assets/helpers/provider-meta.js", import.meta.url), "utf8");
  for (const name of ["route", "webhook"]) {
    const run = modal(name, meta);
    for (const [provider, file] of [["crosswatch", "CROSSWATCH.svg"], ["floppy", "FLOPPY.png"]]) {
      const path = run(`logo("${provider}")`).split("?")[0];
      assert.equal(path, `/assets/img/${file}`);
      assert.ok(existsSync(new URL(`..${path}`, import.meta.url)));
      assert.match(run(`providerCardAttrs("${provider}")`), new RegExp(file.replace(".", "\\.")));
    }
  }
});

test("watcher provider options sort by label without changing the selected destination", () => {
  const run = modal("route");
  const data = {
    destination_availability: ["kitsu", "plex", "jellyfin", "emby", "crosswatch", "trakt", "simkl", "anilist"]
      .map(provider => ({provider, profiles: [{instance: "default", configured: true}]})),
  };
  run(`props = {overview: ${JSON.stringify(data)}}; draft = {provider: "kodi", provider_instance: "default"}; null`);
  const html = run('optionsForProviders("sink", "kitsu", "kodi")');
  assert.deepEqual([...html.matchAll(/value="([^"]+)"/g)].map(match => match[1]),
    ["anilist", "crosswatch", "emby", "jellyfin", "kitsu", "plex", "simkl", "trakt"]);
  assert.match(html, /value="kitsu" selected/);
});

test("watcher and webhook profile options sort naturally by displayed name", () => {
  const profiles = [
    {instance: "P01", label: "Zulu", configured: true},
    {instance: "P02", label: "alpha 10", configured: true},
    {instance: "P03", label: "Alpha 2", configured: true},
  ];
  for (const name of ["route", "webhook"]) {
    const run = modal(name);
    run(`props = {overview: {destination_availability: [{provider: "kitsu", profiles: ${JSON.stringify(profiles)}}]}}; null`);
    const html = run(name === "route" ? 'optionsForProfiles("kitsu", "P01", "sink")' : 'sinkProfileSelect("kitsu", "P01")');
    assert.deepEqual([...html.matchAll(/value="([^"]+)"/g)].map(match => match[1]), ["P03", "P02", "P01"]);
    assert.match(html, /value="P01"[^>]*selected/);
  }
});

test("WeTrakr appears as a scrobble and Plex rating destination with its configured profile", () => {
  const data = {...overview, destination_availability: [{provider: "wetrakr", profiles: [{instance: "WETRAKR-P01", label: "Test", configured: true}]}]};
  const route = modal("route");
  route(`props = {overview: ${JSON.stringify(data)}}; draft = {provider: "plex", provider_instance: "default", sink: "wetrakr"}; null`);
  assert.deepEqual(route('sinkProviders("", "plex")'), ["wetrakr"]);
  assert.deepEqual(route('allSinkProfiles("wetrakr").map(p => p.instance)'), ["WETRAKR-P01"]);
  assert.equal(route('ratingSinks.includes("wetrakr")'), true);
  assert.equal(route('label("wetrakr")'), "WeTrakr");
  const webhook = modal("webhook");
  webhook(`props = {overview: ${JSON.stringify(data)}, webhook: {provider: "plex", provider_instance: "default"}}; null`);
  assert.deepEqual(webhook('availableSinks()'), ["wetrakr"]);
  assert.equal(webhook('selectedSinkInstance("wetrakr")'), "WETRAKR-P01");
  assert.equal(webhook('ratingSinks.includes("wetrakr")'), true);
});

for (const provider of ["plex", "jellyfin", "emby", "kodi", "scrob"]) {
  test(`${provider} watcher filters its own instance while allowing another`, () => {
    const run = modal("route");
    const data = JSON.stringify(overview).replaceAll('"plex"', JSON.stringify(provider));
    run(`props = {overview: ${data}}; draft = {provider: "${provider}", provider_instance: "default"}; null`);
    assert.deepEqual(run(`sinkProviders("", "${provider}")`), [provider]);
    assert.deepEqual(run(`allSinkProfiles("${provider}").map(p => p.instance)`), ["P01"]);
    run('draft.provider_instance = "P01"; null');
    assert.deepEqual(run(`allSinkProfiles("${provider}").map(p => p.instance)`), ["default"]);
  });
}

test("watcher allows the same provider with a different instance in both directions", () => {
  const run = modal("route");
  run(`props = {overview: ${JSON.stringify(overview)}}; draft = {provider: "plex", provider_instance: "default"}; null`);
  assert.deepEqual(run('sinkProviders("", "plex")'), ["plex"]);
  assert.deepEqual(run('allSinkProfiles("plex").map(p => p.instance)'), ["P01"]);
  run('draft.provider_instance = "P01"; null');
  assert.deepEqual(run('allSinkProfiles("plex").map(p => p.instance)'), ["default"]);
});

test("watcher defaults select an allowed destination instance", () => {
  const run = modal("route");
  run(`props = {overview: ${JSON.stringify(overview)}}; null`);
  const route = run('defaultRoute()');
  assert.equal(route.provider_instance, "default");
  assert.equal(route.sink_instance, "P01");
});

test("watcher hides a provider when its only instance is the source", () => {
  const run = modal("route");
  const onlyDefault = structuredClone(overview);
  onlyDefault.destination_availability[0].profiles.pop();
  run(`props = {overview: ${JSON.stringify(onlyDefault)}}; draft = {provider: "plex", provider_instance: "default"}; null`);
  assert.deepEqual(run('sinkProviders("", "plex")'), []);
});

test("webhook filters instances rather than excluding the whole source provider", () => {
  const run = modal("webhook");
  run(`props = {overview: ${JSON.stringify(overview)}, webhook: {provider: "plex", provider_instance: "default"}}; null`);
  assert.deepEqual(run('availableSinks()'), ["plex"]);
  assert.deepEqual(run('sinkProfiles("plex").map(p => p.instance)'), ["P01"]);
  assert.equal(run('selectedSinkInstance("plex")'), "P01");
  run('props.webhook = {provider: "plex", provider_instance: "P01", sink: "plex", sink_instance: "P01"}; null');
  assert.deepEqual(run('sinkProfiles("plex").map(p => p.instance)'), ["default"]);
  assert.equal(run('selectedSinkInstance("plex")'), "default");
});

test("watcher rewatch option defaults off, renders only for SIMKL and saves the selection", () => {
  const run = modal("route");
  run('props = {}; draft = {provider: "plex", sink: "simkl", options: {watch: {}, scrobble: {}}}; null');
  let html = run('optionsPanel(draft)');
  assert.match(html, /Track rewatches/);
  assert.doesNotMatch(html, /id="scr-simkl-rewatches" checked/);
  run('draft.options.watch.simkl_rewatches = true; null');
  assert.match(run('optionsPanel(draft)'), /id="scr-simkl-rewatches" checked/);
  run('root = {querySelector: (id) => id === "#scr-simkl-rewatches" ? {checked: true} : null, querySelectorAll: () => []}; null');
  assert.equal(run('collect().options.watch.simkl_rewatches'), true);
  run('draft.sink = "trakt"; null');
  assert.doesNotMatch(run('optionsPanel(draft)'), /Track rewatches/);
  assert.equal(run('Object.hasOwn(collect().options.watch, "simkl_rewatches")'), false);
});

test("webhook rewatch option defaults off and round trips the destination setting", () => {
  const run = modal("webhook");
  run('props = {mode: "edit", overview: {destination_availability: [{provider: "simkl", profiles: [{instance: "default", configured: true}]}]}, webhook: {provider: "plex", provider_instance: "default", sink: "simkl", effective_settings: {sinks: ["simkl"]}}}; null');
  assert.doesNotMatch(run('optionsPanel()'), /id="scw-simkl-rewatches" checked/);
  run('props.webhook.effective_settings.simkl_rewatches = true; null');
  assert.match(run('optionsPanel()'), /id="scw-simkl-rewatches" checked/);
  run('root = {querySelector: (id) => id === "#scw-sink" ? {value: "simkl"} : id === "#scw-simkl-rewatches" ? {checked: true} : null}; null');
  assert.equal(run('payload().simkl_rewatches'), true);
});

for (const provider of ["kitsu", "myanimelist"]) {
  test(`${provider} is available for Plex ratings with its named profile`, () => {
    const data = {destination_availability: [{provider, profiles: [{instance: "P01", configured: true}]}]};
    for (const name of ["route", "webhook"]) {
      const run = modal(name);
      run(`props = {overview: ${JSON.stringify(data)}, webhook: {provider: "plex"}}; draft = {provider: "plex"}; null`);
      assert.equal(run(`ratingSinks.includes("${provider}")`), true);
      if (name === "webhook") {
        assert.deepEqual(run('availableRatingSinks()'), [provider]);
        assert.equal(run(`selectedSinkInstance("${provider}")`), "P01");
      } else {
        assert.deepEqual(run(`allSinkProfiles("${provider}").map(p => p.instance)`), ["P01"]);
      }
    }
  });
}
