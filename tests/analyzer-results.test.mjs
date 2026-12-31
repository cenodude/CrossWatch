/* tests/analyzer-results.test.mjs */
/* CrossWatch - Analyzer Large Result Filtering Tests */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const { englishI18n } = await import("./i18n-test-helper.mjs");
globalThis.window = { __cwI18n: englishI18n() };
globalThis.document = { addEventListener() {} };
const { matchDetailsHTML, mappingRowActions, savedMappingText, createResultFilter, groupSnapshotGaps, watchDifferenceLabel, retryLabel, nextStepText, watchDifferenceDetails, episodeGroupLabel, reasonLabels, requestJSON } = await import("../assets/js/analyzer/index.js");
const features = ["history", "watchlist", "ratings", "progress", "collection"];
const rows = Object.freeze(Array.from({ length: 5000 }, (_, n) => Object.freeze({
  title: `Movie ${String(n).padStart(5, "0")}`, provider: "SIMKL", feature: features[n % 5],
  key: `tmdb:${100000 + n}`, ids: { tmdb: String(100000 + n) },
  severity: ["info", "warn", "error"][n % 3], reason: "Provider could not match the item."
})));

test("snapshot gaps group by route and missing side", () => {
  const groups = groupSnapshotGaps([
    { source: "PLEX", target: "TRAKT", feature: "ratings", missing: ["PLEX", "TRAKT"] },
    { source: "TRAKT", target: "PLEX", feature: "history", missing: ["TRAKT", "PLEX"] },
    { source: "PLEX", target: "TRAKT", feature: "ratings", missing: ["PLEX", "TRAKT"] },
    { source: "PLEX", target: "TRAKT", feature: "watchlist", missing: ["TRAKT"] },
    { source: "PLEX", target: "SIMKL@P02", feature: "watchlist", missing: ["SIMKL@P02"] },
  ]);
  assert.deepEqual(groups.map((row) => row.features), [["ratings", "history"], ["watchlist"], ["watchlist"]]);
  assert.deepEqual(groups.map((row) => row.missing.length), [2, 1, 1]);
  assert.equal(groups[2].target, "SIMKL@P02");
  assert.deepEqual(groupSnapshotGaps(undefined), []);
});

test("analyzer notes use provider meta and keep their separators", () => {
  const source = readFileSync(new URL("../assets/js/analyzer/index.js", import.meta.url), "utf8");
  assert.match(source, /window\.CW\?\.ProviderMeta\?\.label/);
  assert.doesNotMatch(source, /CWProviderMeta/);
  assert.doesNotMatch(source, /pair\?s sync rules|\} \? \$\{esc/);
  assert.match(source, /class="an-route-note">\$\{routeHTML\(row\)\}/);
});

test("all 5,000 issues remain reachable across pages without duplicates", () => {
  const filtered = createResultFilter()(rows);
  const visited = [];
  for (let offset = 0; offset < filtered.length; offset += 50) visited.push(...filtered.slice(offset, offset + 50));
  assert.equal(visited.length, 5000);
  assert.equal(new Set(visited.map(row => row.key)).size, 5000);
  assert.equal(visited.at(-1).key, "tmdb:104999");
});

test("search and feature filters cover every page of 5,000 issues", () => {
  const filter = createResultFilter();
  assert.deepEqual(filter(rows, { query: "SIMKL tmdb:104999" }), [rows[4999]]);
  for (const feature of features) assert.equal(filter(rows, { feature }).length, 1000);
  assert.equal(filter(rows, { query: "could not match" }).length, 5000);
  assert.equal(filter(rows, { query: "unknown item" }).length, 0);
});

test("sorting is global and preserves the original result ordering", () => {
  const filtered = createResultFilter()(rows, { sort: "title-desc" });
  assert.equal(filtered[0].key, "tmdb:104999");
  assert.equal(filtered[4999].key, "tmdb:100000");
  assert.equal(rows[0].key, "tmdb:100000");
});

test("5,000 diagnostics prioritize errors and filter by severity", () => {
  const filter = createResultFilter();
  const sorted = filter(rows, { diagnostics: true });
  assert.equal(sorted[0].severity, "error");
  assert.equal(sorted.at(-1).severity, "info");
  const errors = filter(rows, { level: "error", diagnostics: true });
  assert.equal(errors.length, 1666);
  assert(errors.every(row => row.severity === "error"));
});

test("repeated filtering reuses searchable labels for unchanged rows", () => {
  let labels = 0;
  const filter = createResultFilter(provider => { labels++; return `${provider} Family`; });
  filter(rows);
  const prepared = labels;
  assert.equal(prepared, 5000);
  filter(rows, { query: "Family", sort: "title-desc" });
  filter(rows, { feature: "ratings" });
  assert.equal(labels, prepared);
});

test("pending episode retries are searchable by title, IDs and episode", () => {
  const row = { provider: "SIMKL", feature: "history", item: { type: "episode", series_title: "The Series", season: 1, episode: 23, ids: { tvdb: "123" } } };
  assert.deepEqual(createResultFilter()([row], { query: "series S01E23 tvdb:123" }), [row]);
});

test("watch time differences remain distinct from absent destinations", () => {
  const row = { targets: ["SIMKL", "TRAKT"], watch_time_differences: [{ target: "SIMKL" }] };
  assert.equal(watchDifferenceLabel(row), "Watch time differs at SIMKL; Missing at TRAKT");
  assert.match(nextStepText(row), /separate watches/);
  assert.match(nextStepText(row), /mapping edit does not correct/);
});

test("blocked retries explain why another sync does not retry", () => {
  assert.equal(retryLabel({ retry_blocked: true }), "Automatic retries blocked");
  assert.equal(retryLabel({}), "Pending retry");
  assert.match(nextStepText({ retry_blocked: true }), /Resolve the cause before clearing/);
});

test("episode group findings distinguish incomplete, held and matched watches", () => {
  const row = status => ({episode_groups:[{status, target:"TRAKT"}], targets:["TRAKT"]});
  assert.equal(episodeGroupLabel(row("waiting")), "Waiting for remaining parts");
  assert.equal(episodeGroupLabel(row("held")), "Episode group held");
  assert.equal(watchDifferenceLabel(row("pending")), "Grouped watches missing");
  assert.equal(episodeGroupLabel(row("synced")), "Episode group matched");
  assert.match(nextStepText(row("pending")), /Episode groups/);
  assert.equal(watchDifferenceLabel({...row("pending"), targets:["TRAKT", "SIMKL"]}), "Grouped watches missing; Missing at SIMKL");
});

test("watch comparison displays both times and safely escapes provider data", () => {
  const html = watchDifferenceDetails([{ source: "<CROSSWATCH>", target: "SIMKL", difference_seconds: -352,
    source_watched_at: "2026-09-05T11:12:58Z", target_watched_at: "2026-09-05T11:07:06Z", message: "<script>" }]);
  assert.match(html, /5m 52s/);
  assert.match(html, /11:12:58Z/);
  assert.match(html, /11:07:06Z/);
  assert.match(html, /closest recorded watch/);
  assert(!html.includes("<script>"));
  assert(html.includes("&lt;CROSSWATCH&gt;"));
});

test("saved mappings show destination identity and scope", () => {
  assert.equal(savedMappingText({}), "");
  const row = {saved_mappings:[{scope:"pair", corrected:{title:"Destination film", ids:{tmdb:"1595884"}}}]};
  assert.equal(savedMappingText(row), "Mapping saved → Destination film · TMDB 1595884 (this pair)");
  row.saved_mappings[0].scope = "shared";
  assert.match(savedMappingText(row), /shared/);
});

test("rows offer add or edit and scoped removal without duplicate matching actions", () => {
  const row = {key:"tmdb:1", title:"Our Girls", feature:"history", type:"missing_peer", targets:["EMBY"]};
  const add = mappingRowActions(row, 2);
  assert.match(add, /Add mapping/);
  assert.doesNotMatch(add, /data-remove-mapping|data-fix-matching/);
  row.saved_mappings = [{pair_id:"p1", key:"tmdb:2", corrected:{title:"Destination <film>"}}];
  const edit = mappingRowActions(row, 2);
  assert.match(edit, /Edit mapping/);
  assert.match(edit, /data-remove-mapping="2"/);
  assert.match(edit, /this pair/);
  assert.match(edit, /Destination &lt;film&gt;/);
  assert.doesNotMatch(edit, /Add mapping|data-fix-matching/);
});


test("cloud confirmations remain separate from server presence and other missing targets", () => {
  const row = {targets:["PLEX", "TRAKT"], cloud_confirmed_targets:["PLEX"]};
  const label = watchDifferenceLabel(row);
  assert.match(label, /Recently watched in Plex cloud/);
  assert.match(label, /absent from server snapshot/);
  assert.match(label, /Missing at TRAKT/);
  assert.doesNotMatch(label, /Missing at PLEX/);
});


test("saved matching candidates render for pending rows and snapshot hints", () => {
  const row = { provider: "KODI", match_details: { candidate_count: 12, truncated: true, candidates: Array.from({ length: 12 }, (_, n) => ({ title: `<Candidate ${n}>`, local_id: n, type: "episode", season: 1, episode: 2, ids: { tmdb: "22" }, show_ids: { tvdb: "33" } })) } };
  const html = matchDetailsHTML(row);
  assert.match(html, /Possible matches from previous attempt/);
  assert.match(html, /KODI/);
  assert.match(html, /&lt;Candidate 0&gt;/);
  assert.doesNotMatch(html, /<Candidate/);
  assert.match(html, /tmdb:22/);
  assert.match(html, /show tvdb:33/);
  assert.match(html, /S1E2/);
  assert.match(html, /Only the first candidates/);
  assert.equal((html.match(/<li>/g) || []).length, 10);
  assert.equal(matchDetailsHTML({}, [row]), html);
  assert.equal(matchDetailsHTML(row, [row]), html);
  assert.equal(matchDetailsHTML({}), "");
});


test("candidate deduplication normalizes provider spelling but preserves instances", () => {
  const row = {provider:"KODI", match_details:{candidate_count:1, candidates:[{title:"Match"}]}};
  assert.equal(matchDetailsHTML(row, [{...row, provider:"kodi@default"}]), matchDetailsHTML(row));
  assert.equal((matchDetailsHTML({...row, provider:"KODI@P01"}, [{...row, provider:"KODI@P02"}]).match(/<details/g) || []).length, 2);
});

test("a finding shows the provider reason once, from the row or its hints", () => {
  assert.equal(reasonLabels({ hints: [{ label: "Title not tracked in Movie Paradise" }, { label: "Title not tracked in Movie Paradise" }] }), "Title not tracked in Movie Paradise");
  assert.equal(reasonLabels({ reason_label: "Title still being added to Movie Paradise", hints: [] }), "Title still being added to Movie Paradise");
  assert.equal(reasonLabels({ hints: [{ message: "no label" }] }), "");
});

const answer = (chunks, pause) => (url, { signal }) => Promise.resolve(new Response(new ReadableStream({
  async start(controller) {
    signal.addEventListener("abort", () => { try { controller.error(signal.reason); } catch {} });
    for (const chunk of chunks) {
      await new Promise(resolve => setTimeout(resolve, pause));
      if (signal.aborted) return;
      controller.enqueue(new TextEncoder().encode(chunk));
    }
    if (pause !== Infinity) controller.close();
  }
})));

test("a long analysis keeps going while the server still answers", async () => {
  const original = globalThis.fetch;
  try {
    globalThis.fetch = answer([...Array(50).fill("\n"), '{"problems":["\u00e9"]', "}"], 50);
    assert.deepEqual(await requestJSON("/x", new AbortController().signal, 2000), { problems: ["\u00e9"] });
  } finally { globalThis.fetch = original; }
});

test("a silent server and a failed analysis are reported", async () => {
  const original = globalThis.fetch;
  try {
    globalThis.fetch = answer(["\n", "{}"], 400);
    await assert.rejects(requestJSON("/x", new AbortController().signal, 60), /timed out/);
    globalThis.fetch = answer(["\n", '{"ok":false,"error":"internal_error","status":500}'], 1);
    await assert.rejects(requestJSON("/x", new AbortController().signal, 300), /500/);
  } finally { globalThis.fetch = original; }
});
