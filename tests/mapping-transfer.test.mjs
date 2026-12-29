/* tests/mapping-transfer.test.mjs */
/* CrossWatch - Mapping import file format compatibility */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import test from "node:test";
import assert from "node:assert/strict";
import {readMappingFile} from "../assets/js/editor/saved-mappings.js";
import {englishI18n} from './i18n-test-helper.mjs';

globalThis.window ??= {};
globalThis.window.__cwI18n ??= englishI18n();

const file = data => new Blob([JSON.stringify(data)], {type:"application/json"});
const bundle = version => ({format:"crosswatch-mappings-blocks", version, records:[]});

test("mapping imports accept legacy files, groups and ignored items", async () => {
  for (const version of [1, 2, 3, 4]) {
    assert.deepEqual(await readMappingFile(file(bundle(version))), bundle(version));
  }
  const data = {...bundle(3), episode_groups:[{pair_id:"p1", group:{id:"finale", scrobble:true}}]};
  assert.deepEqual(await readMappingFile(file(data)), data);
  const ignored = {...bundle(4), episode_groups:[], ignored:[{kind:"show"}]};
  assert.deepEqual(await readMappingFile(file(ignored)), ignored);
});

test("unsupported formats and invalid group containers fail before confirmation", async () => {
  for (const data of [bundle(5), {...bundle(4), ignored:{}}, {...bundle(3), ignored:[]}, {...bundle(3), records:{}}, {...bundle(3), episode_groups:{}},
    {...bundle(3), episode_groups:null}, {...bundle(2), episode_groups:[{}]}, {records:[]}]) {
    await assert.rejects(readMappingFile(file(data)), /Title mappings/);
  }
  await assert.rejects(readMappingFile(new Blob(["invalid json"])), /valid Title mappings/);
  await assert.rejects(readMappingFile({size:20 * 1024 * 1024 + 1}), /20 MB/);
});
