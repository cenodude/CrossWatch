import test from "node:test";
import assert from "node:assert/strict";
import {parseReleaseNotes, renderInlineMarkup, releaseNotesUrl, upgradeNoteBlocks} from "../assets/js/modals/upgrade-warning/notes.js";

test("standard release format separates upgrade notes, highlights and nested details", () => {
  const notes = parseReleaseNotes(`# CrossWatch v0.12.0
Intro text.
**Upgrade note:**
Existing pairs must rebuild their baselines.
The next sync will take longer.

## ✨ Highlights
- **Interactive Sync:** review changes before applying them.
  - Select the changes you want.
  - Correct titles and IDs.
    Individually or in bulk.
- **Saved mappings:** edit corrections in the Editor.
## 🔧 Fixes & Improvements
- **Fixed:** another issue.
`);
  assert.equal(notes.upgradeNote, "Existing pairs must rebuild their baselines.\nThe next sync will take longer.");
  assert.deepEqual(notes.highlights, [
    {text:"**Interactive Sync:** review changes before applying them.", children:["Select the changes you want.", "Correct titles and IDs. Individually or in bulk."]},
    {text:"**Saved mappings:** edit corrections in the Editor.", children:[]},
  ]);
});

test("older release notes without an upgrade note keep only the highlights", () => {
  const notes = parseReleaseNotes("# CrossWatch v0.11.7\r\nThanks to contributors.\r\n## ✨ Highlights\r\n\r\n- **Sync activity modal:** heatmap.\r\n- **Anime ID mapping:** opt-in.\r\n## 🔧 Fixes & Improvements\r\n- Other changes.");
  assert.equal(notes.upgradeNote, "");
  assert.equal(notes.highlights.length, 2);
});

test("missing sections and code samples do not become highlights", () => {
  assert.deepEqual(parseReleaseNotes("## Fixes\n- Fixed something"), {highlights:[], upgradeNote:"", summary:"", wikiLinks:[]});
  assert.deepEqual(parseReleaseNotes("```md\n## Highlights\n- Example\n```"), {highlights:[], upgradeNote:"", summary:"", wikiLinks:[]});
});

test("Release marker captures the intro and stops at the upgrade note", () => {
  const notes = parseReleaseNotes("# CrossWatch v0.13.2\nIgnored intro.\n\n**Release:**\nNew sync features.\nA reworked Playlists page.\n\n**Upgrade note:**\nYou cannot downgrade.\n\n## ✨ Highlights\n- **Quick add** has a fourth choice.");
  assert.equal(notes.summary, "New sync features.\nA reworked Playlists page.");
  assert.equal(notes.upgradeNote, "You cannot downgrade.");
  assert.equal(notes.highlights.length, 1);
  assert.equal(parseReleaseNotes("**Release:** One line.\n## Highlights\n- Change").summary, "One line.");
  assert.equal(parseReleaseNotes("**Upgrade note:**\nRebuild.\n**Release:**\nAfter the note.").summary, "After the note.");
});

test("release markup escapes HTML and rejects executable links", () => {
  const html = renderInlineMarkup('**Mapping:** `<img src=x onerror=alert(1)>` [bad](javascript:alert) <script>alert(1)</script>');
  assert.match(html, /<strong>Mapping:<\/strong>/);
  assert.match(html, /&lt;img/);
  assert.doesNotMatch(html, /<script|<img|href=/);
  assert.match(renderInlineMarkup('[Docs](https://example.com/?a=1&b=2)'), /href="https:\/\/example.com\/\?a=1&amp;b=2"/);
  assert.equal(releaseNotesUrl('javascript:alert(1)', ''), '');
  assert.equal(releaseNotesUrl('https://user:pass@example.com', ''), '');
});


test("Updated Wiki accepts plain and bulleted links and stops at the next section", () => {
  const notes = parseReleaseNotes("## \u{1f4da} updated WIKI\r\nPlaylists - [https://wiki.crosswatch.app/playlists](https://wiki.crosswatch.app/playlists)\r\nCLI - [https://wiki.crosswatch.app/cli](https://wiki.crosswatch.app/cli)\r\nCLI - [https://wiki.crosswatch.app/cli/run-once](https://wiki.crosswatch.app/cli/run-once)\r\n- [Setup](https://wiki.crosswatch.app/setup)\r\n## Fixes\r\n- [Unrelated](https://example.com/)");
  assert.deepEqual(notes.wikiLinks, [
    {title:"Playlists", url:"https://wiki.crosswatch.app/playlists"},
    {title:"CLI", url:"https://wiki.crosswatch.app/cli"},
    {title:"CLI", url:"https://wiki.crosswatch.app/cli/run-once"},
    {title:"Setup", url:"https://wiki.crosswatch.app/setup"},
  ]);
  assert.deepEqual(notes.highlights, []);
  assert.equal(notes.upgradeNote, "");
});

test("Wiki links reject unsafe URLs, omit duplicates and ignore fenced examples", () => {
  const notes = parseReleaseNotes("## Updated Wiki\n[bad](javascript:alert)\n[bad](https://user:pass@example.com)\n[Docs](https://wiki.crosswatch.app/)\n- [Repeated](https://wiki.crosswatch.app/)\n```md\n[Example](https://example.com/)\n```\n## Highlights\n- New feature");
  assert.deepEqual(notes.wikiLinks, [{title:"Docs", url:"https://wiki.crosswatch.app/"}]);
  assert.equal(notes.highlights[0].text, "New feature");
});

test("upgrade note bullets keep their sub-items", () => {
  const notes = parseReleaseNotes("**Upgrade note:**\n- **Hub:** Trust saved data. \n - If something changed, run a sync first.\n- **Floppy:** update.\n- **Silo:** Library titles only. \n - If you rename files\n - Run **Clear retry data** once.\n\n## Highlights\n- New feature");
  assert.deepEqual(upgradeNoteBlocks(notes.upgradeNote), [{type:"list", items:[
    {text:"**Hub:** Trust saved data.", children:["If something changed, run a sync first."]},
    {text:"**Floppy:** update.", children:[]},
    {text:"**Silo:** Library titles only.", children:["If you rename files", "Run **Clear retry data** once."]},
  ]}]);
  assert.equal(notes.highlights.length, 1);
});

test("older upgrade note layouts still read as one list or as paragraphs", () => {
  assert.deepEqual(upgradeNoteBlocks("- **A:** one.\n\n- **B:** two\n  continued."), [{type:"list", items:[
    {text:"**A:** one.", children:[]}, {text:"**B:** two continued.", children:[]},
  ]}]);
  assert.deepEqual(upgradeNoteBlocks("Existing pairs must rebuild.\nThe next sync is slower.\n\n**Kodi:** needs 1.1.0."), [
    {type:"p", text:"Existing pairs must rebuild. The next sync is slower."}, {type:"p", text:"**Kodi:** needs 1.1.0."},
  ]);
  assert.deepEqual(upgradeNoteBlocks("- **A:** one.\n\nA closing remark."), [
    {type:"list", items:[{text:"**A:** one.", children:[]}]}, {type:"p", text:"A closing remark."},
  ]);
});

test("indented upgrade note lists keep their sub-items", () => {
  const notes = parseReleaseNotes("**Upgrade note:**\n  - **Hub:** Trust saved data.\n    - Run a sync first.\n  - **Silo:** Library only.\n\n## Highlights\n- New feature");
  assert.deepEqual(upgradeNoteBlocks(notes.upgradeNote), [{type:"list", items:[
    {text:"**Hub:** Trust saved data.", children:["Run a sync first."]},
    {text:"**Silo:** Library only.", children:[]},
  ]}]);
});
