/* tests/toast.browser.mjs */
/* CrossWatch - Shared pop-up messages */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
import {describe, test} from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {chromium} from "playwright";

const styles = ["themes/tokens", "css/base", "crosswatch", "css/layout", "css/components", "css/pages", "css/page-theme", "fonts/material-symbols-rounded", "ui-shell", "themes/flat", "themes/original-coverage"];
const css = (await Promise.all(styles.map(name => readFile(`assets/${name}.css`, "utf8")))).join("\n");
const modalCss = await readFile("assets/js/modals/core/styles.css", "utf8");
const script = await readFile("assets/helpers/dom.js", "utf8");

async function open(browser, {theme = "original", width = 1360, body = "", cls = ""} = {}) {
  const page = await browser.newPage({viewport: {width, height: 800}});
  await page.clock.install();
  await page.setContent(`<!doctype html><html${theme === "original" ? "" : ` data-cw-theme="${theme}"`}><head><meta charset="utf-8"></head><body class="${cls}">${body}</body></html>`);
  await page.addStyleTag({content: css + modalCss});
  await page.addScriptTag({content: script});
  return page;
}

describe("pop-up messages", async () => {
  const browser = await chromium.launch({headless: true, channel: "chrome"});
  test.after(() => browser.close());

  test("a message is visible without any element on the page and goes away", async () => {
    const page = await open(browser);
    await page.evaluate(() => window.cxToast("Fix saved."));
    const toast = page.locator(".save-toast");
    assert.equal(await toast.locator(".save-toast-text").textContent(), "Fix saved.");
    assert.equal(await toast.isVisible(), true);
    assert.equal(await toast.evaluate(el => el.classList.contains("error")), false);
    await page.clock.runFor(3100);
    assert.equal(await toast.isVisible(), false);
    await page.close();
  });

  test("a second message replaces the first and gets its full time", async () => {
    const page = await open(browser);
    await page.evaluate(() => window.cxToast("First"));
    await page.clock.runFor(2500);
    await page.evaluate(() => window.CW.DOM.showToast("Could not save", false));
    await page.clock.runFor(5000);
    const toast = page.locator(".save-toast");
    assert.equal(await toast.count(), 1);
    assert.equal(await toast.isVisible(), true);
    assert.equal(await toast.locator(".save-toast-text").textContent(), "Could not save");
    assert.equal(await toast.evaluate(el => el.classList.contains("error")), true);
    await page.clock.runFor(1100);
    assert.equal(await toast.isVisible(), false);
    await page.close();
  });

  test("text is never read as HTML and an empty text shows nothing", async () => {
    const page = await open(browser);
    await page.evaluate(() => { window.cxToast(""); window.cxToast(undefined); });
    assert.equal(await page.locator(".save-toast").count(), 0);
    await page.evaluate(() => window.cxToast("<b id=x>Title</b>"));
    assert.equal(await page.locator("#x").count(), 0);
    await page.close();
  });

  for (const theme of ["original", "flat-dark", "flat-light"]) for (const width of [360, 1360]) {
    test(`a long message fits above dialogs and the bottom bar (${theme}, ${width}px)`, async () => {
      const page = await open(browser, {theme, width, cls: "cw-has-bottom-nav", body: `<div class="cx-backdrop"></div><nav id="cw-mobile-bottom-nav"></nav>`});
      await page.evaluate(() => window.cxToast(`Could not reach the server ${"averylongtitle".repeat(12)}`, false));
      const result = await page.evaluate(() => {
        const el = document.querySelector(".save-toast");
        const text = el.querySelector(".save-toast-text");
        const box = el.getBoundingClientRect();
        const nav = document.getElementById("cw-mobile-bottom-nav").getBoundingClientRect();
        el.style.pointerEvents = "auto";
        const top = document.elementFromPoint(box.left + box.width / 2, box.top + box.height / 2);
        return {left: box.left, right: document.querySelector(".cx-backdrop").getBoundingClientRect().right - box.right, cut: text.scrollWidth > text.clientWidth, onTop: el.contains(top), clear: !nav.height || box.bottom <= nav.top};
      });
      assert.ok(Math.abs(result.left - result.right) <= 2 && result.left >= 6, JSON.stringify(result));
      assert.equal(result.cut, false);
      assert.equal(result.onTop, true);
      assert.equal(result.clear, true);
      await page.close();
    });
  }
});
