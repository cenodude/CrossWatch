/* assets/js/downloads/rows.js */
/* CrossWatch - Previous and next buttons for rows that scroll sideways */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { T, esc, icon } from "./view.js";

const MOVING = 700;
const EDGE = 2;

export function wireRows(root, signal) {
  let aim = null;
  const sizes = new ResizeObserver((entries) => entries.forEach(({ target }) => mark(target)));
  signal?.addEventListener("abort", () => sizes.disconnect());

  const stepsOf = (row) => row.parentElement?.querySelector(`:scope [data-steps="${row.dataset.scroll}"]`);

  function mark(row) {
    const steps = stepsOf(row);
    if (!steps) return;
    const most = row.scrollWidth - row.clientWidth;
    steps.hidden = most <= EDGE;
    const [back, next] = steps.children;
    back.disabled = row.scrollLeft <= EDGE;
    next.disabled = row.scrollLeft >= most - EDGE;
  }

  function go(row, left) {
    row.scrollTo({ left, behavior: window.matchMedia("(prefers-reduced-motion:reduce)").matches ? "auto" : "smooth" });
  }

  function move(row, forward) {
    const box = row.getBoundingClientRect();
    const places = [...row.children].map((node) => node.getBoundingClientRect()).map(({ left, right }) => ({ left: left - box.left, right: right - box.left }));
    const start = (places[0]?.left || 0) + row.scrollLeft;
    const found = forward ? places.find(({ left, right }) => right > row.clientWidth + EDGE && left > start + EDGE) : places.find(({ left }) => left >= start - row.clientWidth);
    const by = found && (forward || found.left < start - EDGE) ? found.left - start : (forward ? 1 : -1) * row.clientWidth;
    aim = { name: row.dataset.scroll, left: Math.max(0, row.scrollLeft + by), until: performance.now() + MOVING };
    go(row, aim.left);
  }

  root.addEventListener("click", (event) => {
    const button = event.target.closest("[data-step]");
    const name = button?.parentElement.dataset.steps;
    const row = name && [...button.closest("[data-slot]").querySelectorAll("[data-scroll]")].find((node) => node.dataset.scroll === name);
    if (row) move(row, button.dataset.step === "next");
  }, { signal });
  root.addEventListener("scroll", (event) => { if (event.target.dataset?.scroll) mark(event.target); }, { capture: true, passive: true, signal });

  return (slot) => {
    for (const row of slot.querySelectorAll("[data-scroll]")) {
      const name = row.dataset.scroll;
      const head = row.previousElementSibling?.matches(".dlc-head") ? row.previousElementSibling : null;
      const step = (to, symbol, label) => `<button type="button" class="cw-btn is-icon" data-step="${to}" data-key="step-${esc(name)}-${to}" title="${esc(label)}" aria-label="${esc(label)}">${icon(symbol)}</button>`;
      const html = `<div class="dlc-paging${head ? "" : " is-over"}" data-steps="${esc(name)}" hidden>${step("back", "chevron_left", T("common.actions.scrollLeft"))}${step("next", "chevron_right", T("common.actions.scrollRight"))}</div>`;
      if (head) head.insertAdjacentHTML("beforeend", html);
      else row.insertAdjacentHTML("beforebegin", html);
      if (aim?.name === name && performance.now() < aim.until) go(row, aim.left);
      mark(row);
      sizes.observe(row);
    }
  };
}
