/* assets/helpers/gesture-tips.js */
/* CrossWatch - Animated card that shows the touch gestures once on a phone */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const KEY = "cw.gestures.seen.v1";
  const QUIET_MS = 1200;
  const phone = window.matchMedia("(max-width:760px)");
  const coarse = window.matchMedia("(pointer:coarse)");
  const still = window.matchMedia("(prefers-reduced-motion:reduce)");
  const BUSY = "dialog[open], :popover-open, #cw-app-start, #cw-install:not([hidden]), .cw-nav-open, .cw-card-sheet-open, .cw-ia-sheet-open, .cw-side-drawer-open, .has-selection";
  let timer = 0;
  let card = null;

  const line = (size = "") => `<b${size ? ` class="${size}"` : ""}></b>`;
  const row = (cls = "") => `<div class="cw-tip-row${cls}"><i></i><span>${line()}${line("is-short")}</span></div>`;
  const arrow = (side) => `<svg class="cw-tip-arrow is-${side}" viewBox="0 0 44 20"><path d="M42 10H4M12 2 4 10l8 8"/></svg>`;
  const HAND = '<svg class="cw-tip-hand" viewBox="0 0 24 24"><path d="M9 11.2V4a1.6 1.6 0 0 1 3.2 0v6.1l5.9 1.2a2.6 2.6 0 0 1 2.1 2.9l-.7 4.9A3.4 3.4 0 0 1 16.1 22h-4.6c-.9 0-1.8-.4-2.4-1l-4.9-5a1.35 1.35 0 0 1 1.7-2.1L9 15.7z"/></svg>';
  const nav = '<div class="cw-tip-nav"><i></i><i></i><i></i><em></em></div>';
  const frame = (body, around = "") => `${around}<div class="cw-tip-phone"><div class="cw-tip-screen">${body}</div></div>${HAND}`;
  const ART = {
    pages: () => frame(`<div class="cw-tip-pages"><div>${row().repeat(4)}</div><div><div class="cw-tip-covers">${"<i></i>".repeat(6)}</div></div></div>${nav}`, arrow("left") + arrow("right")),
    title: () => frame(`<div class="cw-tip-list">${row()}${row(" is-moving")}${row().repeat(3)}</div><div class="cw-tip-panel"><i></i>${line()}${line("is-short")}${line()}${line("is-short")}</div>`, arrow("left")),
    hold: () => frame(`<div class="cw-tip-covers">${"<i></i>".repeat(4)}<i class="is-held"></i><i></i></div><div class="cw-tip-menu">${line("is-short")}${line()}${line()}${line()}</div>`, '<svg class="cw-tip-ring" viewBox="0 0 40 40"><circle cx="20" cy="20" r="17" pathLength="1"/></svg>'),
    pull: () => frame(`<svg class="cw-tip-spin" viewBox="0 0 24 24"><path d="M19 12a7 7 0 1 1-2.2-5.1M17.5 3v4.4h-4.4"/></svg><div class="cw-tip-list">${row().repeat(5)}</div>`, arrow("down")),
  };
  const TEXT = {
    pages: () => [TH("common.gestures.pages"), TH("common.gestures.pagesText")],
    title: () => [TH("common.gestures.titleName"), TH("common.gestures.titleNameText")],
    hold: () => [TH("common.gestures.hold"), TH("common.gestures.holdText")],
    pull: () => [TH("common.gestures.pull"), TH("common.gestures.pullText")],
  };
  const names = () => (document.getElementById("tab-profile") ? ["pages", "title", "hold", "pull"] : ["pages"]);

  function seen() {
    try { return localStorage.getItem(KEY) === "1"; } catch { return true; }
  }

  function keep() {
    try { localStorage.setItem(KEY, "1"); } catch {}
  }

  function open() {
    if (card || !window.CW?.MobileUI?.openDialog) return;
    stop();
    const tips = names();
    card = document.createElement("dialog");
    card.className = "cw-tips";
    card.dataset.noSwipe = "";
    card.tabIndex = -1;
    card.setAttribute("aria-label", T("common.gestures.title"));
    card.innerHTML = `<button type="button" class="cw-tool-close" aria-label="${TH("common.actions.close")}"><span class="material-symbols-rounded" aria-hidden="true">close</span></button>
      <div class="cw-tips-track">${tips.map((name) => `<section data-tip="${name}"><div class="cw-tip-art" aria-hidden="true">${ART[name]()}</div><h2>${TEXT[name]()[0]}</h2><p>${TEXT[name]()[1]}</p></section>`).join("")}</div>
      <div class="cw-tips-dots" aria-hidden="true">${tips.length > 1 ? "<i></i>".repeat(tips.length) : ""}</div>
      <button type="button" class="cw-tips-next"></button>`;
    const track = card.querySelector(".cw-tips-track");
    const next = card.querySelector(".cw-tips-next");
    const pages = [...track.children];
    const dots = [...card.querySelectorAll(".cw-tips-dots i")];
    let at = -1;
    let moved = 0;
    const go = (index) => {
      if (index === at) return;
      at = index;
      pages.forEach((page, number) => {
        page.classList.toggle("is-on", number === at);
        page.toggleAttribute("inert", number !== at);
        dots[number]?.classList.toggle("is-on", number === at);
      });
      next.textContent = at === pages.length - 1 ? T("common.gestures.done") : T("common.gestures.next");
    };
    track.addEventListener("scroll", () => go(Math.max(0, Math.min(pages.length - 1, Math.round(track.scrollLeft / (track.clientWidth || 1))))), { passive: true });
    next.addEventListener("click", () => {
      if (at === pages.length - 1) return performance.now() - moved > 600 ? card.close() : undefined;
      moved = performance.now();
      track.scrollTo({ left: (at + 1) * track.clientWidth, behavior: still.matches ? "auto" : "smooth" });
    });
    card.querySelector(".cw-tool-close").addEventListener("click", () => card.close());
    card.addEventListener("click", (event) => event.stopPropagation());
    card.addEventListener("close", () => {
      keep();
      card.remove();
      card = null;
    }, { once: true });
    go(0);
    document.body.append(card);
    window.CW.MobileUI.openDialog(card);
    card.focus({ preventScroll: true });
  }

  function free() {
    return phone.matches && coarse.matches && !document.hidden && !!document.getElementById("cw-mobile-bottom-nav")?.getClientRects().length
      && !window.cwIsAuthSetupPending?.() && !document.body.dataset.cxModalOpen && !document.querySelector(BUSY)
      && ![...document.querySelectorAll('[aria-modal="true"]')].some((node) => node.getClientRects().length)
      && !document.activeElement?.matches?.("input, textarea, select, [contenteditable]");
  }

  function wait() {
    clearTimeout(timer);
    timer = setTimeout(() => {
      if (seen()) return stop();
      if (free()) return open();
      wait();
    }, QUIET_MS);
  }

  function stop() {
    clearTimeout(timer);
    for (const name of ["touchstart", "scroll"]) document.removeEventListener(name, wait, true);
  }

  function start() {
    if (seen() || !phone.matches || !coarse.matches) return;
    for (const name of ["touchstart", "scroll"]) document.addEventListener(name, wait, { capture: true, passive: true });
    wait();
  }

  (window.CW ||= {}).GestureTips = { open };
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start, { once: true });
  else start();
})();
