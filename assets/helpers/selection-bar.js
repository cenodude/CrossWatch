/* assets/helpers/selection-bar.js */
/* CrossWatch - Shared selection count motion and interaction state */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const counts = new WeakMap();
  const animations = new Set();
  const reduced = window.matchMedia("(prefers-reduced-motion: reduce)");
  reduced.addEventListener("change", () => {
    if (reduced.matches) {
      animations.forEach(animation => animation.cancel());
      animations.clear();
    }
  });
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const isIcon = node => node instanceof Element && node.classList.contains("material-symbols-rounded");
  const labelOf = button => button.getAttribute("aria-label") || [...button.childNodes].filter(node => !isIcon(node)).map(node => node.textContent).join("").trim();
  document.addEventListener("click", event => {
    const pick = event.target instanceof Element ? event.target.closest(".cw-selection-pick") : null;
    const bar = pick?.closest(".cw-selection-bar");
    const options = [...(bar?.querySelectorAll(".cw-selection-picks button") || [])];
    if (!options.length || !window.CW?.CardActions?.open) return;
    const count = bar.querySelector(".cw-selection-count strong")?.textContent || "";
    window.CW.CardActions.open(pick, [
      {section: T("common.selection.select")},
      ...options.map(button => ({label: labelOf(button), icon: button.querySelector(".material-symbols-rounded")?.textContent || "", disabled: button.disabled, run: () => button.click()})),
    ], {title: `${count} ${T("common.selection.selected")}`.trim()});
  });
  (window.CW ||= {}).SelectionBar = {
    update(bar, count) {
      if (!bar) return;
      const previous = counts.get(bar);
      counts.set(bar, count);
      bar.inert = !count;
      const label = bar.querySelector(".cw-selection-count strong");
      if (!label || !count || !previous || count === previous || reduced.matches || !bar.getClientRects().length) return;
      label.getAnimations().forEach(animation => animation.cancel());
      const animation = label.animate([{opacity:.4}, {opacity:1}], {duration:160, easing:"ease-out"});
      animations.add(animation);
      animation.finished.catch(() => {}).finally(() => animations.delete(animation));
    }
  };
})();
