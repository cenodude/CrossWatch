/* assets/js/downloads/swipe.js */
/* CrossWatch - Swipe the large artwork card to the next title */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

export function wireStageSwipe(root, move, signal) {
  let swipe = null;
  const end = () => {
    swipe?.card.classList.remove("is-swiping");
    swipe?.card.style.removeProperty("--swipe-x");
    swipe = null;
  };
  root.addEventListener("touchstart", (event) => {
    end();
    const card = event.target.closest?.("[data-no-swipe]");
    if (card?.matches(".dlc-stage,.cw-disc-stage") && window.CW?.MobileUI?.mobile?.() && event.touches.length === 1) swipe = { card, x: event.touches[0].clientX, y: event.touches[0].clientY, dx: 0, on: false };
  }, { passive: true, signal });
  root.addEventListener("touchmove", (event) => {
    if (!swipe || event.touches.length !== 1) return;
    const dx = event.touches[0].clientX - swipe.x;
    const dy = event.touches[0].clientY - swipe.y;
    if (!swipe.on) {
      if (Math.abs(dy) > 10 && Math.abs(dy) >= Math.abs(dx)) return void end();
      if (Math.abs(dx) < 12 || Math.abs(dx) < Math.abs(dy) * 1.5) return;
      swipe.on = true;
      swipe.card.classList.add("is-swiping");
    }
    if (event.cancelable) event.preventDefault();
    swipe.dx = dx;
    swipe.card.style.setProperty("--swipe-x", `${Math.max(-90, Math.min(90, dx * 0.5))}px`);
  }, { passive: false, signal });
  root.addEventListener("touchend", () => {
    const moved = swipe?.on && Math.abs(swipe.dx) >= 60 ? -Math.sign(swipe.dx) : 0;
    end();
    if (moved) move(moved);
  }, { passive: true, signal });
  root.addEventListener("touchcancel", end, { passive: true, signal });
}
