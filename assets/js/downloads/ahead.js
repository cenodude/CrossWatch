/* assets/js/downloads/ahead.js */
/* CrossWatch - Shows an upcoming title in the large artwork card */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const RISE = 550;
const STEP = 70;
const ENTER = 60;
const LEAVE = 120;

export function wireAhead(root, signal) {
  const itemOf = (node) => node?.closest?.(".dlc-ahead>li") || null;
  let on = null;
  let timer = 0;
  let began = 0;

  async function picture(stage, item) {
    if (item.dataset.asked) return;
    item.dataset.asked = "1";
    const img = new Image();
    img.alt = "";
    img.className = "dlc-peek-art";
    img.dataset.place = item.dataset.place;
    img.src = item.dataset.art;
    try {
      await img.decode();
    } catch {
      img.src = item.querySelector("img").src;
      await img.decode().catch(() => {});
    }
    stage.querySelector(".dlc-stage-art").append(img);
    void img.offsetWidth;
    img.classList.toggle("is-on", on === item);
  }

  function show(item) {
    if (item === on) return;
    const stage = (item || on).closest(".dlc-stage");
    on = item;
    stage.classList.toggle("is-peeking", !!item);
    for (const node of stage.querySelectorAll("[data-place]")) node.classList.toggle("is-on", node.dataset.place === item?.dataset.place);
    if (item) void picture(stage, item);
  }

  function soon(item, wait) {
    clearTimeout(timer);
    timer = setTimeout(() => show(item), wait);
  }

  root.addEventListener("pointerover", (event) => {
    const item = event.pointerType === "touch" ? null : itemOf(event.target);
    if (item) soon(item, ENTER);
  }, { signal });
  root.addEventListener("pointerout", (event) => {
    if (event.target.closest(".dlc-ahead") && !event.relatedTarget?.closest?.(".dlc-ahead")) soon(null, LEAVE);
  }, { signal });
  root.addEventListener("focusin", (event) => {
    const item = itemOf(event.target);
    if (item && event.target.matches(":focus-visible")) soon(item, 0);
  }, { signal });
  root.addEventListener("focusout", (event) => {
    if (itemOf(event.target) && !itemOf(event.relatedTarget)) soon(null, LEAVE);
  }, { signal });
  signal?.addEventListener("abort", () => clearTimeout(timer));

  return (slot) => {
    const items = [...slot.querySelectorAll(".dlc-ahead>li")];
    if (!items.length || window.matchMedia("(prefers-reduced-motion:reduce)").matches) return;
    began ||= performance.now();
    const passed = performance.now() - began;
    if (passed > RISE + STEP * items.length) return;
    items.forEach((item, index) => {
      item.animate([{ opacity: 0, translate: "0 26px" }, { opacity: 1, translate: "0 0" }], { duration: RISE, delay: index * STEP, easing: "cubic-bezier(.2,.8,.2,1)", fill: "backwards" }).currentTime = passed;
    });
  };
}
