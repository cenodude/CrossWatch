/* assets/js/downloads/ahead.js */
/* CrossWatch - Shows an upcoming title in the large artwork card */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const RISE = 550;
const STEP = 70;
const ENTER = 90;
const LEAVE = 120;

export function wireAhead(root, signal) {
  const itemOf = (node) => node?.closest?.(".dlc-ahead>li") || null;
  const pictures = new WeakMap();
  let on = null;
  let lifted = null;
  let timer = 0;
  let began = 0;

  async function load(item) {
    const img = new Image();
    img.alt = "";
    img.className = "dlc-peek-art";
    img.src = item.dataset.art;
    try {
      await img.decode();
    } catch {
      img.src = item.querySelector("img").src;
      await img.decode().catch(() => {});
    }
    img.addEventListener("transitionend", () => {
      if (img.classList.contains("is-on") && !img.nextElementSibling) for (const other of img.parentElement.querySelectorAll(".dlc-peek-art.is-on")) other.classList.toggle("is-on", other === img);
    });
    return img;
  }

  function picture(item) {
    if (!pictures.has(item)) pictures.set(item, load(item));
    return pictures.get(item);
  }

  async function paint(stage, item) {
    const img = await picture(item);
    if (on !== item) return;
    if (img.classList.contains("is-on")) {
      for (let above = img.nextElementSibling; above; above = above.nextElementSibling) above.classList.remove("is-on");
    } else {
      if (!img.isConnected || img.nextElementSibling) {
        stage.querySelector(".dlc-stage-art").append(img);
        void img.offsetWidth;
      }
      img.classList.add("is-on");
    }
    for (const near of [item.nextElementSibling, item.previousElementSibling]) if (near) void picture(near);
  }

  function lift(item) {
    if (item === lifted) return;
    const strip = (item || lifted).parentElement;
    const place = item ? [...strip.children].indexOf(item) : -1;
    lifted = item;
    strip.classList.toggle("is-lifted", !!item);
    [...strip.children].forEach((node, index) => {
      node.classList.toggle("is-on", index === place);
      node.classList.toggle("is-before", index < place);
    });
  }

  function show(item) {
    lift(item);
    if (item === on) return;
    const stage = (item || on).closest(".dlc-stage");
    on = item;
    stage.classList.toggle("is-peeking", !!item);
    for (const node of stage.querySelectorAll(".dlc-peek")) node.classList.toggle("is-on", node.dataset.place === item?.dataset.place);
    if (item) void paint(stage, item);
    else for (const img of stage.querySelectorAll(".dlc-peek-art")) img.classList.remove("is-on");
  }

  function soon(item, wait) {
    clearTimeout(timer);
    timer = setTimeout(() => show(item), wait);
  }

  root.addEventListener("pointerover", (event) => {
    const item = event.pointerType === "touch" ? null : itemOf(event.target);
    if (!item) return;
    lift(item);
    void picture(item);
    soon(item, ENTER);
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
