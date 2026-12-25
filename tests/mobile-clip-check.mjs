/* tests/mobile-clip-check.mjs */
/* CrossWatch - Finds cut icons, crushed titles and overflow in a rendered page */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

export const mobileClipProblems = page => page.evaluate(() => {
  const width = document.documentElement.clientWidth;
  const found = new Map();
  const name = node => node ? node.tagName.toLowerCase() + (node.id ? `#${node.id}` : "") + (typeof node.className === "string" && node.className.trim() ? `.${node.className.trim().split(/\s+/).slice(0, 2).join(".")}` : "") : "";
  const report = (kind, node, amount) => {
    const key = `${kind} ${name(node.parentElement)} > ${name(node)}`;
    if (!found.has(key)) found.set(key, `${key} (${amount}) "${(node.textContent || "").trim().replace(/\s+/g, " ").slice(0, 40)}"`);
  };
  if (document.documentElement.scrollWidth > width + 1) found.set("page", `page is ${document.documentElement.scrollWidth - width}px too wide`);
  for (const node of document.querySelectorAll("body *")) {
    if ((node.closest("svg") && node.tagName !== "svg") || !node.checkVisibility({checkOpacity: true, checkVisibilityCSS: true})) continue;
    const box = node.getBoundingClientRect();
    const text = [...node.childNodes].some(child => child.nodeType === 3 && child.data.trim());
    if (box.width < 1 || box.height < 1) {
      if (text && box.height > 4) report("no width left for", node, 0);
      continue;
    }
    const icon = node.matches(".material-symbols-rounded");
    const control = icon || node.matches('button,input,select,a[href],svg,[role="img"],[class*="badge"],[class*="pill"],[class*="chip"]');
    const style = getComputedStyle(node);
    if (text && !icon && box.width > 1 && !["visible", "auto", "scroll"].includes(style.overflowX) && node.scrollWidth > node.clientWidth + 1) {
      if (style.textOverflow !== "ellipsis") report("text cut in", node, node.scrollWidth - node.clientWidth);
      else if (node.clientWidth < 48) report("text crushed in", node, node.clientWidth);
    }
    if (text && !icon && style.position === "absolute" && style.overflowY === "visible" && node.scrollHeight > node.clientHeight + 1) report("text wraps out of", node, node.scrollHeight - node.clientHeight);
    if (!control && !text) continue;
    let left = box.left, right = box.right, skipped = false;
    for (let parent = node.parentElement; parent && parent !== document.body; parent = parent.parentElement) {
      const rule = getComputedStyle(parent);
      if (rule.position === "fixed") break;
      if (rule.clipPath === "inset(50%)") { skipped = true; break; }
      if ((/auto|scroll/.test(rule.overflowX) && parent.scrollWidth > parent.clientWidth + 1) || (!control && rule.textOverflow === "ellipsis" && rule.overflowX !== "visible")) { skipped = true; break; }
      if (rule.overflowX === "visible") continue;
      const edge = parent.getBoundingClientRect();
      left = Math.max(left, edge.left);
      right = Math.min(right, edge.right);
    }
    if (skipped) continue;
    const lost = Math.round(box.width - Math.max(0, right - left));
    if (control && lost > 3) report("cut off", node, `${lost} of ${Math.round(box.width)}`);
    if (box.right > width + 2 || box.left < -2) report("off screen", node, Math.round(Math.max(box.right - width, -box.left)));
  }
  return [...found.values()];
});
