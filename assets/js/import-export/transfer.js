/* assets/js/import-export/transfer.js */
/* CrossWatch - Shared From and To card, filters and dialogs of the Import and Export page */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const esc = value => String(value ?? "").replace(/[&<>"']/g, char => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[char]);
const icon = name => `<span class="material-symbols-rounded" aria-hidden="true">${name}</span>`;

export function logoHtml(provider, fallback = "hub") {
  const meta = window.CW?.ProviderMeta;
  const src = meta?.logLogoPath?.(provider) || meta?.logoPath?.(provider) || "";
  return src ? `<img src="${esc(src)}" alt="">` : icon(fallback);
}

export function setLogo(node, provider, fallback) {
  const key = String(provider || "");
  if (node.dataset.provider === key) return;
  node.dataset.provider = key;
  node.innerHTML = logoHtml(key, fallback);
}

export const providerName = provider => window.CW?.ProviderMeta?.label?.(provider) || provider;
export const instanceName = (id, label) => id === "default" && /^default$/i.test(label || id) ? T("common.labels.default") : label || id;

export const side = ({id, title, logo, body}) => `<div class="ie-side"><div class="ie-side-head"><span class="ie-side-logo"${id ? ` id="${id}"` : ""}>${logo}</span><h2>${title}</h2></div>${body}</div>`;
export const trackerSide = body => side({title:TH("importExport.page.toTracker"), logo:logoHtml("CROSSWATCH", "monitor"), body});
export const route = (from, to) => `${from}<span class="material-symbols-rounded ie-route-arrow" aria-hidden="true">arrow_forward</span>${to}`;

export const guideButton = (id, label) => `<button type="button" class="ie-link ie-guide-open" id="${id}" aria-haspopup="dialog">${icon("help")}${label}</button>`;
export const guideDialog = (id, title, body) => `<dialog id="${id}" class="cw-page-panel ie-guide" aria-labelledby="${id}-title"><h2 id="${id}-title" tabindex="-1" autofocus>${title}</h2><div class="ie-guide-body">${body}</div><form method="dialog"><button class="ie-button">${TH("common.actions.close")}</button></form></dialog>`;
export function openGuide(dialog) { window.CW?.MobileUI?.openDialog?.(dialog) || dialog.showModal(); }

export function renderChips(host, select, counts) {
  const focused = host.contains(document.activeElement) ? document.activeElement.dataset.filter : null;
  host.innerHTML = [...select.options].filter(entry => entry.value === "all" || entry.value === select.value || counts[entry.value]).map(entry => {
    const active = entry.value === select.value;
    return `<button type="button" class="${active ? "active" : ""}" data-filter="${esc(entry.value)}" aria-pressed="${active}"><span>${esc(entry.textContent)}</span><strong>${Number(counts[entry.value] || 0).toLocaleString(I18N()?.locale)}</strong></button>`;
  }).join("");
  if (focused) host.querySelector(`[data-filter="${focused}"]`)?.focus({preventScroll:true});
}

export function pickChip(button, select) {
  if (select.value === button.dataset.filter) return;
  select.value = button.dataset.filter;
  select.dispatchEvent(new Event("change", {bubbles:true}));
}

export function dateText(value) {
  const text = String(value || "");
  const day = /^\d{4}-\d{2}-\d{2}$/.test(text);
  const date = new Date(day ? `${text}T00:00:00` : text);
  if (Number.isNaN(date.getTime())) return text;
  return I18N()?.date?.(date, {dateStyle:"medium", ...(day ? {} : {timeStyle:"short"})}) ?? text;
}
