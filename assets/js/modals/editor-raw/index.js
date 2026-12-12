/* assets/js/modals/editor-raw/index.js */
/* CrossWatch - editor record fields modal */

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const _cwV = (() => {
  try { return globalThis.window?.APP_VERSION || globalThis.window?.__CW_VERSION__ || new URL(import.meta.url).searchParams.get("v") || Date.now(); }
  catch { return window.__CW_VERSION__ || Date.now(); }
})();

const _cwVer = (u) => u + (u.includes("?") ? "&" : "?") + "v=" + encodeURIComponent(String(_cwV));

const { escapeHtml } = await import(_cwVer("../core/app-auth-setup.js"));
const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${name}</span>`;

function pretty(value) {
  if (value == null) return "";
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  try { return JSON.stringify(value); }
  catch { return String(value); }
}

function flatten(value, prefix = "") {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return prefix ? [[prefix, value]] : [];
  }
  const rows = [];
  for (const [key, child] of Object.entries(value)) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (child && typeof child === "object" && !Array.isArray(child)) {
      rows.push(...flatten(child, path));
    } else {
      rows.push([path, child]);
    }
  }
  return rows;
}

function labelForSource(source) {
  const s = String(source || "").toLowerCase();
  if (s === "tracker") return T("editor.raw.tracker");
  if (s === "state") return T("editor.raw.state");
  if (s === "manual") return T("editor.raw.manual");
  if (s === "playlist") return T("editor.raw.playlist");
  return T("editor.raw.editor");
}

function grouped(rows) {
  const groups = new Map([["", []]]);
  for (const [path, value] of rows) {
    const cut = path.indexOf(".");
    const group = cut > 0 ? path.slice(0, cut) : "";
    if (!groups.has(group)) groups.set(group, []);
    groups.get(group).push([path, cut > 0 ? path.slice(cut + 1) : path, value]);
  }
  return [...groups].filter(([, list]) => list.length);
}

function groupHtml([group, list]) {
  const label = group ? escapeHtml(group) : TH("editor.raw.fields");
  const rows = list.map(([path, name, value]) => {
    const text = pretty(value);
    return `<div class="cw-raw-row"><dt title="${escapeHtml(path)}">${escapeHtml(name)}</dt><dd${text ? "" : ' class="is-empty"'}>${text ? escapeHtml(text) : "&mdash;"}</dd></div>`;
  }).join("");
  return `<section class="cw-tool-day cw-raw-group"><header><span class="cw-tool-day-tab">${icon(group ? "fingerprint" : "database")}${label}</span><span class="cw-tool-count">${list.length}</span></header><dl class="cw-raw-rows">${rows}</dl></section>`;
}

function view(props = {}) {
  const item = props.item && typeof props.item === "object" ? props.item : {};
  const title = String(props.title || item.title || item.series_title || props.key || T("editor.raw.stored"));
  const source = labelForSource(props.source);
  const kind = String(props.kind || "").trim();
  const key = String(props.key || "").trim();
  const origin = String(props.origin || "").trim();
  const itemRows = flatten(item);
  const existingPaths = new Set(itemRows.map(([path]) => String(path || "")));
  const recordRows = [];
  if (key && !existingPaths.has("key")) recordRows.push(["key", key]);
  if (origin && !existingPaths.has("origin") && !existingPaths.has("_origin")) recordRows.push(["origin", origin]);
  const rows = [...recordRows, ...itemRows];
  const copyText = rows.map(([path, value]) => `${path}: ${pretty(value)}`).join("\n");
  const body = rows.length
    ? grouped(rows).map(groupHtml).join("")
    : `<div class="cw-tool-empty">${icon("database")}<span>${TH("editor.raw.noFields")}</span></div>`;

  return `
    <div class="cw-raw cw-tool">
      <header class="cw-tool-head">
        <span class="cw-tool-icon">${icon("database")}</span>
        <span class="cw-tool-titles"><h2>${escapeHtml(title)}</h2><p>${escapeHtml(source)}${kind ? ` &middot; ${escapeHtml(kind)}` : ""}</p></span>
        <button type="button" class="cw-tool-close" data-close title="${TH("editor.raw.close")}" aria-label="${TH("editor.raw.close")}">${icon("close")}</button>
      </header>
      <div class="cw-tool-body cw-scrollbars">
        ${rows.length ? `<div class="cw-tool-toolbar"><span class="cw-tool-meta">${TH("editor.raw.fieldCount", {count: rows.length})}</span><button type="button" class="cw-btn" data-copy>${icon("content_copy")}<span>${TH("editor.raw.copy")}</span></button></div>` : ""}
        ${body}
        <div class="cw-raw-copy-text" hidden>${escapeHtml(copyText)}</div>
      </div>
    </div>
  `;
}

function setCopyState(btn, glyph, key) {
  btn.innerHTML = `${icon(glyph)}<span>${TH(key)}</span>`;
}

export async function mount(shell, props = {}) {
  shell.classList.add("cw-raw-shell", "cw-page-dialog");
  shell.innerHTML = view(props);
  const root = shell.querySelector(".cw-raw");
  root?.querySelectorAll("[data-close]").forEach((btn) => {
    btn.addEventListener("click", () => window.cxCloseModal?.());
  });
  root?.querySelector("[data-copy]")?.addEventListener("click", async (ev) => {
    const btn = ev.currentTarget;
    const txt = root?.querySelector(".cw-raw-copy-text")?.textContent || "";
    try {
      if (!(await window.cwCopyText?.(txt))) throw new Error("copy failed");
      setCopyState(btn, "check", "editor.raw.copied");
      setTimeout(() => setCopyState(btn, "content_copy", "editor.raw.copy"), 1400);
    } catch {
      setCopyState(btn, "error", "editor.raw.copyFailed");
      setTimeout(() => setCopyState(btn, "content_copy", "editor.raw.copy"), 1600);
    }
  });
}

export function unmount() {}

export default { mount, unmount };
