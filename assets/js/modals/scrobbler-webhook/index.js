/* CrossWatch - Scrobbler Webhook Modal */
import { createIdentityMap, identityMapSupported } from "../core/identity-map.js";
const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const label = (v) => window.CW?.ProviderMeta?.label?.(v) || ({ plex: "Plex", jellyfin: "Jellyfin", emby: "Emby", trakt: "Trakt", simkl: "SIMKL", mdblist: "MDBList", crosswatch: "CrossWatch", floppy: "Floppy", punchplay: "PunchPlay", bingebase: "BingeBase", flicklist: "FlickList", wetrakr: "WeTrakr", movieparadise: "Movie Paradise", anilist: "AniList", myanimelist: "MyAnimeList", kitsu: "Kitsu", scrob: "Scrob" }[String(v || "").toLowerCase()] || String(v || "").toUpperCase());
const sinks = ["myanimelist", "kitsu", "plex", "jellyfin", "emby", "kodi", "crosswatch", "trakt", "simkl", "mdblist", "floppy", "punchplay", "bingebase", "flicklist", "wetrakr", "movieparadise", "anilist", "scrob", "silo", "tofa"];
const ratingSinks = ["kitsu", "myanimelist", "crosswatch", "trakt", "simkl", "mdblist", "floppy", "punchplay", "flicklist", "wetrakr", "movieparadise", "anilist", "scrob", "silo"];
const webhookSources = new Set(["plex", "jellyfin", "emby"]);
const animeMappingSinks = new Set(["crosswatch", "simkl"]);
const mediaSinks = new Set(["plex", "jellyfin", "emby", "kodi"]);
const matchUserServers = new Set(["plex", "jellyfin", "emby"]);
function webhookMatchUsersSupported(sink, sinkInst) {
  const src = currentSource();
  return matchUserServers.has(String(sink || "").toLowerCase()) && matchUserServers.has(String(src?.provider || "").toLowerCase()) && identityMapSupported(src.provider, src.instance, sink, sinkInst);
}

let identityMap = null;
const identityDrafts = new Map();

function identityDraftKey(sink, sinkInst) {
  const src = currentSource();
  return `${String(src.provider || "").toLowerCase()}:${normInst(src.instance)}:${String(sink || "").toLowerCase()}:${normInst(sinkInst)}`;
}

function identityDraft(sink, sinkInst) {
  const key = identityDraftKey(sink, sinkInst);
  if (!identityDrafts.has(key)) {
    const s = settings();
    const cur = selectedWebhook();
    const same = String(cur.sink || "").toLowerCase() === sink && normInst(cur.sink_instance) === normInst(sinkInst);
    const on = same && s.match_users && typeof s.match_users === "object" ? s.match_users[sink] === true : false;
    const map = same && s.user_matches && typeof s.user_matches === "object" ? s.user_matches[sink] || {} : {};
    identityDrafts.set(key, { enabled: on, mapping: { ...map } });
  }
  return identityDrafts.get(key);
}

function mountIdentityMap() {
  const host = root?.querySelector("#scw-identities");
  if (!host) { identityMap = null; return; }
  const src = currentSource();
  const sink = selectedSinkKey();
  const sinkInst = selectedSinkInstance(sink);
  const d = identityDraft(sink, sinkInst);
  const users = splitValues(root.querySelector("#scw-users")?.value);
  identityMap = createIdentityMap(host, {
    source: src.provider,
    sourceInstance: src.instance,
    target: sink,
    targetInstance: sinkInst,
    exclude: props.mode === "edit" ? `webhook:${String(src.provider || "").toLowerCase()}:${normInst(src.instance)}:${sink}` : "",
    intro: T("scrobbler.routeModal.identityIntro", {provider: label(sink)}),
    note: users.length ? T("scrobbler.webhookModal.userFilterNote") : "",
    enabled: d.enabled,
    mapping: d.mapping,
    onChange: (v) => { d.enabled = v.enabled; d.mapping = v.mapping; },
  });
}

function flashCopied(btn) {
  if (!btn) return;
  if (btn.__cwCopyTimer) clearTimeout(btn.__cwCopyTimer);
  if (!btn.dataset.copyIcon) btn.dataset.copyIcon = (btn.textContent || "content_copy").trim();
  btn.textContent = "check";
  btn.classList.add("is-copied");
  btn.__cwCopyTimer = setTimeout(() => {
    btn.textContent = btn.dataset.copyIcon || "content_copy";
    btn.classList.remove("is-copied");
    delete btn.dataset.copyIcon;
    btn.__cwCopyTimer = 0;
  }, 1400);
}

let root = null;
let props = {};
let saving = false;
let destructive = "";
let dangerTimer = 0;
let originalSink = "";
let activeTab = "source";
let modalKey = "";
const lastTab = {};
let boundRoot = null;
let clickHandler = null;
let changeHandler = null;
let userProfiles = [];
let selectedUserProfileId = "";
let destinationState = null;
const destinationLibraries = new Map();

function detachHandlers() {
  if (boundRoot?.__cwScrobblerWebhookAbort) {
    try { boundRoot.__cwScrobblerWebhookAbort.abort(); } catch {}
    delete boundRoot.__cwScrobblerWebhookAbort;
  }
  if (boundRoot && clickHandler) boundRoot.removeEventListener("click", clickHandler);
  if (boundRoot && changeHandler) boundRoot.removeEventListener("change", changeHandler);
  boundRoot = null;
  clickHandler = null;
  changeHandler = null;
}

async function api(url, body) {
  const res = await fetch(url, {
    method: "POST",
    credentials: "same-origin",
    cache: "no-store",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data?.ok === false) {
    const err = new Error(data?.error || `HTTP ${res.status}`);
    err.payload = data;
    throw err;
  }
  return data;
}

async function loadUserProfiles() {
  try {
    const res = await fetch("/api/user-profiles", { cache: "no-store", credentials: "same-origin" });
    const data = res.ok ? await res.json() : {};
    const rows = Array.isArray(data?.items) ? data.items : [];
    userProfiles = rows
      .map((row) => ({
        id: String(row?.id || "").trim(),
        label: String(row?.label || row?.id || "").trim(),
        instances: row?.instances && typeof row.instances === "object" ? row.instances : {},
      }))
      .filter((row) => row.id && row.label);
  } catch {
    userProfiles = [];
  }
}

function allProfiles() {
  return (props.overview?.eligible_sources || []).flatMap((group) => {
    const provider = String(group.provider || "").toLowerCase();
    if (!webhookSources.has(provider)) return [];
    return (group.profiles || []).filter((x) => x.eligible).map((x) => ({ ...x, provider: x.provider || provider }));
  });
}

function sinkProfiles(sink) {
  const group = (props.overview?.destination_availability || []).find((x) => x.provider === sink);
  const source = selectedWebhook();
  return (group?.profiles || []).filter((x) => x.configured && !(sink === source.provider && normInst(x.instance) === normInst(source.provider_instance)));
}

function selectedWebhook() {
  if (props.webhook) return props.webhook;
  const first = allProfiles()[0] || { provider: "plex", instance: "default" };
  return {
    provider: first.provider,
    provider_instance: first.instance,
    enabled: true,
    endpoint_url: "",
    sink: "",
    sink_instance: "",
    effective_settings: {},
    explicit_settings: {},
  };
}

function explicitHas(key) {
  return Object.prototype.hasOwnProperty.call(selectedWebhook().explicit_settings || {}, key);
}

function filterKey(provider) {
  return provider === "plex" ? "filters_plex" : provider === "jellyfin" ? "filters_jellyfin" : "filters_emby";
}

function valuesText(values) {
  return (Array.isArray(values) ? values : []).join("\n");
}

function splitValues(text) {
  return String(text || "").split(/[\n,]/).map((x) => x.trim()).filter(Boolean);
}

function appendListValue(id, value) {
  const el = root?.querySelector(`#${id}`);
  const next = String(value || "").trim();
  if (!el || !next) return;
  const values = splitValues(el.value);
  if (!values.some((x) => x.toLowerCase() === next.toLowerCase())) values.push(next);
  el.value = values.join("\n");
}

function currentSource() {
  const current = selectedWebhook();
  if (props.mode === "edit") {
    return {
      provider: String(current.provider || ""),
      instance: String(current.provider_instance || "default"),
    };
  }
  return {
    provider: String(root?.querySelector("#scw-source-provider")?.value || current.provider || ""),
    instance: String(root?.querySelector("#scw-source-instance")?.value || current.provider_instance || "default"),
  };
}

async function pickUser(btn, keepTab = currentActiveTab()) {
  activeTab = normalizeActiveTab(keepTab);
  if (!window.cwMediaUserPicker?.open) return;
  const source = currentSource();
  if (!source.provider) return;
  window.cwMediaUserPicker.open({
    provider: source.provider,
    instance: source.instance,
    anchorEl: btn,
    title: T("scrobbler.routeModal.pickUser", {provider: label(source.provider)}),
    overlay: false,
    onPick: (user) => appendListValue("scw-users", user.name || user.id),
  });
  preserveVisiblePanel(keepTab);
}

async function fetchServerUuid(targetId, btn, keepTab = currentActiveTab()) {
  activeTab = normalizeActiveTab(keepTab);
  const source = currentSource();
  if (source.provider !== "plex" || saving) return;
  const labelEl = btn?.querySelector("span:not(.material-symbols-rounded)");
  const old = labelEl?.textContent;
  if (btn) {
    btn.disabled = true;
    if (labelEl) labelEl.textContent = T("scrobbler.routeModal.fetching");
  }
  try {
    const res = await fetch(`/api/plex/server_uuid?instance=${encodeURIComponent(source.instance)}`, { cache: "no-store", credentials: "same-origin" });
    const data = await res.json().catch(() => ({}));
    if (!res.ok || data?.ok === false) throw new Error(data?.error || data?.message || `HTTP ${res.status}`);
    appendListValue(targetId, data.server_uuid);
    preserveVisiblePanel(keepTab);
  } catch (err) {
    render([{ message: err.message || T("scrobbler.routeModal.uuidFailed") }]);
    preserveVisiblePanel(keepTab);
  } finally {
    if (btn && root?.contains(btn)) {
      btn.disabled = false;
      if (labelEl) labelEl.textContent = old || T("scrobbler.routeModal.fetch");
    }
  }
}

function settings() {
  return selectedWebhook().effective_settings || {};
}

function globalAnimeMappingEnabled() {
  return !!props.overview?.source_state?.global_anime_mapping_enabled;
}

function webhookAnimeMappingEnabled(sink) {
  const key = String(sink || "").toLowerCase();
  const s = settings();
  return !!s[`anime_mapping_${key}`];
}

function sourceProviders() {
  const out = [];
  for (const p of allProfiles()) if (!out.includes(p.provider)) out.push(p.provider);
  return out;
}

function sourceProfiles(provider) {
  return allProfiles().filter((p) => p.provider === provider);
}

function sourceProviderSelect(current) {
  const provs = sourceProviders().sort((a, b) => label(a).localeCompare(label(b), undefined, { sensitivity: "base", numeric: true }));
  const dis = props.mode === "edit" ? "disabled" : "";
  if (!provs.length) return `<select class="input" id="scw-source-provider" disabled><option value="">${TH("scrobbler.webhookModal.noMedia")}</option></select>`;
  return `<select class="input" id="scw-source-provider" ${dis}>${provs.map((p) => `<option value="${esc(p)}" ${p === current.provider ? "selected" : ""}>${esc(label(p))}</option>`).join("")}</select>`;
}

function sourceProfileSelect(provider, currentInst) {
  const list = sourceProfiles(provider).sort((a, b) => profileOptionLabel(a).localeCompare(profileOptionLabel(b), undefined, { sensitivity: "base", numeric: true }));
  const dis = props.mode === "edit" ? "disabled" : "";
  const cur = String(currentInst || "default");
  if (!list.length) return `<select class="input" id="scw-source-instance" ${dis}><option value="default">${TH("scrobbler.routeModal.default")}</option></select>`;
  return `<select class="input" id="scw-source-instance" ${dis}>${list.map((p) => `<option value="${esc(p.instance)}" title="${esc(p.instance)}" ${p.instance === cur ? "selected" : ""}>${esc(profileOptionLabel(p))}</option>`).join("")}</select>`;
}

function profileLabel(provider, instance) {
  const p = allProfiles().find((x) => x.provider === provider && x.instance === instance);
  return profileOptionLabel(p || { instance });
}

function profileOptionLabel(profile) {
  const label = String(profile?.display_label || profile?.label || profile?.profile_label || profile?.sink_label || "").trim();
  return label || profileName(profile?.instance);
}

function profileName(instance) {
  const value = String(instance || "").trim();
  if (!value || value === "default") return T("scrobbler.routeModal.default");
  return value;
}

function userProfileField() {
  const current = String(selectedUserProfileId || selectedWebhook()?.user_profile_id || selectedWebhook()?.profile_id || "");
  if (!current) return "";
  const profile = userProfiles.find((p) => p.id === current);
  if (!profile || !profileCanOwnWebhook(profile, selectedWebhook())) return "";
  return `<div class="scrm-profile-row">${fieldIcon("account_circle", T("scrobbler.routeModal.assignedProfile"), `<div class="scrm-profile-display" aria-label="${TH("scrobbler.routeModal.assignedProfile")}"><span>${esc(profile.label)}</span></div>`)}</div>`;
}

function profileInstanceValues(profile, provider) {
  const key = String(provider || "").toUpperCase();
  const raw = profile?.instances?.[key];
  return (Array.isArray(raw) ? raw : [raw]).map((x) => String(x || "").trim()).filter(Boolean);
}

function profileCanOwnWebhook(profile, webhook) {
  if (!profile || !webhook) return false;
  const provider = String(webhook.provider || "");
  const sink = String(webhook.sink || selectedSinkKey() || "");
  const providerInst = String(webhook.provider_instance || "default").trim() || "default";
  const sinkInst = String(webhook.sink_instance || selectedSinkInstance(sink) || "default").trim() || "default";
  if (!provider || !sink) return false;
  return profileInstanceValues(profile, provider).includes(providerInst) && profileInstanceValues(profile, sink).includes(sinkInst);
}

function normInst(v) {
  return String(v == null ? "default" : v).trim().toLowerCase() || "default";
}

function duplicateWebhook(current) {
  const p = String(current.provider || "").toLowerCase();
  const i = normInst(current.provider_instance);
  const s = String(selectedSinkKey() || "").toLowerCase();
  const orig = String(originalSink || "").toLowerCase();
  return (props.overview?.webhooks || []).some((x) =>
    String(x.provider || "").toLowerCase() === p &&
    normInst(x.provider_instance) === i &&
    String(x.sink || "").toLowerCase() === s &&
    !(props.mode === "edit" && String(x.sink || "").toLowerCase() === orig)
  );
}

function logo(provider) {
  return window.CW?.ProviderMeta?.logoPath?.(provider) || "";
}

function providerIcon(provider) {
  const src = logo(provider);
  return src ? `<img src="${esc(src)}" alt="">` : `<span>${esc(label(provider).slice(0, 1))}</span>`;
}

function providerClass(provider) {
  return `provider-${esc(String(provider || "").toLowerCase())}`;
}

function cssUrl(value) {
  return String(value || "").replace(/['"\\\n\r\f]/g, "");
}

function cssRgb(value, fallback = "95,141,255") {
  const rgb = String(value || "").trim();
  return /^(?:\d{1,3}\s*,\s*){2}\d{1,3}$/.test(rgb) ? rgb : fallback;
}

function providerRgb(provider) {
  return cssRgb(window.CW?.ProviderMeta?.tone?.(provider)?.rgb);
}

function providerCardAttrs(provider) {
  const src = cssUrl(logo(provider));
  const styles = [`--scrm-provider-rgb:${providerRgb(provider)}`];
  if (src) styles.push(`--scrm-provider-watermark:url('${esc(src)}')`);
  const style = ` style="${styles.join(";")}"`;
  return `class="scrm-provider-card ${providerClass(provider)}"${style}`;
}

function modalAttrs(provider) {
  const rgb = providerRgb(provider);
  return `class="cx-card scrm-modal scwm-modal ${providerClass(provider)}" style="--scrm-c1:${rgb};--scrm-c2:${rgb}"`;
}

function modalTitle() {
  return props.mode === "create" ? T("scrobbler.webhookModal.add") : T("scrobbler.webhookModal.edit");
}

function navButton(key, icon, title, copy) {
  return `<button type="button" class="cw-subtile scrm-nav-item ${activeTab === key ? "active" : ""}" data-tab="${esc(key)}" aria-selected="${activeTab === key ? "true" : "false"}"><span class="material-symbols-rounded cw-connection-nav-icon">${esc(icon)}</span><span class="cw-connection-nav-copy"><strong>${esc(title)}</strong><small>${esc(copy)}</small></span><span class="material-symbols-rounded cw-connection-nav-chev">chevron_right</span></button>`;
}

function field(labelText, html, extra = "") {
  return `<label class="scrm-field ${extra}"><span>${esc(labelText)}</span>${html}</label>`;
}

function sinksUsedBySource() {
  const cur = selectedWebhook();
  const p = String(cur.provider || "").toLowerCase();
  const i = normInst(cur.provider_instance);
  return new Set((props.overview?.webhooks || [])
    .filter((w) => String(w.provider || "").toLowerCase() === p && normInst(w.provider_instance) === i && normInst(w.sink) !== normInst(originalSink))
    .map((w) => String(w.sink || "").toLowerCase()));
}

function sourceProviderKey() {
  return String(selectedWebhook().provider || "").toLowerCase();
}

function availableSinks() {
  return sinks.filter((s) => sinkProfiles(s).length > 0);
}

function availableRatingSinks() {
  const self = sourceProviderKey();
  return ratingSinks.filter((s) => s !== self && sinkProfiles(s).length > 0);
}

function visibleRatingSinks(selected = []) {
  const self = sourceProviderKey();
  const available = availableRatingSinks();
  const selectedList = selected.map((x) => String(x || "").toLowerCase()).filter((x) => ratingSinks.includes(x) && x !== self);
  return [...selectedList.filter((x) => !available.includes(x)), ...available]
    .sort((a, b) => label(a).localeCompare(label(b), undefined, { sensitivity: "base", numeric: true }));
}

function selectedSinkKey() {
  const cur = selectedWebhook();
  const current = String(cur.sink || "").toLowerCase();
  if (current && sinkProfiles(current).length) return current;
  const used = sinksUsedBySource();
  const available = availableSinks();
  return available.find((s) => !used.has(s)) || available[0] || "";
}

function selectedSinkInstance(sink) {
  const cur = selectedWebhook();
  if (String(cur.sink || "").toLowerCase() === sink && sinkProfiles(sink).some((p) => normInst(p.instance) === normInst(cur.sink_instance))) return String(cur.sink_instance);
  return String(sinkProfiles(sink)[0]?.instance || "");
}

function sinkSelect(current) {
  const available = availableSinks().sort((a, b) => label(a).localeCompare(label(b), undefined, { sensitivity: "base", numeric: true }));
  if (!available.length) return `<option value="" selected disabled>${TH("scrobbler.routeModal.noDestination")}</option>`;
  return available.map((s) => `<option value="${esc(s)}" ${s === current ? "selected" : ""}>${esc(label(s))}</option>`).join("");
}

function sinkProfileSelect(sink, currentInst) {
  const profiles = sinkProfiles(sink).sort((a, b) => profileOptionLabel(a).localeCompare(profileOptionLabel(b), undefined, { sensitivity: "base", numeric: true }));
  if (!profiles.length) return `<option value="" selected disabled>${TH("scrobbler.routeModal.noInstance")}</option>`;
  const cur = String(currentInst || "default");
  return profiles.map((p) => `<option value="${esc(p.instance)}" title="${esc(p.instance)}" ${p.instance === cur ? "selected" : ""}>${esc(profileOptionLabel(p))}</option>`).join("");
}

function endpointBlock(current) {
  return `
    <div class="scrm-provider-card scwm-endpoint-card">
      <div class="scrm-card-head"><span class="scrm-provider-mark"><span class="material-symbols-rounded">link</span></span><div><strong>${TH("scrobbler.webhookModal.endpointUrl")}</strong><small>${TH("scrobbler.webhookModal.useUrlIn", {provider: label(current.provider)})}</small></div></div>
      <div class="scrm-endpoint scwm-endpoint">
        ${current.endpoint_url ? `<input type="text" readonly value="${esc(current.endpoint_url)}" title="${esc(current.endpoint_url)}" aria-label="${TH("scrobbler.webhookModal.endpointUrl")}" spellcheck="false" data-copy-field>` : "<code>" + TH("scrobbler.webhookModal.savedUrl") + "</code>"}
        <button type="button" class="btn small sc2-icon-btn material-symbols-rounded" data-copy="${esc(current.endpoint_url || "")}" title="${TH("scrobbler.routeModal.copyUrl")}">content_copy</button>
        <button type="button" class="btn small danger sc2-icon-btn cw-danger-confirm" data-regenerate title="${TH("scrobbler.page.regenHint")}"><span class="material-symbols-rounded">sync_lock</span></button>
      </div>
    </div>
  `;
}

function journeyHelp(key) {
  const url = window.CW?.HelpLinks?.url?.(key) || "";
  if (!url) return "";
  return `<a class="scrm-journey-help" href="${esc(url)}" target="_blank" rel="noopener noreferrer" aria-label="${TH("scrobbler.routeModal.openGuide")}" title="${TH("scrobbler.routeModal.openGuide")}"><span class="material-symbols-rounded" aria-hidden="true">help</span></a>`;
}

function fieldIcon(icon, labelText, html) {
  return `<label class="scrm-field scrm-field-row" title="${esc(labelText)}"><span class="material-symbols-rounded scrm-field-ico" aria-hidden="true">${esc(icon)}</span>${html}</label>`;
}

function sourcePanel(current) {
  const sink = selectedSinkKey();
  const sinkInst = selectedSinkInstance(sink);
  const sinkDisabled = sink ? "" : "disabled";
  return `
    <section class="scrm-panel ${activeTab === "source" ? "active" : ""}" data-panel="source">
      <div class="scrm-journey scrm-journey-compact">
        <span class="material-symbols-rounded scrm-journey-icon">webhook</span>
        <div><strong>${TH("scrobbler.webhookModal.attach")}</strong><p>${TH("scrobbler.webhookModal.attachHint")}</p></div>
        ${journeyHelp("scrobbler-webhooks")}
      </div>
      ${userProfileField()}
      <div class="scrm-route-grid">
        <div ${providerCardAttrs(current.provider)}>
          <div class="scrm-card-head"><span class="scrm-provider-mark">${providerIcon(current.provider)}</span><div><strong>${TH("scrobbler.routeModal.source")}</strong><small>${esc(label(current.provider))}</small></div></div>
          <div class="scrm-fields">
            ${fieldIcon("dns", T("scrobbler.webhookModal.mediaServer"), sourceProviderSelect(current))}
            ${fieldIcon("badge", T("scrobbler.routeModal.profile"), sourceProfileSelect(current.provider, current.provider_instance))}
          </div>
        </div>
        <div class="scrm-route-arrow"><span class="material-symbols-rounded">arrow_forward</span></div>
        <div ${providerCardAttrs(sink)}>
          <div class="scrm-card-head"><span class="scrm-provider-mark">${providerIcon(sink)}</span><div><strong>${TH("scrobbler.routeModal.destination")}</strong><small>${esc(label(sink))}</small></div></div>
          <div class="scrm-fields">
            ${fieldIcon("gps_fixed", T("scrobbler.webhookModal.tracker"), `<select class="input" id="scw-sink" ${sinkDisabled}>${sinkSelect(sink)}</select>`)}
            ${fieldIcon("badge", T("scrobbler.routeModal.profile"), `<select class="input" id="scw-sink-instance" ${sinkDisabled}>${sinkProfileSelect(sink, sinkInst)}</select>`)}
          </div>
        </div>
      </div>
      ${webhookMatchUsersSupported(sink, sinkInst) ? `<div id="scw-identities" class="scrm-identities"></div>` : ""}
      ${endpointBlock(current)}
    </section>
  `;
}

async function addFilterEntry(id, addLabel) {
  const ta = root?.querySelector(`#${id}`);
  if (!ta) return;
  const val = ((await (window.CW?.MobileUI?.prompt || window.prompt)(T("scrobbler.routeModal.addPrompt", {what: addLabel}))) || "").trim();
  if (val) {
    const lines = ta.value.split("\n").map((s) => s.trim()).filter(Boolean);
    if (!lines.some((l) => l.toLowerCase() === val.toLowerCase())) lines.push(val);
    ta.value = lines.join("\n");
  }
  ta.focus();
}

function filterRow(o) {
  const dot = o.dot ? `<i class="scrm-dot ${o.dot}"></i>` : "";
  const addLabel = o.addLabel || "entry";
  const action = o.actionAttr
    ? `<button type="button" class="scwm-filter-icon material-symbols-rounded" ${o.actionAttr} title="${esc(o.actionTitle)}" aria-label="${esc(o.actionTitle)}">${o.actionIcon}</button>`
    : "";
  return `
    <div class="scrm-filter-row">
      <div class="scrm-filter-row-copy"><strong>${dot}${esc(o.title)}</strong><small>${esc(o.subtitle)}</small></div>
      <textarea class="input scrm-filter-text" id="${o.id}" placeholder="${esc(o.placeholder)}">${esc(o.value)}</textarea>
      <div class="scrm-filter-tools">
        <button type="button" class="scwm-filter-icon material-symbols-rounded" data-add-filter="${o.id}" data-add-label="${esc(addLabel)}" title="Add ${esc(addLabel)}" aria-label="Add ${esc(addLabel)}">add</button>
        ${action}
        <button type="button" class="scwm-filter-icon material-symbols-rounded" data-clear-filter="${o.id}" title="${TH("scrobbler.routeModal.clear")}" aria-label="${TH("scrobbler.routeModal.clear")}">close</button>
      </div>
    </div>`;
}

function filtersPanel(provider, filt) {
  const isPlex = provider === "plex";
  const rows = [filterRow({ title: T("scrobbler.routeModal.userWhitelist"), subtitle: T("scrobbler.webhookModal.userWhitelistHint"), id: "scw-users", value: valuesText(filt.username_whitelist), placeholder: T("scrobbler.routeModal.oneUsername"), addLabel: T("scrobbler.routeModal.what.username"), actionAttr: "data-pick-user", actionIcon: "person_search", actionTitle: T("scrobbler.routeModal.findUsers") })];
  if (isPlex) {
    rows.push(filterRow({ title: T("scrobbler.routeModal.uuidAllow"), subtitle: T("scrobbler.routeModal.uuidAllowHint"), id: "scw-allow", value: valuesText(filt.server_uuid_whitelist || (filt.server_uuid ? [filt.server_uuid] : [])), placeholder: T("scrobbler.routeModal.oneUuid"), dot: "scrm-dot-allow", addLabel: T("scrobbler.routeModal.what.uuid"), actionAttr: `data-fetch-uuid="scw-allow"`, actionIcon: "search", actionTitle: T("scrobbler.routeModal.fetchUuid") }));
    rows.push(filterRow({ title: T("scrobbler.routeModal.uuidBlock"), subtitle: T("scrobbler.routeModal.uuidBlockHint"), id: "scw-block", value: valuesText(filt.server_uuid_blacklist), placeholder: T("scrobbler.routeModal.oneUuid"), dot: "scrm-dot-block", addLabel: T("scrobbler.routeModal.what.uuid"), actionAttr: `data-fetch-uuid="scw-block"`, actionIcon: "search", actionTitle: T("scrobbler.routeModal.fetchUuid") }));
  }
  rows.push(filterRow({ title: T("scrobbler.routeModal.ignorePaths"), subtitle: T("scrobbler.routeModal.ignorePathsHint"), id: "scw-ignore-paths", value: valuesText(filt.ignored_path_prefixes), placeholder: T("scrobbler.routeModal.onePath"), dot: "scrm-dot-block", addLabel: T("scrobbler.routeModal.what.path") }));
  rows.push(filterRow({ title: T("scrobbler.routeModal.ignorePatterns"), subtitle: T("scrobbler.routeModal.ignorePatternsHint"), id: "scw-ignore-patterns", value: valuesText(filt.ignored_filename_patterns), placeholder: "{edition-Trailer}", dot: "scrm-dot-block", addLabel: T("scrobbler.routeModal.what.pattern") }));
  rows.push(filterRow({ title: T("scrobbler.routeModal.ignoreEditions"), subtitle: T("scrobbler.routeModal.ignoreEditionsHint"), id: "scw-ignore-editions", value: valuesText(filt.ignored_editions), placeholder: "Trailer", dot: "scrm-dot-block", addLabel: T("scrobbler.routeModal.what.edition") }));
  return `
    <section class="scrm-panel ${activeTab === "filters" ? "active" : ""}" data-panel="filters">
      <div class="scrm-journey scrm-journey-compact">
        <span class="material-symbols-rounded scrm-journey-icon">filter_alt</span>
        <div><strong>${TH("scrobbler.webhookModal.filterTitle")}</strong><p>${TH("scrobbler.webhookModal.filterHint")}</p></div>
        ${journeyHelp("scrobbler-filters")}
      </div>
      <div class="scrm-filter-rows">${rows.join("")}</div>
      <label class="scrm-toggle-row"><span class="scrm-toggle-copy"><span class="material-symbols-rounded">movie_filter</span><span><strong>${TH("scrobbler.routeModal.agregarr")}</strong><small>${TH("scrobbler.routeModal.agregarrHint")}</small></span></span><span class="scrm-switch"><input type="checkbox" id="scw-ignore-agregarr" ${filt.ignore_agregarr_trailers ? "checked" : ""}><span class="scrm-switch-track"></span></span></label>
      <label class="scrm-toggle-row"><span class="scrm-toggle-copy"><span class="material-symbols-rounded">star</span><span><strong>${TH("scrobbler.routeModal.specials")}</strong><small>${TH("scrobbler.routeModal.specialsHint")}</small></span></span><span class="scrm-switch"><input type="checkbox" id="scw-ignore-specials" ${filt.ignore_specials ? "checked" : ""}><span class="scrm-switch-track"></span></span></label>
    </section>
  `;
}

function globalRatingTargets() {
  const g = props.overview?.source_state?.global_plex_ratings || {};
  return availableRatingSinks().filter((s) => g[s]);
}

function ratingsPanel(provider, ratingsTargets) {
  if (provider !== "plex") return "";
  const targets = visibleRatingSinks(ratingsTargets);
  const globalTargets = globalRatingTargets();
  const globalWarn = globalTargets.length
    ? `<div class="scrm-note is-warn"><span class="material-symbols-rounded">warning</span><span>${TH("scrobbler.webhookModal.globalRatings", {targets: globalTargets.map(label).join(", ")})}</span></div>`
    : "";
  return `
    <section class="scrm-panel ${activeTab === "ratings" ? "active" : ""}" data-panel="ratings">
      <div class="scrm-journey scrm-journey-compact">
        <span class="material-symbols-rounded scrm-journey-icon">star</span>
        <div><strong>${TH("scrobbler.webhookModal.plexRatings")}</strong><p>${TH("scrobbler.webhookModal.plexRatingsHint")}</p></div>
      </div>
      ${globalWarn}
      <div class="scrm-targets">${targets.length ? targets.map((sink) => {
        const configured = sinkProfiles(sink).length > 0;
        return `<label class="scrm-target${configured ? "" : " is-unconfigured"}"><input type="checkbox" data-rating="${esc(sink)}" ${ratingsTargets.includes(sink) ? "checked" : ""}><span class="scrm-target-mark">${providerIcon(sink)}</span><span>${esc(label(sink))}${configured ? "" : " - not configured"}</span></label>`;
      }).join("") : `<span class="scrm-muted">${TH("scrobbler.routeModal.noRatingDest")}</span>`}</div>
    </section>
  `;
}

function anilistMappingHint(animeGlobalOn) {
  return animeGlobalOn
    ? `<div class="scrm-journey scrm-journey-compact"><span class="material-symbols-rounded scrm-journey-icon">animation</span><div><strong>${TH("scrobbler.routeModal.anilistUses")}</strong><p>${TH("scrobbler.routeModal.anilistUsesHint")}</p></div></div>`
    : `<div class="scrm-journey scrm-journey-compact"><span class="material-symbols-rounded scrm-journey-icon">warning</span><div><strong>${TH("scrobbler.routeModal.anilistNeeds")}</strong><p>${TH("scrobbler.routeModal.anilistNeedsHint")}</p></div></div>`;
}

function optionsPanel() {
  const sink = selectedSinkKey();
  const animeGlobalOn = globalAnimeMappingEnabled();
  const animeMapping = animeMappingSinks.has(sink)
    ? `<label class="scrm-toggle-row ${animeGlobalOn ? "" : "is-disabled"}"><span class="scrm-toggle-copy"><span class="material-symbols-rounded">animation</span><span><strong>${TH("scrobbler.routeModal.animeMapping")}</strong><small>${animeGlobalOn ? T("scrobbler.webhookModal.animeHint") : T("scrobbler.routeModal.enableAnimeFirst")}</small></span></span><span class="scrm-switch"><input type="checkbox" id="scw-anime-mapping" ${webhookAnimeMappingEnabled(sink) ? "checked" : ""} ${animeGlobalOn ? "" : "disabled"}><span class="scrm-switch-track"></span></span></label>`
    : "";
  const anilistHint = sink === "anilist" ? anilistMappingHint(animeGlobalOn) : "";
  return `
    <section class="scrm-panel ${activeTab === "options" ? "active" : ""}" data-panel="options">
      ${anilistHint}
      <div class="scrm-journey scrm-journey-compact">
        <span class="material-symbols-rounded scrm-journey-icon">tune</span>
        <div><strong>${TH("scrobbler.webhookModal.options")}</strong><p>${TH("scrobbler.webhookModal.optionsHint")}</p></div>
      </div>
      <label class="scrm-check"><input type="checkbox" id="scw-override-options" ${["pause_debounce_seconds", "suppress_start_at"].some(explicitHas) ? "checked" : ""}> <span>${TH("scrobbler.webhookModal.override")}</span></label>
      <div class="scrm-fields two">
        ${field(T("scrobbler.webhookModal.pause"), `<input class="input" id="scw-pause" type="number" min="0" max="3600" value="${esc(settings().pause_debounce_seconds ?? "")}" placeholder="${TH("scrobbler.webhookModal.inherited")}">`)}
        ${field(T("scrobbler.webhookModal.suppress"), `<input class="input" id="scw-suppress" type="number" min="0" max="3600" value="${esc(settings().suppress_start_at ?? "")}" placeholder="${TH("scrobbler.webhookModal.inherited")}">`)}
      </div>
      ${animeMapping}
      ${sink === "simkl" ? `<label class="scrm-toggle-row"><span class="scrm-toggle-copy"><span class="material-symbols-rounded">replay</span><span><strong>${TH("scrobbler.routeModal.trackRewatches")}</strong><small>${TH("scrobbler.webhookModal.simklHint")}</small></span></span><span class="scrm-switch"><input type="checkbox" id="scw-simkl-rewatches" ${settings().simkl_rewatches === true ? "checked" : ""}><span class="scrm-switch-track"></span></span></label>` : ""}
      ${sink === "crosswatch" ? `<label class="scrm-toggle-row"><span class="scrm-toggle-copy"><span class="material-symbols-rounded">replay</span><span><strong>${TH("scrobbler.routeModal.trackRewatches")}</strong><small>${TH("scrobbler.routeModal.cwRewatchHint")}</small></span></span><span class="scrm-switch"><input type="checkbox" id="scw-cw-rewatches" ${settings().crosswatch_rewatches === true ? "checked" : ""}><span class="scrm-switch-track"></span></span></label>
      <div class="scrm-fields two">${field(T("scrobbler.routeModal.rewatchWindow"), `<input class="input" id="scw-cw-rewatch-window" type="number" min="1" max="168" value="${esc(settings().crosswatch_rewatch_window_hours ?? "")}" placeholder="12">`)}</div>` : ""}
    </section>
  `;
}

function destinationFor(sink) {
  const instance = selectedSinkInstance(sink);
  const key = `${sink}|${normInst(instance)}`;
  if (!destinationState || destinationState.key !== key) {
    const s = settings();
    const sameInstance = normInst((s.sink_instances || {})[sink]) === normInst(instance);
    const libs = sameInstance ? (s.destination_libraries || {})[sink] : [];
    const copies = sameInstance ? (s.update_all_copies || {})[sink] : undefined;
    destinationState = { key, sink, instance, libraries: new Set((Array.isArray(libs) ? libs : []).map(String)), allCopies: copies !== false };
  }
  return destinationState;
}

function librariesPanel() {
  const sink = selectedSinkKey();
  if (!mediaSinks.has(sink)) return "";
  const dest = destinationFor(sink);
  return `
    <section class="scrm-panel ${activeTab === "libraries" ? "active" : ""}" data-panel="libraries">
      <div class="scrm-journey scrm-journey-compact">
        <span class="material-symbols-rounded scrm-journey-icon">video_library</span>
        <div><strong>${TH("scrobbler.routeModal.libraries", {provider: label(sink)})}</strong><p>${TH("scrobbler.routeModal.librariesHint", {provider: label(sink)})}</p></div>
      </div>
      <div id="scw-destination-libraries"></div>
      <label class="scrm-toggle-row"><span class="scrm-toggle-copy"><span class="material-symbols-rounded">library_add_check</span><span><strong>${TH("scrobbler.routeModal.allCopies")}</strong><small>${TH("scrobbler.routeModal.allCopiesHint")}</small></span></span><span class="scrm-switch"><input type="checkbox" id="scw-update-all-copies" ${dest.allCopies ? "checked" : ""}><span class="scrm-switch-track"></span></span></label>
    </section>
  `;
}

async function fetchDestinationLibraries(sink, instance) {
  try {
    const res = await fetch(`/api/${encodeURIComponent(sink)}/libraries?instance=${encodeURIComponent(instance || "default")}`, { cache: "no-store", credentials: "same-origin" });
    const data = res.ok ? await res.json() : {};
    return Array.isArray(data?.libraries) ? data.libraries : [];
  } catch {
    return [];
  }
}

function mountDestinationTable() {
  const host = root?.querySelector("#scw-destination-libraries");
  const sink = selectedSinkKey();
  if (!host || !window.cwWhitelistTable || !mediaSinks.has(sink)) return;
  const dest = destinationFor(sink);
  window.cwWhitelistTable.mount({
    host,
    features: [{ key: "scr", label: T("scrobbler.routeModal.scrobble"), icon: "sensors", title: T("scrobbler.webhookModal.libScopeHint") }],
    note: T("scrobbler.routeModal.libEmpty"),
    getLibs: () => destinationLibraries.get(dest.key) || [],
    isOn: (_feature, id) => dest.libraries.has(String(id)),
    selectedIds: () => [...dest.libraries],
    setOn: (_feature, id, on) => {
      if (on) dest.libraries.add(String(id));
      else dest.libraries.delete(String(id));
    },
    load: async () => { destinationLibraries.set(dest.key, await fetchDestinationLibraries(dest.sink, dest.instance)); },
  });
}

function switchTab(tab) {
  activeTab = normalizeActiveTab(tab || "source");
  ensureVisiblePanel();
}

function normalizeActiveTab(tab = activeTab) {
  const next = String(tab || "source");
  return ["source", "filters", "ratings", "options", "libraries"].includes(next) ? next : "source";
}

function currentActiveTab() {
  return normalizeActiveTab(
    root?.querySelector(".scrm-nav-item.active")?.dataset.tab ||
    root?.querySelector(".scrm-panel.active")?.dataset.panel ||
    activeTab
  );
}

function ensureVisiblePanel(tab = activeTab) {
  activeTab = normalizeActiveTab(tab);
  if (modalKey) lastTab[modalKey] = activeTab;
  if (root) root.dataset.scrmTab = activeTab;
  root?.querySelectorAll("[data-tab]").forEach((n) => {
    const on = n.dataset.tab === activeTab;
    n.classList.toggle("active", on);
    n.setAttribute("aria-selected", on ? "true" : "false");
  });
  root?.querySelectorAll(".scrm-panel[data-panel]").forEach((n) => {
    const on = n.dataset.panel === activeTab;
    n.classList.toggle("active", on);
    n.style.display = on ? "grid" : "none";
  });
  window.CW?.MobileUI?.sectionPicker(root?.querySelector(".scrm-nav"));
}

function preserveVisiblePanel(tab) {
  const keep = normalizeActiveTab(tab);
  ensureVisiblePanel(keep);
  requestAnimationFrame(() => ensureVisiblePanel(keep));
  setTimeout(() => ensureVisiblePanel(keep), 0);
}

function render(errs = []) {
  activeTab = normalizeActiveTab(root?.dataset.scrmTab || activeTab);
  const current = selectedWebhook();
  const provider = current.provider;
  const fKey = filterKey(provider);
  const effective = settings();
  const filt = effective[fKey] || {};
  const ratingsTargets = ratingSinks.filter((sink) => effective[`plex_${sink}_ratings`]);
  if (provider !== "plex" && activeTab === "ratings") activeTab = "source";
  if (!mediaSinks.has(selectedSinkKey()) && activeTab === "libraries") activeTab = "source";
  const dup = duplicateWebhook(current);
  root.innerHTML = `
    <div ${modalAttrs(provider)}>
      <div class="cx-head scrm-head">
        <span class="scrm-head-logo">${providerIcon(provider)}</span>
        <div class="scrm-head-copy"><strong>${esc(modalTitle())}</strong><span>${TH("scrobbler.webhookModal.endpointFor", {provider: label(provider), profile: profileLabel(provider, current.provider_instance)})}</span></div>
        <button type="button" class="scrm-close" data-close aria-label="${TH("scrobbler.routeModal.close")}"><span class="material-symbols-rounded">close</span></button>
      </div>
      <div class="scrm-body">
        <div class="scrm-panel-shell" data-scrm-provider="${esc(provider)}">
          <nav class="cw-subtiles scrm-nav" aria-label="${TH("scrobbler.webhookModal.sections")}">
            ${navButton("source", "webhook", T("scrobbler.routeModal.source"), T("scrobbler.webhookModal.nav.sourceHint"))}
            ${navButton("filters", "filter_alt", T("scrobbler.routeModal.nav.filters"), T("scrobbler.routeModal.nav.filtersHint"))}
            ${navButton("options", "tune", T("scrobbler.routeModal.nav.options"), T("scrobbler.webhookModal.nav.thresholds"))}
            ${mediaSinks.has(selectedSinkKey()) ? navButton("libraries", "video_library", T("scrobbler.routeModal.nav.libraries"), T("scrobbler.routeModal.nav.librariesHint")) : ""}
            ${provider === "plex" ? navButton("ratings", "star", T("scrobbler.routeModal.nav.ratings"), T("scrobbler.webhookModal.plexRatings")) : ""}
          </nav>
          <div class="scrm-content">
            ${sourcePanel(current)}
            ${filtersPanel(provider, filt)}
            ${optionsPanel()}
            ${librariesPanel()}
            ${ratingsPanel(provider, ratingsTargets)}
          </div>
          <div class="cw-connection-modal-footer scrm-footer">
            ${props.mode === "edit" ? `<button type="button" class="btn danger cw-connection-footer-delete cw-danger-confirm" data-delete-webhook><span class="material-symbols-rounded">delete</span><span>${TH("scrobbler.webhookModal.delete")}</span></button>` : `<span></span>`}
            ${errs.length
              ? `<span class="scrm-footer-error" role="alert" aria-live="polite"><span class="material-symbols-rounded">warning</span><span class="scrm-footer-error-text">${errs.map((x) => esc(x.message || x.code || x.field)).join(" ")}</span></span>`
              : dup ? `<span class="scrm-footer-warn"><span class="material-symbols-rounded">warning</span>${TH("scrobbler.webhookModal.exists")}</span>` : `<span></span>`}
            <button type="button" class="btn cw-connection-footer-cancel" data-close>${TH("scrobbler.routeModal.cancel")}</button>
            <button type="button" class="btn primary cw-connection-footer-save" data-save ${dup ? "disabled" : ""}>${saving ? T("scrobbler.routeModal.saving") : T("scrobbler.routeModal.saveChanges")}</button>
          </div>
        </div>
      </div>
    </div>
  `;
  ensureVisiblePanel();
  mountDestinationTable();
  mountIdentityMap();
}

function setBusy(flag) {
  saving = flag;
  window.cxSetModalDismissible?.(!flag);
  root.querySelectorAll("button,input,select,textarea").forEach((n) => { n.disabled = flag || n.closest(".is-disabled"); });
}

function payload() {
  const src = currentSource();
  const provider = String(src.provider || "").toLowerCase();
  const instance = src.instance || "default";
  const body = { provider, provider_instance: instance };
  const sink = String(root.querySelector("#scw-sink")?.value || "").trim().toLowerCase();
  if (sink && availableSinks().includes(sink)) {
    body.sinks = [sink];
    body.sink_instances = { [sink]: root.querySelector("#scw-sink-instance")?.value || "default" };
    if (originalSink && originalSink !== sink) body.prev_sink = originalSink;
  }
  body.filters = {
    username_whitelist: splitValues(root.querySelector("#scw-users")?.value),
    ignore_agregarr_trailers: !!root.querySelector("#scw-ignore-agregarr")?.checked,
    ignore_specials: !!root.querySelector("#scw-ignore-specials")?.checked,
    ignored_path_prefixes: splitValues(root.querySelector("#scw-ignore-paths")?.value),
    ignored_filename_patterns: splitValues(root.querySelector("#scw-ignore-patterns")?.value),
    ignored_editions: splitValues(root.querySelector("#scw-ignore-editions")?.value),
  };
  if (provider === "plex") {
    body.filters.server_uuid_whitelist = splitValues(root.querySelector("#scw-allow")?.value);
    body.filters.server_uuid_blacklist = splitValues(root.querySelector("#scw-block")?.value);
    body.filters.server_uuid = body.filters.server_uuid_whitelist[0] || "";
  }
  if (provider === "plex") {
    for (const sink of ratingSinks) body[`plex_${sink}_ratings`] = !!root.querySelector(`[data-rating="${sink}"]`)?.checked;
  }
  if (root.querySelector("#scw-override-options")?.checked) {
    const pause = root.querySelector("#scw-pause")?.value;
    const suppress = root.querySelector("#scw-suppress")?.value;
    if (pause !== "") body.pause_debounce_seconds = Number(pause);
    if (suppress !== "") body.suppress_start_at = Number(suppress);
  }
  if (animeMappingSinks.has(sink)) body[`anime_mapping_${sink}`] = !!root.querySelector("#scw-anime-mapping")?.checked;
  if (sink === "simkl") body.simkl_rewatches = !!root.querySelector("#scw-simkl-rewatches")?.checked;
  if (sink === "crosswatch") {
    body.crosswatch_rewatches = !!root.querySelector("#scw-cw-rewatches")?.checked;
    const rewatchWindow = root.querySelector("#scw-cw-rewatch-window")?.value ?? "";
    if (rewatchWindow !== "") body.crosswatch_rewatch_window_hours = Number(rewatchWindow);
  }
  const sinkInstValue = (body.sink_instances || {})[sink] || "default";
  if (webhookMatchUsersSupported(sink, sinkInstValue) && identityMap) {
    const v = identityMap.value;
    body.match_users = { [sink]: v.enabled };
    body.user_matches = { [sink]: v.enabled ? v.mapping : {} };
  }
  if (mediaSinks.has(sink)) {
    const dest = destinationFor(sink);
    const copiesEl = root.querySelector("#scw-update-all-copies");
    body.destination_libraries = { [sink]: [...dest.libraries] };
    body.update_all_copies = { [sink]: copiesEl ? !!copiesEl.checked : dest.allCopies };
  }
  return body;
}

async function save() {
  if (saving) return;
  if (duplicateWebhook(selectedWebhook())) {
    render();
    return;
  }
  const body = payload();
  setBusy(true);
  try {
    const data = await api("/api/scrobbler/webhooks/profile", body);
    props.overview = data;
    props.onSaved?.(data);
    const sink = String((body.sinks || [])[0] || "").toLowerCase();
    const saved = (data.webhooks || []).find((w) =>
      String(w.provider || "").toLowerCase() === body.provider &&
      normInst(w.provider_instance) === normInst(body.provider_instance) &&
      String(w.sink || "").toLowerCase() === sink
    );
    props.mode = "edit";
    props.webhook = saved || { provider: body.provider, provider_instance: body.provider_instance, sink, sink_instance: (body.sink_instances || {})[sink] || "default", enabled: true, endpoint_url: "", effective_settings: {}, explicit_settings: {} };
    originalSink = String(props.webhook.sink || "").toLowerCase();
    activeTab = "source";
    if (root) root.dataset.scrmTab = "source";
    setBusy(false);
    render();
    flashSave(true);
  } catch (err) {
    setBusy(false);
    render(err.payload?.errors || [{ message: err.message }]);
    flashSave(false);
  }
}

let flashTimer = 0;
function flashSave(ok) {
  const btn = root?.querySelector(".cw-connection-footer-save");
  if (!btn) return;
  const label = btn.textContent || T("scrobbler.routeModal.saveChanges");
  const grad = ok ? "#00e084,#2ea859" : "#ff5a6a,#d1342f";
  const bd = ok ? "rgba(0,224,132,.6)" : "rgba(255,112,124,.6)";
  btn.classList.remove("is-saved", "is-failed");
  btn.classList.add(ok ? "is-saved" : "is-failed");
  btn.innerHTML = `<span class="material-symbols-rounded cw-save-result-icon">${ok ? "check" : "close"}</span>`;
  btn.style.cssText = `background:linear-gradient(135deg,${grad})!important;border-color:${bd}!important;color:#fff!important;-webkit-text-fill-color:#fff!important;pointer-events:none!important`;
  const ic = btn.querySelector(".cw-save-result-icon");
  if (ic) ic.style.cssText = "color:#fff!important;-webkit-text-fill-color:#fff!important";
  if (flashTimer) clearTimeout(flashTimer);
  flashTimer = setTimeout(() => {
    const b = root?.querySelector(".cw-connection-footer-save");
    if (!b) return;
    b.classList.remove("is-saved", "is-failed");
    b.style.cssText = "";
    b.textContent = label;
  }, 1500);
}

function clearDanger() {
  if (dangerTimer) clearTimeout(dangerTimer);
  dangerTimer = 0;
  destructive = "";
  const del = root?.querySelector("[data-delete-webhook]");
  if (del) {
    del.classList.remove("is-confirming");
    del.innerHTML = `<span class="material-symbols-rounded">delete</span><span>${TH("scrobbler.webhookModal.delete")}</span>`;
  }
  const regen = root?.querySelector("[data-regenerate]");
  if (regen) {
    regen.classList.remove("is-confirming");
    regen.innerHTML = `<span class="material-symbols-rounded">sync_lock</span>`;
  }
}

function armDanger(kind, btn) {
  clearDanger();
  destructive = kind;
  if (!btn) return;
  btn.classList.add("is-confirming");
  if (kind === "delete") btn.innerHTML = `<span class="material-symbols-rounded">warning</span><span>${TH("scrobbler.routeModal.confirmDelete")}</span>`;
  else btn.innerHTML = `<span class="material-symbols-rounded">check</span>`;
  dangerTimer = setTimeout(clearDanger, 4200);
}

async function deleteWebhook(btn) {
  if (destructive !== "delete") {
    armDanger("delete", btn);
    return;
  }
  clearDanger();
  setBusy(true);
  try {
    const current = selectedWebhook();
    const data = await api("/api/scrobbler/webhooks/profile/disable", { provider: current.provider, provider_instance: current.provider_instance, sink: selectedSinkKey(), remove: true });
    props.onSaved?.(data);
    window.cxCloseModal?.();
  } catch (err) {
    setBusy(false);
    render(err.payload?.errors || [{ message: err.message }]);
  }
}

async function regenerate(btn) {
  if (destructive !== "regenerate") {
    armDanger("regenerate", btn);
    return;
  }
  clearDanger();
  setBusy(true);
  try {
    const current = selectedWebhook();
    const data = await api("/api/scrobbler/webhooks/profile/regenerate", { provider: current.provider, provider_instance: current.provider_instance });
    props.overview = data;
    props.onSaved?.(data);
    const sink = String(current.sink || "").toLowerCase();
    const saved = (data.webhooks || []).find((w) =>
      String(w.provider || "").toLowerCase() === String(current.provider || "").toLowerCase() &&
      normInst(w.provider_instance) === normInst(current.provider_instance) &&
      String(w.sink || "").toLowerCase() === sink
    );
    props.mode = "edit";
    props.webhook = saved || { ...current, endpoint_url: "" };
    originalSink = String(props.webhook.sink || "").toLowerCase();
    activeTab = "source";
    if (root) root.dataset.scrmTab = "source";
    setBusy(false);
    render();
    flashSave(true);
  } catch (err) {
    setBusy(false);
    render(err.payload?.errors || [{ message: err.message }]);
    flashSave(false);
  }
}

export async function mount(shell, incoming = {}) {
  detachHandlers();
  root = shell;
  props = incoming;
  saving = false;
  destructive = "";
  selectedUserProfileId = "";
  destinationState = null;
  destinationLibraries.clear();
  identityMap = null;
  identityDrafts.clear();
  modalKey = String(props.mode === "create" ? "__new__" : `${props.webhook?.provider || ""}:${props.webhook?.provider_instance || ""}`);
  activeTab = normalizeActiveTab("source");
  if (root) root.dataset.scrmTab = activeTab;
  originalSink = String(props.webhook?.sink || "").toLowerCase();
  await loadUserProfiles();
  render();
  boundRoot = root;
  const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
  if (controller) boundRoot.__cwScrobblerWebhookAbort = controller;
  clickHandler = async (e) => {
    if (e.target.closest("[data-close]")) {
      e.preventDefault();
      window.cxCloseModal?.();
      return;
    }
    if (e.target.closest("[data-save]")) {
      e.preventDefault();
      await save();
      return;
    }
    if (e.target.closest("[data-delete-webhook]")) {
      e.preventDefault();
      await deleteWebhook(e.target.closest("[data-delete-webhook]"));
      return;
    }
    if (e.target.closest("[data-regenerate]")) {
      e.preventDefault();
      await regenerate(e.target.closest("[data-regenerate]"));
      return;
    }
    const pick = e.target.closest("[data-pick-user]");
    if (pick) {
      e.preventDefault();
      e.stopPropagation();
      e.stopImmediatePropagation?.();
      const keepTab = currentActiveTab();
      await pickUser(pick, keepTab);
      preserveVisiblePanel(keepTab);
      return;
    }
    const uuid = e.target.closest("[data-fetch-uuid]");
    if (uuid) {
      e.preventDefault();
      e.stopPropagation();
      e.stopImmediatePropagation?.();
      const keepTab = currentActiveTab();
      await fetchServerUuid(uuid.dataset.fetchUuid, uuid, keepTab);
      preserveVisiblePanel(keepTab);
      return;
    }
    const copy = e.target.closest("[data-copy]");
    if (copy?.dataset.copy) {
      e.preventDefault();
      if (await window.cwCopyText?.(copy.dataset.copy)) flashCopied(copy);
      else window.cwSelectCopyField?.(copy.parentElement?.querySelector("[data-copy-field]"));
      return;
    }
    const add = e.target.closest("[data-add-filter]");
    if (add) {
      e.preventDefault();
      e.stopPropagation();
      addFilterEntry(add.getAttribute("data-add-filter"), add.getAttribute("data-add-label") || "entry");
      return;
    }
    const clear = e.target.closest("[data-clear-filter]");
    if (clear) {
      e.preventDefault();
      e.stopPropagation();
      const target = root.querySelector(`#${clear.getAttribute("data-clear-filter")}`);
      if (target) target.value = "";
      return;
    }
    const passiveControl = e.target.closest(".scrm-content input, .scrm-content select, .scrm-content textarea, .scrm-content label");
    if (passiveControl) {
      e.stopPropagation();
      return;
    }
    const tab = e.target.closest(".scrm-nav-item[data-tab]");
    if (tab) {
      e.preventDefault();
      e.stopPropagation();
      switchTab(tab.dataset.tab || "source");
      return;
    }
    e.stopPropagation();
  };
  changeHandler = (e) => {
    if (e.target.id === "scw-source-provider") {
      selectedUserProfileId = "";
      const provider = String(e.target.value || "plex").toLowerCase();
      const instance = sourceProfiles(provider)[0]?.instance || "default";
      props.webhook = { provider, provider_instance: instance, enabled: true, endpoint_url: "", sink: "", sink_instance: "", effective_settings: {}, explicit_settings: {} };
      render();
      return;
    }
    if (e.target.id === "scw-source-instance") {
      selectedUserProfileId = "";
      props.webhook = { ...selectedWebhook(), provider_instance: String(e.target.value || "default"), endpoint_url: "" };
      render();
      return;
    }
    if (e.target.id === "scw-sink") {
      selectedUserProfileId = "";
      const sink = String(e.target.value || "").toLowerCase();
      props.webhook = { ...selectedWebhook(), sink, sink_instance: sinkProfiles(sink)[0]?.instance || "default" };
      render();
      return;
    }
    if (e.target.id === "scw-sink-instance") {
      selectedUserProfileId = "";
      const keepTab = currentActiveTab();
      props.webhook = { ...selectedWebhook(), sink: selectedSinkKey(), sink_instance: e.target.value || "default" };
      render();
      preserveVisiblePanel(keepTab);
      return;
    }
    if (e.target.closest(".scrm-content input, .scrm-content select, .scrm-content textarea")) {
      e.stopPropagation();
    }
  };
  boundRoot.addEventListener("click", clickHandler, controller ? { signal: controller.signal } : undefined);
  boundRoot.addEventListener("change", changeHandler, controller ? { signal: controller.signal } : undefined);
}

export function unmount() {
  window.cwMediaUserPicker?.close?.();
  detachHandlers();
  if (dangerTimer) clearTimeout(dangerTimer);
  dangerTimer = 0;
  root = null;
  props = {};
  saving = false;
  destructive = "";
  originalSink = "";
  userProfiles = [];
  selectedUserProfileId = "";
  activeTab = "source";
  identityMap = null;
  identityDrafts.clear();
}

export default { mount, unmount };
