/* assets/js/fetcher-window.js */
/* CrossWatch - Streaming services in the CrossWatch Fetcher window */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const F = (key, vars) => T(`connections.fetcher.${key}`, vars);
const FH = (key, vars) => TH(`connections.fetcher.${key}`, vars);
const esc = value => String(value ?? "").replace(/[&<>"']/g, char => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[char]);
const icon = name => `<span class="material-symbols-rounded" aria-hidden="true">${name}</span>`;
const number = value => Number(value || 0).toLocaleString(I18N()?.locale);
const ago = seconds => I18N()?.relative?.(seconds * 1000) || "";
const at = seconds => I18N()?.date?.(new Date(seconds * 1000)) || "";
const API = "/api/import/fetcher";
const LOGO_NAMES = {"amazon-prime":["amazon prime video"],"hbo-max":["hbo max","max"],"disneyplus":["disney plus"],"apple-tv":["apple tv plus","apple tv"],"discoveryplus":["discovery plus","discovery"],"amc-plus":["amc plus"],"hotstar":["hotstar","jiohotstar"],"kijk-nl":["kijk"],"vrtnu-be":["vrt nu","vrt max"],"tv2-play":["tv 2 play","tv 2"],"tet-plus":["tet tv plus"],"player-pl":["player"],"streamz-be":["streamz"]};
const plain = value => String(value || "").toLowerCase().replace(/\+/g, " plus ").replace(/[^a-z0-9]+/g, " ").trim();
let logos = null;

function serviceLogo(service) {
  for (const name of LOGO_NAMES[service.id] || [plain(service.label)]) {
    const found = (logos || []).find(row => row.logo && plain(row.name) === name);
    if (found) return `https://image.tmdb.org/t/p/w92${found.logo}`;
  }
  return "";
}

function serviceState(service, seconds = Date.now() / 1000) {
  const {counts} = service, name = {name:service.label};
  if (!service.enabled) return {text:F("state.off")};
  if (service.problem === "login") return {text:F("state.login", name), warn:true};
  if (service.problem === "changed") return {text:F("state.changed", name), warn:true};
  if (service.problem === "profile") return {text:F("state.profile", {...name, profile:service.profile}), warn:true};
  if (service.problem) return {text:service.retry_at > seconds ? F("state.waits", {...name, time:at(service.retry_at)}) : F("state.failed", name), warn:true};
  if (service.history && !service.full_done) {
    if (!service.read_at) return {text:F("state.waiting"), waits:true};
    return {text:service.total ? F("state.readingOf", {done:number(Math.min(counts.total, service.total)), total:number(service.total)}) : F("state.reading", {count:counts.total}),
      busy:true, percent:service.total ? Math.min(100, counts.total / service.total * 100) : null};
  }
  if (counts.reading) return {text:F("state.details", {count:counts.reading}), busy:true, percent:100 - counts.reading / counts.total * 100};
  if (counts.matching) return {text:F("state.matching", {count:counts.matching}), busy:true, percent:100 - counts.matching / counts.total * 100};
  if (service.asked_at > (service.checked_at || 0)) return {text:F("state.asked"), waits:true};
  if (service.history && service.checked_at) return {text:F("state.checked", {time:ago(service.checked_at)})};
  return {text:service.live_at ? F("state.live", {time:ago(service.live_at)}) : F("state.noLive")};
}

export function mountFetcherWindow(host) {
  host.innerHTML = `<p class="fw-message" role="alert" hidden></p><p class="fw-none" hidden></p><ul class="fw-services"></ul>
    <div class="fw-watched" hidden><label for="fetcher_watched">${FH("watchedFrom")}</label><select id="fetcher_watched"></select></div>`;
  const watched = host.querySelector(".fw-watched"), percent = watched.querySelector("select");
  const message = host.querySelector(".fw-message"), none = host.querySelector(".fw-none"), list = host.querySelector(".fw-services");
  let instance = "default", status = null, busy = false, timer = 0, turn = 0, life = new AbortController();

  async function request(path, body) {
    const response = await fetch(`${API}${path}?${new URLSearchParams({instance})}`, {method:body ? "POST" : "GET", credentials:"same-origin", signal:life.signal, cache:"no-store",
      ...(body ? {headers:{"Content-Type":"application/json"}, body:JSON.stringify(body)} : {})});
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : T("importExport.page.requestFailed", {status:String(response.status)}));
    return data;
  }

  function say(text = "") {
    message.hidden = !text;
    message.textContent = text;
  }

  function renderPercent(shown) {
    const [low, high] = status.watched_range, chosen = status.watched_percent;
    const values = Array.from({length:Math.floor((high - low) / 5) + 1}, (_, index) => low + index * 5);
    const options = [...new Set([...values, chosen])].sort((left, right) => left - right).map(value => `<option value="${value}">${value}%</option>`).join("");
    watched.hidden = !shown;
    if (percent.options.length && percent.value === String(chosen) && percent.disabled === busy) return;
    percent.innerHTML = options;
    percent.value = String(chosen);
    percent.disabled = busy;
    window.CW?.IconSelect?.enhance?.(percent, {className:"cw-plain-select"});
  }

  function render() {
    const shown = status.services.filter(row => row.enabled || row.counts.total);
    list.innerHTML = shown.map(row => {
      const state = serviceState(row), logo = serviceLogo(row);
      const button = (action, name, key) => `<button type="button" class="btn fw-icon" data-service="${esc(row.id)}" data-do="${action}" title="${FH(key)}" aria-label="${esc(`${F(key)}: ${row.label}`)}"${busy ? " disabled" : ""}>${icon(name)}</button>`;
      return `<li><span class="fw-mark">${logo ? `<img src="${esc(logo)}" alt="">` : esc(row.label.replace(/[^\p{L}\p{N}]/gu, "").slice(0, 2))}</span>
        <div class="fw-text"><strong>${esc(row.label)}${row.tested ? "" : `<em>${TH("connections.beta")}</em>`}</strong>
        <small${state.warn ? ' class="fw-warn"' : ""}>${esc([row.profile, state.text].filter(Boolean).join(" · "))}</small>
        ${state.busy ? `<progress${state.percent == null ? "" : ` max="100" value="${Math.round(state.percent)}"`}></progress>` : ""}</div>
        <span class="fw-buttons">${status.connected && row.enabled && row.history ? button("check", "refresh", "check") : ""}${row.enabled ? button("off", "power_settings_new", "turnOff") : ""}${button("forget", "delete", "forget")}</span></li>`;
    }).join("");
    renderPercent(shown.length > 0);
    none.hidden = shown.length > 0;
    none.textContent = shown.length ? "" : status.connected ? F("chooseServices") : T("connections.auth.notConnected");
  }

  async function refresh() {
    clearTimeout(timer);
    const mine = ++turn;
    try {
      const data = await request("/status");
      if (mine !== turn) return;
      status = data;
      if (!logos && status.services.some(row => row.enabled || row.counts.total)) void loadLogos();
      render();
    } catch (error) {
      if (mine !== turn || error.name === "AbortError") return;
      say(error.message);
    }
    later();
  }
  function later() {
    clearTimeout(timer);
    const active = status && (status.matching || status.services.some(row => { const state = serviceState(row); return state.busy || state.waits; }));
    timer = setTimeout(tick, active ? 3000 : 15000);
  }
  function tick() {
    if (!(host.closest(".cw-subpanels") || host).getClientRects().length) return;
    if (document.hidden || busy) later();
    else void refresh();
  }

  async function loadLogos() {
    logos = [];
    for (const type of ["tv", "movie"]) {
      try {
        const response = await fetch(`/api/metadata/watch-providers?type=${type}`, {credentials:"same-origin"}), data = await response.json();
        if (response.ok && data.ok) logos.push(...data.providers);
      } catch {}
    }
    if (logos.length && status) render();
  }

  async function change(path, body) {
    say();
    busy = true;
    render();
    let problem = "";
    try { await request(path, body); }
    catch (error) { problem = error.name === "AbortError" ? "" : error.message; }
    busy = false;
    await refresh();
    if (problem) say(problem);
  }

  percent.addEventListener("change", () => {
    if (busy || !status || Number(percent.value) === status.watched_percent) return;
    status.watched_percent = Number(percent.value);
    void change("/settings", {watched_percent:status.watched_percent});
  });

  list.addEventListener("click", async event => {
    const button = event.target.closest("[data-service]");
    if (!button || busy) return;
    const {service, do:what} = button.dataset, name = status.services.find(row => row.id === service).label;
    if (what === "forget" && !(await (window.CW?.MobileUI?.ask || window.confirm)(F("forgetAsk", {name})))) return;
    await change(`/service/${encodeURIComponent(service)}`, {check:{check:true}, off:{enabled:false}, forget:{forget:true}}[what]);
  });
  document.addEventListener("visibilitychange", () => { if (!document.hidden) tick(); });

  return {
    async show(next) {
      if (next !== instance) {
        life.abort();
        life = new AbortController();
        instance = next;
        status = null;
        list.innerHTML = "";
        watched.hidden = true;
      }
      say();
      await refresh();
    },
  };
}
