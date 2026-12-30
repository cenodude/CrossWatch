/* assets/js/fetcher-connect.js */
/* CrossWatch - Approve a browser for CrossWatch Fetcher */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const T = (key, vars) => window.CW?.I18n?.t?.(key, vars) ?? key;
const TH = (key, vars) => window.CW?.I18n?.html?.(key, vars) ?? key;
const esc = value => String(value ?? "").replace(/[&<>"']/g, char => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[char]);
const host = document.getElementById("fetcher-connect");
const id = new URLSearchParams(location.search).get("id") || "";
const api = `/api/import/fetcher/connect/${encodeURIComponent(id)}`;
const fromHere = () => document.documentElement.dataset.fetcherRequest === id;
const name = row => row.id === "default" && row.label === "Default" ? T("common.labels.default") : row.label;

try {
  const saved = localStorage.getItem("cw.ui.theme") || "flat-dark";
  const theme = saved === "auto" ? (matchMedia("(prefers-color-scheme: light)").matches ? "flat-light" : "flat-dark") : saved;
  if (theme !== "original") document.documentElement.dataset.cwTheme = theme === "flat-light" ? theme : "flat-dark";
} catch { document.documentElement.dataset.cwTheme = "flat-dark"; }

async function request(method, body) {
  const response = await fetch(api, {method, credentials:"same-origin", headers:{"Content-Type":"application/json"}, ...(body ? {body:JSON.stringify(body)} : {})});
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(response.status === 403 && !data.detail ? T("connections.fetcher.connect.notAllowed") : typeof data.detail === "string" ? data.detail : T("importExport.page.requestFailed", {status:String(response.status)}));
  return data;
}

function show(title, body, actions = "") {
  host.innerHTML = `<div class="fc-marks" aria-hidden="true"><img src="/assets/img/FETCHER.svg" alt=""><span></span><img src="/assets/img/CROSSWATCH.svg" alt=""></div>
    <h1>${title}</h1>${body}<p class="fc-error" role="alert" hidden></p>${actions ? `<div class="fc-actions">${actions}</div>` : ""}`;
}

const finished = (key, extra = "") => show(TH(`connections.fetcher.connect.${key}`), `<p>${TH(`connections.fetcher.connect.${key}Hint`)}</p>`, extra);

function choice(field, label, rows, value) {
  return `<label${rows.length < 2 ? " hidden" : ""}><span>${label}</span><select name="${field}">${rows.map(row => `<option value="${esc(row.id)}"${row.id === value ? " selected" : ""}>${esc(name(row))}</option>`).join("")}</select></label>`;
}

function marked() {
  return new Promise(resolve => {
    if (fromHere()) return resolve(true);
    const watcher = new MutationObserver(() => { if (fromHere()) done(); });
    const done = () => { watcher.disconnect(); resolve(fromHere()); };
    watcher.observe(document.documentElement, {attributes:true, attributeFilter:["data-fetcher-request"]});
    setTimeout(done, 1500);
  });
}

function ask(info, own) {
  if (!info.instances.length) {
    show(TH("connections.fetcher.connect.cancelled"), `<p>${TH("connections.fetcher.connect.notAllowed")}</p>`);
    return;
  }
  const start = info.instances.find(row => row.id === "default") || info.instances[0];
  show(TH("connections.fetcher.connect.title"), `<p>${TH("connections.fetcher.connect.wants", {name:info.name})}</p>
    ${own ? "" : `<div class="fc-code"><span>${TH("connections.fetcher.connect.notYours")}</span><strong>${[...info.code].map(char => `<span>${esc(char)}</span>`).join("")}</strong></div>`}
    <form>${choice("instance", TH("connections.fetcher.connect.connection"), info.instances, start.id)}</form>`,
    `<button type="button" data-cancel>${TH("importExport.plexRecovery.cancel")}</button><button type="button" class="fc-primary" data-connect>${TH("connections.fetcher.connect.connect")}</button>`);
  const form = host.querySelector("form"), buttons = [...host.querySelectorAll("button")], error = host.querySelector(".fc-error");
  const run = (work, done) => async () => {
    error.hidden = true;
    buttons.forEach(button => { button.disabled = true; });
    try { await work(); finished(done); }
    catch (problem) {
      error.textContent = problem.message;
      error.hidden = false;
      buttons.forEach(button => { button.disabled = false; });
    }
  };
  host.querySelector("[data-connect]").addEventListener("click", run(() => request("POST", {instance:form.elements.instance.value}), "done"));
  host.querySelector("[data-cancel]").addEventListener("click", run(() => request("DELETE"), "cancelled"));
}

try {
  const info = await request("GET");
  if (info.state === "waiting") ask(info, await marked());
  else finished(info.state === "approved" ? "done" : "cancelled");
} catch (error) {
  show(TH("connections.fetcher.connect.cancelled"), `<p>${esc(error.message)}</p>`);
}
