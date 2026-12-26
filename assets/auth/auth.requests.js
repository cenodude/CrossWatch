// assets/auth/auth.requests.js
// CrossWatch - Radarr and Sonarr connection UI
// Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
(function (w, d) {
  if (w._cwRequestServersPatched) return;
  w._cwRequestServersPatched = true;

  const T = (key, vars) => (w.CW?.I18n || w.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (w.CW?.I18n || w.__cwI18n)?.html?.(key, vars) ?? key;
  const Shared = w.CW.AuthShared;
  const { el, txt, notify, fetchJSON } = Shared;
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (m) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[m]));
  const R = (leaf, vars) => T(`connections.requests.${leaf}`, vars);
  const RH = (leaf, vars) => TH(`connections.requests.${leaf}`, vars);

  const KINDS = {
    radarr: { name: "Radarr", port: 7878, uses: ["standard", "4k", "anime"], monitor: ["movieOnly", "movieAndCollection", "none"], availability: ["announced", "inCinemas", "released"] },
    sonarr: { name: "Sonarr", port: 8989, uses: ["standard", "4k", "anime"], monitor: ["all", "future", "firstSeason", "latestSeason", "pilot", "none"], types: ["standard", "daily", "anime"] },
  };
  const VALIDATION = {
    server_url_required: "serverUrlRequired", api_key_required: "apiKeyRequired", invalid_api_key: "invalidApiKey",
    timeout: "timeout", unreachable: "connectFailed", invalid_ssl: "sslFailed", bad_response: "badResponse", server_error: "serverError",
  };
  const OWN_ERRORS = new Set(["api_key_again", "invalid_url", "redirected", "wrong_server", "not_found",
    "root_folder_required", "root_folder_missing", "quality_profile_required", "quality_profile_missing", "tag_missing"]);

  const errorText = (kind, code, message = "") => {
    const name = KINDS[kind].name;
    if (VALIDATION[code]) return T(`connections.validation.${VALIDATION[code]}`, { provider: name });
    if (OWN_ERRORS.has(code)) return T(`connections.requests.errors.${code}`, { name, found: message });
    return message || T("connections.validation.httpFailed", { provider: name });
  };

  const sizeText = (bytes) => {
    const gb = Number(bytes || 0) / 1024 ** 3;
    return gb >= 1024 ? `${(gb / 1024).toFixed(1)} TB` : `${Math.round(gb)} GB`;
  };

  const optionHtml = (value, label, selected) => `<option value="${esc(value)}"${selected ? " selected" : ""}>${esc(label)}</option>`;
  const fieldHtml = (id, label, control) => `<div><label for="${id}">${label}</label>${control}</div>`;
  const checkHtml = (id, label, checked, hint = "") => `<label class="cw-rs-check" for="${id}"><input id="${id}" type="checkbox"${checked ? " checked" : ""}><span>${label}${hint ? `<small>${hint}</small>` : ""}</span></label>`;

  function createServer(kind) {
    const spec = KINDS[kind];
    const id = (leaf) => `${kind}_${leaf}`;
    const profile = Shared.createProfileAdapter({ provider: kind, configKey: kind, label: spec.name, sectionId: `sec-${kind}`, storageKey: `cw.ui.${kind}.auth.instance.v1` });
    const url = (path = "") => profile.api(`/api/request-servers/${kind}${path}`);
    let current = null;
    let sequence = 0;
    let dirty = false;

    const setStatus = (ok, message) => {
      try { Shared.setConnectLocked(id("save"), !!ok); } catch {}
      Shared.setStatus(id("msg"), ok, message);
    };

    function renderAuth() {
      const host = el(id("auth"));
      if (!host || host.childElementCount) return;
      host.innerHTML = `<div class="grid2">
          ${fieldHtml(id("server"), RH("serverUrl"), `<input id="${id("server")}" name="${id("server")}" type="text" placeholder="http://localhost:${spec.port}" autocomplete="off" spellcheck="false" autocapitalize="off">`)}
          ${fieldHtml(id("key"), RH("apiKey"), `<input id="${id("key")}" name="${id("key")}" type="password" autocomplete="off" spellcheck="false" autocapitalize="off" data-lpignore="true" data-1p-ignore="true" data-bwignore="true">`)}
        </div>
        ${checkHtml(id("verify_ssl"), RH("verifySsl"), false, RH("verifySslHint"))}
        <div class="cw-rs-note">${TH(`connections.requests.keyHint.${kind}`)}</div>
        <div id="${id("actions_row")}" class="inline">
          <button id="${id("save")}" type="button" class="btn">${TH("connections.auth.connectName", { name: spec.name })}</button>
          <button id="${id("disconnect")}" type="button" class="btn danger cw-rs-delete">${TH("connections.auth.delete")}</button>
          <div id="${id("msg")}" class="msg ok hidden" aria-live="polite"></div>
        </div>
        <div id="${id("info")}" class="cw-rs-note hidden" aria-live="polite"></div>`;
      el(id("save")).addEventListener("click", () => { void connect().catch(() => {}); });
      el(id("disconnect")).addEventListener("click", () => { void disconnect(); });
      Shared.wireSecretInput(el(id("key")));
      for (const leaf of ["server", "key", "verify_ssl"]) {
        const node = el(id(leaf));
        const touch = () => { node.dataset.touched = "1"; };
        node.addEventListener("input", touch);
        node.addEventListener("change", touch);
      }
    }

    function selectHtml(leaf, rows, value, placeholder) {
      const known = rows.some((row) => String(row.value) === String(value));
      const head = !known ? optionHtml("", value ? R("notOnServer", { value }) : placeholder, true) : "";
      return `<select id="${id(leaf)}" name="${id(leaf)}">${head}${rows.map((row) => optionHtml(row.value, row.label, String(row.value) === String(value))).join("")}</select>`;
    }

    function droppedHtml(data, settings) {
      const rows = [{ value: "", label: R("droppedOff") }, ...(data.trackers || []).map((row) => ({ value: row.id, label: R("droppedIn", { name: row.label }) }))];
      return `<div class="cw-rs-field">${fieldHtml(id("dropped_from"), RH("dropped"), selectHtml("dropped_from", rows, settings.dropped_from || "", ""))}<small class="cw-rs-note">${RH("droppedHint")}</small></div>`;
    }

    function renderSettings(data) {
      const host = el(id("settings"));
      if (!host) return;
      if (!data.connected) { host.innerHTML = `<div class="cw-rs-empty">${data.configured && data.error ? esc(errorText(kind, data.error, data.message)) : RH("connectFirst", { name: spec.name })}</div>`; return; }
      const settings = data.settings || {};
      const options = data.options || {};
      const folders = (options.root_folders || []).map((row) => ({ value: row.path, label: row.accessible ? `${row.path} (${R("free", { size: sizeText(row.free_space) })})` : `${row.path} (${R("notAccessible")})` }));
      const qualities = (options.quality_profiles || []).map((row) => ({ value: row.id, label: row.name }));
      const choices = (list, group) => list.map((value) => ({ value, label: T(`connections.requests.${group}.${value}`) }));
      const chosenTags = new Set((settings.tags || []).map(Number));
      const tags = options.tags || [];
      const problems = (data.problems || []).map((code) => `<li>${esc(errorText(kind, code))}</li>`).join("");
      host.innerHTML = `${problems ? `<ul class="cw-rs-problems" role="status">${problems}</ul>` : ""}
        ${data.several ? `<fieldset class="cw-rs-choices" data-rs-uses><legend>${RH("useFor")}</legend><small class="cw-rs-note">${RH("useForHint")}</small><div>${spec.uses.map((use) => `<label class="cw-rs-chip"><input type="checkbox" data-rs-use="${use}"${(settings.use_for || []).includes(use) ? " checked" : ""}><span>${TH(`connections.requests.uses.${kind}.${use}`)}</span></label>`).join("")}</div></fieldset>` : ""}
        <div class="grid2">
          ${fieldHtml(id("root_folder"), RH("rootFolder"), selectHtml("root_folder", folders, settings.root_folder, R("choose")))}
          ${fieldHtml(id("quality_profile_id"), RH("qualityProfile"), selectHtml("quality_profile_id", qualities, settings.quality_profile_id || "", R("choose")))}
          ${fieldHtml(id("monitor"), RH("monitor"), selectHtml("monitor", choices(spec.monitor, `monitorChoices.${kind}`), settings.monitor, ""))}
          ${spec.availability ? fieldHtml(id("minimum_availability"), RH("availability"), selectHtml("minimum_availability", choices(spec.availability, "availabilityChoices"), settings.minimum_availability, "")) : ""}
          ${spec.types ? fieldHtml(id("series_type"), RH("seriesType"), selectHtml("series_type", choices(spec.types, "seriesTypes"), settings.series_type, "")) : ""}
        </div>
        <fieldset class="cw-rs-choices"><legend>${RH("tags")}</legend><div>${tags.length ? tags.map((tag) => `<label class="cw-rs-chip"><input type="checkbox" data-rs-tag="${Number(tag.id)}"${chosenTags.has(Number(tag.id)) ? " checked" : ""}><span>${esc(tag.name)}</span></label>`).join("") : `<span class="cw-rs-note">${RH("noTags", { name: spec.name })}</span>`}</div></fieldset>
        ${spec.types ? droppedHtml(data, settings) : ""}
        ${checkHtml(id("search_on_add"), RH("searchOnAdd"), settings.search_on_add !== false)}
        ${spec.types ? checkHtml(id("season_folders"), RH("seasonFolders"), settings.season_folders !== false) : ""}`;
      if (spec.types) {
        host.querySelector('[data-rs-use="anime"]')?.addEventListener("change", (event) => {
          const type = el(id("series_type"));
          if (event.target.checked && type.value === "standard" && !host.querySelector('[data-rs-use="standard"]').checked) {
            type.value = "anime";
            type.dispatchEvent(new Event("change", { bubbles: true }));
          }
        });
      }
    }

    function renderInfo(data) {
      const node = el(id("info"));
      if (!node) return;
      const info = data.info || {};
      node.textContent = info.version ? R("version", { name: spec.name, version: info.version }) : "";
      node.classList.toggle("hidden", !info.version);
    }

    function render(data) {
      current = data;
      dirty = false;
      const server = el(id("server"));
      if (server) {
        server.value = data.server_url || "";
        el(id("verify_ssl")).checked = data.verify_ssl === true;
        for (const leaf of ["server", "verify_ssl"]) el(id(leaf)).dataset.touched = "";
        Shared.maskSecret(el(id("key")), !!data.configured);
      }
      renderInfo(data);
      renderSettings(data);
      if (data.connected) setStatus(true, T("connections.auth.connected"));
      else setStatus(false, data.error ? errorText(kind, data.error, data.message) : T("connections.auth.notConnected"));
    }

    async function load() {
      renderAuth();
      profile.ensureUI(() => { void load(); });
      const turn = ++sequence;
      const reply = await fetchJSON(url(), { cache: "no-store" });
      if (turn !== sequence) return;
      if (reply.ok && reply.data?.ok) render(reply.data);
      else setStatus(false, errorText(kind, reply.data?.error, reply.data?.message));
    }

    async function refreshConnections() {
      try { w.invalidateConfigCache?.(); } catch {}
      try { await w.CW?.API?.Config?.load?.(true); } catch {}
      try { w.dispatchEvent(new CustomEvent("auth-changed")); } catch {}
    }

    async function post(path, body) {
      const turn = ++sequence;
      const reply = await fetchJSON(url(path), { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}), cache: "no-store" });
      return { ...reply, stale: turn !== sequence };
    }

    async function connect() {
      const keyInput = el(id("key"));
      const secret = Shared.readSecretField(keyInput);
      const server = txt(el(id("server"))?.value);
      const button = el(id("save"));
      const fail = (code, message) => {
        const text = errorText(kind, code, message);
        setStatus(false, text);
        notify(text);
        throw new Error(text);
      };
      if (!server) fail("server_url_required");
      if (!secret.hasValue) fail("api_key_required");
      const first = !current?.connected;
      button?.classList.add("busy");
      if (button) button.disabled = true;
      let reply;
      try {
        reply = await post("/connect", { server_url: server, verify_ssl: !!el(id("verify_ssl"))?.checked, ...(secret.value ? { api_key: secret.value } : {}) });
      } finally {
        button?.classList.remove("busy");
        if (button) button.disabled = false;
      }
      if (!reply.ok || !reply.data?.ok) fail(reply.data?.error || "unreachable", reply.data?.message);
      if (!reply.stale) render(reply.data);
      await refreshConnections();
      if (first) d.querySelector(`#sec-${kind} .cw-subtile[data-sub="settings"]`)?.click();
    }

    async function disconnect() {
      const reply = await post("/disconnect");
      if (Shared.reportProviderUsage(reply)) return;
      if (!reply.ok || !reply.data?.ok) { notify(T("connections.auth.gen.disconnectFailed", { provider: spec.name })); return; }
      render({ connected: false, configured: false, server_url: "", verify_ssl: false });
      notify(T("connections.auth.gen.disconnected", { provider: spec.name }));
      await refreshConnections();
    }

    function collect() {
      const host = el(id("settings"));
      const value = (leaf) => txt(el(id(leaf))?.value);
      const list = (attr) => Array.from(host.querySelectorAll(`[${attr}]:checked`)).map((node) => node.getAttribute(attr));
      const out = {
        ...(host.querySelector("[data-rs-uses]") ? { use_for: list("data-rs-use") } : {}), monitor: value("monitor"), search_on_add: !!el(id("search_on_add"))?.checked,
        tags: list("data-rs-tag").map(Number),
      };
      if (value("root_folder")) out.root_folder = value("root_folder");
      if (value("quality_profile_id")) out.quality_profile_id = Number(value("quality_profile_id"));
      if (spec.availability) out.minimum_availability = value("minimum_availability");
      if (spec.types) Object.assign(out, { series_type: value("series_type"), season_folders: !!el(id("season_folders"))?.checked, dropped_from: value("dropped_from") });
      return out;
    }

    async function save() {
      const touched = ["server", "key", "verify_ssl"].some((leaf) => el(id(leaf))?.dataset.touched === "1");
      const pending = dirty && current?.connected ? collect() : null;
      if (touched) await connect();
      if (!pending) return;
      const reply = await post("/settings", pending);
      if (!reply.ok || !reply.data?.ok) {
        const text = errorText(kind, reply.data?.error, reply.data?.message);
        notify(text);
        throw new Error(text);
      }
      dirty = false;
      await load();
    }

    const markDirty = () => { dirty = true; };

    return {
      init() {
        renderAuth();
        const host = el(id("settings"));
        if (host && !host.__cwRequestDirty) {
          host.__cwRequestDirty = true;
          host.addEventListener("input", markDirty);
          host.addEventListener("change", markDirty);
        }
      },
      rehydrate: () => { void load(); },
      save,
    };
  }

  w.cwAuth = w.cwAuth || {};
  for (const kind of Object.keys(KINDS)) w.cwAuth[kind] = createServer(kind);
})(window, document);
