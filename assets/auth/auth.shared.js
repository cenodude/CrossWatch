// assets/auth/auth.shared.js
// Shared frontend helpers for auth provider panels.
(function (w, d) {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  if (w.CW?.AuthShared) return;

  const el = (id) => d.getElementById(id);
  const txt = (v) => (typeof v === "string" ? v : (v == null ? "" : String(v))).trim();
  const notify = (m) => { try { if (typeof w.notify === "function") w.notify(m); } catch (_) {} };
  const profileAdapters = new Map();

  function isMaskedSecret(v) {
    const value = txt(v);
    return !!value && (
      value === "********" ||
      value === "**********" ||
      /^[*]{3,}$/.test(value) ||
      (value.length >= 3 && !/[A-Za-z0-9]/.test(value))
    );
  }

  function readSecretField(input) {
    const raw = txt(input && input.value);
    const masked = !!(input && (input.dataset.masked === "1" || isMaskedSecret(raw)));
    if (!raw && !masked) return { hasValue: false, masked: false, value: "" };
    if (masked) return { hasValue: true, masked: true, value: "" };
    return { hasValue: true, masked: false, value: raw };
  }

  function maskSecret(input, hasValue, opts) {
    if (!input) return;
    const mask = txt(opts?.mask) || "********";
    input.value = hasValue ? mask : "";
    input.dataset.masked = hasValue ? "1" : "0";
    input.dataset.loaded = "1";
    input.dataset.touched = "";
    input.dataset.clear = "";
    input.dataset.hasKey = hasValue ? "1" : "";
  }

  function markSecretField(input, value) {
    if (!input) return;
    const text = txt(value);
    input.value = text;
    input.dataset.masked = isMaskedSecret(text) ? "1" : "0";
    input.dataset.loaded = "1";
    if (!input.dataset.touched) input.dataset.touched = "";
  }

  function wireSecretInput(input, opts) {
    if (!input || input.__cwAuthSharedSecret) return;
    const clearOnFocus = opts?.clearOnFocus !== false;
    const clearMask = () => {
      if (input.dataset.masked === "1") {
        input.value = "";
        input.dataset.masked = "0";
        input.dataset.touched = "1";
        input.dataset.hasKey = "";
      }
    };
    if (clearOnFocus) input.addEventListener("focus", clearMask);
    input.addEventListener("beforeinput", clearMask);
    input.addEventListener("input", () => {
      input.dataset.masked = isMaskedSecret(input.value) ? "1" : "0";
      input.dataset.touched = "1";
      if (input.dataset.masked !== "1") input.dataset.hasKey = "";
      try { opts?.onInput?.(input); } catch (_) {}
    });
    input.__cwAuthSharedSecret = true;
  }

  async function fetchJSON(url, opts) {
    const r = await fetch(url, opts || {});
    let data = null;
    try { data = await r.json(); } catch (_) {}
    return { ok: r.ok, data, status: r.status };
  }

  const PROVIDER_LABELS = {
    plex: "Plex", emby: "Emby", jellyfin: "Jellyfin", kodi: "Kodi", floppy: "Floppy",
    trakt: "Trakt", simkl: "SIMKL", mdblist: "MDBList", stremio: "Stremio", bingebase: "BingeBase",
  };

  function providerLabel(provider) {
    const key = txt(provider).toLowerCase();
    return PROVIDER_LABELS[key] || (key ? key.toUpperCase() : "provider");
  }

  function describeUsage(usage) {
    const feature = txt(usage?.feature).toLowerCase();
    const role = txt(usage?.role).toLowerCase();
    if (feature === "sync_pair") {
      const pairId = txt(usage?.pair_id);
      const where = pairId ? T("connections.auth.usage.pairN", {id: pairId}) : T("connections.auth.usage.aPair");
      const side = T(role === "source" ? "connections.auth.usage.source" : "connections.auth.usage.target");
      return `${where} (${side})${usage?.enabled ? "" : ` (${T("connections.auth.usage.disabled")})`}`;
    }
    if (feature === "watcher") {
      const routeId = txt(usage?.route_id);
      const where = routeId ? T("connections.auth.usage.routeN", {id: routeId}) : T("connections.auth.usage.aRoute");
      const side = T(role === "provider" ? "connections.auth.usage.source" : "connections.auth.usage.sink");
      return `${where} (${side})${usage?.enabled ? "" : ` (${T("connections.auth.usage.disabled")})`}`;
    }
    if (feature === "webhook") {
      const inst = txt(usage?.instance) || "default";
      const name = providerLabel(usage?.provider);
      const source = inst === "default" ? name : `${name} ${inst}`;
      return T("connections.auth.usage.webhook", {source, side: T(role === "sink" ? "connections.auth.usage.destination" : "connections.auth.usage.source")});
    }
    if (feature === "capture") {
      const where = T("connections.auth.usage.captureN", {n: String(usage?.number || "")});
      return `${where}${usage?.enabled ? "" : ` (${T("connections.auth.usage.disabled")})`}`;
    }
    if (feature === "playlist") {
      const name = txt(usage?.name);
      return name ? T("connections.auth.usage.playlistN", {name}) : T("connections.auth.usage.playlists", {count: Number(usage?.count) || 1});
    }
    return txt(usage?.label) || T("connections.auth.usage.unknown");
  }

  function isProviderInUse(res) {
    const data = res?.data ?? res;
    return res?.status === 409 || txt(data?.error) === "provider_in_use";
  }

  function providerUsageMessage(res) {
    const data = res?.data ?? res;
    if (!isProviderInUse(res)) return "";
    const usages = Array.isArray(data?.usages) ? data.usages : [];
    if (!usages.length) return txt(data?.message) || T("connections.auth.inUse");
    const inst = txt(data?.instance) || "default";
    const name = providerLabel(data?.provider);
    const subject = inst === "default" ? T("connections.auth.usage.connection", {name}) : T("connections.auth.usage.instance", {name, inst});
    const details = usages.map(describeUsage).join(", ");
    return T("connections.auth.usage.cannotDelete", {subject, details});
  }

  const CONNECTION_WARN_VISIBLE_MS = 10000;
  const CONNECTION_WARN_FADE_MS = 700;

  function connectionWarnNodes(root = d) {
    const all = [...root.querySelectorAll(".cw-connection-footer-warn")];
    const visible = all.filter((node) => node.offsetParent !== null);
    return visible.length ? visible : all;
  }

  function clearConnectionWarning(node) {
    if (!node) return;
    clearTimeout(node.__cwWarnFade);
    clearTimeout(node.__cwWarnHide);
    node.__cwWarnFade = 0;
    node.__cwWarnHide = 0;
    node.classList.add("hidden");
    node.classList.remove("is-fading");
    node.textContent = "";
  }

  function clearConnectionWarnings(root = d) {
    root?.querySelectorAll(".cw-connection-footer-warn").forEach(clearConnectionWarning);
  }

  function showConnectionWarning(message, root = d) {
    const text = txt(message);
    if (!text || !root) return false;
    const nodes = connectionWarnNodes(root);
    if (!nodes.length) return false;
    nodes.forEach((node) => {
      clearTimeout(node.__cwWarnFade);
      clearTimeout(node.__cwWarnHide);
      node.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">warning</span><span class="cw-connection-footer-warn-text"></span>`;
      node.lastElementChild.textContent = text;
      node.classList.remove("hidden", "is-fading");
      node.__cwWarnFade = setTimeout(() => {
        node.classList.add("is-fading");
        node.__cwWarnHide = setTimeout(() => clearConnectionWarning(node), CONNECTION_WARN_FADE_MS);
      }, CONNECTION_WARN_VISIBLE_MS);
    });
    return true;
  }

  function reportProviderUsage(res) {
    const message = providerUsageMessage(res);
    if (!message) return false;
    if (!showConnectionWarning(message)) notify(message);
    return true;
  }

  async function getConfig() {
    if (w._cfgCache) return w._cfgCache;
    const r = await fetchJSON("/api/config?ts=" + Date.now(), { cache: "no-store" });
    return r.ok ? (r.data || {}) : {};
  }

  async function saveMergedConfig(mergeFn) {
    const fresh = await fetchJSON("/api/config?ts=" + Date.now(), { cache: "no-store" });
    const cfg = fresh.ok && fresh.data && typeof fresh.data === "object" ? fresh.data : {};
    try { mergeFn?.(cfg); } catch (_) {}
    const saved = await fetchJSON("/api/config", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
      cache: "no-store",
    });
    if (!saved.ok) throw new Error(`POST /api/config ${saved.status || ""}`.trim());
    try { w._cfgCache = JSON.parse(JSON.stringify(cfg)); } catch (_) { w._cfgCache = cfg; }
    try { w.CW?.Cache?.setCfg?.(cfg); } catch (_) {}
    return cfg;
  }

  function setStatusPill(target, state, msg) {
    const node = typeof target === "string" ? el(target) : target;
    if (!node) return;
    node.classList.remove("hidden", "ok", "warn");

    const value = typeof state === "boolean" ? (state ? "ok" : "warn") : txt(state).toLowerCase();
    if (!value || value === "hidden" || value === "none" || value === "clear") {
      node.classList.add("hidden");
      node.textContent = "";
      return;
    }

    const ok = value === "ok" || value === "connected" || value === "success";
    node.classList.add(ok ? "ok" : "warn");
    node.textContent = msg || (ok ? T("connections.auth.connected") : T("connections.auth.notConnected"));
  }

  function setStatus(msgId, ok, msg) {
    setStatusPill(msgId, ok ? "ok" : "warn", msg);
  }

  function setConnectLocked(targets, locked, message) {
    const list = Array.isArray(targets) ? targets : [targets];
    list.forEach((target) => {
      const node = typeof target === "string" ? el(target) : target;
      if (!node) return;
      node.disabled = node.classList.contains("busy");
      node.removeAttribute("aria-disabled");
      node.classList.remove("cw-auth-connect-locked");
      node.classList.toggle("cw-page-reconnect", !!locked && !/restart/i.test(node.id));
      if (locked) {
        if (!Object.prototype.hasOwnProperty.call(node.dataset, "cwConnectLockPrevTitle")) {
          node.dataset.cwConnectLockPrevTitle = node.getAttribute("title") || "";
        }
        if (!/restart/i.test(node.id)) {
          if (node.dataset.cwConnectOriginalLabel === undefined) node.dataset.cwConnectOriginalLabel = node.innerHTML;
          if (node.textContent !== T("connections.auth.reconnect")) node.textContent = T("connections.auth.reconnect");
        }
        node.setAttribute("title", T("connections.auth.reconnectTitle"));
      } else {
        if (node.dataset.cwConnectOriginalLabel !== undefined) {
          node.innerHTML = node.dataset.cwConnectOriginalLabel;
          delete node.dataset.cwConnectOriginalLabel;
        }
        if (node.dataset.cwConnectLockPrevTitle !== undefined) {
          const previous = node.dataset.cwConnectLockPrevTitle;
          if (previous) node.setAttribute("title", previous);
          else node.removeAttribute("title");
          delete node.dataset.cwConnectLockPrevTitle;
        }
      }
    });
  }

  async function captureAuthCompletion(profile) {
    const instance = profile.getInstance();
    const response = await fetchJSON("/api/config?ts=" + Date.now(), { cache: "no-store" });
    if (!response.ok || !response.data || profile.getInstance() !== instance) throw new Error(T("connections.auth.loadInstanceFailed"));
    const before = profile.cfgBlock(response.data, false)?.auth_completed_at;
    return (current) => {
      if (profile.getInstance() !== instance) return false;
      const block = profile.cfgBlock(current || {}, false);
      return !!(block?.access_token && block.auth_completed_at && block.auth_completed_at !== before);
    };
  }

  const escWait = (value) => String(value == null ? "" : value).replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  const scriptJSON = (value) => JSON.stringify(value).replace(/</g, "\\u003c");

  function parseRgb(value) {
    const parts = String(value || "").split(",").map((n) => Math.max(0, Math.min(255, Number(n))));
    return parts.length === 3 && parts.every((n) => Number.isFinite(n)) ? parts : null;
  }

  function rgbLum(rgb) {
    return (0.2126 * rgb[0] + 0.7152 * rgb[1] + 0.0722 * rgb[2]) / 255;
  }

  function mixWhite(rgb, amount) {
    return rgb.map((n) => Math.round(n + (255 - n) * amount));
  }

  function waitBrand(label, key) {
    const meta = w.CW?.ProviderMeta;
    const info = meta?.brandInfo ? meta.brandInfo(key || label) : null;
    const providerKey = txt(info?.key || key).toUpperCase();
    const pair = w.CW?.connectionBrand?.(providerKey) || null;
    const fallback = parseRgb(info?.tone?.rgb) || [124, 92, 255];
    let c1 = parseRgb(pair?.c1) || fallback;
    let c2 = parseRgb(pair?.c2) || c1;
    if (Math.abs(rgbLum(c1) - rgbLum(c2)) > 0.5) c2 = c1;
    const icon = txt(info?.icon);
    return {
      label: txt(label) || txt(info?.label) || "the provider",
      logo: icon ? (/^https?:/i.test(icon) ? icon : location.origin + icon) : "",
      c1,
      c2,
    };
  }

  function waitPageHtml(brand, opts) {
    const rgb = (c) => "rgb(" + c.join(",") + ")";
    const light = rgbLum(brand.c1) > 0.62 && rgbLum(brand.c2) > 0.62;
    const t1 = rgbLum(brand.c1) < 0.3 ? mixWhite(brand.c1, 0.55) : mixWhite(brand.c1, 0.3);
    const t2 = rgbLum(brand.c2) < 0.3 ? mixWhite(brand.c2, 0.55) : mixWhite(brand.c2, 0.3);
    const code = txt(opts.code).replace(/[^A-Za-z0-9-]/g, "");
    const url = txt(opts.url);
    const seconds = Math.max(1, Number(opts.seconds) || (code ? 6 : 3));
    const heading = txt(opts.message) || (code ? T("connections.auth.wait.enterCode", {name: brand.label}) : url ? T("connections.auth.wait.opening", {name: brand.label}) : T("connections.auth.wait.contacting", {name: brand.label}));
    const logo = brand.logo ? '<img src="' + escWait(brand.logo) + '" alt="" style="display:block;margin:0 auto 18px;max-width:150px;max-height:72px;width:auto;height:auto">' : "";
    const codeHtml = code
      ? '<div style="font-size:38px;font-weight:800;letter-spacing:.18em;padding-left:.18em;word-break:break-all;background:linear-gradient(135deg,' + rgb(t1) + ',' + rgb(t2) + ');-webkit-background-clip:text;background-clip:text;color:transparent">' + escWait(code) + '</div>' +
        '<div id="cw-wait-state" style="font-size:12px;opacity:.65;margin-top:10px;min-height:16px"></div>'
      : "";
    const action = url
      ? '<button id="cw-wait-go" type="button" style="margin-top:18px;cursor:pointer;border:0;border-radius:10px;padding:11px 18px;font:600 14px system-ui,sans-serif;color:' + (light ? "#0b0d12" : "#fff") + ';background:linear-gradient(135deg,' + rgb(brand.c1) + ',' + rgb(brand.c2) + ');box-shadow:0 0 16px rgba(' + brand.c2.join(",") + ',.4)">' + (code ? TH("connections.auth.wait.copyContinue") : TH("connections.auth.wait.continue")) + '</button>' +
        '<div style="font-size:12px;opacity:.55;margin-top:14px">' + TH("connections.auth.wait.continuing", {name: brand.label, seconds: "__CW_SECONDS__"}).replace("__CW_SECONDS__", '<span id="cw-wait-left">' + seconds + '</span>') + '</div>'
      : '<div style="font-size:12px;opacity:.5;margin-top:14px">' + TH("connections.auth.wait.ownWay") + '</div>';
    const script = url
      ? '<script>(function(){var code=' + scriptJSON(code) + ',url=' + scriptJSON(url) + ',left=' + seconds + ';' +
        'function state(t){var s=document.getElementById("cw-wait-state");if(s)s.textContent=t}' +
        'function legacy(){if(!code)return false;try{var t=document.createElement("textarea");t.value=code;t.setAttribute("readonly","");t.style.position="fixed";t.style.top="-9999px";document.body.appendChild(t);t.select();var ok=document.execCommand("copy");t.remove();return ok}catch(e){return false}}' +
        'try{if(code&&navigator.clipboard&&window.isSecureContext){navigator.clipboard.writeText(code).then(function(){state("Code copied - paste it on the next page")},function(){})}}catch(e){}' +
        'var tried=false;function go(){window.__cwWaitDone=true;location.href=url}' +
        'document.getElementById("cw-wait-go").addEventListener("click",function(){if(!code||tried||legacy())return go();tried=true;var b=this;function fail(){window.__cwWaitHold=true;clearInterval(iv);var l=document.getElementById("cw-wait-left");if(l&&l.parentNode)l.parentNode.style.display="none";state("Copy failed - copy the code above, then continue");b.textContent="Continue"}if(navigator.clipboard&&window.isSecureContext){navigator.clipboard.writeText(code).then(go,fail)}else fail()});' +
        'var iv=setInterval(function(){left-=1;var n=document.getElementById("cw-wait-left");if(n)n.textContent=String(Math.max(0,left));if(left<=0)clearInterval(iv)},1000);' +
        '})();<\/script>'
      : "";
    return '<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>CrossWatch - ' + escWait(brand.label) + '</title>' +
      '<body style="margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#09090b;color:#f4f4f5;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;text-align:center">' +
      '<div style="padding:24px;max-width:440px">' + logo +
      '<div style="font-size:14px;opacity:.75;margin-bottom:14px">' + escWait(heading) + '</div>' +
      codeHtml + action + '</div>' + script + '</body>';
  }

  function writeWaitPage(win, opts) {
    if (!win || win.closed) return false;
    try {
      win.document.open();
      win.document.write(waitPageHtml(waitBrand(opts?.label, opts?.key), opts || {}));
      win.document.close();
      return true;
    } catch {
      return false;
    }
  }

  function openWaitWindow(label, message, key) {
    let win = null;
    try { win = w.open("about:blank", "_blank"); } catch {}
    if (!win) return null;
    try { win.opener = null; } catch {}
    writeWaitPage(win, { label, key, message });
    return win;
  }

  function showWaitCode(win, opts) {
    const o = opts || {};
    const url = txt(o.url);
    if (!win || win.closed || !url) return false;
    if (!writeWaitPage(win, o)) {
      try { win.location.href = url; } catch {}
      return true;
    }
    const seconds = Math.max(1, Number(o.seconds) || (txt(o.code) ? 6 : 3));
    setTimeout(() => {
      try {
        if (!win || win.closed || win.__cwWaitDone || win.__cwWaitHold) return;
      } catch {
        return;
      }
      if (typeof o.shouldContinue === "function" && !o.shouldContinue()) {
        try { win.close(); } catch {}
        return;
      }
      if (typeof o.navigate === "function") { o.navigate(win, url); return; }
      try { win.location.href = url; } catch {}
    }, seconds * 1000);
    return true;
  }

  function closeWaitWindow(win) {
    try { if (win && !win.closed) win.close(); } catch {}
  }

  function mediaAuthGuide(root, opts) {
    if (!root) return null;
    let node = root.querySelector(".cw-auth-journey");
    if (!node) {
      node = d.createElement("div");
      node.className = "cw-auth-journey";
      const authPanel = root.querySelector('.cw-subpanel[data-sub="auth"]');
      if (authPanel) authPanel.insertBefore(node, authPanel.firstChild || null);
    }
    const label = txt(opts?.label) || T("connections.auth.mediaServer");
    const kind = txt(opts?.kind).toLowerCase();
    const title = txt(opts?.title) || T("connections.auth.connectName", {name: label});
    const copy = txt(opts?.copy) || (
      kind === "plex"
        ? T("connections.auth.journeyPlex")
        : T("connections.auth.journeyServer", {name: label})
    );
    const brand = kind === "plex"
      ? { c1: "229,160,13", c2: "229,160,13", logo: "PLEX", help: w.CW.HelpLinks.url("plex") }
      : kind === "emby"
        ? { c1: "82,181,75", c2: "82,181,75", logo: "EMBY", help: w.CW.HelpLinks.url("emby") }
        : { c1: "0,164,220", c2: "170,92,195", logo: "JELLYFIN", help: w.CW.HelpLinks.url("jellyfin") };
    node.style.setProperty("--cw-auth-c1", brand.c1);
    node.style.setProperty("--cw-auth-c2", brand.c2);
    node.style.setProperty("--cw-auth-logo", `url("/assets/img/${brand.logo}.svg")`);
    node.innerHTML = `
      <span class="material-symbols-rounded cw-auth-journey-icon" aria-hidden="true">link</span>
      <div class="cw-auth-journey-text">
        <div class="cw-auth-journey-title">${title}</div>
        <div class="cw-auth-journey-copy">${copy}</div>
      </div>
      <a class="cw-auth-journey-help" href="${brand.help}" target="_blank" rel="noopener noreferrer" aria-label="${TH("connections.auth.openGuideName", {name: label})}" title="${TH("connections.auth.openGuide")}"><span class="material-symbols-rounded" aria-hidden="true">help</span></a>`;
    return node;
  }

  function setMediaAuthStep(root, step) {
    if (!root) return;
    const order = ["auth", "settings", "whitelist", "users"];
    const active = Math.max(0, order.indexOf(txt(step).toLowerCase()));
    root.querySelectorAll(".cw-auth-step").forEach((node, index) => {
      node.classList.toggle("active", index <= active);
    });
  }

  function applyMediaTabState(root, state) {
    if (!root) return;
    const settingsEnabled = !!state?.settingsEnabled;
    const whitelistEnabled = !!state?.whitelistEnabled;
    root.querySelectorAll(".cw-subtile[data-sub]").forEach((btn) => {
      const sub = txt(btn.dataset.sub).toLowerCase();
      const disabled = (sub === "settings" && !settingsEnabled) || ((sub === "whitelist" || sub === "users") && !whitelistEnabled);
      btn.disabled = disabled;
      btn.classList.toggle("is-disabled", disabled);
      if (disabled) btn.setAttribute("aria-disabled", "true");
      else btn.removeAttribute("aria-disabled");
      if (disabled) {
        btn.title = sub === "settings" ? T("connections.auth.connectFirst") : sub === "users" ? T("connections.auth.connectUsers") : T("connections.auth.connectLibraries");
      } else {
        btn.removeAttribute("title");
      }
    });
    root.querySelectorAll(".cw-subpanel[data-sub]").forEach((panel) => {
      const sub = txt(panel.dataset.sub).toLowerCase();
      const locked = (sub === "settings" && !settingsEnabled) || ((sub === "whitelist" || sub === "users") && !whitelistEnabled);
      panel.classList.toggle("is-locked", locked);
    });
  }

  function flashCopyButton(btn, text) {
    if (!btn) return;
    const old = btn.textContent;
    btn.textContent = text || T("connections.auth.copied");
    btn.classList.add("copied");
    clearTimeout(btn.__cwAuthCopyTimer);
    btn.__cwAuthCopyTimer = setTimeout(() => {
      btn.textContent = old || T("connections.auth.copy");
      btn.classList.remove("copied");
    }, 900);
  }

  async function copyText(value, btn, opts) {
    const text = txt(value);
    if (!text) {
      if (opts?.emptyMessage) notify(opts.emptyMessage);
      return false;
    }
    if (await w.cwCopyText?.(text)) {
      flashCopyButton(btn, opts?.copiedText);
      if (opts?.successMessage) notify(opts.successMessage);
      return true;
    }
    if (opts?.failureMessage !== false) notify(opts?.failureMessage || T("connections.auth.copyFailed"));
    return false;
  }

  async function copyField(field, btn, opts) {
    const node = typeof field === "string" ? el(field) : field;
    const value = txt(node && ("value" in node ? node.value : node.textContent));
    if (!opts?.allowMasked && isMaskedSecret(value)) {
      if (opts?.emptyMessage) notify(opts.emptyMessage);
      return false;
    }
    return copyText(value, btn, opts);
  }

  function wireCopyButton(btn, field, opts) {
    const button = typeof btn === "string" ? el(btn) : btn;
    if (!button || button.__cwAuthCopyWired) return;
    button.__cwAuthCopyWired = true;
    button.addEventListener("click", (ev) => {
      ev.preventDefault();
      void copyField(field, button, opts);
    });
  }

  function createProfileAdapter(opts) {
    const provider = txt(opts.provider);
    const configKey = txt(opts.configKey || provider);
    const label = txt(opts.label || provider);
    const selectId = txt(opts.selectId || `${provider}_instance`);
    const storageKey = txt(opts.storageKey || `cw.ui.${provider}.auth.instance.v1`);
    const sectionId = txt(opts.sectionId || `sec-${provider}`);
    const panelSelector = opts.panelSelector || `#${sectionId} .cw-meta-provider-panel`;
    const apiProvider = txt(opts.instanceProvider || provider);
    const title = txt(opts.title || T("connections.auth.selectInstance", {name: label}));
    let uiObserver = null;

    function addDefaultOption(sel) {
      if (!sel || sel.options.length) return;
      const option = d.createElement("option");
      option.value = "default";
      option.textContent = T("connections.auth.default");
      option.dataset.friendlyLabel = "";
      option.dataset.userProfileLabel = "";
      option.dataset.userProfileId = "";
      sel.appendChild(option);
      sel.value = "default";
    }

    function getInstance() {
      const sel = el(selectId);
      let value = sel ? txt(sel.value) : "";
      if (!value || (value === "default" && sel && sel.options && sel.options.length <= 1)) {
        try { value = localStorage.getItem(storageKey) || value || ""; } catch (_) {}
      }
      value = txt(value) || "default";
      return value.toLowerCase() === "default" ? "default" : value;
    }

    function setInstance(value) {
      const id = txt(value) || "default";
      try { localStorage.setItem(storageKey, id); } catch (_) {}
      const sel = el(selectId);
      if (sel) sel.value = id;
    }

    function api(path) {
      const p = String(path || "");
      const sep = p.indexOf("?") >= 0 ? "&" : "?";
      return p + sep + "instance=" + encodeURIComponent(getInstance()) + "&ts=" + Date.now();
    }

    function cfgBlock(cfg, create) {
      cfg = cfg || {};
      let base = (cfg[configKey] && typeof cfg[configKey] === "object") ? cfg[configKey] : null;
      if (!base && create) base = cfg[configKey] = {};
      if (!base) return {};
      const inst = getInstance();
      if (inst === "default") return base;
      if (!base.instances || typeof base.instances !== "object") {
        if (!create) return {};
        base.instances = {};
      }
      if (!base.instances[inst] || typeof base.instances[inst] !== "object") {
        if (!create) return {};
        base.instances[inst] = {};
      }
      return base.instances[inst];
    }

    async function refreshOptions(preserve) {
      const sel = el(selectId);
      if (!sel) return;
      sel.dataset.cwSort = "alphabetical";
      addDefaultOption(sel);
      let want = preserve === false ? "default" : getInstance();
      try {
        const r = await fetch(`/api/provider-instances/${encodeURIComponent(apiProvider)}?ts=${Date.now()}`, { cache: "no-store" });
        const arr = await r.json().catch(() => []);
        const opts = Array.isArray(arr) ? arr : [];
        sel.innerHTML = "";
        const addOpt = (id, text, meta) => {
          const option = d.createElement("option");
          option.value = String(id);
          option.textContent = String(text || id);
          option.dataset.friendlyLabel = txt(meta?.friendly_label);
          sel.appendChild(option);
        };
        const scope = w.CW?.SettingsScope?.active?.() ? w.CW.SettingsScope : null;
        const allowed = (id) => !scope || scope.allowsInstance(apiProvider, id);
        const defaultRow = opts.find((item) => item && item.id === "default") || {};
        if (allowed("default")) addOpt("default", defaultRow.display_label || defaultRow.label || T("connections.auth.default"), defaultRow);
        opts.forEach((item) => {
          if (item && item.id && item.id !== "default" && allowed(item.id)) addOpt(item.id, item.display_label || item.label || item.id, item);
        });
        if (!Array.from(sel.options).some((option) => option.value === want)) want = allowed("default") ? "default" : (sel.options[0]?.value || "default");
        if (want === "default" && defaultRow.configured === false) {
          const firstReady = opts.find((item) => item && item.id && item.id !== "default" && item.configured);
          if (firstReady) want = String(firstReady.id);
        }
        sel.value = want;
        setInstance(want);
        syncMetaInputs();
      } catch (_) {}
    }

    function selectedOption() {
      const sel = el(selectId);
      return sel?.selectedOptions?.[0] || null;
    }

    function syncMetaInputs(force) {
      const labelInput = el(`${selectId}_label`);
      const option = selectedOption();
      if (labelInput) {
        if (!force && labelInput.dataset.dirty === "1") return;
        labelInput.value = txt(option?.dataset?.friendlyLabel);
        labelInput.dataset.loaded = "1";
        labelInput.dataset.dirty = "";
      }
    }

    async function saveProfileMeta() {
      const labelInput = el(`${selectId}_label`);
      const inst = getInstance();
      const payload = {};
      if (labelInput) payload.label = txt(labelInput.value).slice(0, 12);
      if (labelInput && txt(labelInput.dataset.dirty) !== "1" && payload.label === txt(selectedOption()?.dataset?.friendlyLabel).slice(0, 12)) return;
      try {
        const r = await fetch(`/api/provider-instances/${encodeURIComponent(apiProvider)}/${encodeURIComponent(inst)}?ts=${Date.now()}`, {
          method: "PATCH",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
          cache: "no-store",
        });
        const j = await r.json().catch(() => ({}));
        if (!r.ok || j?.ok === false) throw new Error(String(j?.error || "save_failed"));
        await refreshOptions(true);
        syncMetaInputs(true);
        try { w.invalidateConfigCache?.(); } catch {}
        try { w.dispatchEvent(new CustomEvent("cw-user-profiles-changed")); } catch {}
        try { w.dispatchEvent(new CustomEvent("auth-changed")); } catch {}
      } catch (e) {
        notify(T("connections.auth.labelFailed", {error: String(e && e.message ? e.message : e)}));
      }
    }

    function ensureUI(onChange) {
      const panel = d.querySelector(panelSelector) || d.querySelector(`#${sectionId}`);
      const head = panel ? panel.querySelector(".cw-panel-head") : null;
      if (!head) {
        if (!uiObserver) {
          try {
            uiObserver = new MutationObserver(() => {
              const retryPanel = d.querySelector(panelSelector) || d.querySelector(`#${sectionId}`);
              const retryHead = retryPanel ? retryPanel.querySelector(".cw-panel-head") : null;
              if (!retryHead) return;
              try { uiObserver.disconnect(); } catch (_) {}
              uiObserver = null;
              ensureUI(onChange);
            });
            uiObserver.observe(d.documentElement || d.body, { childList: true, subtree: true });
          } catch (_) {}
        }
        return;
      }
      if (uiObserver) {
        try { uiObserver.disconnect(); } catch (_) {}
        uiObserver = null;
      }
      if (head.__cwProfileAdapter) return;
      head.__cwProfileAdapter = true;

      const wrap = d.createElement("div");
      wrap.className = "inline cw-profile-switcher";
      wrap.dataset.cwProfileProvider = apiProvider;
      wrap.dataset.cwProfileSelect = selectId;
      wrap.style.display = "flex";
      wrap.style.gap = "8px";
      wrap.style.alignItems = "center";
      wrap.style.marginLeft = "auto";
      wrap.style.flexWrap = "nowrap";
      wrap.title = title;

      const lab = d.createElement("span");
      lab.className = "muted";
      lab.dataset.cwProfileLabel = "true";
      lab.textContent = T("connections.auth.instance");

      const sel = d.createElement("select");
      sel.id = selectId;
      sel.name = selectId;
      sel.className = "input";
      sel.__cwIconSelectCfg = {
        className: "cw-connection-profile-select",
        menuClassName: `cw-connection-profile-menu cw-connection-profile-menu-${String(apiProvider || "").toLowerCase().replace(/[^a-z0-9_-]+/g, "-")}`,
      };
      sel.style.minWidth = "160px";
      sel.style.width = "auto";
      sel.style.maxWidth = "220px";
      sel.style.flex = "0 0 auto";
      addDefaultOption(sel);
      setInstance(getInstance());

      const labelInput = d.createElement("input");
      labelInput.id = `${selectId}_label`;
      labelInput.name = `${selectId}_label`;
      labelInput.className = "input cw-profile-label-input";
      labelInput.type = "text";
      labelInput.maxLength = 12;
      labelInput.placeholder = T("connections.auth.displayName");
      labelInput.title = T("connections.auth.displayNameTitle");
      labelInput.autocomplete = "off";
      labelInput.spellcheck = false;

      const labelWrap = d.createElement("label");
      labelWrap.className = "cw-profile-label-field";
      labelWrap.htmlFor = labelInput.id;
      const labelCaption = d.createElement("span");
      labelCaption.textContent = T("connections.auth.displayName");
      labelWrap.append(labelCaption, labelInput);

      const btnNew = d.createElement("button");
      btnNew.type = "button";
      btnNew.className = "btn secondary cw-profile-new";
      btnNew.id = `${selectId}_new`;
      btnNew.textContent = T("connections.auth.new");

      const btnDel = d.createElement("button");
      btnDel.type = "button";
      btnDel.className = "btn secondary cw-profile-delete";
      btnDel.id = `${selectId}_del`;
      btnDel.textContent = T("connections.auth.delete");

      wrap.append(lab, sel, labelWrap, btnNew, btnDel);
      head.appendChild(wrap);
      const initialInstance = getInstance();
      Promise.resolve(refreshOptions(true)).then(() => {
        if (getInstance() === initialInstance) return;
        try { Promise.resolve(onChange?.()).catch(() => {}); } catch (_) {}
      }).catch(() => {});

      sel.addEventListener("change", () => {
        setInstance(sel.value);
        syncMetaInputs(true);
        try { Promise.resolve(onChange?.()).catch(() => {}); } catch (_) {}
      });
      [labelInput].forEach((input) => {
        input.addEventListener("input", () => {
          if (input === labelInput && input.value.length > 12) input.value = input.value.slice(0, 12);
          input.dataset.dirty = "1";
        });
        input.addEventListener("change", () => {
          input.dataset.dirty = "1";
        });
      });
      btnNew.addEventListener("click", async () => {
        try {
          const r = await fetch(`/api/provider-instances/${encodeURIComponent(apiProvider)}/next?ts=${Date.now()}`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: "{}",
            cache: "no-store",
          });
          const j = await r.json().catch(() => ({}));
          const id = txt(j && j.id);
          if (!r.ok || (j && j.ok === false) || !id) {
            const err = new Error(String((j && j.error) || "create_failed"));
            if (j && j.limit) err.limit = j.limit;
            throw err;
          }
          setInstance(id);
          await refreshOptions(true);
          try { panel.dispatchEvent(new CustomEvent("cw-auth-profile-created", { bubbles: true, detail: { provider: apiProvider, instance: id } })); } catch (_) {}
          try { Promise.resolve(onChange?.()).catch(() => {}); } catch (_) {}
        } catch (e) {
          const message = e && e.message === "profile_limit_reached" ? T("connections.auth.maxInstances", {n: e.limit || 10}) : (e && e.message ? e.message : e);
          notify(T("connections.auth.createFailed", {error: String(message)}));
        }
      });
      btnDel.addEventListener("click", async () => {
        const id = getInstance();
        if (id === "default") return notify(T("connections.auth.defaultUndeletable"));
        if (!confirm(T("connections.auth.confirmDeleteInstance", {name: label, id}))) return;
        try {
          const r = await fetchJSON(`/api/provider-instances/${encodeURIComponent(apiProvider)}/${encodeURIComponent(id)}`, { method: "DELETE", cache: "no-store" });
          if (reportProviderUsage(r)) return;
          const j = r.data || {};
          if (!r.ok || j.ok === false) throw new Error(String(j.error || "delete_failed"));
          setInstance("default");
          await refreshOptions(false);
          try { w.invalidateConfigCache?.(); } catch (_) {}
          try { await w.CW?.API?.Config?.load?.(true); } catch (_) {}
          try { w.dispatchEvent(new CustomEvent("cw-user-profiles-changed")); } catch (_) {}
          try { w.dispatchEvent(new CustomEvent("auth-changed")); } catch (_) {}
          try { Promise.resolve(onChange?.()).catch(() => {}); } catch (_) {}
        } catch (e) {
          notify(T("connections.auth.deleteFailed", {error: String(e && e.message ? e.message : e)}));
        }
      });
    }

    const adapter = { getInstance, setInstance, api, cfgBlock, refreshOptions, ensureUI, saveProfileMeta };
    profileAdapters.set(selectId, adapter);
    return adapter;
  }

  async function saveVisibleProfileLabels(root) {
    const scope = root || d;
    const selects = Array.from(scope.querySelectorAll?.(".cw-profile-switcher select") || []);
    for (const sel of selects) {
      const adapter = profileAdapters.get(String(sel.id || ""));
      if (adapter) await adapter.saveProfileMeta();
    }
  }

  (function wireQcAutoScroll() {
    const TOP_PAD = 42;
    const scrollContainer = (node) => {
      const panel = node?.closest?.(".cw-connection-modal-panel");
      const direct = panel?.querySelector(":scope > .auth-card, :scope > .cw-subpanels");
      if (direct) return direct;
      let p = node?.parentElement;
      while (p && p !== d.body) {
        const oy = w.getComputedStyle(p).overflowY;
        if ((oy === "auto" || oy === "scroll") && p.scrollHeight > p.clientHeight) return p;
        p = p.parentElement;
      }
      return null;
    };
    const revealScroll = (node, oldClass) => {
      if (!node || !node.id || !/_qc_state$/.test(node.id)) return;
      const wasHidden = /(^|\s)hidden(\s|$)/.test(oldClass || "");
      const isHidden = node.classList.contains("hidden");
      if (wasHidden === isHidden) return;
      const container = scrollContainer(node);
      if (!container) return;
      requestAnimationFrame(() => {
        try {
          if (!isHidden) {
            const delta = node.getBoundingClientRect().top - container.getBoundingClientRect().top - TOP_PAD;
            container.scrollTo({ top: Math.max(0, container.scrollTop + delta), behavior: "smooth" });
          } else {
            container.scrollTo({ top: 0, behavior: "smooth" });
          }
        } catch (_) {}
      });
    };
    const obs = new MutationObserver((records) => {
      for (const m of records) {
        if (m.type === "attributes" && m.attributeName === "class") revealScroll(m.target, m.oldValue);
      }
    });
    const attach = () => {
      const root = d.getElementById("auth-providers") || d.body;
      if (!root) return;
      try { obs.observe(root, { subtree: true, attributes: true, attributeFilter: ["class"], attributeOldValue: true }); } catch (_) {}
    };
    if (d.readyState === "loading") d.addEventListener("DOMContentLoaded", attach, { once: true });
    else attach();
  })();

  function createDevicePoll(opts) {
    opts = opts || {};
    const minIntervalMs = Math.max(1000, Number(opts.minIntervalMs) || 5000);
    const maxTotalMs = Math.max(minIntervalMs, Number(opts.maxTotalMs) || 300000);
    const backoffCapMs = Math.max(minIntervalMs, Number(opts.backoffCapMs) || 60000);
    const method = String(opts.method || "POST").toUpperCase();

    let gen = 0;
    let timer = null;
    let controller = null;
    let deadline = 0;
    let baseIntervalMs = minIntervalMs;
    let backoffStep = 0;
    let running = false;

    const clearTimer = () => { if (timer) { clearTimeout(timer); timer = null; } };
    const abort = () => { if (controller) { try { controller.abort(); } catch (_) {} controller = null; } };

    function stop() {
      gen++;
      running = false;
      clearTimer();
      abort();
      backoffStep = 0;
    }

    function parseRetryAfter(value) {
      if (!value) return 0;
      const s = String(value).trim();
      if (/^\d+$/.test(s)) return Math.max(0, parseInt(s, 10) * 1000);
      const when = Date.parse(s);
      return isNaN(when) ? 0 : Math.max(0, when - Date.now());
    }

    function backoffDelay() {
      const grown = baseIntervalMs * Math.pow(2, Math.max(0, backoffStep));
      return Math.min(backoffCapMs, grown) + Math.floor(Math.random() * 500);
    }

    function schedule(myGen, delay) {
      if (myGen !== gen) return;
      clearTimer();
      timer = setTimeout(() => tick(myGen), Math.max(minIntervalMs, Number(delay) || minIntervalMs));
    }

    async function tick(myGen) {
      if (myGen !== gen) return;
      if (Date.now() >= deadline) {
        stop();
        try { opts.onTimeout?.(); } catch (_) {}
        return;
      }
      if (opts.shouldPause && opts.shouldPause()) {
        schedule(myGen, minIntervalMs);
        return;
      }

      controller = new AbortController();
      let status = 0, data = null, retryAfterMs = 0, failed = false;
      try {
        const target = typeof opts.url === "function" ? opts.url() : String(opts.url || "");
        const init = { method, cache: "no-store", signal: controller.signal };
        if (method !== "GET" && method !== "HEAD") {
          init.headers = opts.headers || { "Content-Type": "application/json" };
          init.body = opts.body != null ? opts.body : "{}";
        } else if (opts.headers) {
          init.headers = opts.headers;
        }
        const r = await fetch(target, init);
        status = r.status;
        if (status === 429) retryAfterMs = parseRetryAfter(r.headers.get("Retry-After"));
        try { data = await r.json(); } catch (_) { data = null; }
      } catch (_) {
        failed = true;
      } finally {
        controller = null;
      }

      if (myGen !== gen) return;

      if (failed) { backoffStep++; schedule(myGen, backoffDelay()); return; }
      if (status === 429) { backoffStep++; schedule(myGen, Math.max(retryAfterMs, backoffDelay())); return; }
      if (status >= 500) { backoffStep++; schedule(myGen, backoffDelay()); return; }

      const verdict = (opts.classify && opts.classify(status, data || {})) || {};
      const state = verdict.state || "pending";
      if (verdict.intervalMs) baseIntervalMs = Math.max(minIntervalMs, Number(verdict.intervalMs));

      if (state === "authorized") { stop(); try { opts.onAuthorized?.(data || {}); } catch (_) {} return; }
      if (state === "expired") { stop(); try { opts.onExpired?.(data || {}); } catch (_) {} return; }
      if (state === "terminal") { stop(); try { opts.onTerminal?.(verdict, data || {}); } catch (_) {} return; }
      if (state === "slow_down" || state === "network" || state === "server") {
        backoffStep++;
        schedule(myGen, Math.max(retryAfterMs, backoffDelay()));
        return;
      }

      backoffStep = 0;
      try { opts.onPending?.(data || {}); } catch (_) {}
      schedule(myGen, baseIntervalMs);
    }

    function start(startOpts) {
      stop();
      const myGen = ++gen;
      running = true;
      backoffStep = 0;
      baseIntervalMs = Math.max(minIntervalMs, Number(startOpts?.intervalMs) || minIntervalMs);
      const now = Date.now();
      const cap = now + maxTotalMs;
      const provided = Number(startOpts?.deadlineMs) || 0;
      deadline = provided > now ? Math.min(cap, provided) : cap;
      schedule(myGen, baseIntervalMs);
    }

    return { start, stop, isRunning: () => running };
  }

  w.CW = w.CW || {};
  w.CW.AuthShared = {
    el,
    txt,
    notify,
    createDevicePoll,
    isMaskedSecret,
    readSecretField,
    maskSecret,
    markSecretField,
    wireSecretInput,
    fetchJSON,
    isProviderInUse,
    providerUsageMessage,
    reportProviderUsage,
    showConnectionWarning,
    clearConnectionWarnings,
    getConfig,
    saveMergedConfig,
    saveVisibleProfileLabels,
    setStatusPill,
    setStatus,
    setConnectLocked,
    captureAuthCompletion,
    openWaitWindow,
    showWaitCode,
    closeWaitWindow,
    mediaAuthGuide,
    setMediaAuthStep,
    applyMediaTabState,
    copyText,
    copyField,
    wireCopyButton,
    createProfileAdapter,
  };
})(window, document);
