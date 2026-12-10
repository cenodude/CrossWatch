// assets/js/connections.overlay.js
/* Provider cards overlay for the Sync section. */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  let _renderBusy = false;
  let _pick = { source: "", target: "" };

  const key = (s) => String(s || "").trim().toUpperCase();
  const providerMeta = () => window.CW?.ProviderMeta || null;
  const providerLabel = (item, providerKey) => providerMeta()?.label?.(providerKey) || String(item?.label || item?.name || providerKey || T("connections.overlay.provider"));
  const providerClass = (providerKey) => providerMeta()?.brandInfo?.(providerKey)?.cls || "";
  const providerLogo = (providerKey) => providerMeta()?.logoPath?.(providerKey) || "";
  const truthy = (v) => {
    if (v && typeof v === "object") v = v.enable ?? v.enabled;
    if (typeof v === "string") v = v.toLowerCase().trim();
    return v === true || v === 1 || v === "1" || v === "true" || v === "on" || v === "yes";
  };

  const FEATURE_ORDER = [
    ["watchlist", "wl", "Watchlist"],
    ["ratings", "rt", "Ratings"],
    ["history", "hi", "History"],
    ["progress", "pr", "Progress"],
    ["playlists", "pl", "Playlists"],
    ["collection", "co", "Collections"],
  ];


  function ensureHost() {
    const host = document.getElementById("providers_list");
    if (!host) return null;
    let board = host.querySelector(":scope > .providers-board");
    if (!board) {
      host.innerHTML = "";
      board = document.createElement("div");
      board.className = "providers-board";
      host.appendChild(board);
    }
    return { host, board };
  }

  function syncLegacySelectors(source = "", target = "") {
    const src = document.getElementById("source-provider");
    const dst = document.getElementById("target-provider");
    if (src) src.value = source || "";
    if (dst) dst.value = target || "";
  }

  function featureDots(features) {
    return FEATURE_ORDER.map(([field, cls, label]) => {
      const on = truthy(features?.[field]);
      return `<span class="prov-dot ${cls} ${on ? "on" : ""}" title="${TH(`connections.features.${field}`)}"></span>`;
    }).join("");
  }

  function configuredProviders(providers) {
    return Array.isArray(providers) && providers.some((item) => typeof item?.configured === "boolean")
      ? providers.filter((item) => item?.configured !== false)
      : providers;
  }

  function sortedProviders(providers) {
    return [...providers].sort((a, b) => providerLabel(a, key(a.key || a.name || a.label)).localeCompare(providerLabel(b, key(b.key || b.name || b.label)), undefined, { sensitivity: "base", numeric: true }));
  }

  function renderCards(providers) {
    const containers = ensureHost();
    if (!containers) return;
    const { host, board } = containers;
    const visibleProviders = configuredProviders(providers);

    if (!Array.isArray(visibleProviders) || !visibleProviders.length) {
      board.innerHTML = '<div class="prov-empty">' + TH("connections.overlay.none") + '</div>';
      syncLegacySelectors();
      return;
    }

    const source = key(_pick.source);
    const target = key(_pick.target);

    board.innerHTML = sortedProviders(visibleProviders).map((item) => {
      const providerKey = key(item.key || item.name || item.label);
      const label = providerLabel(item, providerKey);
      const cls = providerClass(providerKey);
      const isSource = providerKey === source;
      const isTarget = providerKey === target;
      const sourceOnly = !isSource && !!source && item?.capabilities?.can_target === false;
      const btnClass = isSource ? "selected" : (source && !isTarget ? "target" : "");
      const btnText = isSource ? T("connections.overlay.clearSource") : (sourceOnly ? T("connections.overlay.sourceOnly") : (source ? T("connections.overlay.setTarget") : T("connections.overlay.setSource")));
      const logo = providerLogo(providerKey);
      const watermarkStyle = logo ? ` style="--wm:url('${logo}')"` : "";
      const badge = isSource
        ? '<span class="prov-badge">' + TH("connections.overlay.sourceSelected") + '</span>'
        : (isTarget ? '<span class="prov-badge">' + TH("connections.overlay.targetSelected") + '</span>' : "");

      return `
        <article class="card prov-card ${cls} ${isSource ? "is-source" : ""} ${isTarget ? "is-target" : ""}" data-prov="${providerKey}" data-sync-prov="${providerKey}">
          <div class="prov-watermark" aria-hidden="true"${watermarkStyle}></div>
          <div class="prov-main">
            <div class="prov-title">${label}</div>
            <div class="prov-features" aria-label="${TH("connections.overlay.features")}">${featureDots(item.features || {})}</div>
            <div class="prov-actions">
              <button type="button" class="prov-btn ${btnClass}" data-action="pick" data-prov="${providerKey}"${sourceOnly ? ' disabled title="' + TH("connections.overlay.onlySource") + '"' : ""}>${btnText}</button>
              ${isSource && item?.capabilities?.can_target !== false ? `<button type="button" class="prov-btn target" data-action="instance" data-prov="${providerKey}">${TH("connections.overlay.setTarget")}</button>` : ""}
              ${badge}
            </div>
          </div>
        </article>`;
    }).join("");

    syncLegacySelectors(source, target);
    try { window.scheduleApplySyncVisibility?.(); } catch {}
  }

  function resetPick() {
    _pick.source = "";
    _pick.target = "";
    syncLegacySelectors();
    renderConnections();
  }

  function openPairModal(source, target) {
    const src = key(source);
    const dst = key(target);
    if (!src || !dst) return;

    _pick.target = dst;
    syncLegacySelectors(src, dst);
    renderConnections();

    const payload = {
      source: src,
      target: dst,
      mode: "one-way",
      enabled: true,
      source_instance: "default",
      target_instance: "default",
    };

    try {
      if (typeof window.cxOpenModalFor === "function") {
        window.cxOpenModalFor(payload);
        return;
      }
      if (typeof window.openPairModal === "function") {
        window.openPairModal(payload);
      }
    } catch (e) {
      console.warn("[connections.overlay] open pair modal failed", e);
    }
  }

  function handlePick(provider) {
    const prov = key(provider);
    if (!prov) return;

    if (!_pick.source) {
      _pick.source = prov;
      _pick.target = "";
      syncLegacySelectors(prov, "");
      renderConnections();
      return;
    }

    if (_pick.source === prov) {
      _pick.source = "";
      _pick.target = "";
      syncLegacySelectors();
      renderConnections();
      return;
    }

    openPairModal(_pick.source, prov);
  }

  function wireEvents(host) {
    if (!host || host.__cxConnectionsBound) return;

    host.addEventListener("click", (ev) => {
      const btn = ev.target.closest?.(".prov-btn[data-action]");
      if (!btn || btn.disabled || !host.contains(btn)) return;
      if (btn.dataset.action === "instance") {
        openPairModal(_pick.source, btn.dataset.prov || "");
        return;
      }
      handlePick(btn.dataset.prov || "");
    });

    host.__cxConnectionsBound = true;
  }

  function el(tag, cls = "", text = null) {
    const node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text != null) node.textContent = text;
    return node;
  }

  function icon(name, cls = "") {
    const node = el("span", `material-symbols-rounded${cls ? ` ${cls}` : ""}`, name);
    node.setAttribute("aria-hidden", "true");
    return node;
  }

  function scopedProviders() {
    const providers = Array.isArray(window.cx?.providers) ? window.cx.providers : [];
    const scope = window.CW?.SettingsScope?.active?.() ? window.CW.SettingsScope : null;
    return scope ? providers.filter((item) => scope.hasProvider(item?.key || item?.name || item?.label)) : providers;
  }

  function pickRow(item, disabled = false) {
    const providerKey = key(item.key || item.name || item.label);
    const name = providerLabel(item, providerKey);
    const row = el("button", "cw-sync-pick-row");
    row.type = "button";
    row.dataset.prov = providerKey;
    row.disabled = disabled;
    const logo = el("span", "cw-sync-pick-logo");
    const src = providerLogo(providerKey);
    if (src) {
      const img = el("img");
      img.src = src;
      img.alt = "";
      logo.append(img);
    } else {
      logo.textContent = name.slice(0, 1);
    }
    const copy = el("span", "cw-sync-pick-copy");
    copy.append(el("strong", "", name));
    if (disabled) {
      copy.append(el("small", "", T("connections.overlay.sourceOnly")));
    } else {
      const dots = el("span", "cw-sync-pick-dots");
      dots.setAttribute("role", "img");
      dots.setAttribute("aria-label", FEATURE_ORDER.filter(([field]) => truthy(item.features?.[field])).map(([field]) => T(`connections.features.${field}`)).join(", "));
      for (const [field] of FEATURE_ORDER) {
        const dot = el("i", `is-${field}${truthy(item.features?.[field]) ? " on" : ""}`);
        dot.title = T(`connections.features.${field}`);
        dots.append(dot);
      }
      copy.append(dots);
    }
    row.append(logo, copy, icon("chevron_right", "cw-sync-pick-chev"));
    return row;
  }

  function fillPickSheet(panel, dialog) {
    const providers = sortedProviders(configuredProviders(scopedProviders()) || []);
    const source = key(_pick.source);
    const sourceItem = source ? providers.find((item) => key(item.key || item.name || item.label) === source) : null;
    const heading = dialog?.querySelector(":scope > h2");
    if (heading) heading.textContent = sourceItem ? T("connections.overlay.chooseTarget") : T("connections.overlay.chooseSource");
    const nodes = [];
    if (sourceItem) {
      const back = el("button", "cw-sync-pick-back");
      back.type = "button";
      back.dataset.pickAction = "back";
      back.append(icon("arrow_back"), el("span", "", T("connections.overlay.changeSource")), el("strong", "", providerLabel(sourceItem, source)));
      nodes.push(back);
    }
    if (!providers.length) nodes.push(el("p", "cw-sync-pick-empty", T("connections.overlay.none")));
    for (const item of providers) nodes.push(pickRow(item, !!sourceItem && item?.capabilities?.can_target === false));
    panel.replaceChildren(...nodes);
  }

  let _sheet = null;
  function openPickSheet(trigger) {
    const ui = window.CW?.MobileUI;
    if (!ui?.sheet || _sheet) return;
    _pick.source = "";
    _pick.target = "";
    syncLegacySelectors();
    renderConnections();
    let chosen = null;
    const panel = el("div", "cw-sync-pick");
    panel.hidden = true;
    trigger.after(panel);
    const dialog = ui.sheet(panel, {
      title: T("connections.overlay.chooseSource"),
      trigger,
      onClose: () => {
        panel.remove();
        _sheet = null;
        if (chosen) openPairModal(chosen.source, chosen.target);
        else resetPick();
      },
    });
    _sheet = dialog;
    panel.addEventListener("click", (ev) => {
      if (ev.target.closest("[data-pick-action='back']")) {
        _pick.source = "";
        _pick.target = "";
        syncLegacySelectors();
        renderConnections();
        fillPickSheet(panel, dialog);
        return;
      }
      const row = ev.target.closest(".cw-sync-pick-row");
      if (!row || row.disabled) return;
      const prov = row.dataset.prov || "";
      if (!_pick.source) {
        _pick.source = prov;
        _pick.target = "";
        syncLegacySelectors(prov, "");
        renderConnections();
        fillPickSheet(panel, dialog);
        dialog.scrollTop = 0;
        return;
      }
      chosen = { source: _pick.source, target: prov };
      dialog.close();
    });
    fillPickSheet(panel, dialog);
  }

  function ensureNewPairRow() {
    const pairs = document.getElementById("pairs_list");
    if (!pairs?.parentElement) return;
    let row = document.getElementById("cw-sync-new-pair");
    if (!row) {
      row = el("button", "cw-sync-new-pair");
      row.type = "button";
      row.id = "cw-sync-new-pair";
      row.setAttribute("aria-haspopup", "dialog");
      const copy = el("span", "cw-sync-pick-copy");
      copy.append(el("strong"), el("small"));
      const add = el("span", "cw-sync-pick-logo cw-sync-new-pair-icon");
      add.append(icon("add"));
      row.append(add, copy, icon("arrow_forward", "cw-sync-pick-chev"));
      row.addEventListener("click", () => openPickSheet(row));
      pairs.after(row);
    }
    row.querySelector(".cw-sync-pick-copy strong").textContent = T("connections.overlay.newPair");
    row.querySelector(".cw-sync-pick-copy small").textContent = T("connections.overlay.newPairHint");
  }

  matchMedia("(max-width:760px)").addEventListener("change", (ev) => {
    if (!ev.matches && _sheet?.open) _sheet.close();
  });

  async function loadProvidersIfNeeded(force = false) {
    if (!force && Array.isArray(window.cx?.providers) && window.cx.providers.length) return window.cx.providers;

    try {
      const arr = typeof window.loadProviders === "function"
        ? await window.loadProviders(!!force)
        : await fetch("/api/sync/providers", { cache: "no-store" }).then((r) => r.ok ? r.json() : []);
      window.cx = window.cx || {};
      window.cx.providers = Array.isArray(arr) ? arr : [];
    } catch (e) {
      window.cx = window.cx || {};
      if (!Array.isArray(window.cx.providers)) window.cx.providers = [];
      console.warn("[connections.overlay] provider fetch failed", e);
    }

    return window.cx.providers;
  }

  function renderConnections() {
    const host = document.getElementById("providers_list");
    if (!host) return;
    wireEvents(host);
    ensureNewPairRow();
    renderCards(scopedProviders());
  }

  async function renderOrEnhance(force = false) {
    if (_renderBusy) return;
    _renderBusy = true;
    try {
      await loadProvidersIfNeeded(!!force);
      renderConnections();
    } finally {
      _renderBusy = false;
    }
  }

  document.addEventListener("DOMContentLoaded", renderOrEnhance);
  document.addEventListener("cw-settings-pane-changed", (ev) => {
    if (String(ev?.detail?.pane || "").toLowerCase() === "sync") renderOrEnhance(true);
  });
  document.addEventListener("cx-state-change", renderConnections);
  window.addEventListener("cw:settings-scope-changed", renderConnections);
  window.addEventListener("cx:pairs:changed", resetPick);

  window.renderConnections = renderConnections;
  window.cxRenderConnections = renderOrEnhance;
  window.cxResetConnectionPick = resetPick;
})();
