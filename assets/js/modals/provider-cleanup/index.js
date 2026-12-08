/* assets/js/modals/provider-cleanup/index.js */
/* Provider cleanup modal. */

const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const fmt = (value) => Number(value || 0).toLocaleString(I18N()?.locale);
const REQUEST_TIMEOUT_MS = 30_000;
const FEATURES = [
  { key: "watchlist", icon: "bookmark_remove", title: "Watchlist", desc: "Remove saved watchlist items from the selected instance." },
  { key: "ratings", icon: "star", title: "Ratings", desc: "Remove ratings from the selected instance." },
  { key: "history", icon: "history", title: "History", desc: "Remove watched history from the selected instance." },
  { key: "progress", icon: "resume", title: "Progress", desc: "Remove playback progress from the selected instance." },
  { key: "collection", icon: "inventory_2", title: "Collections", desc: "Remove collection items from the selected instance." },
];

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

async function apiJson(url, opts = {}) {
  const ctrl = new AbortController();
  const timeout = window.setTimeout(() => ctrl.abort(), REQUEST_TIMEOUT_MS);
  try {
    const r = await fetch(url, { cache: "no-store", ...opts, signal: ctrl.signal });
    if (!r.ok) throw new Error(`${r.status} ${r.statusText || ""}`.trim());
    return await r.json();
  } catch (e) {
    if (e?.name === "AbortError") throw new Error(T("modals.cleanup.timedOut"));
    throw e;
  } finally {
    window.clearTimeout(timeout);
  }
}

async function postJson(url, body) {
  return apiJson(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
}

function newProgressId() {
  try {
    if (window.crypto?.randomUUID) return window.crypto.randomUUID();
  } catch {}
  return `provider-cleanup-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

function sleep(ms) {
  return new Promise((resolve) => window.setTimeout(resolve, ms));
}

function esc(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function providerLabel(provider) {
  return String(provider?.label || provider?.id || "").trim() || "-";
}

function providerId(provider) {
  return String(provider?.id || "").trim().toUpperCase();
}

function configuredProviders(providers) {
  return (Array.isArray(providers) ? providers : []).filter((provider) => provider && provider.configured !== false);
}

function providerFeatures(provider) {
  const features = provider?.cleanup_features || provider?.features || {};
  return FEATURES.filter((feature) => !!features[feature.key]);
}

function providerInstances(provider) {
  const instances = Array.isArray(provider?.instances) ? provider.instances : [];
  return instances.length ? instances : [{ id: "default", label: T("modals.cleanup.default"), configured: true }];
}

function instanceIdentities(provider, instanceId) {
  const parent = String(instanceId || "");
  if (!parent || parent.includes("~")) return [];
  const parentRow = providerInstances(provider).find((instance) => String(instance?.id || "") === parent);
  const prefix = `${String(parentRow?.label || parent)} · `;
  return providerInstances(provider)
    .filter((instance) => String(instance?.id || "").startsWith(`${parent}~`) && instance?.configured !== false)
    .map((instance) => {
      const label = String(instance?.label || instance?.id || "");
      return { id: String(instance.id), label, name: label.startsWith(prefix) ? label.slice(prefix.length) : label };
    });
}

function providerLogo(provider) {
  const id = typeof provider === "string" ? provider : providerId(provider);
  const meta = window.CW?.ProviderMeta || window.CW_PROVIDER_META || {};
  return meta.logLogoPath?.(id) || meta.logoPath?.(id) || "";
}

function resultLine(key, result) {
  if (!result) return `${key}: ${T("modals.cleanup.noResult")}`;
  if (result.skipped) return `${key}: ${T("modals.cleanup.skippedReason", {reason: result.reason || T("modals.cleanup.notAvailable")})}`;
  const unresolved = result.unresolved_count != null
    ? Number(result.unresolved_count || 0)
    : (Array.isArray(result.unresolved) ? result.unresolved.length : 0);
  const bits = [T("modals.cleanup.bitRemoved", {n: fmt(result.removed)})];
  if (result.count != null) bits.push(T("modals.cleanup.bitHad", {n: fmt(result.count)}));
  if (unresolved) bits.push(T("modals.cleanup.bitUnresolved", {n: fmt(unresolved)}));
  if (result.remaining) bits.push(T("modals.cleanup.bitRemaining", {n: fmt(result.remaining)}));
  return `${key}: ${bits.join(", ")}`;
}

export default {
  async mount(root) {

    const shell = root.closest(".cx-modal-shell");
    if (shell) {
      shell.classList.add("cw-provider-cleanup-shell", "cw-page-dialog");
    }

    let providers = [];
    let busy = false;
    let confirmClearUntil = 0;
    let confirmClearTimer = 0;

    root.innerHTML = `
      <div class="cw-provider-cleanup cw-page-maint-content">
        <header class="cw-tool-head">
          <span class="cw-tool-icon"><span class="material-symbols-rounded" aria-hidden="true">cleaning_services</span></span>
          <span class="cw-tool-titles"><h2>${TH("modals.cleanup.title")}</h2><p>${TH("modals.cleanup.sub")}</p></span>
          <button type="button" class="cw-tool-close" id="ccc-close" title="${TH("modals.cleanup.close")}" aria-label="${TH("modals.cleanup.close")}"><span class="material-symbols-rounded" aria-hidden="true">close</span></button>
        </header>
        <div class="mt-body cc-body cw-scrollbars">
          <section class="cw-page-panel cc-target-card">
            <div class="cc-card-head">
              <div>
                <h3>${TH("modals.cleanup.providerInstance")}</h3>
              </div>
            </div>
            <div class="cc-target-grid">
              <label>
                <span>${TH("modals.cleanup.provider")}</span>
                <div class="cc-provider-picker" id="ccc-provider-picker">
                  <select id="ccc-provider" class="cw-page-input cc-profile-native" data-cw-profile-kind="provider"></select>
                </div>
              </label>
              <label>
                <span>${TH("modals.cleanup.instance")}</span>
                <div class="cc-provider-picker" id="ccc-instance-picker">
                  <select id="ccc-instance" class="cw-page-input cc-profile-native" data-cw-profile-kind="profile"></select>
                </div>
              </label>
            </div>
            <div class="cc-identities hidden" id="ccc-identities">
              <button type="button" class="cc-feature" id="ccc-identities-toggle" aria-pressed="false">
                <span class="cc-feature-icon material-symbols-rounded" aria-hidden="true">group</span>
                <span class="cc-feature-copy">
                  <strong id="ccc-identities-title">${TH("modals.cleanup.alsoClear")}</strong>
                  <small id="ccc-identities-names"></small>
                </span>
              </button>
              <div class="cc-warning" id="ccc-identities-warning">
                <span class="material-symbols-rounded" aria-hidden="true">warning</span>
                <div id="ccc-identities-warning-text"></div>
              </div>
            </div>
          </section>

          <section class="cc-feature-card">
            <div class="cc-card-head compact">
              <div>
                <h3>${TH("modals.cleanup.dataToClear")}</h3>
              </div>
            </div>
            <div class="cc-feature-grid" id="ccc-features">
              ${FEATURES.map((feature) => `
                <button type="button" class="cc-feature" data-feature="${feature.key}" aria-pressed="false">
                  <span class="cc-feature-mark" aria-hidden="true"></span>
                  <span class="cc-feature-copy">
                    <strong>${TH(`modals.cleanup.features.${feature.key}`)}</strong>
                  </span>
                </button>
              `).join("")}
            </div>
            <div class="cc-feature-empty hidden" id="ccc-features-empty">
              ${TH("modals.cleanup.noOptions")}
            </div>
          </section>

          <section class="cc-run-card">
            <div class="cc-warning">
              <span class="material-symbols-rounded" aria-hidden="true">warning</span>
              <div id="ccc-run-warning">${TH("modals.cleanup.clearsData")}</div>
            </div>
            <div class="cc-actions">
              <button type="button" class="cw-page-button mt-button cc-btn mt-danger" id="ccc-clear-selected">
                <span class="material-symbols-rounded" aria-hidden="true">delete</span>
                <span>${TH("modals.cleanup.clearSelected")}</span>
              </button>
            </div>
            <div id="ccc-status" class="cc-status" aria-live="polite"></div>
            <div id="ccc-progress" class="cc-progress hidden" aria-live="polite">
              <div class="cc-progress-head">
                <div>
                  <strong id="ccc-progress-title">${TH("modals.cleanup.clearing")}</strong>
                  <span id="ccc-progress-sub">${TH("modals.cleanup.preparing")}</span>
                </div>
                <b id="ccc-progress-percent">0%</b>
              </div>
              <div class="cc-progress-bar" aria-hidden="true"><span id="ccc-progress-fill"></span></div>
              <div class="cc-progress-grid">
                <div><span>${TH("modals.cleanup.provider")}</span><b id="ccc-progress-provider">-</b></div>
                <div><span>${TH("modals.cleanup.instance")}</span><b id="ccc-progress-instance">default</b></div>
                <div><span>${TH("modals.cleanup.feature")}</span><b id="ccc-progress-feature">-</b></div>
                <div><span>${TH("modals.cleanup.removed")}</span><b id="ccc-progress-items">-</b></div>
              </div>
              <div id="ccc-progress-message" class="cc-progress-message">${TH("modals.cleanup.starting")}</div>
            </div>
          </section>
        </div>
      </div>
    `;

    const setBusy = (on) => {
      busy = !!on;
      window.cxSetModalDismissible?.(!busy);
      $$("button, select", root).forEach((el) => { el.disabled = busy || !!el.dataset.disabledByFeature; });
      $("#ccc-clear-selected", root).classList.toggle("busy", busy);
      if (!busy) updateAvailability();
    };

    const setStatus = (message, kind = "") => {
      const status = $("#ccc-status", root);
      if (!status) return;
      status.textContent = String(message || "");
      status.className = `cc-status${kind ? ` ${kind}` : ""}`;
      status.classList.toggle("hidden", !message);
    };

    const resetClearButton = () => {
      const btn = $("#ccc-clear-selected", root);
      if (!btn) return;
      btn.classList.remove("is-confirming");
      btn.innerHTML = `
        <span class="material-symbols-rounded" aria-hidden="true">delete</span>
        <span>${TH("modals.cleanup.clearSelected")}</span>
      `;
    };

    const armClearConfirm = () => {
      const btn = $("#ccc-clear-selected", root);
      confirmClearUntil = Date.now() + 4200;
      if (!btn) return;
      btn.classList.add("is-confirming");
      btn.innerHTML = `
        <span class="material-symbols-rounded" aria-hidden="true">warning</span>
        <span>${TH("modals.cleanup.confirm")}</span>
      `;
      if (confirmClearTimer) window.clearTimeout(confirmClearTimer);
      confirmClearTimer = window.setTimeout(clearConfirm, 4200);
    };

    const clearConfirm = () => {
      confirmClearUntil = 0;
      if (confirmClearTimer) window.clearTimeout(confirmClearTimer);
      confirmClearTimer = 0;
      resetClearButton();
    };

    const clearFeatureSelection = () => {
      $$("#ccc-features .cc-feature", root).forEach((button) => {
        button.classList.remove("selected");
        button.setAttribute("aria-pressed", "false");
      });
    };

    const progressFeatureLabel = (value) => {
      const raw = String(value || "").trim().toLowerCase();
      if (!raw || raw === "cleanup") return "-";
      return raw.charAt(0).toUpperCase() + raw.slice(1);
    };

    const progressItemText = (progress) => {
      const done = Number(progress?.items_done ?? progress?.total_items);
      const current = Number(progress?.feature_items);
      if (Number.isFinite(done) && done > 0 && Number.isFinite(current) && current > 0 && done !== current) {
        return T("modals.cleanup.totalCurrent", {total: fmt(done), current: fmt(current)});
      }
      if (Number.isFinite(done) && done > 0) return T("modals.cleanup.removedN", {n: fmt(done)});
      if (Number.isFinite(current) && current > 0) return T("modals.cleanup.currentN", {n: fmt(current)});
      return "-";
    };

    const updateProgress = (progress = {}) => {
      const panel = $("#ccc-progress", root);
      if (!panel) return;
      const percent = Math.max(0, Math.min(100, Math.round(Number(progress.percent || 0))));
      const failed = (!!progress.done && progress.ok === false) || String(progress.stage || "").toLowerCase() === "error";
      panel.classList.remove("hidden");
      panel.classList.toggle("active", !progress.done && !failed);
      panel.classList.toggle("done", !!progress.done && !failed);
      panel.classList.toggle("error", failed);
      $("#ccc-progress-fill", root)?.style.setProperty("width", `${percent}%`);
      const pct = $("#ccc-progress-percent", root);
      if (pct) pct.textContent = `${percent}%`;
      const title = $("#ccc-progress-title", root);
      if (title) title.textContent = failed ? T("modals.cleanup.failed") : progress.done ? T("modals.cleanup.complete") : T("modals.cleanup.clearing");
      const featureTotal = Number(progress.feature_total || 1);
      const featureIndex = Number(progress.feature_index || 0);
      const sub = $("#ccc-progress-sub", root);
      if (sub) sub.textContent = featureTotal > 1 && featureIndex > 0 ? T("modals.cleanup.featureOf", {n: featureIndex, total: featureTotal}) : T("modals.cleanup.title");
      const provider = $("#ccc-progress-provider", root);
      if (provider) provider.textContent = String(progress.provider || $("#ccc-provider", root)?.value || "-").toUpperCase();
      const instance = $("#ccc-progress-instance", root);
      if (instance) instance.textContent = instanceLabel(progress.instance || $("#ccc-instance", root)?.value || "default");
      const feature = $("#ccc-progress-feature", root);
      if (feature) feature.textContent = progressFeatureLabel(progress.current_feature || progress.feature);
      const items = $("#ccc-progress-items", root);
      if (items) items.textContent = progressItemText(progress);
      const msg = $("#ccc-progress-message", root);
      if (msg) msg.textContent = String(progress.message || T("modals.cleanup.working"));
    };

    const waitForProgress = async (progressId) => {
      const id = String(progressId || "");
      let misses = 0;
      while (id) {
        try {
          const data = await apiJson(`/api/snapshots/capture-progress/${encodeURIComponent(id)}?_=${Date.now()}`);
          const progress = data?.progress || {};
          misses = 0;
          updateProgress(progress);
          if (progress.done) return progress;
        } catch (e) {
          misses += 1;
          updateProgress({ stage: "waiting", message: T("modals.cleanup.waiting"), percent: 8 });
          if (misses >= 8) throw e;
        }
        await sleep(700);
      }
      return null;
    };

    const currentProvider = () => {
      const id = String($("#ccc-provider", root)?.value || "").toUpperCase();
      return providers.find((provider) => providerId(provider) === id) || null;
    };

    const instanceLabel = (id) => {
      const value = String(id || "default");
      const row = providerInstances(currentProvider()).find((instance) => String(instance?.id || "") === value);
      return String(row?.label || value);
    };

    const currentIdentities = () => instanceIdentities(currentProvider(), $("#ccc-instance", root)?.value);

    const includeIdentities = () => !!$("#ccc-identities-toggle", root)?.classList.contains("selected") && currentIdentities().length > 0;

    const identityCount = (count) => T("modals.cleanup.identities", {count});

    const updateIdentities = () => {
      const identities = currentIdentities();
      const included = includeIdentities();
      const names = identities.map((identity) => identity.name).join(", ");
      $("#ccc-identities", root)?.classList.toggle("hidden", !identities.length);
      $("#ccc-identities-toggle", root)?.setAttribute("aria-pressed", included ? "true" : "false");
      const title = $("#ccc-identities-title", root);
      if (title) title.textContent = T("modals.cleanup.alsoClearN", {what: identityCount(identities.length)});
      const list = $("#ccc-identities-names", root);
      if (list) list.textContent = names;
      $("#ccc-identities-warning", root)?.classList.toggle("hidden", included);
      const warning = $("#ccc-identities-warning-text", root);
      if (warning) warning.textContent = T("modals.cleanup.onlyAccount", {names});
      const run = $("#ccc-run-warning", root);
      if (run) {
        run.textContent = included
          ? T("modals.cleanup.clearsAnd", {what: identityCount(identities.length)})
          : T("modals.cleanup.clearsData");
      }
    };

    const resetIdentities = () => {
      $("#ccc-identities-toggle", root)?.classList.remove("selected");
      updateIdentities();
    };

    const enhanceTargetSelects = () => {
      const providerSelect = $("#ccc-provider", root);
      const profileSelect = $("#ccc-instance", root);
      const helper = window.CW?.ProfileSelect;
      if (helper?.enhancePair) helper.enhancePair(providerSelect, profileSelect, { provider: { className: "cc-target-select" }, profile: { className: "cc-target-select" } });
      else {
        window.CW?.IconSelect?.enhance?.(providerSelect, { className: "cw-profile-select cc-target-select" });
        window.CW?.IconSelect?.enhance?.(profileSelect, { className: "cw-profile-select cc-target-select" });
      }
    };

    const fillProviders = () => {
      const select = $("#ccc-provider", root);
      if (!select) return;
      const rows = configuredProviders(providers);
      select.innerHTML = rows.length
        ? rows.map((provider) => {
            const id = providerId(provider);
            return `<option value="${esc(id)}" data-provider="${esc(id)}" data-label="${esc(providerLabel(provider))}" data-icon="${esc(providerLogo(provider))}">${esc(providerLabel(provider))}</option>`;
          }).join("")
        : `<option value="">${TH("modals.cleanup.noProviders")}</option>`;
      enhanceTargetSelects();
    };

    const fillInstances = () => {
      const select = $("#ccc-instance", root);
      const provider = currentProvider();
      if (!select) return;
      const rows = providerInstances(provider);
      select.innerHTML = rows.map((instance) => {
        const id = String(instance?.id || "default");
        const label = String(instance?.label || id || T("modals.cleanup.default"));
        const configured = instance?.configured !== false;
        return `<option value="${esc(id)}" data-profile="${esc(id)}" data-label="${esc(label)}" ${configured ? "" : "disabled"}>${esc(configured ? label : `${label} (not configured)`)}</option>`;
      }).join("");
      const firstAvailable = Array.from(select.options).find((option) => !option.disabled);
      if (firstAvailable) select.value = firstAvailable.value;
      enhanceTargetSelects();
    };

    const selectedFeatures = () => $$("#ccc-features .cc-feature.selected", root).map((button) => String(button.dataset.feature || "")).filter(Boolean);

    function updateAvailability() {
      const provider = currentProvider();
      const available = new Set(providerFeatures(provider).map((feature) => feature.key));
      const instanceSelect = $("#ccc-instance", root);
      const instanceOk = !!instanceSelect?.selectedOptions?.[0] && !instanceSelect.selectedOptions[0].disabled;
      $$("#ccc-features .cc-feature", root).forEach((row) => {
        const key = String(row.dataset.feature || "");
        const enabled = !!provider && instanceOk && available.has(key);
        row.classList.toggle("disabled", !enabled);
        row.hidden = !enabled;
        row.disabled = busy || !enabled;
        row.dataset.disabledByFeature = enabled ? "" : "1";
        if (!enabled) row.classList.remove("selected");
        row.setAttribute("aria-pressed", row.classList.contains("selected") ? "true" : "false");
      });
      $("#ccc-features-empty", root)?.classList.toggle("hidden", !provider || !instanceOk || available.size > 0);
      const anySelected = selectedFeatures().length > 0;
      const clearBtn = $("#ccc-clear-selected", root);
      if (clearBtn) clearBtn.disabled = busy || !provider || !instanceOk || !anySelected;
      updateIdentities();
    }

    const refresh = async () => {
      setStatus(T("modals.cleanup.loading"), "busy");
      try {
        const data = await apiJson(`/api/snapshots/manifest?identities=1&_=${Date.now()}`);
        providers = Array.isArray(data?.providers) ? data.providers : [];
        fillProviders();
        fillInstances();
        updateAvailability();
        setStatus(configuredProviders(providers).length ? "" : T("modals.cleanup.noProvidersFound"), configuredProviders(providers).length ? "" : "err");
      } catch (e) {
        console.warn("[provider-cleanup] manifest failed", e);
        setStatus(T("modals.cleanup.loadFailed", {error: String(e.message || e)}), "err");
      }
    };

    $("#ccc-close", root)?.addEventListener("click", () => {
      if (!busy) window.cxCloseModal?.();
    });
    $("#ccc-provider", root)?.addEventListener("change", () => { clearConfirm(); clearFeatureSelection(); fillInstances(); resetIdentities(); updateAvailability(); });
    $("#ccc-instance", root)?.addEventListener("change", () => { clearConfirm(); clearFeatureSelection(); resetIdentities(); updateAvailability(); });
    $("#ccc-identities-toggle", root)?.addEventListener("click", () => {
      if (busy) return;
      clearConfirm();
      $("#ccc-identities-toggle", root)?.classList.toggle("selected");
      updateIdentities();
    });
    $$("#ccc-features .cc-feature", root).forEach((button) => button.addEventListener("click", () => {
      if (busy || button.disabled) return;
      clearConfirm();
      button.classList.toggle("selected");
      updateAvailability();
    }));
    $("#ccc-clear-selected", root)?.addEventListener("click", async () => {
      const provider = String($("#ccc-provider", root)?.value || "").toUpperCase();
      const instance = String($("#ccc-instance", root)?.value || "default");
      const features = selectedFeatures();
      if (!provider || !features.length) return;
      if (Date.now() > confirmClearUntil) {
        armClearConfirm();
        return;
      }
      clearConfirm();

      setBusy(true);
      const targets = [instance, ...(includeIdentities() ? currentIdentities().map((identity) => identity.id) : [])];
      const lines = [];
      const failures = [];
      setStatus(T("modals.cleanup.running"), "busy");
      try {
        for (const target of targets) {
          const prefix = targets.length > 1 ? `${instanceLabel(target)}: ` : "";
          const progressId = newProgressId();
          updateProgress({
            ok: true,
            done: false,
            stage: "queued",
            message: T("modals.cleanup.startingProvider"),
            percent: 1,
            provider,
            instance: target,
            feature: "cleanup",
            feature_total: features.length,
          });
          try {
            await postJson("/api/snapshots/tools/clear", { provider, instance: target, features, progress_id: progressId, background: true });
            const progress = await waitForProgress(progressId);
            if (!progress) throw new Error(T("modals.cleanup.interrupted"));
            if (progress.ok === false) throw new Error(progress.error || progress.message || T("modals.cleanup.failed"));
            const results = progress.cleanup_results || {};
            const keys = Object.keys(results);
            lines.push(`${prefix}${keys.length ? keys.map((key) => resultLine(key, results[key])).join(", ") : (progress.message || T("modals.cleanup.completeDot"))}`);
          } catch (e) {
            console.warn("[provider-cleanup] clear failed", target, e);
            failures.push(`${prefix}${e.message || e}`);
          }
        }
        if (failures.length) {
          setStatus(T("modals.cleanup.failedWith", {error: [...failures, ...lines].join(" | ")}), "err");
          window.CW?.DOM?.showToast?.(T("modals.cleanup.failedWith", {error: failures[0]}), false);
        } else {
          setStatus(lines.join(" | "), "ok");
          window.CW?.DOM?.showToast?.(T("modals.cleanup.toastComplete"), true);
        }
      } finally {
        setBusy(false);
      }
    });

    await refresh();
  },
};
