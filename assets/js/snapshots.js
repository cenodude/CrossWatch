/* captures.js - Provider captures (watchlist/ratings/history/progress/collection) */
/* CrossWatch - Captures/Snapshots page UI logic */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const LOCALE = () => (window.CW?.I18n || window.__cwI18n)?.locale;
  const authSetupPending = () => window.cwIsAuthSetupPending?.() === true;
  const isManagedUser = () => document.documentElement?.dataset?.cwRole === "user";
  const schedulerAvailable = () => !isManagedUser();
  let authRetryWired = false;

  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

function escapeHtml(s) {
  return String(s || "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

  function _uiCaptureLabel(label) {
    const t = String(label || "").trim();
    if (!t) return "";
    const low = t.toLowerCase();
    if (low === "snapshot" || low === "snapshots" || low === "capture" || low === "captures") return "CAPTURE";
    return t;
  }

  const API = () => (window.CW && window.CW.API && window.CW.API.j) ? window.CW.API.j : async (u, opt) => {
    const r = await fetch(u, { cache: "no-store", ...(opt || {}) });
    if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
    return r.json();
  };

    function apiJson(url, opt = {}, timeoutMs = 180000) {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), timeoutMs);
    return fetch(url, { cache: "no-store", signal: ctrl.signal, ...(opt || {}) })
      .then(async (r) => {
        clearTimeout(t);
        if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
        return r.json();
      })
      .catch((e) => {
        clearTimeout(t);
        if (e && e.name === "AbortError") throw new Error("timeout");
        throw e;
      });
  }

const toast = (msg, ok = true) => {
    try { window.CW?.DOM?.showToast?.(msg, ok); } catch {}
    if (!window.CW?.DOM?.showToast) console.log(msg);
  };
  const POST_JSON = (url, body, timeoutMs) => apiJson(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }, timeoutMs);
  function diffSelection() {
    return compareSelectionState();
  }

  const state = {
    providers: [], snapshots: [], selectedPath: "", selectedSnap: null, diffPick: [], diffResult: null,
    busy: false, captureBusy: false, lastRefresh: 0,
    listLimit: 8, showAll: false, expandedBundles: {}, scheduleQueue: [], _spinUntil: 0,
    captureProgressId: "", captureProgressTimer: null, restoreConfirmUntil: 0, restoreConfirmTimer: null, restoreConfirmRaf: 0,
    refreshBusy: false, lastSyncAt: null, lastRefreshFailed: false, syncClock: null,
  };

  const configuredProviderIds = () => new Set(
    (Array.isArray(state.providers) ? state.providers : [])
      .filter((p) => !!p?.configured)
      .map((p) => String(p.id || "").trim().toLowerCase())
      .filter(Boolean)
  );

  function _providerMetaById(pid) {
    const id = String(pid || "").trim().toLowerCase();
    const meta = window.CW?.ProviderMeta || {};
    const label = meta.label?.(id) || String(pid || "").trim() || "-";
    const icon = meta.logLogoPath?.(id) || meta.logoPath?.(id) || "";
    return { id, label, icon };
  }

  function _enhanceProviderIconSelect(sel) {
    const helper = window.CW?.ProfileSelect?.enhanceProvider;
    if (!sel || typeof helper !== "function") return;
    helper(sel, {
      className: "ss-icon-select",
      getOptionData: (value, option) => {
        const meta = _providerMetaById(value);
        return {
          label: String(option?.textContent || meta.label || "-").trim() || "-",
          icons: meta.icon && value ? [{ src: meta.icon, alt: meta.label || value }] : [],
          disabled: !!option?.disabled,
        };
      },
    });
  }

  function _enhanceProfileIconSelect(sel) {
    const helper = window.CW?.ProfileSelect?.enhanceProfile;
    if (!sel || typeof helper !== "function") return;
    helper(sel, { className: "ss-icon-select" });
  }

  function fmtTsFromStamp(stamp) {
    // stamp: 20260127T135959Z
    const m = String(stamp || "").match(/^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z$/);
    if (!m) return "";
    const d = new Date(Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]));
    return (window.CW?.I18n || window.__cwI18n)?.date?.(d);
  }

  function _findSnapByPath(path) {
  const rows = Array.isArray(state.snapshots) ? state.snapshots : [];
  const p = String(path || "");
  if (!p) return null;
  for (const s of rows) {
    if (s && String(s.path || "") === p) return s;
  }
  return null;
}

function _stampEpoch(stamp) {
  const m = String(stamp || "").match(/^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z$/);
  if (!m) return 0;
  return Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]);
}

function _diffScope() {
  const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
  if (picks.length !== 1) return null;
  if (!picks.length) return null;
  const s0 = _findSnapByPath(String(picks[0] || ""));
  if (!s0) return null;
  return {
    provider: String(s0.provider || "").toLowerCase(),
    instance: String(s0.instance || s0.instance_id || s0.profile || "default").toLowerCase(),
    feature: String(s0.feature || "").toLowerCase(),
  };
}

function _snapMatchesScope(s, scope) {
  if (!s || !scope) return true;
  const p = String(s.provider || "").toLowerCase();
  const i = String(s.instance || s.instance_id || s.profile || "default").toLowerCase();
  const f = String(s.feature || "").toLowerCase();
  return p === scope.provider && i === scope.instance && f === scope.feature;
}

function _diffPickAB() {
  const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
  if (picks.length !== 2) return { a: "", b: "", sa: null, sb: null };
  const p0 = String(picks[0] || "");
  const p1 = String(picks[1] || "");
  const s0 = _findSnapByPath(p0);
  const s1 = _findSnapByPath(p1);

  // Keep explicit UI selection order stable: first checked/dragged card is A, second is B.
  return { a: p0, b: p1, sa: s0, sb: s1 };
}

function clearDiffPicks() {
  state.diffPick = [];
  state.diffResult = null;
  try { renderList(); renderDiffPicked(); renderDiff(); updateDiffAvailability(); } catch {}
}

function toggleDiffPick(path, checked) {
  const p = String(path || "");
  if (!p) return;

  const snap = _findSnapByPath(p);
  const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];

  if (checked) {
    if (!snap) return;
    if (!picks.includes(p)) {
      picks.push(p);
    }
  } else {
    const ix = picks.indexOf(p);
    if (ix !== -1) picks.splice(ix, 1);
  }

  state.diffPick = picks;

  if (picks.length !== 2) state.diffResult = null;

  renderList();
  renderDiffPicked();
  renderDiff();
  updateDiffAvailability();
}

function bundleKey(s) {
    const stamp = String((s && s.stamp) || "");
    const prov = String((s && s.provider) || "").toLowerCase();
    const inst = String((s && (s.instance || s.instance_id || s.profile)) || "default").toLowerCase();
    const label = String((s && s.label) || "").toLowerCase();
    return stamp + "|" + prov + "|" + inst + "|" + label;
  }

  function buildBundleIndex(allRows) {
    const bundlesByKey = {};
    const childrenByKey = {};
    (allRows || []).forEach((s) => {
      const feat = String((s && s.feature) || "").toLowerCase();
      if (feat !== "all") return;
      const k = bundleKey(s);
      if (k) bundlesByKey[k] = s;
    });
    (allRows || []).forEach((s) => {
      const feat = String((s && s.feature) || "").toLowerCase();
      if (feat === "all") return;
      const k = bundleKey(s);
      if (!k || !bundlesByKey[k]) return;
      if (!childrenByKey[k]) childrenByKey[k] = [];
      childrenByKey[k].push(s);
    });
    return { bundlesByKey, childrenByKey };
  }

  function humanBytes(n) {
    const v = Number(n || 0);
    if (!isFinite(v) || v <= 0) return "0 B";
    const u = ["B", "KB", "MB", "GB"];
    let i = 0, x = v;
    while (x >= 1024 && i < u.length - 1) { x /= 1024; i++; }
    return `${x.toFixed(i === 0 ? 0 : 1)} ${u[i]}`;
  }

  function snapFile(path) {
    return String(path || "").split(/[\\/]/).pop() || "";
  }

  function snapshotOverview() {
    const snaps = Array.isArray(state.snapshots) ? state.snapshots.filter(Boolean) : [];
    const idx = buildBundleIndex(snaps);
    const hiddenChildPaths = new Set();

    Object.values(idx.childrenByKey || {}).forEach((kids) => {
      (kids || []).forEach((s) => {
        if (s && s.path) hiddenChildPaths.add(String(s.path));
      });
    });

    const configuredProviders = (Array.isArray(state.providers) ? state.providers : []).filter((p) => p && p.configured !== false);
    const providerIds = new Set(
      (configuredProviders.length ? configuredProviders : (Array.isArray(state.providers) ? state.providers : []))
        .map((p) => String(p?.id || p?.label || "").trim().toUpperCase())
        .filter(Boolean)
    );

    if (!providerIds.size) {
      snaps.forEach((s) => {
        const prov = String(s?.provider || "").trim().toUpperCase();
        if (prov) providerIds.add(prov);
      });
    }

    const total = snaps.filter((s) => s && !hiddenChildPaths.has(String(s.path || ""))).length;
    const fullSets = Object.keys(idx.bundlesByKey || {}).length;
    const latest = snaps.slice().sort((a, b) => {
      const am = Number(a?.mtime || 0) || (_stampEpoch(a?.stamp) / 1000);
      const bm = Number(b?.mtime || 0) || (_stampEpoch(b?.stamp) / 1000);
      return bm - am;
    })[0] || null;
    const scheduledJobs = countScheduledCaptureJobs();
    return { total, providers: providerIds.size, fullSets, latest, scheduledJobs };
  }

  function countScheduledCaptureJobs() {
    const queued = Array.isArray(state.scheduleQueue) ? state.scheduleQueue.length : 0;
    const draft = Array.isArray(window.__cwCaptureSchedulerDraftJobs) ? window.__cwCaptureSchedulerDraftJobs : [];
    const pending = Array.isArray(window.__cwCaptureSchedulerPrefillQueue) ? window.__cwCaptureSchedulerPrefillQueue : [];
    return queued + draft.filter(Boolean).length + pending.filter(Boolean).length;
  }

  function snapInstance(snap) {
    return String(snap?.instance || snap?.instance_id || snap?.profile || "default");
  }

  function snapCreatedText(snap) {
    if (!snap) return "-";
    if (snap.stamp) return fmtTsFromStamp(snap.stamp) || "-";
    if (snap.created_at) return (window.CW?.I18n || window.__cwI18n)?.date?.(new Date(String(snap.created_at)));
    if (snap.mtime) return (window.CW?.I18n || window.__cwI18n)?.date?.(new Date(Number(snap.mtime || 0) * 1000));
    return "-";
  }

  function snapCreatedMinuteText(snap) {
    let d = null;
    if (snap?.stamp) {
      const ms = _stampEpoch(snap.stamp);
      d = ms ? new Date(ms) : null;
    } else if (snap?.created_at) {
      d = new Date(String(snap.created_at));
    } else if (snap?.mtime) {
      d = new Date(Number(snap.mtime || 0) * 1000);
    }
    if (!d || Number.isNaN(d.getTime())) return snapCreatedText(snap);
    return (window.CW?.I18n || window.__cwI18n)?.date?.(d, {
      ...(d.getFullYear() === new Date().getFullYear() ? {} : {year: "numeric"}),
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
    });
  }

  function snapItemCount(snap) {
    const stats = snap?.stats || {};
    const count = stats.count ?? stats.total ?? snap?.count;
    return Number(count || 0);
  }

  function snapTypeLabel(snap) {
    const feature = String(snap?.feature || "").toLowerCase();
    return feature === "all" ? T("snapshots.fullSet") : T("snapshots.feature");
  }

  function compareSelectionState() {
    const pick = _diffPickAB();
    const selected = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
    const result = { ...pick, selected, ok: false, reason: "" };
    if (selected.length !== 2) {
      result.reason = selected.length
        ? T("snapshots.compare.needTwo", {count: selected.length})
        : T("snapshots.compare.selectTwo");
      return result;
    }
    if (!pick.sa || !pick.sb) {
      result.reason = T("snapshots.compare.gone");
      return result;
    }
    const pa = String(pick.sa.provider || "").toLowerCase();
    const pb = String(pick.sb.provider || "").toLowerCase();
    const ia = snapInstance(pick.sa).toLowerCase();
    const ib = snapInstance(pick.sb).toLowerCase();
    const fa = String(pick.sa.feature || "").toLowerCase();
    const fb = String(pick.sb.feature || "").toLowerCase();
    if (pa !== pb) {
      result.reason = T("snapshots.compare.providers");
      return result;
    }
    if (ia !== ib) {
      result.reason = T("snapshots.compare.profiles");
      return result;
    }
    if (fa !== fb) {
      result.reason = T("snapshots.compare.features");
      return result;
    }
    result.ok = !!pick.a && !!pick.b && pick.a !== pick.b;
    result.reason = result.ok
      ? T("snapshots.compare.enabledFor", {target: `${(pick.sa.provider || "-").toUpperCase()} / ${fa || "-"} / ${snapInstance(pick.sa)}`})
      : T("snapshots.compare.different");
    return result;
  }

  function updateTopStats() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const overview = snapshotOverview();
    const setStat = (name, value) => {
      const el = page.querySelector(`[data-stat="${name}"] strong`);
      if (el) el.textContent = String(value);
    };
    const setSub = (name, value) => {
      const el = page.querySelector(`[data-stat="${name}"] .ss-summary-sub`);
      if (el) el.textContent = String(value);
    };
    setStat("captures", overview.total);
    setStat("providers", overview.providers);
    setStat("full-sets", overview.fullSets);
    setStat("latest", overview.latest ? snapCreatedMinuteText(overview.latest) : "-");
    setSub("latest", overview.latest ? `${String(overview.latest.provider || "-").toUpperCase()} / ${String(overview.latest.feature || "-").toLowerCase()}` : T("snapshots.none"));
    setStat("scheduled", overview.scheduledJobs);
    setSub("scheduled", overview.scheduledJobs ? T("snapshots.queuedDrafted") : T("snapshots.noQueued"));
  }

  const MOBILE_QUERY = matchMedia("(max-width:760px)");
  const mobileView = () => MOBILE_QUERY.matches && typeof window.CW?.MobileUI?.sheet === "function";
  let mobileSheet = null;

  function closeMobileSheet() {
    mobileSheet?.close();
  }

  function openMobileSheet(panel, title, trigger, onClose) {
    if (!panel || !mobileView() || mobileSheet) return null;
    const dialog = window.CW.MobileUI.sheet(panel, {
      title,
      trigger,
      onClose: () => {
        if (mobileSheet === dialog) mobileSheet = null;
        onClose?.();
      },
    });
    mobileSheet = dialog;
    return dialog;
  }

  function onMobileBar(kind, trigger) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    if (kind === "create") openMobileSheet($(".ss-card.ss-accent", page), T("snapshots.create.title"), trigger);
    if (kind === "filters") openMobileSheet($(".ss-toolbar .ss-filterbar", page), T("snapshots.filters"), trigger);
    if (kind === "tools") openMobileSheet($('.ss-card[data-coll="tools"]', page), T("snapshots.tools.title"), trigger);
  }

  function captureSheetAction(source, onPick) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `cw-btn ss-m-action${source.classList.contains("danger") ? " is-danger" : ""}`;
    btn.disabled = source.disabled;
    const glyph = document.createElement("span");
    glyph.className = "material-symbols-rounded";
    glyph.setAttribute("aria-hidden", "true");
    glyph.textContent = source.querySelector(".material-symbols-rounded")?.textContent || "chevron_right";
    const label = document.createElement("span");
    label.textContent = source.querySelector(".ss-tool-title")?.textContent || source.textContent.trim();
    btn.append(glyph, label);
    btn.addEventListener("click", () => onPick(source));
    return btn;
  }

  function openCaptureSheet(trigger) {
    const page = document.getElementById("page-snapshots");
    const card = page && $('.ss-card[data-coll="restore"]', page);
    const snap = state.selectedSnap;
    if (!card || !snap || !mobileView() || mobileSheet) return;
    const parent = card.parentElement;
    const wrap = document.createElement("div");
    wrap.className = "ss-m-capture";
    parent.insertBefore(wrap, card);
    wrap.append(card);
    const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
    if (!picks.length || (picks.length === 1 && picks[0] === state.selectedPath)) {
      const actions = document.createElement("div");
      actions.className = "ss-m-actions";
      ["#ss-export-selected", "#ss-delete"].forEach((sel) => {
        const source = $(sel, page);
        if (!source) return;
        actions.append(captureSheetAction(source, (src) => {
          closeMobileSheet();
          setTimeout(() => { if (!src.disabled) src.click(); }, 0);
        }));
      });
      wrap.append(actions);
    }
    const feature = String(snap.feature || "").toLowerCase();
    const title = `${_providerMetaById(snap.provider)?.label || String(snap.provider || "").toUpperCase()} · ${feature === "all" ? T("snapshots.allFeatures") : feature}`;
    openMobileSheet(wrap, title, trigger, () => {
      wrap.before(card);
      wrap.remove();
    });
  }

  async function openCaptureOnMobile(path, trigger) {
    if (state.selectedPath !== path) await selectSnapshot(path);
    if (state.selectedPath === path) openCaptureSheet(trigger);
  }

  MOBILE_QUERY.addEventListener("change", () => {
    if (!MOBILE_QUERY.matches) closeMobileSheet();
  });

  function render() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    delete page.dataset.diffControlsWired;

    const overview = snapshotOverview();
    const latest = overview.latest;
    const latestMain = latest ? snapCreatedMinuteText(latest) : "-";
    const latestSub = latest ? `${String(latest.provider || "-").toUpperCase()} / ${String(latest.feature || "-").toLowerCase()}` : T("snapshots.none");
    page.classList.toggle("ss-mobile-ui", typeof window.CW?.MobileUI?.sheet === "function");
    page.innerHTML = `
      <div class="ss-top cw-page-hero cw-page-hero-captures" data-hero-icon="database">
        <div class="ss-top-copy cw-page-hero-copy">
          <div class="cw-page-hero-kicker">CAPTURES</div>
          <div class="ss-title cw-page-hero-title">${TH("snapshots.title")}</div>
          <div class="ss-sub cw-page-hero-sub">${TH("snapshots.subtitle")}</div>
        </div>
        <div class="cw-hub-summary cw-page-hero-actions" id="ss-hero-summary" aria-label="${TH("snapshots.summaryLabel")}">
          <div class="cw-hub-summary-tools">
            <span role="status">${TH("snapshots.synced")}: <span id="ss-sync-time">${TH("snapshots.notYet")}</span></span>
            <button id="ss-refresh" class="cw-btn" type="button" title="${TH("snapshots.refresh")}" aria-label="${TH("snapshots.refresh")}"><span id="ss-refresh-icon" class="material-symbols-rounded ss-refresh-icon" aria-hidden="true">refresh</span><span>${TH("common.actions.refresh")}</span></button>
          </div>
        </div>
      </div>
      <div class="ss-topstats">
        ${summaryCard("database", T("snapshots.stats.total"), overview.total, T("snapshots.stats.allProviders"), "captures")}
        ${summaryCard("groups", T("snapshots.stats.providers"), overview.providers, T("snapshots.stats.activeProviders"), "providers")}
        ${summaryCard("layers", T("snapshots.stats.fullSets"), overview.fullSets, T("snapshots.stats.complete"), "full-sets")}
        ${summaryCard("calendar_month", T("snapshots.stats.latest"), latestMain, latestSub, "latest")}
        ${summaryCard("schedule", T("snapshots.stats.scheduled"), overview.scheduledJobs, overview.scheduledJobs ? T("snapshots.queuedDrafted") : T("snapshots.noQueued"), "scheduled")}
      </div>
      <div class="ss-m-bar">
        <button type="button" class="cw-btn primary" data-ss-m="create"><span class="material-symbols-rounded" aria-hidden="true">add</span><span>${TH("snapshots.create.title")}</span></button>
        <button type="button" class="cw-btn" data-ss-m="filters"><span class="material-symbols-rounded" aria-hidden="true">filter_list</span><span>${TH("snapshots.filters")}</span><span class="ss-m-count"></span></button>
        <button type="button" class="cw-btn" data-ss-m="tools"><span class="material-symbols-rounded" aria-hidden="true">build</span><span>${TH("snapshots.tools.title")}</span></button>
      </div>
      <div class="ss-wrap">
        <div class="ss-col">
          <div class="ss-card ss-accent cw-page-panel">
            <div class="ss-card-head">
              <div class="ss-headcopy">
                <h3>${TH("snapshots.create.title")}</h3>
                <div class="ss-headsub">${TH("snapshots.create.hint")}</div>
              </div>
            </div>
            <div class="ss-create-flow">
              <div class="ss-stepper">
                <div class="ss-step on"><span>1</span><b>${TH("snapshots.step.source")}</b></div>
                <div class="ss-step"><span>2</span><b>${TH("snapshots.step.options")}</b></div>
                <div class="ss-step"><span>3</span><b>${TH("snapshots.step.review")}</b></div>
              </div>
              <div class="ss-create-fields">
                <label>${TH("snapshots.provider")}<div class="ss-field"><select id="ss-prov"></select></div></label>
                <label>${TH("snapshots.instance")}<div class="ss-field"><select id="ss-prov-inst" class="input grow"></select></div></label>
                <label>${TH("snapshots.captureType")}<div class="ss-field"><select id="ss-feature"></select></div></label>
                <label>${TH("snapshots.optionalLabel")}<div class="ss-field"><input id="ss-label" maxlength="12" placeholder="${TH("snapshots.labelPlaceholder")}" /></div><small>${TH("snapshots.max12")}</small></label>
              </div>
              <div id="ss-create-review" class="ss-selected-card ss-small"></div>
              <div class="ss-create-actions">
                <button id="ss-create" class="btn primary" type="button"><span class="material-symbols-rounded" aria-hidden="true">bolt</span><span class="ss-btn-label">${TH("snapshots.createNow")}</span></button>
                <button id="ss-add-schedule" class="btn" type="button"><span class="material-symbols-rounded" aria-hidden="true">schedule</span><span class="ss-btn-label">${TH("snapshots.queueForScheduler")}</span></button>
              </div>
            </div>
            <div id="ss-schedule-queue-wrap" class="ss-queue hidden">
              <div class="ss-queue-head">
                <div>
                  <div class="ss-queue-title">${TH("snapshots.queue.title")}</div>
                  <div class="ss-queue-note">${TH("snapshots.queue.hint")}</div>
                </div>
                <div class="ss-queue-actions">
                  <button id="ss-send-schedule-queue" class="btn" type="button">${TH("snapshots.queue.send")}</button>
                  <button id="ss-clear-schedule-queue" class="btn" type="button">${TH("snapshots.queue.clear")}</button>
                </div>
              </div>
              <div id="ss-queue-feedback" class="ss-small ss-muted" style="display:none;padding:9px 10px;border-radius:12px;border:1px solid rgba(255,255,255,.08);background:rgba(255,255,255,.03)"></div>
              <div id="ss-schedule-queue" class="ss-queue-list"></div>
            </div>
          </div>
        </div>
        <div class="ss-center-col">
          <div class="ss-card ss-browser-card ss-lockable cw-page-panel">
            <div class="ss-card-head ss-list-head">
              <div class="ss-headcopy">
                <h3>${TH("snapshots.browser.title")}</h3>
                <div class="ss-headsub">${TH("snapshots.browser.hint")}</div>
              </div>
            </div>
            <div class="ss-toolbar cw-page-toolbar">
              <div class="ss-filterbar">
                <div id="ss-filter-provider-wrap" class="ss-filtermini"><select id="ss-filter-provider" class="input"></select></div>
                <div id="ss-filter-feature-wrap" class="ss-filtermini"><select id="ss-filter-feature" class="input"></select></div>
                <div id="ss-filter-kind-wrap" class="ss-filtermini"><select id="ss-filter-kind" class="input"></select></div>
                <button id="ss-filter-clear" class="btn ss-filterclear" type="button"><span class="material-symbols-rounded">filter_list</span>${TH("snapshots.filters")}</button>
              </div>
              <div id="ss-capture-lock" class="ss-lockmsg hidden"><span class="material-symbol">hourglass_top</span><div>${TH("snapshots.creatingHint")}</div></div>
            </div>
            <div id="ss-list" class="ss-list"></div>
            <div id="ss-list-footer" class="ss-row" style="justify-content:space-between;margin:10px 0 14px"></div>
            <div id="ss-bulk" class="ss-bulk cw-selection-bar" role="group" aria-label="${TH("snapshots.selectedLabel")}" hidden>
              <button class="cw-selection-pick" type="button" aria-haspopup="menu" aria-expanded="false"><span class="cw-selection-count" aria-live="polite"><span class="material-symbols-rounded" aria-hidden="true">check_box_outline_blank</span><strong data-ss-count>0</strong><span>selected</span></span><span class="material-symbols-rounded cw-selection-caret" aria-hidden="true">expand_more</span></button>
              <span class="cw-selection-picks" hidden><button class="cw-selection-button" type="button" data-ss-bulk="visible"><span class="material-symbols-rounded" aria-hidden="true">visibility</span>${TH("snapshots.visible")}</button></span>
              <span class="cw-selection-actions">
                <button class="cw-selection-button" type="button" data-ss-bulk="compare" title="${TH("snapshots.compare.twoLabel")}"><span class="material-symbols-rounded" aria-hidden="true">compare_arrows</span>${TH("snapshots.compare.btn")}</button>
                <button class="cw-selection-button" type="button" data-ss-bulk="export"><span class="material-symbols-rounded" aria-hidden="true">download</span>${TH("snapshots.export")}</button>
                <button class="cw-selection-button is-danger" type="button" data-ss-bulk="delete"><span class="material-symbols-rounded" aria-hidden="true">delete</span>${TH("snapshots.bulkDelete")}</button>
              </span>
              <button class="cw-selection-button cw-selection-clear" type="button" data-ss-bulk="none" title="${TH("snapshots.clear")}" aria-label="${TH("snapshots.clear")}"><span class="material-symbols-rounded" aria-hidden="true">close</span></button>
            </div>
          </div>
        </div>
        <div class="ss-col">
          <div class="ss-card ss-lockable cw-page-panel" data-coll="restore">
            <div class="ss-card-head">
              <div class="ss-headcopy">
                <h3>${TH("snapshots.restore.title")}</h3>
                <div class="ss-headsub">${TH("snapshots.restore.hint")}</div>
              </div>
            </div>
            <div id="ss-selected" class="ss-selected-card ss-selected-empty">${TH("snapshots.restore.pick")}</div>
            <div class="ss-target-label">${TH("snapshots.restore.target")}</div>
            <div class="ss-row"><select id="ss-restore-inst" class="input grow"></select></div>
            <div class="ss-restore-modebar">
              <div class="ss-restore-modes">
                <button class="ss-modebtn active" type="button" data-restore-mode="merge"><strong>${TH("snapshots.restore.merge")}</strong><span>${TH("snapshots.restore.onlyAdd")}</span></button>
                <button class="ss-modebtn" type="button" data-restore-mode="clear_restore"><strong>${TH("snapshots.restore.replace")}</strong><span>${TH("snapshots.restore.match")}</span></button>
              </div>
              <select id="ss-restore-mode" class="input hidden" aria-hidden="true"><option value="merge">${TH("snapshots.restore.mergeOnly")}</option><option value="clear_restore">${TH("snapshots.restore.replaceExactly")}</option></select>
              <div id="ss-restore-warning" class="ss-restore-warning hidden">${TH("snapshots.restore.replaceHint")}</div>
            </div>
            <div id="ss-restore-statuses" class="ss-small ss-muted hidden">${TH("snapshots.restore.statusesHint")}</div>
            <div class="ss-row" style="margin-top:12px"><button id="ss-restore" class="btn danger cw-danger-confirm" style="width:100%" type="button"><span class="material-symbols-rounded" aria-hidden="true">restore</span><span>${TH("snapshots.restore.title")}</span></button></div>
            <div id="ss-restore-progress" class="ss-progress hidden"><div class="ss-pbar"></div><div class="ss-plabel">${TH("snapshots.working")}</div></div>
            <div id="ss-restore-out" class="ss-small ss-muted" style="margin-top:10px"></div>
          </div>
          <div class="ss-card ss-lockable cw-page-panel" data-coll="compare">
            <div class="ss-card-head">
              <div class="ss-headcopy">
                <h3>${TH("snapshots.compare.title")}</h3>
                <div class="ss-headsub">${TH("snapshots.compare.requires")}</div>
              </div>
            </div>
            <div class="ss-compare-panel">
              <div id="ss-compare-state" class="ss-compare-state"></div>
              <div id="ss-diff-picked" class="ss-picked ss-compare-picks"></div>
              <div class="ss-compare-actions">
                <button id="ss-diff-run" class="btn" type="button">${TH("snapshots.compare.titleCaps")}</button>
              </div>
              <div id="ss-diff-out" class="ss-muted ss-small"></div>
            </div>
          </div>
          <div class="ss-card ss-lockable cw-page-panel" data-coll="tools">
            <div class="ss-card-head">
              <div class="ss-headcopy">
                <h3>${TH("snapshots.tools.title")}</h3>
                <div class="ss-headsub">${TH("snapshots.tools.hint")}</div>
              </div>
            </div>
            <div class="ss-tools-list">
              <button id="ss-export-selected" class="ss-tool-btn" type="button"><span class="material-symbols-rounded">download</span><span class="ss-tool-main"><span class="ss-tool-title">${TH("snapshots.tools.export")}</span><span class="ss-tool-sub">${TH("snapshots.tools.exportHint")}</span></span><span class="material-symbols-rounded">chevron_right</span></button>
              <button id="ss-delete" class="ss-tool-btn danger" type="button"><span class="material-symbols-rounded">delete</span><span class="ss-tool-main"><span class="ss-tool-title">${TH("snapshots.tools.delete")}</span><span class="ss-tool-sub">${TH("snapshots.tools.deleteHint")}</span></span><span class="material-symbols-rounded">chevron_right</span></button>
              <button id="ss-cleanup-old" class="ss-tool-btn danger" type="button"><span class="material-symbols-rounded">auto_delete</span><span class="ss-tool-main"><span class="ss-tool-title">${TH("snapshots.tools.cleanup")}</span><span class="ss-tool-sub">${TH("snapshots.tools.cleanupHint")}</span></span><span class="material-symbols-rounded">chevron_right</span></button>
              <button id="ss-view-details" class="ss-tool-btn" type="button"><span class="material-symbols-rounded">info</span><span class="ss-tool-main"><span class="ss-tool-title">${TH("snapshots.tools.details")}</span><span class="ss-tool-sub">${TH("snapshots.tools.detailsHint")}</span></span><span class="material-symbols-rounded">chevron_right</span></button>
            </div>
            <div id="ss-tools-progress" class="ss-progress hidden"><div class="ss-pbar"></div><div class="ss-plabel">${TH("snapshots.working")}</div></div>
            <div id="ss-tools-out" class="ss-small ss-muted hidden" style="margin-top:10px"></div>
            <div id="ss-detail-out" class="ss-code ss-detail-pre hidden"></div>
          </div>
        </div>
      </div>
      <div id="ss-capture-modal" class="ss-capture-modal hidden" role="dialog" aria-modal="true" aria-labelledby="ss-capture-modal-title">
        <div class="ss-capture-dialog">
          <div class="ss-capture-modal-head">
            <div class="ss-capture-icon"><span class="material-symbols-rounded">database_upload</span></div>
            <div>
              <div id="ss-capture-modal-title" class="ss-capture-title">${TH("snapshots.progress.creating")}</div>
              <div id="ss-capture-modal-sub" class="ss-capture-sub">${TH("snapshots.progress.preparing")}</div>
            </div>
          </div>
          <div class="ss-capture-meter" aria-hidden="true"><div id="ss-capture-meter-fill" class="ss-capture-meter-fill"></div></div>
          <div class="ss-capture-progress-line"><span id="ss-capture-percent">0%</span><b id="ss-capture-stage">${TH("snapshots.stage.starting")}</b></div>
          <div class="ss-capture-grid">
            <div><span>${TH("snapshots.provider")}</span><b id="ss-capture-provider">-</b></div>
            <div><span>${TH("snapshots.instance")}</span><b id="ss-capture-instance">default</b></div>
            <div><span>${TH("snapshots.feature")}</span><b id="ss-capture-feature">-</b></div>
            <div><span>${TH("snapshots.items")}</span><b id="ss-capture-items">-</b></div>
          </div>
          <div id="ss-capture-message" class="ss-capture-message">${TH("snapshots.progress.startingCapture")}</div>
          <div id="ss-capture-actions" class="ss-capture-actions">
            <button id="ss-capture-ack" class="btn" type="button">OK</button>
          </div>
        </div>
      </div>`;

    updateCaptureBusyUI();

    $("#ss-refresh", page)?.addEventListener("click", () => {
      if (state.refreshBusy) return;
      state._spinUntil = Date.now() + 550;
      setRefreshSpinning(true);
      refresh(true, true);
      setTimeout(() => { if (!state.busy) setRefreshSpinning(false); }, 600);
    });
    $("#ss-capture-modal", page)?.addEventListener("keydown", event => {
      if (event.key !== "Escape") return;
      event.preventDefault();
      event.stopPropagation();
      if ($("#ss-capture-actions", page)?.classList.contains("show")) $("#ss-capture-ack", page)?.click();
    });
    $("#ss-capture-ack", page)?.addEventListener("click", () => {
      hideCaptureProgressModal(0);
      window.setTimeout(() => refresh(true, false), 80);
    });
    $("#ss-create", page)?.addEventListener("click", () => onCreate());
    const addScheduleBtn = $("#ss-add-schedule", page);
    if (schedulerAvailable()) addScheduleBtn?.addEventListener("click", () => onAddToScheduler());
    else addScheduleBtn?.remove();
    $("#ss-send-schedule-queue", page)?.addEventListener("click", () => onSendScheduleQueue());
    $("#ss-clear-schedule-queue", page)?.addEventListener("click", () => {
      state.scheduleQueue = [];
      renderScheduleQueue();
      setScheduleQueueFeedback(T("snapshots.queue.cleared"), true);
    });
    $("#ss-prov", page)?.addEventListener("change", () => { repopFeatures(); repopCreateInstances(); updateCreateReview(); });
    $("#ss-prov-inst", page)?.addEventListener("change", () => updateCreateReview());
    $("#ss-feature", page)?.addEventListener("change", () => updateCreateReview());
    $("#ss-label", page)?.addEventListener("input", (ev) => {
      const el = ev.currentTarget;
      const next = String(el?.value || "").slice(0, 12);
      if (el && el.value !== next) el.value = next;
      updateCreateReview();
    });
    $("#ss-filter-provider", page)?.addEventListener("change", () => { state.showAll = false; updateBrowserFilterBar(); renderList(); });
    $("#ss-filter-feature", page)?.addEventListener("change", () => { state.showAll = false; updateBrowserFilterBar(); renderList(); });
    $("#ss-filter-kind", page)?.addEventListener("change", () => { state.showAll = false; updateBrowserFilterBar(); renderList(); });
    $("#ss-filter-clear", page)?.addEventListener("click", () => {
      const provSel = $("#ss-filter-provider", page);
      const featSel = $("#ss-filter-feature", page);
      const kindSel = $("#ss-filter-kind", page);
      const resetSelect = (sel) => {
        if (!sel) return;
        sel.selectedIndex = 0;
        sel.dispatchEvent(new Event("change", { bubbles: true }));
      };
      resetSelect(provSel);
      resetSelect(featSel);
      resetSelect(kindSel);
      state.showAll = false;
      updateBrowserFilterBar();
      renderList();
    });

    $(".ss-m-bar", page)?.addEventListener("click", (ev) => {
      const btn = ev.target?.closest?.("[data-ss-m]");
      if (btn && !btn.disabled) onMobileBar(btn.dataset.ssM, btn);
    });
    $("#ss-restore", page)?.addEventListener("click", () => onRestore());
    $("#ss-delete", page)?.addEventListener("click", () => onDeleteSelected());
    $("#ss-export-selected", page)?.addEventListener("click", () => onExportSelected());
    $("#ss-cleanup-old", page)?.addEventListener("click", () => onCleanupOldCaptures());
    $("#ss-view-details", page)?.addEventListener("click", () => onViewDetails());
    const bulkBar = $("#ss-bulk", page);
    if (bulkBar && bulkBar.parentElement !== page) page.appendChild(bulkBar);
    bulkBar?.addEventListener("click", (ev) => {
      const btn = ev.target?.closest?.("[data-ss-bulk]");
      if (btn && !btn.disabled) onCaptureBulk(btn.dataset.ssBulk);
    });
    $("#ss-restore-inst", page)?.addEventListener("change", () => { resetRestoreConfirm(); updateRestoreAvailability(); });
    $("#ss-restore-mode", page)?.addEventListener("change", () => updateRestoreModeUI());
    $$("[data-restore-mode]", page).forEach((btn) => btn.addEventListener("click", () => {
      resetRestoreConfirm();
      const sel = $("#ss-restore-mode", page);
      const mode = String(btn.getAttribute("data-restore-mode") || "merge");
      if (sel) sel.value = mode;
      updateRestoreModeUI();
    }));
    updateRestoreAvailability();
    updateRestoreModeUI();

    wireDiffControls();
    renderScheduleQueue();
    updateCreateReview();
  }

  function providerCell(provider) {
    const key = String(provider || "").toUpperCase();
    const meta = window.CW?.ProviderMeta;
    const logo = key ? meta?.logoPath?.(key) || "" : "";
    const name = key ? meta?.label?.(key) || key : "-";
    return `<span class="ss-provider" data-provider="${escapeHtml(key.toLowerCase())}">${logo ? `<img src="${escapeHtml(logo)}" alt="" width="18" height="18" loading="lazy">` : ""}<span>${escapeHtml(name)}</span></span>`;
  }

  function summaryCard(icon, label, value, sub, stat) {
    return `<div class="ss-summary-card cw-page-panel" data-stat="${escapeHtml(stat)}"><div class="ss-summary-icon"><span class="material-symbols-rounded">${escapeHtml(icon)}</span></div><div class="ss-summary-copy"><div class="ss-summary-label">${escapeHtml(label)}</div><div class="ss-summary-value"><strong>${escapeHtml(value)}</strong></div><div class="ss-summary-sub">${escapeHtml(sub)}</div></div></div>`;
  }

  function setProgress(sel, on, label, tone) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const el = $(sel, page);
    if (!el) return;
    const lab = $(".ss-plabel", el);
    if (lab) lab.textContent = label || T("snapshots.working");
    el.style.setProperty("--pcol", tone === "danger" ? "var(--danger)" : "var(--accent)");
    el.classList.toggle("hidden", !on);
  }

  function newCaptureProgressId() {
    try {
      if (window.crypto?.randomUUID) return window.crypto.randomUUID();
    } catch {}
    return `capture-${Date.now()}-${Math.random().toString(16).slice(2)}`;
  }

  function stopCaptureProgressPoll() {
    if (state.captureProgressTimer) {
      clearTimeout(state.captureProgressTimer);
      state.captureProgressTimer = null;
    }
  }

  function resetRestoreConfirm() {
    const page = document.getElementById("page-snapshots");
    state.restoreConfirmUntil = 0;
    if (state.restoreConfirmTimer) {
      clearTimeout(state.restoreConfirmTimer);
      state.restoreConfirmTimer = null;
    }
    if (state.restoreConfirmRaf) {
      cancelAnimationFrame(state.restoreConfirmRaf);
      state.restoreConfirmRaf = 0;
    }
    const btn = page ? $("#ss-restore", page) : null;
    if (!btn) return;
    btn.classList.remove("is-confirming");
    btn.style.removeProperty("--ss-confirm-progress");
    btn.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">restore</span><span>${TH("snapshots.restore.title")}</span>`;
  }

  function armRestoreConfirm() {
    const page = document.getElementById("page-snapshots");
    const btn = page ? $("#ss-restore", page) : null;
    state.restoreConfirmUntil = Date.now() + 4200;
    if (!btn) return;
    btn.classList.add("is-confirming");
    btn.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">warning</span><span>${TH("snapshots.restore.confirm")}</span>`;
    if (state.restoreConfirmTimer) clearTimeout(state.restoreConfirmTimer);
    if (state.restoreConfirmRaf) cancelAnimationFrame(state.restoreConfirmRaf);
    const tick = () => {
      const remaining = Math.max(0, state.restoreConfirmUntil - Date.now());
      const pct = Math.max(0, Math.min(100, (remaining / 4200) * 100));
      btn.style.setProperty("--ss-confirm-progress", `${pct.toFixed(2)}%`);
      if (remaining > 0 && btn.classList.contains("is-confirming")) {
        state.restoreConfirmRaf = requestAnimationFrame(tick);
      } else {
        state.restoreConfirmRaf = 0;
      }
    };
    tick();
    state.restoreConfirmTimer = setTimeout(resetRestoreConfirm, 4200);
  }

  function captureStageLabel(stage) {
    const key = String(stage || "").toLowerCase();
    if (key === "queued") return T("snapshots.stage.queued");
    if (key === "waiting") return T("snapshots.stage.waiting");
    if (key === "reading") return T("snapshots.stage.reading");
    if (key === "planning") return T("snapshots.stage.planning");
    if (key === "clearing") return T("snapshots.stage.clearing");
    if (key === "restoring") return T("snapshots.stage.restoring");
    if (key === "normalizing") return T("snapshots.stage.normalizing");
    if (key === "writing") return T("snapshots.stage.writing");
    if (key === "feature_done") return T("snapshots.stage.featureDone");
    if (key === "bundling") return T("snapshots.stage.bundling");
    if (key === "done") return T("snapshots.stage.done");
    if (key === "error") return T("snapshots.stage.failed");
    return T("snapshots.stage.starting");
  }

  function captureFeatureLabel(feature) {
    const raw = String(feature || "").trim().toLowerCase();
    if (!raw) return "-";
    const known = { history: "events.feature.history", ratings: "events.feature.ratings", watchlist: "events.feature.watchlist", progress: "events.feature.progress", collection: "events.feature.collections" };
    if (known[raw]) return T(known[raw]);
    return raw === "all" ? T("snapshots.allFeatures") : raw.charAt(0).toUpperCase() + raw.slice(1);
  }

  function captureItemText(progress) {
    if (String(progress?.operation || "").toLowerCase() === "restore") {
      const added = Number(progress?.added);
      const removed = Number(progress?.removed);
      const hasAdded = Number.isFinite(added) && added > 0;
      const hasRemoved = Number.isFinite(removed) && removed > 0;
      if (hasAdded || hasRemoved) return T("snapshots.progress.addedRemoved", {added: hasAdded ? added : 0, removed: hasRemoved ? removed : 0});
    }
    const done = Number(progress?.items_done ?? progress?.total_items);
    const featureItems = Number(progress?.feature_items);
    const hasDone = Number.isFinite(done) && done > 0;
    const hasFeature = Number.isFinite(featureItems) && featureItems > 0;
    if (hasDone && hasFeature && done !== featureItems) return T("snapshots.progress.totalCurrent", {total: done, current: featureItems});
    if (hasDone) return T("snapshots.progress.items", {count: done});
    if (hasFeature) return T("snapshots.progress.current", {count: featureItems});
    const seen = Number(progress?.activity_seen);
    if (Number.isFinite(seen) && seen > 0) return T("snapshots.progress.seen", {count: seen});
    if (String(progress?.stage || "").toLowerCase() === "reading") return T("snapshots.counting");
    return "-";
  }

  function updateCaptureProgressModal(progress) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const modal = $("#ss-capture-modal", page);
    if (!modal) return;
    const data = progress || {};
    const percent = Math.max(0, Math.min(100, Math.round(Number(data.percent || 0))));
    const currentFeature = String(data.current_feature || data.feature || "").trim();
    const featureTotal = Number(data.feature_total || 1);
    const featureIndex = Number(data.feature_index || 0);
    const sub = featureTotal > 1 && featureIndex > 0
      ? T("snapshots.progress.featureOf", {n: featureIndex, total: featureTotal})
      : T("snapshots.progress.single");

    $("#ss-capture-meter-fill", page)?.style.setProperty("width", `${percent}%`);
    const pct = $("#ss-capture-percent", page);
    if (pct) pct.textContent = `${percent}%`;
    const stageKey = String(data.stage || "").toLowerCase();
    const operation = String(data.operation || "capture").toLowerCase();
    const restore = operation === "restore";
    const failed = (!!data.done && data.ok === false) || stageKey === "error";
    const stage = $("#ss-capture-stage", page);
    if (stage) stage.textContent = captureStageLabel(data.stage);
    const title = $("#ss-capture-modal-title", page);
    if (title) title.textContent = failed ? (restore ? T("snapshots.restore.failed") : T("snapshots.capture.failed")) : data.done ? (restore ? T("snapshots.restore.complete") : T("snapshots.capture.complete")) : (restore ? T("snapshots.restore.restoring") : T("snapshots.progress.creating"));
    const subtitle = $("#ss-capture-modal-sub", page);
    if (subtitle) subtitle.textContent = sub;
    const provider = $("#ss-capture-provider", page);
    if (provider) provider.textContent = String(data.provider || "-").toUpperCase();
    const instance = $("#ss-capture-instance", page);
    if (instance) instance.textContent = window.CW?.ProviderMeta?.instanceLabel?.(data.provider, data.instance) || String(data.instance || "default");
    const feature = $("#ss-capture-feature", page);
    if (feature) feature.textContent = captureFeatureLabel(currentFeature);
    const items = $("#ss-capture-items", page);
    if (items) items.textContent = captureItemText(data);
    const msg = $("#ss-capture-message", page);
    if (msg) msg.textContent = String(data.message || T("snapshots.working"));
    const actions = $("#ss-capture-actions", page);
    if (actions) actions.classList.toggle("show", !!data.done || failed);
    modal.classList.toggle("is-error", failed);
    modal.classList.toggle("is-done", !!data.done && data.ok !== false);
    modal.classList.toggle("is-active", !data.done && !failed);
  }

  function showCaptureProgressModal(seed) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const modal = $("#ss-capture-modal", page);
    if (!modal) return;
    state.captureReturnFocus = document.activeElement;
    modal.classList.remove("hidden", "is-error", "is-done");
    window.CW?.DialogFocus?.activate(modal.querySelector('.ss-capture-dialog'), () => {
      if ($("#ss-capture-actions", page)?.classList.contains("show")) $("#ss-capture-ack", page)?.click();
    });
    modal.tabIndex = -1;
    modal.focus({ preventScroll: true });
    $("#ss-capture-actions", page)?.classList.remove("show");
    updateCaptureProgressModal({
      ok: true,
      done: false,
      operation: seed?.operation || "capture",
      stage: "starting",
      message: seed?.operation === "restore" ? T("snapshots.progress.preparingRestore") : T("snapshots.progress.preparingCapture"),
      percent: 3,
      provider: seed?.provider || "",
      instance: seed?.instance || "default",
      feature: seed?.feature || "",
      current_feature: seed?.feature === "all" ? "" : seed?.feature,
      feature_index: 0,
      feature_total: seed?.feature === "all" ? 4 : 1,
      items_done: 0,
    });
  }

  function hideCaptureProgressModal(delay = 900) {
    const page = document.getElementById("page-snapshots");
    stopCaptureProgressPoll();
    if (!page) return;
    window.setTimeout(() => {
      const modal = $("#ss-capture-modal", page);
      window.CW?.DialogFocus?.deactivate(modal?.querySelector('.ss-capture-dialog'));
      if (modal) modal.classList.add("hidden");
      if (state.captureReturnFocus?.isConnected) state.captureReturnFocus.focus?.({ preventScroll: true });
      state.captureReturnFocus = null;
      $("#ss-capture-actions", page)?.classList.remove("show");
      state.captureProgressId = "";
    }, delay);
  }

  function sleep(ms) {
    return new Promise((resolve) => window.setTimeout(resolve, ms));
  }

  async function waitForCaptureProgress(progressId) {
    stopCaptureProgressPoll();
    const id = String(progressId || "");
    if (!id) return null;
    let misses = 0;
    while (state.captureProgressId === id) {
      try {
        const r = await API()(`/api/snapshots/capture-progress/${encodeURIComponent(id)}?_=${Date.now()}`);
        const progress = r && r.progress ? r.progress : null;
        misses = 0;
        if (progress) {
          updateCaptureProgressModal(progress);
          if (progress.done) return progress;
        }
      } catch (e) {
        misses += 1;
        updateCaptureProgressModal({ stage: "waiting", message: T("snapshots.progress.waiting"), percent: 8 });
        if (misses >= 8) throw e;
      }
      await sleep(700);
    }
    return null;
  }

  function pollCaptureProgress(progressId) {
    stopCaptureProgressPoll();
    const id = String(progressId || "");
    if (!id) return;
    const tick = async () => {
      if (!state.captureProgressId || state.captureProgressId !== id) return;
      try {
        const r = await API()(`/api/snapshots/capture-progress/${encodeURIComponent(id)}?_=${Date.now()}`);
        const progress = r && r.progress ? r.progress : null;
        if (progress) {
          updateCaptureProgressModal(progress);
          if (progress.done) return;
        }
      } catch (e) {
        updateCaptureProgressModal({ stage: "waiting", message: T("snapshots.progress.waiting"), percent: 8 });
      }
      state.captureProgressTimer = window.setTimeout(tick, 650);
    };
    tick();
  }

  function selectedCapturePaths() {
    const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
    if (picks.length) return picks.slice();
    return state.selectedPath ? [String(state.selectedPath)] : [];
  }

  function updateCreateReview() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const host = $("#ss-create-review", page);
    if (!host) return;
    const provider = String($("#ss-prov", page)?.value || "").toUpperCase() || "-";
    const instance = String($("#ss-prov-inst", page)?.value || "default") || "default";
    const feature = String($("#ss-feature", page)?.value || "").toLowerCase() || "-";
    const label = String($("#ss-label", page)?.value || "").trim().slice(0, 12) || T("snapshots.noLabel");
    host.innerHTML = `
      <div class="ss-review-line"><span>${TH("snapshots.step.source")}</span><b>${escapeHtml(provider)} / ${escapeHtml(instance)}</b></div>
      <div class="ss-review-line"><span>${TH("snapshots.feature")}</span><b>${escapeHtml(feature === "all" ? T("snapshots.allFeatures") : feature)}</b></div>
      <div class="ss-review-line"><span>${TH("snapshots.label")}</span><b>${escapeHtml(label)}</b></div>
    `;
    updateCreateActionsAvailability();
  }

  function updateCreateActionsAvailability() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const provider = String($("#ss-prov", page)?.value || "").trim();
    const feature = String($("#ss-feature", page)?.value || "").trim();
    const enabled = !!provider && !!feature && !state.busy && !state.captureBusy;
    ["#ss-create", "#ss-add-schedule"].forEach((id) => {
      const btn = $(id, page);
      if (!btn) return;
      btn.disabled = !enabled;
      btn.title = enabled ? "" : T("snapshots.pickProvider");
    });
  }

  function updateSelectionToolsAvailability() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const selected = selectedCapturePaths();
    const set = (id, enabled, title) => {
      const btn = $(id, page);
      if (!btn) return;
      btn.disabled = !!state.busy || !enabled;
      btn.title = enabled ? "" : title;
    };
    set("#ss-export-selected", selected.length > 0, T("snapshots.selectAtLeastOne"));
    set("#ss-delete", selected.length > 0, T("snapshots.selectOrLoad"));
    set("#ss-view-details", !!state.selectedSnap || selected.length > 0, T("snapshots.selectOrLoad"));
    syncCaptureBulkBar(page);
  }

  function syncCaptureBulkBar(page) {
    const bar = $("#ss-bulk", page);
    if (!bar) return;
    const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
    bar.hidden = picks.length === 0;
    const label = $("[data-ss-count]", bar);
    if (label && picks.length) label.textContent = String(picks.length);
    window.CW?.SelectionBar?.update(bar, picks.length);
    const compare = compareSelectionState();
    $$("[data-ss-bulk]", bar).forEach((btn) => {
      const isCompare = btn.dataset.ssBulk === "compare";
      btn.disabled = !!state.busy || (isCompare && !compare.ok);
      if (isCompare) btn.title = compare.reason || T("snapshots.compare.twoLabel");
    });
  }

  function applyCapturePicks(picks) {
    state.diffPick = picks;
    if (picks.length !== 2) state.diffResult = null;
    renderList();
    renderDiffPicked();
    renderDiff();
    updateDiffAvailability();
  }

  function onCaptureBulk(action) {
    const page = document.getElementById("page-snapshots");
    if (!page || state.busy) return;
    if (action === "visible") {
      const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
      $$("#ss-list tr[data-path]", page).forEach((row) => {
        const path = row.dataset.path;
        if (path && !picks.includes(path)) picks.push(path);
      });
      applyCapturePicks(picks);
      return;
    }
    if (action === "none") {
      state.selectedPath = "";
      state.selectedSnap = null;
      applyCapturePicks([]);
      renderSelected();
      updateRestoreAvailability();
      return;
    }
    if (action === "compare") {
      if (!compareSelectionState().ok) return;
      page.querySelector('.ss-card[data-coll="compare"]')?.scrollIntoView({ behavior: "smooth", block: "start" });
      void onDiffRun();
      return;
    }
    if (action === "export") void onExportSelected();
    if (action === "delete") void onDeleteSelected();
  }

  function wireDiffControls() {
    const page = document.getElementById("page-snapshots");
    if (!page || page.dataset.diffControlsWired === "1") return;
    page.dataset.diffControlsWired = "1";
    const diffRun = $("#ss-diff-run", page);
    if (diffRun) diffRun.addEventListener("click", (e) => { e.preventDefault(); onDiffRun(); });
  }
  function setCollapsed(id, collapsed) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const card = page.querySelector(`.ss-card[data-coll="${id}"]`);
    const head = page.querySelector(`[data-coll-head="${id}"]`);
    const body = page.querySelector(`[data-coll-body="${id}"]`);
    if (!card || !head || !body) return;
    card.classList.toggle("is-collapsed", !!collapsed);
    body.classList.toggle("hidden", !!collapsed);
    head.setAttribute("aria-expanded", collapsed ? "false" : "true");
  }

  function wireCollapsible(id) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const card = page.querySelector(`.ss-card[data-coll="${id}"]`);
    const head = page.querySelector(`[data-coll-head="${id}"]`);
    const body = page.querySelector(`[data-coll-body="${id}"]`);
    if (!card || !head || !body) return;

    const toggle = () => {
      const collapsed = card.classList.toggle("is-collapsed");
      body.classList.toggle("hidden", collapsed);
      head.setAttribute("aria-expanded", collapsed ? "false" : "true");
    };

    head.addEventListener("click", (e) => { e.preventDefault(); toggle(); });
    head.addEventListener("keydown", (e) => {
      const k = e.key;
      if (k === "Enter" || k === " ") { e.preventDefault(); toggle(); }
    });
  }

  function updateRestoreAvailability() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const b = $("#ss-restore", page);
    const d = $("#ss-delete", page);
    const instSel = $("#ss-restore-inst", page);
    if (!b) return;
    const pid = String(state.selectedSnap?.provider || "").toUpperCase();
    const targetInst = String($("#ss-restore-inst", page)?.value || "default");
    const p = _providerById(pid);
    const instMeta = Array.isArray(p?.instances) ? p.instances.find((x) => String(x?.id || "") === targetInst) : null;
    const instOk = instMeta ? !!instMeta.configured : true;
    const hasStatuses = Number(state.selectedSnap?.stats?.title_statuses || 0) > 0;
    $("#ss-restore-statuses", page)?.classList.toggle("hidden", !hasStatuses);
    const mergeHint = $('[data-restore-mode="merge"] span', page);
    if (mergeHint) mergeHint.textContent = hasStatuses ? T("snapshots.restore.addStatuses") : T("snapshots.restore.onlyAdd");

    b.disabled = state.busy || !state.selectedPath || !instOk;
    b.title = !state.selectedPath ? T("snapshots.selectFirst") : (!instOk ? T("snapshots.targetNotConfigured") : "");
    if (d) {
      d.disabled = state.busy || !state.selectedPath;
      d.title = state.selectedPath ? "" : T("snapshots.selectFirst");
    }

    if (instSel) {
      instSel.disabled = state.busy || !state.selectedPath || instSel.options.length <= 1;
    }
    $$("[data-restore-mode]", page).forEach((btn) => {
      btn.disabled = state.busy || !state.selectedPath;
    });
  }

  function updateRestoreModeUI() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const mode = String($("#ss-restore-mode", page)?.value || "merge").toLowerCase();
    $$("[data-restore-mode]", page).forEach((btn) => {
      btn.classList.toggle("active", String(btn.getAttribute("data-restore-mode") || "") === mode);
    });
    const warning = $("#ss-restore-warning", page);
    if (warning) warning.classList.toggle("hidden", mode !== "clear_restore");
  }

function repopDiffSelects() {
  renderDiffPicked();
  updateDiffAvailability();
  renderDiff();
}

function updateDiffAvailability() {
  const page = document.getElementById("page-snapshots");
  if (!page) return;
  const stateInfo = diffSelection();
  const { ok } = stateInfo;
  const hint = stateInfo.reason || T("snapshots.compare.pickTwo");
  const count = (Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : []).length;
  const status = $("#ss-compare-state", page);
  if (status) {
    status.classList.toggle("ok", !!ok);
    status.innerHTML = `
      <span class="material-symbols-rounded" aria-hidden="true">${ok ? "compare_arrows" : "info"}</span>
      <div class="ss-compare-state-copy"><b>${ok ? T("snapshots.compare.ready") : T("snapshots.compare.disabled")}</b><span>${escapeHtml(hint)}</span></div>
      <div class="ss-compare-count"><strong>${count}</strong><span>selected</span></div>
    `;
  }
  [["#ss-diff-run", ok ? T("snapshots.compare.titleCaps") : hint]].forEach(([id, title]) => {
    const el = $(id, page);
    if (!el) return;
    el.disabled = state.busy || !ok;
    el.title = title;
  });
  updateSelectionToolsAvailability();
}

function renderDiffPicked() {
  const page = document.getElementById("page-snapshots");
  if (!page) return;
  const host = $("#ss-diff-picked", page);
  if (!host) return;

  const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
  if (picks.length !== 2) {
    const scope = _diffScope();
    const scopeText = scope ? `${scope.provider} / ${scope.feature}` : T("snapshots.compare.noScope");
    host.innerHTML = `
      <div class="ss-compare-empty">
        <div><b>${picks.length}/2 captures selected</b><span>${escapeHtml(scopeText)}</span></div>
      </div>
    `;
    return;
  }

  const mkCard = (snap, tag, path, idx) => {
    const d = document.createElement("div");
    d.className = "ss-pick-card";
    d.setAttribute("draggable", "true");
    d.dataset.diffIndex = String(idx);
    d.dataset.diffPath = String(path || "");
    d.title = T("snapshots.compare.drag");
    if (!snap) {
      d.innerHTML = `<div class="ss-pick-date">${tag}</div><div class="ss-muted ss-small">${TH("snapshots.compare.notFound")}</div>`;
      return d;
    }
    const feat = String(snap.feature || "-").toLowerCase();
    const inst = snapInstance(snap);
    const meta = `${(snap.provider || "-").toUpperCase()} / ${inst} / ${feat}`;
    const sub = snap.label ? String(snap.label).slice(0, 60) : String(snap.path || "").slice(0, 80);
    d.innerHTML = `
      <div class="ss-pick-tag">${tag}</div>
      <div class="ss-pick-main">
        <div class="ss-pick-date">${escapeHtml(snapCreatedText(snap))}</div>
        <div class="ss-pick-meta">${escapeHtml(meta)}</div>
        <div class="ss-muted ss-small">${escapeHtml(sub)}</div>
      </div>
    `;
    return d;
  };

  host.innerHTML = "";
  const cards = [
    mkCard(_findSnapByPath(picks[0]), "A", picks[0], 0),
    mkCard(_findSnapByPath(picks[1]), "B", picks[1], 1),
  ];
  cards.forEach((card) => host.appendChild(card));
  cards.forEach((el) => {
    el.addEventListener("dragstart", (e) => {
      el.classList.add("dragging");
      e.dataTransfer.effectAllowed = "move";
      e.dataTransfer.setData("text/plain", String(el.dataset.diffIndex || ""));
    });
    el.addEventListener("dragend", () => { el.classList.remove("dragging"); });
    el.addEventListener("dragover", (e) => { e.preventDefault(); e.dataTransfer.dropEffect = "move"; });
    el.addEventListener("drop", (e) => {
      e.preventDefault();
      const from = Number(e.dataTransfer.getData("text/plain"));
      const to = Number(el.dataset.diffIndex || "0");
      if (!Number.isFinite(from) || !Number.isFinite(to) || from === to) return;
      const arr = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
      if (arr.length !== 2) return;
      const tmp = arr[from];
      arr[from] = arr[to];
      arr[to] = tmp;
      state.diffPick = arr;
      renderList();
      renderDiffPicked();
      updateDiffAvailability();
    });
  });
}

function renderDiff() {
  const page = document.getElementById("page-snapshots");
  if (!page) return;

  const out = $("#ss-diff-out", page);
  if (!out) return;

  const r = state.diffResult;
  if (!r) {
    out.innerHTML = "";
    return;
  }

  const sum = r.summary || {};
  const trunc = r.truncated || {};
  const extra = (trunc.added || trunc.removed || trunc.updated) ? ` ${T("snapshots.diff.showingUpTo", {count: r.limit})}` : "";
  out.innerHTML = `
<div class="ss-diff-summary">
  <span class="ss-pill" title="${TH("snapshots.diff.added", {count: sum.added ?? 0})}" aria-label="${TH("snapshots.diff.added", {count: sum.added ?? 0})}"><span class="material-symbols-rounded" aria-hidden="true">add_circle</span><strong>${sum.added ?? 0}</strong></span>
  <span class="ss-pill" title="${TH("snapshots.diff.deleted", {count: sum.removed ?? 0})}" aria-label="${TH("snapshots.diff.deleted", {count: sum.removed ?? 0})}"><span class="material-symbols-rounded" aria-hidden="true">delete</span><strong>${sum.removed ?? 0}</strong></span>
  <span class="ss-pill" title="${TH("snapshots.diff.updated", {count: sum.updated ?? 0})}" aria-label="${TH("snapshots.diff.updated", {count: sum.updated ?? 0})}"><span class="material-symbols-rounded" aria-hidden="true">edit</span><strong>${sum.updated ?? 0}</strong></span>
  <span class="ss-pill" title="${TH("snapshots.diff.unchanged", {count: sum.unchanged ?? 0})}" aria-label="${TH("snapshots.diff.unchanged", {count: sum.unchanged ?? 0})}"><span class="material-symbols-rounded" aria-hidden="true">check_circle</span><strong>${sum.unchanged ?? 0}</strong></span>
</div>
${extra ? `<div class="ss-small ss-muted" style="margin-top:8px;text-align:center">${extra}</div>` : ""}`;
}

async function onDiffRun() {
  const page = document.getElementById("page-snapshots");
  if (!page) return;
  const { a, b, ok } = diffSelection();
  if (!ok) return toast(T("snapshots.compare.sameProvider"), false);
  if (!window.openCaptureCompare) return toast(T("snapshots.compare.unavailable"), false);
  window.openCaptureCompare({ aPath: a, bPath: b });
}

  function setBusy(on) {
    state.busy = !!on;
    if (!on) {
      setProgress("#ss-restore-progress", false, "", "danger");
      setProgress("#ss-tools-progress", false, "", "danger");
    }
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    $$("#page-snapshots button, #page-snapshots input, #page-snapshots select").forEach((el) => {
      if (!el) return;
      el.disabled = !!on;
    });
    if (!on) {
      // Restore feature-based disabling after busy state.
      try { updateCreateActionsAvailability(); } catch {}
      try { updateRestoreAvailability(); } catch {}
      try { updateSelectionToolsAvailability(); } catch {}
      try { updateDiffAvailability(); } catch {}
    }
  }

  function updateCaptureBusyUI() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const on = !!state.captureBusy;
    page.classList.toggle("ss-capture-running", on);
    $$(".ss-lockable", page).forEach((card) => card.classList.toggle("ss-locked", on));
    const lockMsg = $("#ss-capture-lock", page);
    if (lockMsg) lockMsg.classList.toggle("hidden", !on);
    updateCreateActionsAvailability();
  }

  function repopProviders() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;

    const provSel = $("#ss-prov", page);
    const fProv = $("#ss-filter-provider", page);

    const configured = (state.providers || []).filter((p) => !!p.configured);
    const opts = [{ id: "", label: "- provider -", configured: true }].concat(configured);
    const fill = (sel, addAll = false) => {
      if (!sel) return;
      const cur = String(sel.value || "");
      sel.innerHTML = "";
      const rows = addAll ? [{ id: "", label: T("snapshots.allProviders"), configured: true }].concat(configured) : opts;
      rows.forEach((p) => {
        const o = document.createElement("option");
        o.value = p.id || "";
        o.textContent = (p.label || p.id || "-");
        sel.appendChild(o);
      });
      const has = Array.from(sel.options).some((o) => String(o.value) === cur);
      sel.value = has ? cur : "";
    };

    fill(provSel, false);
    fill(fProv, true);

    // Provider dropdowns with brand icons
    _enhanceProviderIconSelect(provSel);
    _enhanceProviderIconSelect(fProv);

    repopFeatures();
    repopCreateInstances();
    repopRestoreInstances(state.selectedSnap);
    updateBrowserFilterBar();
    updateCreateReview();

wireDiffControls();
repopDiffSelects();
}

  function _providerById(pid) {
    const id = String(pid || "").toUpperCase();
    return (state.providers || []).find((x) => String(x.id || "").toUpperCase() === id) || null;
  }

  function _fillInstanceSelect(sel, pid, prefer) {
    if (!sel) return;
    const p = _providerById(pid);
    const insts = Array.isArray(p?.instances) ? p.instances : [{ id: "default", label: T("snapshots.default"), configured: true }];
    const cur = String(prefer ?? sel.value ?? "");
    sel.innerHTML = "";

    const options = insts.length ? insts : [{ id: "default", label: T("snapshots.default"), configured: true }];
    options.forEach((it) => {
      const id = String(it?.id || "default");
      const label = String(it?.label || id || "default");
      const configured = (typeof it?.configured === "boolean") ? !!it.configured : true;

      const o = document.createElement("option");
      o.value = id;
      o.textContent = configured ? label : `${label} (not configured)`;
      o.disabled = !configured;
      sel.appendChild(o);
    });

    const has = Array.from(sel.options).some((o) => String(o.value) === cur && !o.disabled);
    if (has) {
      sel.value = cur;
    } else {
      const firstOk = Array.from(sel.options).find((o) => !o.disabled);
      sel.value = firstOk ? String(firstOk.value) : "default";
    }

    sel.disabled = sel.options.length <= 1;
    _enhanceProfileIconSelect(sel);
  }

  function repopInstances(fromSel, toSel) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    _fillInstanceSelect($(toSel, page), String($(fromSel, page)?.value || "").toUpperCase(), null);
  }
  const repopCreateInstances = () => repopInstances("#ss-prov", "#ss-prov-inst");

  function repopRestoreInstances(snap) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const s = snap || state.selectedSnap || {};
    const pid = String(s.provider || "").toUpperCase();
    const inst = String(s.instance || s.instance_id || s.profile || "default");
    const sel = $("#ss-restore-inst", page);
    _fillInstanceSelect(sel, pid, inst);

    if (sel && pid && inst && !Array.from(sel.options).some((o) => String(o.value) === inst)) {
      const o = document.createElement("option");
      o.value = inst;
      o.textContent = `${inst} (missing)`;
      o.disabled = true;
      sel.appendChild(o);
      sel.value = inst;
      _enhanceProfileIconSelect(sel);
    }
  }

  function repopFeatures() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;

    const provId = String($("#ss-prov", page)?.value || "").toUpperCase();
    const p = (state.providers || []).find((x) => String(x.id || "").toUpperCase() === provId);
    const feats = (p && p.features) ? p.features : {};
    const fSel = $("#ss-feature", page);

    const featureOptions = ["all", "watchlist", "ratings", "history", "progress", "collection"];

    if (fSel) {
      const cur = String(fSel.value || "");
      fSel.innerHTML = "";
      featureOptions.forEach((k) => {
        const o = document.createElement("option");
        o.value = k;
        o.textContent = (k === "all") ? T("snapshots.allFeatures") : k;
        if (k === "all") o.disabled = !featureOptions.slice(1).some((name) => !!feats[name]);
        else o.disabled = !feats[k];
        fSel.appendChild(o);
      });
      if (cur) fSel.value = cur;
    }

    const fFeat = $("#ss-filter-feature", page);
    if (fFeat && fFeat.options.length === 0) {
      ["", ...featureOptions.slice(1)].forEach((k) => {
        const o = document.createElement("option");
        o.value = k;
        o.textContent = k || T("snapshots.allFeatures");
        fFeat.appendChild(o);
      });
    }
    const fKind = $("#ss-filter-kind", page);
    if (fKind && fKind.options.length === 0) {
      [
        ["", T("snapshots.allTypes")],
        ["manual", T("snapshots.manual")],
        ["auto", T("snapshots.auto")],
      ].forEach(([value, label]) => {
        const o = document.createElement("option");
        o.value = value;
        o.textContent = label;
        fKind.appendChild(o);
      });
    }
    updateBrowserFilterBar();
  }

  function isAutoCapture(snap) {
    const label = String(snap?.label || "").trim().toLowerCase();
    return label.startsWith("auto-");
  }

  function updateBrowserFilterBar() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;

    const provSel = $("#ss-filter-provider", page);
    const featSel = $("#ss-filter-feature", page);
    const kindSel = $("#ss-filter-kind", page);
    const clearBtn = $("#ss-filter-clear", page);
    const provWrap = $("#ss-filter-provider-wrap", page);
    const featWrap = $("#ss-filter-feature-wrap", page);
    const kindWrap = $("#ss-filter-kind-wrap", page);

    const sync = (sel, wrap) => {
      if (!sel || !wrap) return false;
      const hasValue = !!String(sel.value || "").trim();
      wrap.classList.toggle("active", hasValue);
      return hasValue;
    };

    const hasProvider = sync(provSel, provWrap);
    const hasFeature = sync(featSel, featWrap);
    const hasKind = sync(kindSel, kindWrap);

    if (clearBtn) {
      clearBtn.disabled = !hasProvider && !hasFeature && !hasKind;
      clearBtn.classList.toggle("active", hasProvider || hasFeature || hasKind);
    }
    const active = [hasProvider, hasFeature, hasKind].filter(Boolean).length;
    const mobileFilters = $('[data-ss-m="filters"]', page);
    if (mobileFilters) {
      mobileFilters.classList.toggle("active", active > 0);
      $(".ss-m-count", mobileFilters).textContent = active ? String(active) : "";
    }
  }

  function renderList() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    updateCaptureBusyUI();

    const list = $("#ss-list", page);
    if (!list) return;

    const fp = String($("#ss-filter-provider", page)?.value || "").trim().toLowerCase();
    const ff = String($("#ss-filter-feature", page)?.value || "").trim().toLowerCase();
    const fk = String($("#ss-filter-kind", page)?.value || "").trim().toLowerCase();
    const all = state.snapshots || [];
    const idx = buildBundleIndex(all);
    const hiddenChildPaths = new Set();
    const childFeaturesByKey = {};

    Object.keys(idx.childrenByKey || {}).forEach((k) => {
      const kids = idx.childrenByKey[k] || [];
      childFeaturesByKey[k] = new Set(kids.map((x) => String(x.feature || "").toLowerCase()));
      kids.forEach((x) => { if (x && x.path) hiddenChildPaths.add(String(x.path)); });
    });

    const matches = (s) => {
      const prov = String(s.provider || "").toLowerCase();
      const feat = String(s.feature || "").toLowerCase();
      const kind = isAutoCapture(s) ? "auto" : "manual";
      if (fp && prov !== fp) return false;
      if (fk && kind !== fk) return false;
      if (ff) {
        if (feat === ff) {
          // direct feature match
        } else if (feat === "all") {
          const set = childFeaturesByKey[bundleKey(s)];
          if (!set || !set.has(ff)) return false;
        } else {
          return false;
        }
      }
      return true;
    };

    const allowChildren = !!ff;
    const top = [];
    all.forEach((s) => {
      if (!s) return;
      const isChild = hiddenChildPaths.has(String(s.path || ""));
      if (!allowChildren && isChild) return;
      if (matches(s)) top.push(s);
    });
    const topOnly = allowChildren ? top : top.filter((s) => !hiddenChildPaths.has(String(s.path || "")));
    const limit = state.showAll ? topOnly.length : (state.listLimit || 8);
    const rows = topOnly.slice(0, limit);

    const footer = $("#ss-list-footer", page);
    if (footer) {
      footer.innerHTML = "";
      if (topOnly.length > limit) {
        footer.innerHTML = `<div class="ss-small ss-muted">${TH("snapshots.list.showingOf", {shown: limit, total: topOnly.length})}</div><button id="ss-more" class="btn">${TH("snapshots.list.showAll", {count: topOnly.length})}</button>`;
      } else if (state.showAll && topOnly.length > (state.listLimit || 8)) {
        footer.innerHTML = `<div class="ss-small ss-muted">${TH("snapshots.list.showingOf", {shown: topOnly.length, total: topOnly.length})}</div><button id="ss-less" class="btn">${TH("snapshots.list.showLess")}</button>`;
      } else {
        footer.innerHTML = topOnly.length ? `<div class="ss-small ss-muted">${TH("snapshots.list.showing", {count: topOnly.length})}</div>` : "";
      }
      $("#ss-more", footer)?.addEventListener("click", () => { state.showAll = true; renderList(); });
      $("#ss-less", footer)?.addEventListener("click", () => { state.showAll = false; renderList(); });
    }

    if (rows.length === 0) {
      list.innerHTML = `<div class="ss-empty ss-empty-captures" role="status"><span class="material-symbols-rounded ss-empty-icon" aria-hidden="true">inventory_2</span><div class="ss-empty-text">${TH("snapshots.noneFound")}</div></div>`;
      updateSelectionToolsAvailability();
      return;
    }

    list.innerHTML = `
      <div class="ss-table-wrap cw-page-table">
        <table class="ss-table">
          <thead>
            <tr>
              <th class="ss-col-check"></th>
              <th class="ss-col-provider">${TH("snapshots.provider")}</th>
              <th class="ss-col-feature">${TH("snapshots.feature")}</th>
              <th class="ss-col-type">${TH("snapshots.type")}</th>
              <th class="ss-col-label">${TH("snapshots.label")}</th>
              <th class="ss-col-created">${TH("snapshots.created")}</th>
              <th class="ss-col-profile">${TH("snapshots.instance")}</th>
              <th class="ss-col-menu"></th>
            </tr>
          </thead>
          <tbody></tbody>
        </table>
      </div>`;
    const body = $("tbody", list);
    const pathToSnap = new Map();
    (all || []).forEach((s) => { if (s && s.path) pathToSnap.set(String(s.path), s); });

    const clearRestorePick = () => {
      state.selectedPath = "";
      state.selectedSnap = null;
      renderList();
      renderSelected();
      updateRestoreAvailability();
    };

    const syncRestorePick = (path, on) => {
      if (on) {
        if (state.selectedPath !== path) selectSnapshot(path);
        return;
      }
      if (state.selectedPath !== path) return;
      const rest = (Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : []).filter((p) => p !== path);
      if (rest.length) selectSnapshot(rest[rest.length - 1]);
      else clearRestorePick();
    };

    const renderRow = (s, opts = {}) => {
      const child = !!opts.child;
      const childCount = Number(opts.childCount || 0);
      const path = String(s.path || "");
      const picks = Array.isArray(state.diffPick) ? state.diffPick.filter(Boolean) : [];
      const checked = path && picks.includes(path);
      const feat = String(s.feature || "-").toLowerCase();
      const featureLabel = feat === "all" ? T("snapshots.allFeatures") : feat;
      const isBundle = feat === "all";
      const exp = !!(state.expandedBundles && state.expandedBundles[path]);
      const ixPick = path ? picks.indexOf(path) : -1;
      const abTag = ixPick === 0 ? "A" : (ixPick === 1 ? "B" : "");
      const extra = isBundle && childCount ? `<button class="ss-mini" data-act="toggle">${TH(exp ? "snapshots.hideN" : "snapshots.showN", {n: childCount})}</button>` : "";
      const label = s.label ? _uiCaptureLabel(s.label) : "-";
      const instance = String(snapInstance(s) || "");
      const mobileMeta = [snapTypeLabel(s), s.label ? String(label).slice(0, 60) : "", instance && instance.toLowerCase() !== "default" ? instance : ""].filter(Boolean).join(" · ");

      const item = document.createElement("tr");
      item.className = `${child ? "child " : ""}${state.selectedPath === path ? "active " : ""}${checked ? "checked" : ""}`;
      item.dataset.path = path;
      item.innerHTML = `
        <td class="ss-col-check"><label class="ss-pickcell">${abTag ? `<span class="ss-ab ${abTag === "A" ? "a" : "b"}" data-act="diffremove" title="${TH("snapshots.unselect")}">${abTag}</span>` : ""}<input class="ss-chk" type="checkbox" name="ss-diffpick" title="${TH("snapshots.select")}" aria-label="${TH("snapshots.select")}" data-act="diffpick" ${checked ? "checked" : ""} /></label></td>
        <td data-label="${TH("snapshots.col.provider")}" class="ss-col-provider">${providerCell(s.provider)}</td>
        <td data-label="${TH("snapshots.col.feature")}" class="ss-col-feature" title="${escapeHtml(featureLabel)}"><span class="ss-feature-cell"><span class="ss-feature-label">${escapeHtml(featureLabel)}</span>${extra}</span></td>
        <td data-label="${TH("snapshots.col.type")}" class="ss-col-type">${escapeHtml(snapTypeLabel(s))}</td>
        <td data-label="${TH("snapshots.col.label")}" class="ss-col-label ${s.label ? "" : "ss-row-muted"}">${escapeHtml(String(label).slice(0, 60))}</td>
        <td data-label="${TH("snapshots.col.created")}" class="ss-col-created">${escapeHtml(snapCreatedText(s))}</td>
        <td data-label="${TH("snapshots.col.profile")}" class="ss-col-profile">${escapeHtml(snapInstance(s))}</td>
        <td class="ss-col-m"><span>${escapeHtml(mobileMeta)}</span><span>${escapeHtml(snapCreatedText(s))}</span></td>
        <td class="ss-col-menu"><span class="material-symbols-rounded">chevron_right</span></td>
      `;

      const pick = item.querySelector('input[data-act="diffpick"]');
      pick?.addEventListener("click", (ev) => { ev.stopPropagation(); });
      pick?.addEventListener("change", (ev) => {
        const on = !!ev.currentTarget.checked;
        toggleDiffPick(path, on);
        syncRestorePick(path, on);
      });
      item.querySelector('[data-act="diffremove"]')?.addEventListener("click", (ev) => {
        ev.preventDefault();
        ev.stopPropagation();
        toggleDiffPick(path, false);
        syncRestorePick(path, false);
      });
      item.querySelector('[data-act="toggle"]')?.addEventListener("click", (ev) => {
        ev.preventDefault();
        ev.stopPropagation();
        state.expandedBundles = state.expandedBundles || {};
        state.expandedBundles[path] = !state.expandedBundles[path];
        renderList();
        try { repopDiffSelects(); } catch {}
      });
      item.addEventListener("click", () => {
        if (state.captureBusy) return;
        if (mobileView()) {
          void openCaptureOnMobile(path, item);
          return;
        }
        if (path && state.selectedPath === path) {
          state.selectedPath = "";
          state.selectedSnap = null;
          renderList();
          renderSelected();
          updateRestoreAvailability();
          return;
        }
        selectSnapshot(path);
      });
      body?.appendChild(item);
    };

    rows.forEach((s) => {
      const feat = String(s.feature || "").toLowerCase();
      if (feat === "all") {
        const kids = idx.childrenByKey[bundleKey(s)] || [];
        renderRow(s, { childCount: kids.length });
        if (state.expandedBundles && state.expandedBundles[String(s.path || "")]) {
          kids.forEach((c) => renderRow(pathToSnap.get(String(c.path || "")) || c, { child: true }));
        }
      } else {
        renderRow(s);
      }
    });

    updateSelectionToolsAvailability();
  }

function renderSelected() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;

    const host = $("#ss-selected", page);
    if (!host) return;

    const s = state.selectedSnap;
    if (!s) {
      host.classList.add("ss-selected-empty");
      host.classList.remove("ss-muted");
      host.innerHTML = `<div class="ss-selected-title">${TH("snapshots.noneSelected")}</div><div class="ss-small ss-muted">${TH("snapshots.noneSelectedHint")}</div>`;
      return;
    }

    const stats = s.stats || {};
    const by = stats.by_type || {};
    const featStats = stats.features || null;
    const inst = String(s.instance || s.instance_id || s.profile || "default");
    const showInst = inst && String(inst).toLowerCase() !== "default";
    const created = s.created_at ? (window.CW?.I18n || window.__cwI18n)?.date?.(new Date(String(s.created_at))) : "-";
    const selectedStats = (featStats ? Object.entries(featStats) : Object.entries(by))
      .slice(0, 4)
      .map(([k, v]) => `<div class="ss-selected-stat"><strong>${Number(v || 0)}</strong><span>${escapeHtml(String(k || ""))}</span></div>`)
      .join("");

    host.classList.remove("ss-selected-empty","ss-muted");
    const skippedStatuses = Number(stats.title_statuses_skipped || 0);
    const skippedStatusTitles = (Array.isArray(stats.title_statuses_skipped_titles) ? stats.title_statuses_skipped_titles : [])
      .map((row) => `${row?.title || ""}${row?.year ? ` (${row.year})` : ""}: ${row?.reason || ""}`).join("\n");
    host.innerHTML = `
      <div class="ss-selected-summary">
        <div class="ss-item-meta">
          <span class="ss-badge ok" data-provider="${escapeHtml(String(s.provider || "").toLowerCase())}">${String(s.provider || "").toUpperCase()}</span>
          ${showInst ? `<span class="ss-badge">${escapeHtml(inst)}</span>` : ``}
          <span class="ss-badge">${String(s.feature || "").toLowerCase()}</span>
          ${s.label ? `<span class="ss-badge warn">${escapeHtml(_uiCaptureLabel(s.label)).slice(0, 40)}</span>` : ``}
        </div>
        <div class="ss-selected-count"><strong>${Number(stats.count || 0)}</strong><span>${TH("snapshots.itemsWord", {count: Number(stats.count || 0)})}</span></div>
      </div>
      <div class="ss-selected-meta">
        <div class="ss-selected-kv"><b>${TH("snapshots.captured")}</b> ${escapeHtml(created)}</div>
        ${stats.title_statuses != null ? `<div class="ss-selected-kv"><b>${TH("snapshots.titleStatuses")}</b> ${TH("snapshots.capturedCount", {count: Number(stats.title_statuses)})}${skippedStatuses ? ` · <span title="${escapeHtml(skippedStatusTitles)}">${TH("snapshots.skippedCount", {count: skippedStatuses})}</span>` : ``}</div>` : ``}
      </div>
      ${selectedStats ? `<div class="ss-selected-stats">${selectedStats}</div>` : ``}
    `;
  }

  function setRefreshSpinning(on) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const icon = $("#ss-refresh-icon", page);
    if (!icon) return;
    if (on) { icon.classList.add("ss-spin"); return; }
    if (Date.now() < (state._spinUntil || 0)) return;
    icon.classList.remove("ss-spin");
  }

  function fmtSyncTime(value) {
    if (!value) return T("snapshots.notYet");
    const diff = Math.max(0, Date.now() - Number(value));
    const mins = Math.floor(diff / 60000);
    if (mins < 1) return T("playlists.ago.justNow");
    if (mins < 60) return T("playlists.ago.minutes", {count: mins});
    const hours = Math.floor(mins / 60);
    if (hours < 24) return T("playlists.ago.hours", {count: hours});
    const days = Math.floor(hours / 24);
    return T("playlists.ago.days", {count: days});
  }

  function updateSyncStatus() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const wrap = $("#ss-hero-summary", page);
    const time = $("#ss-sync-time", page);
    const btn = $("#ss-refresh", page);
    if (!wrap || !time) return;
    const status = state.refreshBusy ? "refreshing" : state.lastRefreshFailed ? "failed" : "ready";
    wrap.dataset.state = status;
    time.textContent = fmtSyncTime(state.lastSyncAt);
    time.title = state.lastSyncAt ? (window.CW?.I18n || window.__cwI18n)?.date?.(new Date(Number(state.lastSyncAt))) : "";
    wrap.title = status === "failed" ? T("snapshots.latestFailed") : "";
    if (btn) btn.disabled = state.refreshBusy;
  }

  function startSyncClock() {
    if (state.syncClock) return;
    state.syncClock = setInterval(updateSyncStatus, 30000);
  }

  async function refresh(force = false, announce = true) {
    if (authSetupPending()) return;
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    if (state.refreshBusy) return;

    const now = Date.now();
    if (!force && now - state.lastRefresh < 2500) return;
    state.lastRefresh = now;
    const bust = `_=${now}`;
    const manifestUrl = `/api/snapshots/manifest?${bust}`;
    const listUrl = `/api/snapshots/list?${bust}`;

    const wasBusy = !!state.busy;
    state.refreshBusy = true;
    updateSyncStatus();
    if (!wasBusy) setBusy(true);
    setRefreshSpinning(true);
    try {
      const [m, l] = await Promise.all([
        API()(manifestUrl),
        API()(listUrl),
      ]);

      state.providers = (m && m.providers) ? m.providers : [];
      {
        const visibleProviders = configuredProviderIds();
        const rows = (l && l.snapshots) ? l.snapshots : [];
        state.snapshots = Array.isArray(rows)
          ? rows.filter((snap) => visibleProviders.has(String(snap?.provider || "").trim().toLowerCase()))
          : [];
      }

      updateTopStats();
      repopProviders();
      renderList();
      try { repopDiffSelects(); } catch {}
      state.lastRefreshFailed = false;
      state.lastSyncAt = Date.now();
      updateSyncStatus();

      // keep selection
      if (state.selectedPath) {
        const still = state.snapshots.find((x) => x.path === state.selectedPath);
        if (!still) {
          state.selectedPath = "";
          state.selectedSnap = null;
          renderSelected();
        } else {
          try { repopRestoreInstances(state.selectedSnap); } catch {}
        }
      }
    } catch (e) {
      state.lastRefreshFailed = true;
      updateSyncStatus();
      console.warn("[snapshots] refresh failed", e);
      console.warn("[snapshots]", `Refresh failed: ${e.message || e}`);
      toast(T("snapshots.toast.refreshFailed", {error: e.message || e}), false);
    } finally {
      state.refreshBusy = false;
      updateSyncStatus();
      setRefreshSpinning(false);
      if (!wasBusy) setBusy(false);
    }
  }

  async function selectSnapshot(path) {
    if (!path) return;
    setBusy(true);
    try {
      const r = await API()(`/api/snapshots/read?path=${encodeURIComponent(path)}`);
      state.selectedPath = path;
      state.selectedSnap = r && r.snapshot ? r.snapshot : null;
      resetRestoreConfirm();
      repopRestoreInstances(state.selectedSnap);
      renderList();
      try { repopDiffSelects(); } catch {}
      renderSelected();
      updateRestoreAvailability();
      $("#ss-restore-out") && ($("#ss-restore-out").textContent = "");
      toast(T("snapshots.loaded"), true);
    } catch (e) {
      console.warn("[snapshots] read failed", e);
      toast(T("snapshots.toast.readFailed", {error: e.message || e}), false);
    } finally {
      setProgress("#ss-restore-progress", false, "", "danger");
      setRefreshSpinning(false);
      setBusy(false);
    }
  }

  async function onCreate() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;

    const provider = String($("#ss-prov", page)?.value || "").toUpperCase();
    const instance = String($("#ss-prov-inst", page)?.value || "default");
    const feature = String($("#ss-feature", page)?.value || "").toLowerCase();
    const label = String($("#ss-label", page)?.value || "").trim().slice(0, 12);

    if (!provider) return toast(T("snapshots.pickProvider"), false);
    if (!feature) return toast(T("snapshots.pickFeature"), false);
    closeMobileSheet();
    const progressId = newCaptureProgressId();
    state.captureProgressId = progressId;
    state.captureBusy = true;
    updateCaptureBusyUI();

    showCaptureProgressModal({ provider, instance, feature });
    setBusy(true);
    try {
      const r = await POST_JSON("/api/snapshots/create", { provider, instance, feature, label, progress_id: progressId, background: true }, 30000);
      const snap = r && r.snapshot ? r.snapshot : null;
      const progress = snap ? {
        ok: true,
        done: true,
        stage: "done",
        message: T("snapshots.capture.completeDot"),
        percent: 100,
        provider,
        instance,
        feature: snap.feature || feature,
        current_feature: snap.feature || feature,
        items_done: Number(snap?.stats?.count || 0),
        total_items: Number(snap?.stats?.count || 0),
        result_path: snap.path || "",
      } : await waitForCaptureProgress(progressId);
      if (!progress) throw new Error(T("snapshots.capture.interrupted"));
      if (progress.ok === false) throw new Error(progress.error || progress.message || T("snapshots.capture.failed"));
      updateCaptureProgressModal(progress);
      $("#ss-label", page).value = "";
      await refresh(true, false);

      const resultPath = String(progress.result_path || snap?.path || "");
      if (resultPath) {
        await selectSnapshot(resultPath);
      }
      setTimeout(() => refresh(true, false), 450);
      setTimeout(() => refresh(true, false), 1600);
      const skippedNow = resultPath ? Number(state.selectedSnap?.stats?.title_statuses_skipped || 0) : 0;
      toast(skippedNow ? T("snapshots.capture.createdSkipped", {count: skippedNow}) : T("snapshots.capture.created"), true);
    } catch (e) {
      console.warn("[snapshots] create failed", e);
      const msg = String(e && e.message ? e.message : e);
      updateCaptureProgressModal({
        ok: false,
        done: true,
        stage: "error",
        message: msg.toLowerCase().includes("timeout") ? T("snapshots.capture.slow") : msg,
        percent: 100,
        provider,
        instance,
        feature,
        current_feature: feature,
      });
      if (msg.toLowerCase().includes("timeout")) {
        toast(T("snapshots.capture.slowCreate"), true);
        setTimeout(() => refresh(true, false), 1200);
        setTimeout(() => refresh(true, false), 5000);
      } else {
        toast(T("snapshots.toast.createFailed", {error: msg}), false);
      }
    } finally {
      state.captureBusy = false;
      updateCaptureBusyUI();
      stopCaptureProgressPoll();
      setBusy(false);
    }
  }

  function readScheduleDraft() {
    const page = document.getElementById("page-snapshots");
    if (!page) return null;
    const provider = String($("#ss-prov", page)?.value || "").toUpperCase();
    const instance = String($("#ss-prov-inst", page)?.value || "default");
    const feature = String($("#ss-feature", page)?.value || "").toLowerCase();
    const label = String($("#ss-label", page)?.value || "").trim().slice(0, 12) || "auto-{provider}-{feature}-{date}";
    if (!provider) {
      toast(T("snapshots.pickProvider"), false);
      return null;
    }
    if (!feature) {
      toast(T("snapshots.pickFeatureFirst"), false);
      return null;
    }
    return { provider, instance, feature, label_template: label };
  }

  function scheduleQueueKey(item) {
    return [
      String(item?.provider || "").trim().toUpperCase(),
      String(item?.instance || "default").trim() || "default",
      String(item?.feature || "").trim().toLowerCase(),
      String(item?.label_template || "").trim(),
    ].join("|");
  }

  function renderScheduleQueue() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const host = $("#ss-schedule-queue", page);
    const wrap = $("#ss-schedule-queue-wrap", page);
    const sendBtn = $("#ss-send-schedule-queue", page);
    const clearBtn = $("#ss-clear-schedule-queue", page);
    if (!host) return;
    const items = Array.isArray(state.scheduleQueue) ? state.scheduleQueue : [];
    if (wrap) wrap.classList.toggle("hidden", !schedulerAvailable() || !items.length);
    if (sendBtn) sendBtn.disabled = !items.length;
    if (clearBtn) clearBtn.disabled = !items.length;
    if (!items.length) {
      host.innerHTML = "";
      return;
    }
    host.innerHTML = items.map((item, index) => {
      const provider = String(item.provider || "").toUpperCase();
      const instance = String(item.instance || "default");
      const feature = String(item.feature || "").toLowerCase();
      const label = String(item.label_template || "");
      const showInst = instance && instance.toLowerCase() !== "default";
      const main = [provider, ...(showInst ? [instance] : []), feature === "all" ? "all features" : feature].filter(Boolean).join(" / ");
      return `<div class="ss-queue-item">
        <div class="ss-queue-copy">
          <div class="ss-queue-main">${escapeHtml(main)}</div>
          <div class="ss-queue-sub">${escapeHtml(label)}</div>
        </div>
        <button class="btn" type="button" data-queue-remove="${index}">${TH("snapshots.remove")}</button>
      </div>`;
    }).join("");
    $$("[data-queue-remove]", host).forEach((btn) => {
      btn.addEventListener("click", () => {
        const ix = parseInt(String(btn.getAttribute("data-queue-remove") || "-1"), 10);
        if (!Number.isFinite(ix) || ix < 0) return;
        state.scheduleQueue.splice(ix, 1);
        renderScheduleQueue();
        setScheduleQueueFeedback(T("snapshots.queue.removed"), true);
      });
    });
  }

  function setScheduleQueueFeedback(message, ok = true, ms = 1800) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;

    const feedback = $("#ss-queue-feedback", page);
    if (feedback) {
      feedback.textContent = String(message || "");
      feedback.style.display = message ? "block" : "none";
      feedback.style.color = ok ? "rgba(224,255,236,.94)" : "rgba(255,232,232,.94)";
      feedback.style.borderColor = ok ? "rgba(98,238,181,.22)" : "rgba(255,122,122,.22)";
      feedback.style.background = ok ? "rgba(25,195,125,.08)" : "rgba(255,77,79,.08)";
    }

    const btn = $("#ss-add-schedule", page);
    if (!btn || !message) return;
    const label = btn.querySelector(".ss-btn-label");
    btn.dataset.defaultText ||= label?.textContent || T("snapshots.queueForScheduler");
    if (btn.__ssQueueFlashTimer) clearTimeout(btn.__ssQueueFlashTimer);
    if (label) label.textContent = message;
    else btn.textContent = message;
    btn.style.borderColor = ok ? "rgba(98,238,181,.30)" : "rgba(255,122,122,.26)";
    btn.style.boxShadow = ok ? "0 0 12px rgba(25,195,125,.18)" : "0 0 12px rgba(255,77,79,.18)";
    btn.__ssQueueFlashTimer = setTimeout(() => {
      if (label) label.textContent = btn.dataset.defaultText || T("snapshots.queueForScheduler");
      else btn.textContent = btn.dataset.defaultText || T("snapshots.queueForScheduler");
      btn.style.borderColor = "";
      btn.style.boxShadow = "";
    }, ms);
  }

  function setToolsOutput(message, ok = true, ms = 3200) {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const out = $("#ss-tools-out", page);
    if (!out) return;
    const text = String(message || "").trim();
    out.textContent = text;
    out.classList.toggle("hidden", !text);
    out.style.color = ok ? "rgba(224,255,236,.94)" : "rgba(255,232,232,.94)";
    out.style.borderColor = ok ? "rgba(98,238,181,.22)" : "rgba(255,122,122,.22)";
    out.style.background = ok ? "rgba(25,195,125,.08)" : "rgba(255,77,79,.08)";
    out.style.padding = text ? "9px 10px" : "";
    out.style.borderRadius = text ? "7px" : "";
    out.style.borderStyle = text ? "solid" : "";
    out.style.borderWidth = text ? "1px" : "";
    if (out.__ssToolsTimer) clearTimeout(out.__ssToolsTimer);
    if (text && ms > 0) {
      out.__ssToolsTimer = setTimeout(() => {
        out.textContent = "";
        out.classList.add("hidden");
      }, ms);
    }
  }

  function onQueueScheduleDraft() {
    const payload = readScheduleDraft();
    if (!payload) {
      setScheduleQueueFeedback(T("snapshots.queue.checkFirst"), false);
      return;
    }
    const key = scheduleQueueKey(payload);
    if (state.scheduleQueue.some((item) => scheduleQueueKey(item) === key)) {
      setScheduleQueueFeedback(T("snapshots.queue.already"), false);
      toast(T("snapshots.queue.alreadyHint"), false);
      return;
    }
    state.scheduleQueue.push(payload);
    renderScheduleQueue();
    setScheduleQueueFeedback(T("snapshots.queue.added"), true);
    toast(T("snapshots.queue.queued", {count: state.scheduleQueue.length}), true);
  }

  async function onSendScheduleQueue() {
    const items = Array.isArray(state.scheduleQueue) ? state.scheduleQueue.slice() : [];
    if (!items.length) return toast(T("snapshots.queue.needOne"), false);

    try { window.showTab?.("settings"); } catch {}
    setTimeout(async () => {
      try {
        window.cwSettingsSelect?.("scheduling");
        try { await window.loadScheduling?.(); } catch {}
        const sec = document.getElementById("sec-scheduling");
        if (sec && !sec.classList.contains("open")) window.toggleSection?.("sec-scheduling");
        window.cwSchedSettingsSelect?.("advanced");
        let applied = false;
        for (let attempt = 0; attempt < 6 && !applied; attempt += 1) {
          applied = !!window.prefillCaptureSchedules?.(items.slice());
          if (!applied) await new Promise((resolve) => setTimeout(resolve, 80));
        }
        if (!applied) throw new Error(T("snapshots.queue.addFailed"));
        state.scheduleQueue = [];
        renderScheduleQueue();
        sec?.scrollIntoView({ behavior: "smooth", block: "start" });
        toast(T("snapshots.queue.sent", {count: items.length}), true);
      } catch (e) {
        console.warn("[snapshots] queued scheduler prefill failed", e);
        const msg = String(e && e.message ? e.message : e) || T("snapshots.queue.addFailedShort");
        toast(T("snapshots.toast.queueFailed", {error: msg}), false);
      }
    }, 80);
  }

  async function onAddToScheduler() {
    onQueueScheduleDraft();
  }

  async function onDeleteSelected() {
    const paths = selectedCapturePaths();
    if (!paths.length) return toast(T("snapshots.selectFirstCapture"), false);
    const msg = paths.length === 1
      ? T("snapshots.confirmDeleteOne")
      : T("snapshots.confirmDeleteMany", {count: paths.length});
    if (!(await (window.CW?.MobileUI?.ask || window.confirm)(msg))) return;

    setBusy(true);
    setRefreshSpinning(true);
    try {
      for (const path of paths) {
        const r = await API()("/api/snapshots/delete", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ path, delete_children: true }),
        });
        const res = r && r.result ? r.result : null;
        const ok = res ? !!res.ok : !!(r && r.ok);
        if (!ok) {
          const err = (res && res.errors && res.errors.length) ? res.errors.join(" | ") : (r && r.error) ? r.error : T("snapshots.deleteFailed");
          console.warn("[snapshots]", err);
          toast(err, false);
          return;
        }
      }

      state.selectedPath = "";
      state.selectedSnap = null;
      state.diffPick = [];
      state.diffResult = null;
      renderSelected();
      updateRestoreAvailability();

      await refresh(true, false);
      toast(paths.length === 1 ? T("snapshots.deleted") : T("snapshots.deletedMany"), true);
    } catch (e) {
      console.warn("[snapshots]", "Delete failed: " + (e.message || e));
      toast(T("snapshots.toast.deleteFailed", {error: e.message || e}), false);
    } finally {
      setRefreshSpinning(false);
      setBusy(false);
    }
  }

  async function onExportSelected() {
    const paths = selectedCapturePaths();
    if (!paths.length) return toast(T("snapshots.selectAtLeastOneFirst"), false);
    setBusy(true);
    try {
      const captures = [];
      for (const path of paths) {
        const r = await API()(`/api/snapshots/read?path=${encodeURIComponent(path)}`);
        captures.push({ path, snapshot: r && r.snapshot ? r.snapshot : null });
      }
      const payload = {
        kind: "capture_export",
        exported_at: new Date().toISOString(),
        count: captures.length,
        captures,
      };
      const blob = new Blob([JSON.stringify(payload, null, 2)], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = captures.length === 1 ? "crosswatch-capture.json" : "crosswatch-captures.json";
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      toast(T("snapshots.exportReady"), true);
    } catch (e) {
      console.warn("[snapshots] export failed", e);
      toast(T("snapshots.toast.exportFailed", {error: e.message || e}), false);
    } finally {
      setBusy(false);
    }
  }

  async function onCleanupOldCaptures() {
    if (!(await (window.CW?.MobileUI?.ask || window.confirm)(T("snapshots.cleanupConfirm")))) return;
    setProgress("#ss-tools-progress", true, T("snapshots.cleaning"), "danger");
    setBusy(true);
    try {
      const r = await POST_JSON("/api/snapshots/clear", {});
      const res = r && r.result ? r.result : {};
      const summary = res.summary || {};
      const removedFiles = Number(summary.removed_files ?? res.deleted_count ?? 0);
      const freed = Number(summary.freed_bytes || 0);
      setToolsOutput(freed ? T("snapshots.cleanupDoneFreed", {count: removedFiles, size: humanBytes(freed)}) : T("snapshots.cleanupDone", {count: removedFiles}), true);
      state.selectedPath = "";
      state.selectedSnap = null;
      state.diffPick = [];
      state.diffResult = null;
      renderSelected();
      await refresh(true, false);
      toast(T("snapshots.cleanupComplete"), true);
    } catch (e) {
      console.warn("[snapshots] cleanup failed", e);
      toast(T("snapshots.toast.cleanupFailed", {error: e.message || e}), false);
    } finally {
      setProgress("#ss-tools-progress", false, "", "danger");
      setBusy(false);
    }
  }

  async function onViewDetails() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;
    const out = $("#ss-detail-out", page);
    if (!out) return;
    if (!out.classList.contains("hidden")) {
      out.classList.add("hidden");
      out.textContent = "";
      return;
    }
    const paths = selectedCapturePaths();
    const path = state.selectedPath || paths[0] || "";
    if (!path) return toast(T("snapshots.selectOrLoadFirst"), false);
    setBusy(true);
    try {
      const snap = state.selectedPath === path && state.selectedSnap
        ? state.selectedSnap
        : (await API()(`/api/snapshots/read?path=${encodeURIComponent(path)}`))?.snapshot;
      out.classList.remove("hidden");
      out.textContent = JSON.stringify({ path, snapshot: snap }, null, 2);
    } catch (e) {
      console.warn("[snapshots] details failed", e);
      toast(T("snapshots.toast.detailsFailed", {error: e.message || e}), false);
    } finally {
      setBusy(false);
    }
  }

  async function onRestore() {
    const page = document.getElementById("page-snapshots");
    if (!page) return;

    if (!state.selectedPath) return toast(T("snapshots.selectFirst"), false);
    const mode = String($("#ss-restore-mode", page)?.value || "merge").toLowerCase();
    const instance = String($("#ss-restore-inst", page)?.value || "default");

    if (Date.now() > Number(state.restoreConfirmUntil || 0)) {
      armRestoreConfirm();
      return;
    }
    resetRestoreConfirm();

    const provider = String(state.selectedSnap?.provider || "").toUpperCase();
    const feature = String(state.selectedSnap?.feature || "").toLowerCase();
    const progressId = newCaptureProgressId();
    state.captureProgressId = progressId;
    state.captureBusy = true;
    updateCaptureBusyUI();
    showCaptureProgressModal({ operation: "restore", provider, instance, feature });
    setBusy(true);
    try {
      const r = await POST_JSON("/api/snapshots/restore", { path: state.selectedPath, mode, instance, progress_id: progressId, background: true }, 30000);
      const direct = r && r.result ? r.result : null;
      const progress = direct ? {
        ok: !!direct.ok,
        done: true,
        operation: "restore",
        stage: direct.ok ? "done" : "error",
        message: direct.message || T("snapshots.restore.completeDot"),
        percent: 100,
        provider: direct.provider || provider,
        instance: direct.instance || instance,
        feature: direct.feature || feature,
        current_feature: direct.feature || feature,
        added: Number(direct.added || 0),
        removed: Number(direct.removed || 0),
        restore_result: direct,
      } : await waitForCaptureProgress(progressId);

      if (!progress) throw new Error(T("snapshots.restore.interrupted"));
      if (progress.ok === false) throw new Error(progress.error || progress.message || T("snapshots.restore.failed"));
      updateCaptureProgressModal(progress);
      const res = progress.restore_result || progress.result || {};
      const out = $("#ss-restore-out", page);
      if (out) {
        if (res.ok) out.textContent = res.message || T("snapshots.restoreDone", {added: res.added || 0, removed: res.removed || 0});
        else out.textContent = T("snapshots.restoreErrors", {errors: (res.errors || []).join("; ") || T("snapshots.unknownError")});
      }

      toast(res.ok ? T("snapshots.restore.complete") : T("snapshots.restore.withErrors"), !!res.ok);
      await refresh(true, false);
    } catch (e) {
      console.warn("[snapshots] restore failed", e);
      toast(T("snapshots.toast.restoreFailed", {error: e.message || e}), false);
      const out = $("#ss-restore-out", page);
      if (out) out.textContent = T("snapshots.toast.restoreFailed", {error: e.message || e});
      updateCaptureProgressModal({
        ok: false,
        done: true,
        operation: "restore",
        stage: "error",
        message: String(e?.message || e || T("snapshots.restore.failed")),
        percent: 100,
        provider,
        instance,
        feature,
        current_feature: feature,
      });
    } finally {
      state.captureBusy = false;
      updateCaptureBusyUI();
      stopCaptureProgressPoll();
      setBusy(false);
    }
  }
  async function init() {
    if (authSetupPending()) return retryInitAfterAuth();
    render();
    updateSyncStatus();
    startSyncClock();
    await refresh(true, false);
    await takePick();
  }

  async function takePick() {
    if (!document.getElementById("page-snapshots")?.children.length) return;
    let path = "";
    try {
      path = window.sessionStorage.getItem("cw.search.capture") || "";
      window.sessionStorage.removeItem("cw.search.capture");
    } catch {}
    if (path) await selectSnapshot(path);
  }

  function retryInitAfterAuth() {
    if (authRetryWired) return;
    authRetryWired = true;
    const retry = () => {
      if (authSetupPending()) return;
      authRetryWired = false;
      window.removeEventListener("cw-auth-setup-pending", onAuth);
      init();
    };
    const onAuth = (e) => { if (e?.detail?.pending === false) retry(); };
    window.addEventListener("cw-auth-setup-pending", onAuth);
    Promise.resolve(window.__cwAuthBootstrapPromise).catch(() => null).finally(retry);
  }

  function refreshOrInit(force = false) {
    const page = document.getElementById("page-snapshots");
    return page && !page.children.length ? init() : refresh(!!force);
  }

  // public hook for core.js
  window.Snapshots = {
    refresh: refreshOrInit,
    init,
    pick: takePick,
  };

  if (document.getElementById("page-snapshots")) {
    init();
  } else {
    document.addEventListener("tab-changed", (e) => {
      if (authSetupPending()) return;
      if (e?.detail?.id === "snapshots") {
        try { init(); } catch {}
      }
    });
  }

})();
