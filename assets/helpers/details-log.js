/* assets/helpers/details-log.js */
/* Details log UI and logic for live sync logs and watcher logs. */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

// Details Log (live stream)
(function(){
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
if (typeof window.esDet === "undefined") window.esDet = null;
if (typeof window.esDetSummary === "undefined") window.esDetSummary = null;
if (typeof window._detStaleIV === "undefined") window._detStaleIV = null;
if (typeof window._detRetryTO === "undefined") window._detRetryTO = null;
if (typeof window._detVisibilityHandler === "undefined") window._detVisibilityHandler = null;
if (typeof window.detStickBottom === "undefined") window.detStickBottom = true;
if (typeof window.esWatch === "undefined") window.esWatch = null;
if (typeof window._watchRetryTO === "undefined") window._watchRetryTO = null;
if (typeof window._watchStaleIV === "undefined") window._watchStaleIV = null;
if (typeof window._watchVisibilityHandler === "undefined") window._watchVisibilityHandler = null;
if (typeof window._watchFlushRAF === "undefined") window._watchFlushRAF = null;
if (typeof window.watchStickBottom === "undefined") window.watchStickBottom = true;
if (typeof window.watchBuf === "undefined") window.watchBuf = [];
if (typeof window.esDebug === "undefined") window.esDebug = null;
if (typeof window._debugRetryTO === "undefined") window._debugRetryTO = null;
if (typeof window._debugStaleIV === "undefined") window._debugStaleIV = null;
if (typeof window._debugVisibilityHandler === "undefined") window._debugVisibilityHandler = null;
if (typeof window.debugStickBottom === "undefined") window.debugStickBottom = true;
if (typeof window.debugBuf === "undefined") window.debugBuf = [];
if (typeof window._debugFlushRAF === "undefined") window._debugFlushRAF = null;
if (typeof window._detailsTabsWired === "undefined") window._detailsTabsWired = false;
if (typeof window._detailsDebugReady === "undefined") window._detailsDebugReady = false;
if (typeof window._detailsTab === "undefined") window._detailsTab = "sync";
if (typeof window.DETAILS_MAX_LINES === "undefined") window.DETAILS_MAX_LINES = 300;
if (typeof window.DETAILS_STREAM_TAIL === "undefined") window.DETAILS_STREAM_TAIL = 120;
if (typeof window.DETAILS_STREAM_BACKLOG === "undefined") window.DETAILS_STREAM_BACKLOG = 160;
if (typeof window.DETAILS_QUEUE_MAX === "undefined") window.DETAILS_QUEUE_MAX = 300;
if (typeof window.DETAILS_BATCH_ROWS === "undefined") window.DETAILS_BATCH_ROWS = 24;
if (typeof window.DETAILS_FRAME_BUDGET_MS === "undefined") window.DETAILS_FRAME_BUDGET_MS = 3;
if (typeof window._detOpenSeq === "undefined") window._detOpenSeq = 0;
if (typeof window.syncBuf === "undefined") window.syncBuf = [];
if (typeof window._syncFlushRAF === "undefined") window._syncFlushRAF = null;
if (typeof window._detSeenLines === "undefined") window._detSeenLines = [];
if (typeof window._detReplayActive === "undefined") window._detReplayActive = false;
if (typeof window._detReplayCursor === "undefined") window._detReplayCursor = 0;
if (typeof window._detDidConnectOnce === "undefined") window._detDidConnectOnce = false;
if (typeof window._detLastSeq === "undefined") window._detLastSeq = 0;
if (typeof window._debugLastSeq === "undefined") window._debugLastSeq = 0;
if (typeof window._detClearSeq === "undefined") window._detClearSeq = 0;
if (typeof window._debugClearSeq === "undefined") window._debugClearSeq = 0;
if (typeof window._watchSkipBacklog === "undefined") window._watchSkipBacklog = false;
if (typeof window._detailsDropped === "undefined") window._detailsDropped = { sync: 0, watcher: 0, debug: 0 };
if (typeof window._detailsStatusRAF === "undefined") window._detailsStatusRAF = null;
if (typeof window._detailsOpenRAF === "undefined") window._detailsOpenRAF = null;
if (typeof window._detailsOpenTO === "undefined") window._detailsOpenTO = null;
if (typeof window._detailsProgrammaticScrollUntil === "undefined") window._detailsProgrammaticScrollUntil = 0;
if (typeof window._detailsProgrammaticScrollTO === "undefined") window._detailsProgrammaticScrollTO = null;

function _activeDetailsLogEl() {
  if (window._detailsTab === "watcher") return document.getElementById("det-watch-log");
  if (window._detailsTab === "debug") return document.getElementById("det-debug-log");
  return document.getElementById("det-log");
}

function _detailsManagedUser() {
  try {
    const state = window.CW?.AuthState?.read?.() || {};
    if (state.is_admin || state.isAdmin) return false;
    if (state.managed || state.is_managed || state.isManaged) return true;
    const role = String(state.role || document.documentElement?.dataset?.cwRole || "").toLowerCase();
    return role === "user" || role === "managed";
  } catch {
    return false;
  }
}

function _currentDetailsDebugEnabled() {
  const cfg = window.CW?.Cache?.getCfg?.() || window._cfgCache || {};
  if (cfg && typeof cfg === "object" && cfg.runtime && typeof cfg.runtime === "object") {
    return _isAppDebugMode(cfg);
  }
  return !!window.appDebug;
}

function _setDetailsDebugAvailable(enabled) {
  const available = !!enabled && !_detailsManagedUser();
  const tabDebug = document.getElementById("det-tab-debug");
  const debugPanel = document.getElementById("det-panel-debug");
  window._detailsDebugReady = available;
  if (tabDebug) {
    tabDebug.hidden = !available;
    tabDebug.disabled = !available;
    tabDebug.setAttribute("aria-hidden", String(!available));
    tabDebug.setAttribute("aria-disabled", String(!available));
    if (!available) tabDebug.setAttribute("tabindex", "-1");
    else tabDebug.removeAttribute("tabindex");
  }
  if (debugPanel) {
    debugPanel.hidden = !available;
    debugPanel.setAttribute("aria-hidden", String(!available));
  }
  if (!available) {
    if (window._detailsTab === "debug") window._detailsTab = "sync";
    try { closeDebugLog(); } catch {}
  }
  return available;
}

async function refreshDetailsDebugAvailability(force = false) {
  let cfg = window.CW?.Cache?.getCfg?.() || window._cfgCache;
  if (force || !cfg) {
    try {
      cfg = await fetch("/api/config", { cache: "no-store" }).then(r => r.json());
      window._cfgCache = cfg;
      try { window.CW?.Cache?.setCfg?.(cfg); } catch {}
    } catch {}
  }
  window.appDebug = _isAppDebugMode(cfg || {});
  return _setDetailsDebugAvailable(window.appDebug);
}

function _canUseDebugDetailsTab() {
  return !!window._detailsDebugReady && _currentDetailsDebugEnabled() && !_detailsManagedUser();
}

function _syncManagedDetailsTabs() {
  const managed = _detailsManagedUser();
  const tabWatch = document.getElementById("det-tab-watcher");
  const tabDebug = document.getElementById("det-tab-debug");
  const watchPanel = document.getElementById("det-panel-watcher");
  const debugPanel = document.getElementById("det-panel-debug");
  [tabWatch, watchPanel].forEach((el) => {
    if (!el) return;
    el.hidden = managed;
    el.setAttribute("aria-hidden", String(managed));
  });
  const debugAvailable = _setDetailsDebugAvailable(!managed && _currentDetailsDebugEnabled());
  if ((managed && window._detailsTab === "watcher") || (!debugAvailable && window._detailsTab === "debug")) {
    window._detailsTab = "sync";
  }
  if (managed) {
    try { closeWatcherLog(); } catch {}
  }
  return managed;
}

function _pruneDetailsLog(el) {
  const max = Number(window.DETAILS_MAX_LINES || 0) || 600;
  if (!el || !el.childNodes || el.childNodes.length <= max) return;
  const drop = el.childNodes.length - max;
  const removed = document.createDocumentFragment();
  for (let i = 0; i < drop && el.firstChild; i++) {
    removed.appendChild(el.firstChild);
  }
}

function _isDetailsProgrammaticScroll() {
  return Date.now() < Number(window._detailsProgrammaticScrollUntil || 0);
}

function _markDetailsProgrammaticScroll(ms = 180) {
  window._detailsProgrammaticScrollUntil = Date.now() + ms;
  if (window._detailsProgrammaticScrollTO) clearTimeout(window._detailsProgrammaticScrollTO);
  window._detailsProgrammaticScrollTO = setTimeout(() => {
    window._detailsProgrammaticScrollTO = null;
    window._detailsProgrammaticScrollUntil = 0;
  }, ms + 40);
}

function _setDetailsStickBottom(tab, value) {
  const on = !!value;
  if (tab === "watcher") window.watchStickBottom = on;
  else if (tab === "debug") window.debugStickBottom = on;
  else window.detStickBottom = on;
}

function _scrollDetailsToBottom(el, tab, afterScroll) {
  if (!el) return;
  _setDetailsStickBottom(tab, true);
  _markDetailsProgrammaticScroll();
  el.scrollTop = el.scrollHeight;
  afterScroll?.();
  requestAnimationFrame(() => {
    _setDetailsStickBottom(tab, true);
    _markDetailsProgrammaticScroll();
    el.scrollTop = el.scrollHeight;
    afterScroll?.();
    _scheduleDetailsConsoleStatus();
  });
}

function _followDetailsLog(el, tab, afterScroll) {
  if (!el) return;
  _setDetailsStickBottom(tab, true);
  _markDetailsProgrammaticScroll(90);
  el.scrollTop = el.scrollHeight;
  afterScroll?.();
}

function _pruneSeenDetailLines() {
  const max = Number(window.DETAILS_MAX_LINES || 0) || 600;
  const lines = Array.isArray(window._detSeenLines) ? window._detSeenLines : [];
  if (lines.length > max) window._detSeenLines = lines.slice(lines.length - max);
}

function _detailsLimit(name, fallback) {
  const value = Number(window[name] || 0);
  return Number.isFinite(value) && value > 0 ? Math.floor(value) : fallback;
}

function _resetDetailsDropped(tab) {
  if (!window._detailsDropped || typeof window._detailsDropped !== "object") {
    window._detailsDropped = { sync: 0, watcher: 0, debug: 0 };
  }
  window._detailsDropped[tab] = 0;
}

function _enqueueDetailsItem(queue, item, tab) {
  queue.push(item);
  const max = _detailsLimit("DETAILS_QUEUE_MAX", 1200);
  if (queue.length <= max) return;
  const dropped = queue.length - max;
  queue.splice(0, dropped);
  window._detailsDropped[tab] = Number(window._detailsDropped[tab] || 0) + dropped;
  _scheduleDetailsConsoleStatus();
}

function _runDetailsBatch(queue, renderItem, afterBatch, scheduleNext) {
  const maxRows = _detailsLimit("DETAILS_BATCH_ROWS", 80);
  const budget = _detailsLimit("DETAILS_FRAME_BUDGET_MS", 8);
  const started = performance.now();
  let rendered = 0;
  while (rendered < queue.length && rendered < maxRows && performance.now() - started < budget) {
    renderItem(queue[rendered]);
    rendered += 1;
  }
  if (rendered) queue.splice(0, rendered);
  if (rendered) afterBatch?.(rendered);
  if (queue.length) scheduleNext();
}

function _rememberDetailLine(line) {
  if (!Array.isArray(window._detSeenLines)) window._detSeenLines = [];
  window._detSeenLines.push(String(line ?? ""));
  _pruneSeenDetailLines();
}

function _beginDetailReplayFilter() {
  const lines = Array.isArray(window._detSeenLines) ? window._detSeenLines : [];
  window._detReplayActive = lines.length > 0;
  window._detReplayCursor = 0;
}

function _shouldSkipReplayedDetailLine(line) {
  if (!window._detReplayActive) return false;
  const lines = Array.isArray(window._detSeenLines) ? window._detSeenLines : [];
  if (window._detReplayCursor >= lines.length) {
    window._detReplayActive = false;
    return false;
  }
  if (String(lines[window._detReplayCursor] ?? "") === String(line ?? "")) {
    window._detReplayCursor += 1;
    return true;
  }
  window._detReplayActive = false;
  return false;
}

function _detailsVisible() {
  const details = document.getElementById("details");
  return !!(details && !details.classList.contains("hidden"));
}

function _cwModalOpen() {
  return !!(document.body && document.body.dataset && document.body.dataset.cxModalOpen);
}

function _streamsAllowed() {
  return _detailsVisible() && !_cwModalOpen();
}

function _watchLogKnownTags() {
  return [
    "WATCH",
    "WATCHM",
    "SCROBBLE",
    "WEBHOOK",
    "PLEX-WATCH",
    "JELLYFIN-WATCH",
    "EMBY-WATCH",
    "KODI-WATCH",
    "SCROB-WATCH",
    "STREMIO-WATCH",
    "SILO-WATCH",
    "TOFA-WATCH",
    "ANIME-WATCH",
    "TRAKT-SINK",
    "SIMKL-SINK",
    "MDBLIST-SINK",
    "WETRAKR-SINK",
    "MOVIEPARADISE-SINK",
    "ANILIST-SINK",
    "FLOPPY-SINK",
    "CROSSWATCH-SINK",
    "FLICKLIST-SINK",
    "BINGEBASE-SINK",
    "PUNCHPLAY-SINK",
    "SCROB-SINK",
  ];
}

function _watchLogTagsFromConfig(cfg) {
  return _watchLogKnownTags();
}

function _isAppDebugMode(cfg) {
  return !!(cfg?.runtime?.debug || cfg?.runtime?.debug_mods);
}

function _isDetailsDebugExcluded(raw) {
  const provider = String(_parseLogParts(raw).provider || "").toUpperCase();
  if (["WATCH", "WATCHM", "WEBHOOK", "SCROBBLE"].includes(provider)) return true;
  if (provider.endsWith("-WATCH") || provider.endsWith("-WATCHER") || provider.endsWith("-SINK") || provider.endsWith("-SCROBBLE")) return true;
  return false;
}

function _decodeLogLine(line) {
  return String(line ?? "");
}

function _plainLogText(value) {
  return String(value ?? "").replace(/\u00a0/g, " ").trim();
}

function _logTimeNow() {
  return new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
}

function _parseLogParts(raw, fallbackProvider = "") {
  let text = _plainLogText(raw);
  const fallback = String(fallbackProvider || "").trim().toUpperCase();
  let provider = "";
  let level = "";
  let time = "";
  const known = new Set(_watchLogKnownTags());
  const levelName = (value) => {
    const key = String(value || "").trim().toUpperCase();
    if (key === "WARNING") return "WARN";
    if (key === "ERR" || key === "CRITICAL" || key === "FATAL") return "ERROR";
    if (key === "I") return "INFO";
    return ["TRACE", "DEBUG", "INFO", "WARN", "ERROR", "SUCCESS"].includes(key) ? key : "";
  };

  for (let i = 0; i < 5; i++) {
    const match = text.match(/^\s*\[([^\]]+)]\s*/);
    if (!match) break;
    const token = String(match[1] || "").trim();
    const tokenLevel = levelName(token);
    const tokenTime = token.match(/\b(\d{2}:\d{2}:\d{2})(?:[.,]\d+)?\b/);
    const isoTime = /^\d{4}-\d{2}-\d{2}T/.test(token) ? new Date(token) : null;
    if (isoTime && !Number.isNaN(isoTime.getTime())) time ||= isoTime.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
    else if (tokenTime) time ||= tokenTime[1];
    else if (tokenLevel) level ||= tokenLevel;
    else if (known.has(token.toUpperCase()) || /^[A-Z][A-Z0-9_-]{1,20}$/.test(token)) provider ||= token.toUpperCase();
    else break;
    text = text.slice(match[0].length);
  }

  const timeMatch = text.match(/^(\d{2}:\d{2}:\d{2})(?:[.,]\d+)?(?=\s|$)/);
  if (timeMatch) {
    time ||= timeMatch[1];
    text = text.slice(timeMatch[0].length).trim();
  }

  if (provider) {
    const providerPrefix = new RegExp(`^\\s*(?:\\[${provider.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\]\\s*)+`, "i");
    text = text.replace(providerPrefix, "");
  } else {
    const providerMatch = text.match(/^\s*([A-Z][A-Z0-9_-]{1,20})\s+(?=(?:TRACE|DEBUG|INFO|WARN(?:ING)?|ERROR|CRITICAL|SUCCESS)\b)/i);
    if (providerMatch) {
      provider = providerMatch[1].toUpperCase();
      text = text.slice(providerMatch[0].length);
    }
  }

  const levelMatch = text.match(/^\s*(TRACE|DEBUG|INFO|WARN(?:ING)?|ERROR|ERR|CRITICAL|FATAL|SUCCESS)\b[:\s-]*/i);
  if (levelMatch) {
    level ||= levelName(levelMatch[1]);
    text = text.slice(levelMatch[0].length);
  }

  return {
    provider: provider || fallback || "SYSTEM",
    level: level || "INFO",
    message: text.trim() || _plainLogText(raw) || "-",
    time: time || _logTimeNow(),
  };
}

function _cwUnresEsc(s) {
  return String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
}

function _renderUnresolvedList(items) {
  if (!items.length) return `<div class="cw-unres-empty">${TH("logs.details.noUnresolved")}</div>`;
  const counts = new Map();
  for (const it of items) {
    const r = it.reason || "unresolved";
    counts.set(r, (counts.get(r) || 0) + 1);
  }
  let head = `<div class="cw-unres-summary">`;
  for (const [r, n] of counts) head += `<span class="cw-unres-chip">${_cwUnresEsc(r)} <b>${n}</b></span>`;
  head += `</div>`;

  let html = `<ul class="cw-unres-list">`;
  for (const it of items) {
    const label = it.code ? `${_cwUnresEsc(it.title)} · ${_cwUnresEsc(it.code)}` : _cwUnresEsc(it.title);
    html += `<li class="cw-unres-item"><span class="cw-unres-item-t">${label}</span>` +
            `<span class="cw-unres-item-r">${_cwUnresEsc(it.reason || "unresolved")}</span></li>`;
  }
  html += `</ul>`;
  return head + html;
}

async function _showUnresolvedModal() {
  let modal = document.getElementById("cw-unresolved-modal");
  if (!modal) {
    modal = document.createElement("div");
    modal.id = "cw-unresolved-modal";
    modal.className = "cw-unres-modal hidden";
    modal.innerHTML =
      `<div class="cw-unres-backdrop"></div>` +
      `<div class="cw-unres-card">` +
      `<div class="cw-unres-h"><div class="cw-unres-title">${TH("logs.details.unresolved")}</div>` +
      `<button class="cw-unres-close" type="button" aria-label="${TH("logs.details.close")}">✕</button></div>` +
      `<div class="cw-unres-body cw-scrollbars"><div class="cw-unres-loading">${TH("logs.details.loading")}</div></div>` +
      `</div>`;
    document.body.appendChild(modal);
    const close = () => modal.classList.add("hidden");
    modal.querySelector(".cw-unres-close").addEventListener("click", close);
    document.addEventListener("keydown", (e) => { if (e.key === "Escape") close(); });
  }
  const body = modal.querySelector(".cw-unres-body");
  const titleEl = modal.querySelector(".cw-unres-title");
  body.innerHTML = `<div class="cw-unres-loading">${TH("logs.details.loading")}</div>`;
  modal.classList.remove("hidden");
  try {
    const r = await fetch("/api/run/unresolved", { headers: { Accept: "application/json" } });
    const data = await r.json();
    const items = Array.isArray(data.items) ? data.items : [];
    titleEl.textContent = T("logs.details.unresolvedN", {count: data.total ?? items.length});
    body.innerHTML = _renderUnresolvedList(items);
  } catch (_) {
    body.innerHTML = `<div class="cw-unres-error">${TH("logs.details.loadFailed")}</div>`;
  }
}

function _unresolvedMoreRow() {
  // Render like a normal structured log line (SYNC / INFO / message) so it sits
  // flush with the rest of the log; only the message is a clickable link.
  const row = document.createElement("div");
  row.className = "wlog-line det-structured-line";
  row.dataset.provider = "SYNC";
  row.dataset.level = "info";

  const badge = document.createElement("span");
  badge.className = "wlog-tag";
  badge.textContent = "SYNC";

  const level = document.createElement("span");
  level.className = "wlog-level level-info";
  level.textContent = "INFO";

  const msg = document.createElement("span");
  msg.className = "wlog-msg";
  const link = document.createElement("a");
  link.className = "cw-unres-link";
  link.href = "#";
  link.textContent = T("logs.details.showFull");
  link.addEventListener("click", (e) => { e.preventDefault(); _showUnresolvedModal(); });
  msg.appendChild(link);

  const time = document.createElement("time");
  time.className = "wlog-time";
  time.textContent = "";

  row.append(badge, level, msg, time);
  return row;
}

function _structuredLogRow(raw, fallbackProvider = "") {
  if (String(raw ?? "").includes("::CW_UNRESOLVED_MORE::")) return _unresolvedMoreRow();
  const parts = _parseLogParts(raw, fallbackProvider);
  const row = document.createElement("div");
  row.className = "wlog-line det-structured-line";
  row.dataset.provider = parts.provider;
  row.dataset.level = parts.level.toLowerCase();

  const badge = document.createElement("span");
  badge.className = "wlog-tag";
  badge.textContent = parts.provider;

  const level = document.createElement("span");
  level.className = `wlog-level level-${parts.level.toLowerCase()}`;
  level.textContent = parts.level;

  const msg = document.createElement("span");
  msg.className = "wlog-msg";
  msg.textContent = parts.message;

  const time = document.createElement("time");
  time.className = "wlog-time";
  time.textContent = parts.time;

  row.append(badge, level, msg, time);
  return row;
}

function _detailsStickBottom() {
  if (window._detailsTab === "watcher") return !!window.watchStickBottom;
  if (window._detailsTab === "debug") return !!window.debugStickBottom;
  return !!window.detStickBottom;
}

function _updateDetailsConsoleStatus() {
  const el = _activeDetailsLogEl();
  const tab = document.getElementById(`det-tab-${window._detailsTab || "sync"}`);
  const live = document.getElementById("det-live-state");
  const liveLabel = live?.querySelector(".det-live-label");
  const followState = document.getElementById("det-follow-state");
  const count = document.getElementById("det-line-count");
  const follow = document.getElementById("det-follow");
  const following = _detailsStickBottom();
  const stale = !!tab?.classList.contains("stale");
  const connected = !!tab?.classList.contains("connected");
  const rows = el?.childElementCount || 0;
  const dropped = Number(window._detailsDropped?.[window._detailsTab || "sync"] || 0);

  live?.classList.toggle("is-live", connected && !stale);
  live?.classList.toggle("is-stale", stale);
  if (liveLabel) liveLabel.textContent = T(stale ? "logs.details.reconnecting" : (connected ? "logs.details.live" : "logs.details.idle"));
  if (followState) followState.textContent = T(following ? "logs.details.autoOn" : "logs.details.autoOff");
  if (count) count.textContent = `${T("logs.details.lines", {count: rows})}${dropped ? ` · ${T("logs.details.omitted", {n: dropped})}` : ""}`;
  follow?.classList.toggle("is-on", following);
  follow?.setAttribute("aria-pressed", String(following));
}

function _scheduleDetailsConsoleStatus() {
  if (window._detailsStatusRAF) return;
  window._detailsStatusRAF = requestAnimationFrame(() => {
    window._detailsStatusRAF = null;
    _updateDetailsConsoleStatus();
  });
}

function _wireDetailsConsoleStatus() {
  _updateDetailsConsoleStatus();
}

function _copyableDetailsRow(row) {
  if (!row) return "";
  if (row.classList?.contains("det-structured-line")) {
    const time = row.querySelector(".wlog-time")?.textContent?.trim() || "";
    const provider = row.querySelector(".wlog-tag")?.textContent?.trim() || "SYSTEM";
    const level = row.querySelector(".wlog-level")?.textContent?.trim() || "INFO";
    const message = row.querySelector(".wlog-msg")?.textContent?.replace(/\s+/g, " ").trim() || "";
    return [time, `[${provider}]`, level, message].filter(Boolean).join(" ");
  }
  return String(row.innerText || row.textContent || "")
    .replace(/\s*\n\s*/g, " ")
    .replace(/[\t ]+/g, " ")
    .trim();
}

function _copyableDetailsLog(el) {
  if (!el) return "";
  const lines = Array.from(el.children, _copyableDetailsRow).filter(Boolean);
  const dropped = Number(window._detailsDropped?.[window._detailsTab || "sync"] || 0);
  if (dropped) lines.push(`--- ${dropped} incoming log ${dropped === 1 ? "entry was" : "entries were"} omitted from this view ---`);
  return lines.join("\n");
}

async function _copyDetailsLog(btn) {
  const el = _activeDetailsLogEl();
  const text = _copyableDetailsLog(el);
  if (!text) return;

  if (!(await window.cwCopyText?.(text))) return;

  if (!btn) return;
  const icon = btn.querySelector(".material-symbols-rounded");
  const prev = icon?.textContent || "content_copy";
  if (icon) icon.textContent = "check";
  btn.classList.add("is-copied");
  clearTimeout(btn._copyFlashTO);
  btn._copyFlashTO = setTimeout(() => {
    if (icon) icon.textContent = prev;
    btn.classList.remove("is-copied");
  }, 1200);
}

function setDetailsTab(tab) {
  const managed = _syncManagedDetailsTabs();
  const t = managed ? "sync" : (tab === "debug" ? (_canUseDebugDetailsTab() ? "debug" : "sync") : (tab === "watcher" ? "watcher" : "sync"));
  window._detailsTab = t;

  const syncPanel  = document.getElementById("det-panel-sync");
  const watchPanel = document.getElementById("det-panel-watcher");
  const debugPanel = document.getElementById("det-panel-debug");
  const tabSync    = document.getElementById("det-tab-sync");
  const tabWatch   = document.getElementById("det-tab-watcher");
  const tabDebug   = document.getElementById("det-tab-debug");
  if (!syncPanel || !watchPanel || !debugPanel || !tabSync || !tabWatch || !tabDebug) return;

  const isWatch = t === "watcher";
  const isDebug = t === "debug";
  syncPanel.classList.toggle("hidden", isWatch || isDebug);
  watchPanel.classList.toggle("hidden", !isWatch);
  debugPanel.classList.toggle("hidden", !isDebug);

  tabSync.classList.toggle("active", t === "sync");
  tabSync.setAttribute("aria-selected", String(t === "sync"));
  tabWatch.classList.toggle("active", isWatch);
  tabWatch.setAttribute("aria-selected", String(isWatch));
  tabDebug.classList.toggle("active", isDebug);
  tabDebug.setAttribute("aria-selected", String(isDebug));

  if (t === "sync") {
    try { closeWatcherLog(); } catch {}
    try { closeDebugLog(); } catch {}
    if (_detailsVisible()) { try { openDetailsLog(); } catch {} }
  } else if (isWatch) {
    try { closeSyncLog(); } catch {}
    try { closeDebugLog(); } catch {}
    try { openWatcherLog(); } catch {}
  } else if (isDebug) {
    try { closeSyncLog(); } catch {}
    try { closeWatcherLog(); } catch {}
    try { openDebugLog(); } catch {}
  }
  _updateDetailsConsoleStatus();
}

function initDetailsTabs() {
  _syncManagedDetailsTabs();
  refreshDetailsDebugAvailability(false).catch(() => _syncManagedDetailsTabs());
  if (window._detailsTabsWired) return;
  const tabSync  = document.getElementById("det-tab-sync");
  const tabWatch = document.getElementById("det-tab-watcher");
  const tabDebug = document.getElementById("det-tab-debug");
  if (!tabSync || !tabWatch || !tabDebug) return;
  window._detailsTabsWired = true;
  _wireDetailsConsoleStatus();

  tabSync.addEventListener("click", () => setDetailsTab("sync"));
  tabWatch.addEventListener("click", () => { if (!_detailsManagedUser()) setDetailsTab("watcher"); });
  tabDebug.addEventListener("click", () => { if (_canUseDebugDetailsTab()) setDetailsTab("debug"); });

  document.getElementById("det-more")?.addEventListener("click", event => {
    const entries = [
      ["det-open-logs", "open_in_full", T("logs.details.openLogs")],
      ["det-copy", "content_copy", T("logs.details.copy")],
      ["det-clear", "delete", T("logs.details.clear")],
      ["det-ai", "auto_awesome", T("logs.details.ai")],
    ].flatMap(([id, icon, label]) => {
      const button = document.getElementById(id);
      if (id === "det-ai" && document.documentElement.dataset.cwAssistant !== "on") return [];
      return button && !button.hidden && !button.disabled && !button.classList.contains("hidden")
        ? [{icon, label, run:() => button.click()}] : [];
    });
    entries.push({icon:"close", label:T("logs.details.closeDetails"), run:() => {
      toggleDetails();
      document.getElementById("btn-details")?.focus();
    }});
    window.CW?.CardActions?.open(event.currentTarget, entries, {title:T("logs.details.actions")});
  });

  const btnCopy = document.getElementById("det-copy");
  if (btnCopy) {
    btnCopy.addEventListener("click", () => {
      _copyDetailsLog(btnCopy).catch(() => {});
    });
  }

  const btnClear = document.getElementById("det-clear");
  if (btnClear) {
    btnClear.addEventListener("click", () => {
      const el = _activeDetailsLogEl();
      if (el) el.innerHTML = "";
      if (window._detailsTab === "watcher") {
        window.watchBuf.length = 0;
        window._watchSkipBacklog = true;
      }
      if (window._detailsTab === "debug") {
        window.debugBuf.length = 0;
        window._debugClearSeq = Math.max(Number(window._debugClearSeq || 0) || 0, Number(window._debugLastSeq || 0) || 0);
      }
      if (window._detailsTab === "sync") {
        window.syncBuf.length = 0;
        window._detSeenLines = [];
        window._detClearSeq = Math.max(Number(window._detClearSeq || 0) || 0, Number(window._detLastSeq || 0) || 0);
      }
      _resetDetailsDropped(window._detailsTab || "sync");
      _updateDetailsConsoleStatus();
    });
  }

  const btnFollow = document.getElementById("det-follow");
  if (btnFollow) {
    btnFollow.addEventListener("click", () => {
      if (window._detailsTab === "watcher") {
        window.watchStickBottom = !window.watchStickBottom;
        const el = document.getElementById("det-watch-log");
        if (window.watchStickBottom && el) _scrollDetailsToBottom(el, "watcher");
      } else if (window._detailsTab === "debug") {
        window.debugStickBottom = !window.debugStickBottom;
        const el = document.getElementById("det-debug-log");
        if (window.debugStickBottom && el) _scrollDetailsToBottom(el, "debug");
      } else {
        window.detStickBottom = !window.detStickBottom;
        const el = document.getElementById("det-log");
        if (window.detStickBottom && el) _scrollDetailsToBottom(el, "sync");
      }
      _updateDetailsConsoleStatus();
    });
  }
}

function closeSyncLog() {
  window._detOpenSeq += 1;
  try { window.esDet?.close?.(); } catch {}
  try { window.esDetSummary?.close?.(); } catch {}
  window.esDet = null;
  window.esDetSummary = null;
  window._detLastSeq = 0;
  window.syncBuf.length = 0;
  if (window._syncFlushRAF) { cancelAnimationFrame(window._syncFlushRAF); window._syncFlushRAF = null; }
  if (window._detStaleIV) { clearInterval(window._detStaleIV); window._detStaleIV = null; }
  if (window._detRetryTO) { clearTimeout(window._detRetryTO); window._detRetryTO = null; }
  if (window._detVisibilityHandler) {
    document.removeEventListener("visibilitychange", window._detVisibilityHandler);
    window._detVisibilityHandler = null;
  }
  const tabSync = document.getElementById("det-tab-sync");
  tabSync?.classList.remove("connected", "stale");
  _scheduleDetailsConsoleStatus();
}

function closeWatcherLog() {
  try { window.esWatch?.close?.(); } catch {}
  window.esWatch = null;
  window.watchBuf.length = 0;
  if (window._watchRetryTO) { clearTimeout(window._watchRetryTO); window._watchRetryTO = null; }
  if (window._watchStaleIV) { clearInterval(window._watchStaleIV); window._watchStaleIV = null; }
  if (window._watchFlushRAF) { cancelAnimationFrame(window._watchFlushRAF); window._watchFlushRAF = null; }
  if (window._watchVisibilityHandler) {
    document.removeEventListener("visibilitychange", window._watchVisibilityHandler);
    window._watchVisibilityHandler = null;
  }
  const tabWatch = document.getElementById("det-tab-watcher");
  tabWatch?.classList.remove("connected", "stale");
  _updateDetailsConsoleStatus();
}

function closeDebugLog() {
  try { window.esDebug?.close?.(); } catch {}
  window.esDebug = null;
  window._debugLastSeq = 0;
  window.debugBuf.length = 0;
  if (window._debugFlushRAF) { cancelAnimationFrame(window._debugFlushRAF); window._debugFlushRAF = null; }
  if (window._debugRetryTO) { clearTimeout(window._debugRetryTO); window._debugRetryTO = null; }
  if (window._debugStaleIV) { clearInterval(window._debugStaleIV); window._debugStaleIV = null; }
  if (window._debugVisibilityHandler) {
    document.removeEventListener("visibilitychange", window._debugVisibilityHandler);
    window._debugVisibilityHandler = null;
  }
  const tabDebug = document.getElementById("det-tab-debug");
  tabDebug?.classList.remove("connected", "stale");
  _updateDetailsConsoleStatus();
}

async function openDebugLog() {
  if (_detailsManagedUser()) return;
  if (!_canUseDebugDetailsTab()) {
    const available = await refreshDetailsDebugAvailability(false);
    if (!available) {
      if (window._detailsTab === "debug") setDetailsTab("sync");
      return;
    }
  }
  const el = document.getElementById("det-debug-log");
  const details = document.getElementById("details");
  const tabDebug = document.getElementById("det-tab-debug");
  if (!el || !details || details.classList.contains("hidden") || _cwModalOpen() || window._detailsTab !== "debug") return;
  if (window.esDebug || window._debugOpening) return;
  window._debugOpening = true;

  try {
    if (!el.__cwScrollWired) {
      el.addEventListener("scroll", () => {
        if (_isDetailsProgrammaticScroll()) return;
        const pad = 12;
        window.debugStickBottom = el.scrollTop >= el.scrollHeight - el.clientHeight - pad;
        _updateDetailsConsoleStatus();
      }, { passive: true });
      el.__cwScrollWired = true;
    }

    const debugClearSeq = Math.max(0, Number(window._debugClearSeq || 0) || 0);
    const debugSince = Math.max(Number(window._debugLastSeq || 0) || 0, debugClearSeq);
    const debugReconnect = debugSince > 0 && (el.childElementCount > 0 || debugClearSeq > 0);
    if (!debugReconnect) {
      el.innerHTML = "";
      window.debugStickBottom = true;
      window.debugBuf.length = 0;
      _resetDetailsDropped("debug");
    }
    let lastMsgAt = Date.now();

    const scheduleFlush = () => {
      if (window._debugFlushRAF || window._detailsTab !== "debug") return;
      window._debugFlushRAF = requestAnimationFrame(() => {
        window._debugFlushRAF = null;
        const frag = document.createDocumentFragment();
        _runDetailsBatch(window.debugBuf, (html) => {
          const row = _structuredLogRow(html);
          row.classList.add("det-debug-line");
          frag.appendChild(row);
        }, () => {
          const shouldFollow = !!window.debugStickBottom;
          el.appendChild(frag);
          _pruneDetailsLog(el);
          if (shouldFollow) _followDetailsLog(el, "debug");
          _scheduleDetailsConsoleStatus();
        }, scheduleFlush);
      });
    };

    const url = new URL("/api/logs/stream", document.baseURI);
    url.searchParams.set("tag", "DEBUG");
    if (debugReconnect) url.searchParams.set("since", String(debugSince));
    else url.searchParams.set("tail", String(_detailsLimit("DETAILS_STREAM_TAIL", 400)));
    url.searchParams.set("max_backlog", String(_detailsLimit("DETAILS_STREAM_BACKLOG", 160)));
    url.searchParams.set("plain", "1");
    url.searchParams.set("_ts", String(Date.now()));

    const es = new EventSource(url.toString());
    window.esDebug = es;
    es.onopen = () => {
      tabDebug?.classList.add("connected");
      tabDebug?.classList.remove("stale");
      _updateDetailsConsoleStatus();
    };
    es.onmessage = (ev) => {
      tabDebug?.classList.add("connected");
      tabDebug?.classList.remove("stale");
      if (!ev?.data) return;
      lastMsgAt = Date.now();
      const seq = Number(ev?.lastEventId || 0) || 0;
      if (seq > 0) window._debugLastSeq = seq;
      if (_isDetailsDebugExcluded(ev.data)) return;
      _enqueueDetailsItem(window.debugBuf, ev.data, "debug");
      scheduleFlush();
    };
    es.addEventListener("ping", () => {
      lastMsgAt = Date.now();
      tabDebug?.classList.add("connected");
      tabDebug?.classList.remove("stale");
      _updateDetailsConsoleStatus();
    });
    es.onerror = () => {
      tabDebug?.classList.remove("connected");
      tabDebug?.classList.add("stale");
      _updateDetailsConsoleStatus();
      try { window.esDebug?.close?.(); } catch {}
      window.esDebug = null;

      if (window._debugRetryTO) clearTimeout(window._debugRetryTO);
      window._debugRetryTO = setTimeout(() => {
        if (_detailsVisible() && window._detailsTab === "debug") { try { openDebugLog(); } catch {} }
      }, 1200);
    };

    if (window._debugStaleIV) clearInterval(window._debugStaleIV);
    window._debugStaleIV = setInterval(() => {
      const stale = (Date.now() - lastMsgAt) > 20000;
      tabDebug?.classList.toggle("stale", stale);
      _updateDetailsConsoleStatus();
    }, 1000);

    if (window._debugVisibilityHandler) {
      document.removeEventListener("visibilitychange", window._debugVisibilityHandler);
    }
    window._debugVisibilityHandler = () => {
      if (document.visibilityState !== "visible") {
        try { window.esDebug?.close?.(); } catch {}
        window.esDebug = null;
        tabDebug?.classList.remove("connected");
        _updateDetailsConsoleStatus();
        return;
      }
      if (_detailsVisible() && window._detailsTab === "debug") { try { openDebugLog(); } catch {} }
    };
    document.addEventListener("visibilitychange", window._debugVisibilityHandler);
  } finally {
    window._debugOpening = false;
  }
}

async function openWatcherLog() {
  if (_detailsManagedUser()) return;
  const el = document.getElementById("det-watch-log");
  const details = document.getElementById("details");
  const tabWatch = document.getElementById("det-tab-watcher");
  if (!el || !details || details.classList.contains("hidden") || _cwModalOpen() || window._detailsTab !== "watcher") return;
  if (window.esWatch || window._watchOpening) return;
  window._watchOpening = true;

  try {
    let cfg = window._cfgCache;
    if (!cfg) {
      try {
        cfg = await fetch("/api/config", { cache: "no-store" }).then(r => r.json());
        window._cfgCache = cfg;
      } catch {}
    }

    if (!_detailsVisible() || window._detailsTab !== "watcher") return;
    const uniq = _watchLogTagsFromConfig(cfg);

    const url = new URL("/api/logs/watcher", document.baseURI);
    url.searchParams.set("tail", "120");
    url.searchParams.set("max_backlog", "80");
    if (window._watchSkipBacklog) url.searchParams.set("skip_backlog", "1");
    url.searchParams.set("plain", "1");
    if (uniq.length) url.searchParams.set("tags", uniq.join(","));

    if (!el.__cwScrollWired) {
      el.addEventListener("scroll", () => {
        if (_isDetailsProgrammaticScroll()) return;
        const pad = 12;
        window.watchStickBottom = el.scrollTop >= el.scrollHeight - el.clientHeight - pad;
        _updateDetailsConsoleStatus();
      }, { passive: true });
      el.__cwScrollWired = true;
    }

    window.watchBuf.length = 0;
    el.innerHTML = "";
    window.watchStickBottom = true;
    _resetDetailsDropped("watcher");
    let lastMsgAt = Date.now();

    const enqueue = (tag, html) => {
      if (!html) return;
      _enqueueDetailsItem(window.watchBuf, { tag, html }, "watcher");
      lastMsgAt = Date.now();
      scheduleFlush();
    };

    const scheduleFlush = () => {
      if (window._watchFlushRAF || window._detailsTab !== "watcher") return;
      window._watchFlushRAF = requestAnimationFrame(() => {
        window._watchFlushRAF = null;
        const frag = document.createDocumentFragment();
        _runDetailsBatch(window.watchBuf, (it) => {
          frag.appendChild(_structuredLogRow(it.html, it.tag));
        }, () => {
          const shouldFollow = !!window.watchStickBottom;
          el.appendChild(frag);
          _pruneDetailsLog(el);
          if (shouldFollow) _followDetailsLog(el, "watcher");
          _scheduleDetailsConsoleStatus();
        }, scheduleFlush);
      });
    };

    url.searchParams.set("_ts", String(Date.now()));
    const es = new EventSource(url.toString());
    window.esWatch = es;
    tabWatch?.classList.add("connected");
    tabWatch?.classList.remove("stale");
    _updateDetailsConsoleStatus();

    for (const t of (uniq.length ? uniq : _watchLogKnownTags())) {
      es.addEventListener(t, (ev) => enqueue(t, ev?.data));
    }

    es.addEventListener("ping", () => { lastMsgAt = Date.now(); });

    es.onerror = () => {
      tabWatch?.classList.remove("connected");
      tabWatch?.classList.add("stale");
      _updateDetailsConsoleStatus();
      try { window.esWatch?.close?.(); } catch {}
      window.esWatch = null;

      if (window._watchRetryTO) clearTimeout(window._watchRetryTO);
      window._watchRetryTO = setTimeout(() => {
        if (_detailsVisible() && window._detailsTab === "watcher") { try { openWatcherLog(); } catch {} }
      }, 1200);
    };

    if (window._watchStaleIV) clearInterval(window._watchStaleIV);
    window._watchStaleIV = setInterval(() => {
      const stale = (Date.now() - lastMsgAt) > 20000;
      tabWatch?.classList.toggle("stale", stale);
      _updateDetailsConsoleStatus();
    }, 1000);

    if (window._watchVisibilityHandler) {
      document.removeEventListener("visibilitychange", window._watchVisibilityHandler);
    }
    window._watchVisibilityHandler = () => {
      if (document.visibilityState !== "visible") {
        try { window.esWatch?.close?.(); } catch {}
        window.esWatch = null;
        tabWatch?.classList.remove("connected");
        _updateDetailsConsoleStatus();
        return;
      }
      if (_detailsVisible() && window._detailsTab === "watcher") { try { openWatcherLog(); } catch {} }
    };
    document.addEventListener("visibilitychange", window._watchVisibilityHandler);
  } finally {
    window._watchOpening = false;
  }
}

async function openDetailsLog() {
  const el = document.getElementById("det-log");
  const slider = document.getElementById("det-scrub");
  if (!el) return;
  if (!_detailsVisible() || _cwModalOpen() || window._detailsTab !== "sync" || window.esDet) return;
  const authSetupPending = () => window.cwIsAuthSetupPending?.() === true;
  const tabSync = document.getElementById("det-tab-sync");
  const openSeq = ++window._detOpenSeq;
  try { initDetailsTabs(); } catch {}

  try {
    const cfg = window._cfgCache || await fetch("/api/config", { cache: "no-store" }).then(r => r.json());
    if (openSeq !== window._detOpenSeq) return;
    window._cfgCache = cfg;
    window.appDebug = _isAppDebugMode(cfg);
    _setDetailsDebugAvailable(window.appDebug);
  } catch (_) {}
  if (openSeq !== window._detOpenSeq || !_detailsVisible() || window._detailsTab !== "sync") return;

  el.innerHTML = "";
  el.classList?.remove("cf-log");
  el.classList?.add("cf-log-plain");
  window.detStickBottom = true;
  window.syncBuf.length = 0;
  _resetDetailsDropped("sync");
  window._detSeenLines = [];
  window._detReplayActive = false;
  window._detReplayCursor = 0;
  const detClearSeq = Math.max(0, Number(window._detClearSeq || 0) || 0);
  window._detDidConnectOnce = detClearSeq > 0;
  window._detLastSeq = detClearSeq;

  try { window.esDet?.close(); } catch {}
  try { window.esDetSummary?.close(); } catch {}
  window.esDet = null;
  window.esDetSummary = null;
  if (window._detStaleIV) { clearInterval(window._detStaleIV); window._detStaleIV = null; }
  if (window._detRetryTO) { clearTimeout(window._detRetryTO); window._detRetryTO = null; }
  if (window._detVisibilityHandler) { document.removeEventListener("visibilitychange", window._detVisibilityHandler); window._detVisibilityHandler = null; }

  const updateSlider = () => {
    if (!slider) return;
    const max = el.scrollHeight - el.clientHeight;
    slider.value = max <= 0 ? 100 : Math.round((el.scrollTop / max) * 100);
  };

  const updateStick = () => {
    const pad = 6;
    if (_isDetailsProgrammaticScroll()) return;
    window.detStickBottom = el.scrollTop >= el.scrollHeight - el.clientHeight - pad;
  };

  if (!el.__cwSyncScrollWired) {
    el.addEventListener("scroll", () => { updateSlider(); updateStick(); _scheduleDetailsConsoleStatus(); }, { passive: true });
    el.__cwSyncScrollWired = true;
  }

  if (slider) {
    slider.addEventListener("input", () => {
      const max = el.scrollHeight - el.clientHeight;
      el.scrollTop = Math.round((slider.value / 100) * max);
      window.detStickBottom = slider.value >= 99;
    });
  }

  const appendRaw = (s, target = el) => {
    const lines = String(s).replace(/\r\n/g, "\n").split("\n");
    for (const line of lines) {
      if (!line) continue;
      const row = _structuredLogRow(_decodeLogLine(line), "SYNC");
      row.classList.add("det-plain-line");
      target.appendChild(row);
    }
  };

  let lastMsgAt = Date.now();
  let retryMs = 1000;
  const STALE_MS = 20000;

  const scheduleFlush = () => {
    if (window._syncFlushRAF || window._detailsTab !== "sync") return;
    window._syncFlushRAF = requestAnimationFrame(() => {
      window._syncFlushRAF = null;
      const frag = document.createDocumentFragment();
      _runDetailsBatch(window.syncBuf, (line) => {
        appendRaw(line, frag);
      }, () => {
        const shouldFollow = !!window.detStickBottom;
        el.appendChild(frag);
        _pruneDetailsLog(el);
        if (shouldFollow) _followDetailsLog(el, "sync", updateSlider);
        else updateSlider();
        _scheduleDetailsConsoleStatus();
      }, scheduleFlush);
    });
  };

  const connect = () => {
    if (authSetupPending() || !_streamsAllowed() || window._detailsTab !== "sync") return;
    try { window.esDet?.close(); } catch (_) {}
    const initialConnect = !window._detDidConnectOnce;
    if (!initialConnect) _beginDetailReplayFilter();
    const since = Math.max(0, Number(window._detLastSeq || 0) || 0);
    const url = new URL("/api/logs/stream", document.baseURI);
    url.searchParams.set("tag", "SYNC");
    if (!initialConnect && since > 0) url.searchParams.set("since", String(since));
    else url.searchParams.set("tail", String(_detailsLimit("DETAILS_STREAM_TAIL", 400)));
    url.searchParams.set("max_backlog", String(_detailsLimit("DETAILS_STREAM_BACKLOG", 160)));
    url.searchParams.set("plain", "1");
    url.searchParams.set("_ts", String(Date.now()));
    window.esDet = new EventSource(url.toString());
    window.esDet.onopen = () => {
      window._detDidConnectOnce = true;
      tabSync?.classList.add("connected");
      tabSync?.classList.remove("stale");
      _updateDetailsConsoleStatus();
    };

    window.esDet.onmessage = (ev) => {
      lastMsgAt = Date.now();
      tabSync?.classList.add("connected");
      tabSync?.classList.remove("stale");
      if (!ev?.data) return;
      const seq = Number(ev?.lastEventId || 0) || 0;
      if (seq > 0) window._detLastSeq = seq;

      if (ev.data === "::CLEAR::") {
        el.textContent = "";
        window.syncBuf.length = 0;
        window._detSeenLines = [];
        window._detReplayActive = false;
        window._detReplayCursor = 0;
        _resetDetailsDropped("sync");
        updateSlider();
        _scheduleDetailsConsoleStatus();
        return;
      }

      if (_shouldSkipReplayedDetailLine(ev.data)) {
        retryMs = 1000;
        return;
      }

      _enqueueDetailsItem(window.syncBuf, ev.data, "sync");
      _rememberDetailLine(ev.data);
      scheduleFlush();
      retryMs = 1000;
    };

    window.esDet.addEventListener("ping", () => {
      lastMsgAt = Date.now();
      tabSync?.classList.add("connected");
      tabSync?.classList.remove("stale");
      _updateDetailsConsoleStatus();
    });

    window.esDet.onerror = () => {
        tabSync?.classList.remove("connected");
        tabSync?.classList.add("stale");
      _updateDetailsConsoleStatus();
      try { window.esDet?.close(); } catch (_) {}
      window.esDet = null;

      if (!window._detRetryTO) {
        if (authSetupPending() || window._detailsTab !== "sync" || !_detailsVisible()) return;
        window._detRetryTO = setTimeout(() => {
          window._detRetryTO = null;
          if (window._detailsTab === "sync" && _detailsVisible()) connect();
        }, retryMs);
        retryMs = Math.min(retryMs * 2, 15000);
      }
    };
  };

  connect();

  window._detStaleIV = setInterval(() => {
    tabSync?.classList.toggle("stale", (Date.now() - lastMsgAt) > STALE_MS);
    _updateDetailsConsoleStatus();
    if (!window.esDet) return;
    if (document.visibilityState !== "visible") return;
    if (Date.now() - lastMsgAt > STALE_MS) {
      try { window.esDet.close(); } catch (_) {}
      window.esDet = null;
      connect();
    }
  }, STALE_MS);

  window._detVisibilityHandler = () => {
    if (document.visibilityState !== "visible") {
      try { window.esDet?.close?.(); } catch {}
      window.esDet = null;
      tabSync?.classList.remove("connected");
      _updateDetailsConsoleStatus();
      return;
    }
    if (window._detailsTab === "sync" && (!window.esDet || (Date.now() - lastMsgAt > STALE_MS))) connect();
  };
  document.addEventListener("visibilitychange", window._detVisibilityHandler);

  try { window.esDetSummary?.close(); } catch (_) {}
  window.esDetSummary = null;

  requestAnimationFrame(() => {
    _scrollDetailsToBottom(el, "sync", updateSlider);
  });
}

function closeDetailsLog() {
  window._detReplayActive = false;
  window._detReplayCursor = 0;
  window._detClearSeq = 0;
  window._debugClearSeq = 0;
  window._watchSkipBacklog = false;
  try { closeSyncLog(); } catch {}
  try { closeWatcherLog(); } catch {}
  try { closeDebugLog(); } catch {}
}

function toggleDetails() {
  const d = document.getElementById("details");
  if (!d) return;
  const isOpen = d.classList.contains("hidden");
  const layout = document.getElementById("layout");

  if (window._detailsOpenRAF) {
    cancelAnimationFrame(window._detailsOpenRAF);
    window._detailsOpenRAF = null;
  }
  if (window._detailsOpenTO) {
    clearTimeout(window._detailsOpenTO);
    window._detailsOpenTO = null;
  }

  d.classList.toggle("hidden", !isOpen);
  layout?.classList.toggle("details-open", isOpen);
  document.getElementById("btn-details")?.setAttribute("aria-expanded", String(isOpen));
  if (isOpen) {
    window._detailsOpenRAF = requestAnimationFrame(() => {
      window._detailsOpenRAF = null;
      window._detailsOpenTO = setTimeout(() => {
        window._detailsOpenTO = null;
        if (!_detailsVisible()) return;
        try { initDetailsTabs(); } catch {}
        try { setDetailsTab(window._detailsTab || "sync"); } catch {}
      }, 0);
    });
  } else {
    closeDetailsLog();
  }
}

function resetDetailsSyncLog() {
  const el = document.getElementById("det-log");
  if (el) el.textContent = "";
  window.syncBuf.length = 0;
  if (window._syncFlushRAF) { cancelAnimationFrame(window._syncFlushRAF); window._syncFlushRAF = null; }
  window._detSeenLines = [];
  window._detReplayActive = false;
  window._detReplayCursor = 0;
  window._detDidConnectOnce = false;
  window._detLastSeq = 0;
  window.detStickBottom = true;
  _resetDetailsDropped("sync");
}

function _wireModalStreamPause() {
  if (window._cwModalStreamPauseWired || !document.body) return;
  window._cwModalStreamPauseWired = true;
  let wasOpen = _cwModalOpen();
  const obs = new MutationObserver(() => {
    const open = _cwModalOpen();
    if (open === wasOpen) return;
    wasOpen = open;
    if (open) {
      try { closeDetailsLog(); } catch {}
    } else if (_detailsVisible()) {
      try { setDetailsTab(window._detailsTab || "sync"); } catch {}
    }
  });
  obs.observe(document.body, { attributes: true, attributeFilter: ["data-cx-modal-open"] });
}

if (document.body) _wireModalStreamPause();
else document.addEventListener("DOMContentLoaded", _wireModalStreamPause, { once: true });

window.addEventListener("settings-changed", () => {
  refreshDetailsDebugAvailability(false).then(() => {
    if (_detailsVisible()) setDetailsTab(window._detailsTab || "sync");
  }).catch(() => {
    _syncManagedDetailsTabs();
  });
});

window.addEventListener("beforeunload", () => {
  try { closeDetailsLog(); } catch {}
});


  const DetailsLog = {
    setDetailsTab,
    initDetailsTabs,
    closeSyncLog,
    closeWatcherLog,
    openWatcherLog,
    closeDebugLog,
    openDebugLog,
    refreshDetailsDebugAvailability,
    openDetailsLog,
    closeDetailsLog,
    resetDetailsSyncLog,
    toggleDetails,
  };

  (window.CW ||= {}).DetailsLog = DetailsLog;
  Object.assign(window, DetailsLog);
})();
